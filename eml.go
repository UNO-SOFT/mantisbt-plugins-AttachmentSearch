// Copyright 2026 Tamás Gulácsi. All rights reserved.
//
// SPDX-License-Identifier: AGPL-3.0

package main

import (
	"archive/zip"
	"context"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"log/slog"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sync/errgroup"
	"golang.org/x/text/encoding/charmap"
)

// importMailPath imports .eml files from a directory or a ZIP archive. The
// relative path (and the label) form the stable source key, so the same
// archive can be re-imported without creating duplicate snapshots.
func (ix *indexer) importMailPath(ctx context.Context, name, label string, maxSize int64) error {
	abs, err := filepath.Abs(name)
	if err != nil {
		return err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return fmt.Errorf("inspect mail source %q: %w", name, err)
	}
	if label == "" {
		label = filepath.Base(abs)
		if !info.IsDir() {
			label = strings.TrimSuffix(label, filepath.Ext(label))
		}
	}
	if info.IsDir() {
		return ix.importMailDir(ctx, abs, label, maxSize)
	}
	if !strings.EqualFold(filepath.Ext(abs), ".zip") {
		return fmt.Errorf("%q: expected a directory or a ZIP archive", name)
	}
	return ix.importMailZIP(ctx, abs, label, maxSize)
}

func (ix *indexer) importMailDir(ctx context.Context, root, label string, maxSize int64) error {
	var grp errgroup.Group
	grp.SetLimit(ix.concurrency)
	err := filepath.WalkDir(root, func(name string, entry fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			slog.Warn("walk", "name", name, "error", walkErr)
			return nil
		}
		if !entry.Type().IsRegular() || !strings.EqualFold(filepath.Ext(name), ".eml") {
			return nil
		}
		rel, err := filepath.Rel(root, name)
		if err != nil {
			return err
		}
		raw, err := readMailFile(name, maxSize)
		if err != nil {
			slog.Error("readMailFile", "error", err)
			return nil
		}
		grp.Go(func() error {
			return ix.indexMail(ctx, mailSource{
				key:   "eml:" + label + ":" + filepath.ToSlash(rel),
				kind:  "eml",
				title: filepath.Base(name),
				media: "message/rfc822",
				raw:   raw,
			})
		})
		return nil
	})
	if err == nil {
		err = grp.Wait()
	}
	return err
}

func (ix *indexer) importMailZIP(ctx context.Context, name, label string, maxSize int64) error {
	archive, err := zip.OpenReader(name)
	if err != nil {
		return fmt.Errorf("open mail archive %q: %w", name, err)
	}
	defer archive.Close()

	logger := slog.With("archive", name)
	n, lastN, all := 0, 0, len(archive.File)
	start := time.Now()
	var last time.Time
	ticker := time.NewTicker(30 * time.Second)
	var grp errgroup.Group
	grp.SetLimit(ix.concurrency)
	for entry := range randIter(archive.File) {
		n++
		if err := ctx.Err(); err != nil {
			return err
		}
		logger := logger.With("entry", entry.Name)
		if entry.FileInfo().IsDir() {
			continue
		}
		if entry.Mode()&fs.ModeSymlink != 0 {
			logger.Warn("skip symlink")
			continue
		}
		if entry.Flags&0x1 != 0 {
			logger.Warn("skip encrypted")
			continue
		}
		entryName := entry.Name
		if !utf8.ValidString(entryName) {
			entryName = decodeLegacyName(entryName)
		}
		entryName = path.Clean(strings.ReplaceAll(entryName, `\`, "/"))
		if entryName == "." || path.IsAbs(entryName) || entryName == ".." || strings.HasPrefix(entryName, "../") {
			logger.Warn("skip unsafe")
			continue
		}
		if !strings.EqualFold(path.Ext(entryName), ".eml") {
			continue
		}
		if entry.UncompressedSize64 > uint64(maxSize) {
			logger.Warn("skip oversized", "size", entry.UncompressedSize64)
			continue
		}
		rc, err := entry.Open()
		if err != nil {
			logger.Warn("open", "error", err)
			continue
		}
		raw, err := io.ReadAll(io.LimitReader(rc, maxSize+1))
		rc.Close()
		if err != nil {
			logger.Warn("read", "error", err)
			continue
		}
		if int64(len(raw)) > maxSize {
			logger.Warn("skip oversized")
			continue
		}
		grp.Go(func() error {
			return ix.indexMail(ctx, mailSource{
				key:   "eml:" + label + ":" + entryName,
				kind:  "eml",
				title: path.Base(entryName),
				media: "message/rfc822",
				raw:   raw,
			})
		})
		select {
		case act := <-ticker.C:
			gain := n - lastN
			lastN = n
			logger.Info("indexMail",
				slog.Group("rank",
					slog.Int("n", n), slog.Int("all", all), slog.Float64("percent", float64(n*100)/float64(all))),
				slog.Group("speed",
					slog.String("overall", fmt.Sprintf("%.03f1/s", float64(n)/float64(time.Since(start)/time.Second))),
					slog.String("last", fmt.Sprintf("%.03f1/s", float64(gain)/float64(act.Sub(last)/time.Second))),
				),
			)
			last = act
		default:
		}
	}
	return grp.Wait()
}

func readMailFile(name string, maxSize int64) ([]byte, error) {
	info, err := os.Stat(name)
	if err != nil {
		return nil, fmt.Errorf("inspect %q: %w", name, err)
	}
	if info.Size() > maxSize {
		return nil, fmt.Errorf("skip %q: %d bytes exceeds limit of %d", name, info.Size(), maxSize)
	}
	return os.ReadFile(name)
}

// legacyNameEncodings are the encodings old ZIP writers used for file names:
// Unix tools wrote Latin-2, DOS tools the OEM code page (CP852 for Hungarian).
var legacyNameEncodings = []struct {
	name  string
	table *charmap.Charmap
}{
	{"ISO-8859-2", charmap.ISO8859_2},
	{"CP852", charmap.CodePage852},
}

// legacyNameScore rates how plausible s is as a file name: letters, digits and
// the usual name punctuation add, symbols and undecodable bytes cost.
func legacyNameScore(s string) int {
	score := 0
	for _, r := range s {
		switch {
		case r == utf8.RuneError || unicode.IsControl(r):
			score -= 20
		case unicode.IsLetter(r), unicode.IsDigit(r), strings.ContainsRune(" .-_()[]+&,$#@!'~^%", r):
			score += 2
		default:
			score -= 4
		}
	}
	return score
}

// decodeLegacyName decodes a non-UTF-8 file name written by a legacy ZIP tool.
func decodeLegacyName(raw string) string {
	best := ""
	bestScore := 0
	for _, e := range legacyNameEncodings {
		s, err := e.table.NewDecoder().String(raw)
		if err != nil {
			continue
		}
		if score := legacyNameScore(s); best == "" || score > bestScore {
			best, bestScore = s, score
		}
	}
	if best == "" {
		return raw
	}
	slog.Debug("decoded legacy ZIP name", "raw", raw, "decoded", best)
	return best
}

func randIter[S []E, E any](ee S) iter.Seq[E] {
	n := len(ee)
	if n == 0 {
		return func(yield func(E) bool) {}
	}
	if n == 1 {
		return func(yield func(E) bool) { yield(ee[0]) }
	}

	pos := rand.IntN(n)

	// step must be relative primte to pos
	step := rand.IntN(n-1) + 1
	for gcd(step, n) != 1 {
		step = rand.IntN(n-1) + 1
	}

	return func(yield func(e E) bool) {
		for range n {
			result := pos
			pos = (pos + step) % n
			if !yield(ee[result]) {
				return
			}
		}
	}
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}
