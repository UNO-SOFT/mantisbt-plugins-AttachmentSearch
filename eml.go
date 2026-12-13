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
	"log"
	"os"
	"path"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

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
	return filepath.WalkDir(root, func(name string, entry fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			log.Printf("WARN walk %q: %+v", name, walkErr)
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
			log.Printf("WARN %+v", err)
			return nil
		}
		return ix.indexMail(ctx, mailSource{
			key:   "eml:" + label + ":" + filepath.ToSlash(rel),
			kind:  "eml",
			title: filepath.Base(name),
			media: "message/rfc822",
			raw:   raw,
		})
	})
}

func (ix *indexer) importMailZIP(ctx context.Context, name, label string, maxSize int64) error {
	archive, err := zip.OpenReader(name)
	if err != nil {
		return fmt.Errorf("open mail archive %q: %w", name, err)
	}
	defer archive.Close()

	for _, entry := range archive.File {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.FileInfo().IsDir() {
			continue
		}
		if entry.Mode()&fs.ModeSymlink != 0 {
			log.Printf("WARN skip symlink %q in %q", entry.Name, name)
			continue
		}
		if entry.Flags&0x1 != 0 {
			log.Printf("WARN skip encrypted %q in %q", entry.Name, name)
			continue
		}
		entryName := entry.Name
		if !utf8.ValidString(entryName) {
			entryName = decodeLegacyName(entryName)
		}
		entryName = path.Clean(strings.ReplaceAll(entryName, `\`, "/"))
		if entryName == "." || path.IsAbs(entryName) || entryName == ".." || strings.HasPrefix(entryName, "../") {
			log.Printf("WARN skip unsafe name %q in %q", entry.Name, name)
			continue
		}
		if !strings.EqualFold(path.Ext(entryName), ".eml") {
			continue
		}
		if entry.UncompressedSize64 > uint64(maxSize) {
			log.Printf("WARN skip oversized %q in %q: %d bytes", entry.Name, name, entry.UncompressedSize64)
			continue
		}
		rc, err := entry.Open()
		if err != nil {
			log.Printf("WARN open %q in %q: %+v", entry.Name, name, err)
			continue
		}
		raw, err := io.ReadAll(io.LimitReader(rc, maxSize+1))
		rc.Close()
		if err != nil {
			log.Printf("WARN read %q in %q: %+v", entry.Name, name, err)
			continue
		}
		if int64(len(raw)) > maxSize {
			log.Printf("WARN skip oversized %q in %q", entry.Name, name)
			continue
		}
		if err := ix.indexMail(ctx, mailSource{
			key:   "eml:" + label + ":" + entryName,
			kind:  "eml",
			title: path.Base(entryName),
			media: "message/rfc822",
			raw:   raw,
		}); err != nil {
			return err
		}
	}
	return nil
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
	log.Printf("decoded legacy ZIP name %q as %q", raw, best)
	return best
}
