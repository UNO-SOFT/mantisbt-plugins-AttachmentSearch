// Copyright 2026 Tamás Gulácsi. All rights reserved.
//
// SPDX-License-Identifier: AGPL-3.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/rogpeppe/retry"
	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/htmlindex"
)

const defaultTikaPort = "9998"
const defaultTikaURL = "http://127.0.0.1:" + defaultTikaPort

var prepareTikaOnce sync.Once

type Tika struct {
	Context     context.Context
	URL         string
	prepareOnce sync.Once
}

func (a *Tika) Prepare() error {
	var err error
	a.prepareOnce.Do(func() {
		if a.URL == "" {
			a.URL = defaultTikaURL
		}
		var u *url.URL
		if u, err = url.Parse(a.URL); err != nil {
			return
		}
		// An already running server is common on development hosts; starting a
		// second one only prints a bind error.
		if conn, err := net.DialTimeout("tcp", u.Host, time.Second); err == nil {
			conn.Close()
			slog.Info("tika listens", "on", u.Host)
			return
		}
		_, port, splitErr := net.SplitHostPort(u.Host)
		if port == "" {
			if splitErr != nil {
				err = splitErr
				return
			}
			port = "80"
		}
		var cmd *exec.Cmd
		if _, err := os.Stat("/nix/store"); err == nil {
			{ // smoke test
				cmd := exec.CommandContext(a.Context, "nix-shell", "-p", "tika", "--run", "tika-server --help")
				cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
				if err = cmd.Run(); err != nil {
					panic(err)
				}
			}
			cmd = exec.CommandContext(a.Context, "nix-shell", "-p", "tika", "--run",
				"tika-server --noFork -h localhost -p "+port)
		} else {
			cmd = exec.CommandContext(a.Context, "podman", "run", "-ti",
				"-p", "127.0.0.1:"+port+":9998",
				"docker.io/apache/tika:latest")
		}
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGTERM}
		cmd.WaitDelay = 3 * time.Second
		slog.Info("start tika", "cmd", cmd.Args)
		if err := cmd.Start(); err != nil {
			err = fmt.Errorf("start local Tika: %w", err)
		}
		for iter := (&retry.Strategy{Delay: time.Second, MaxDuration: time.Minute, Factor: 1.5, MaxDelay: 5 * time.Second}).Start(); ; {
			if conn, cErr := net.DialTimeout("tcp", u.Host, time.Second); cErr == nil {
				conn.Close()
				err = cErr
				slog.Info("tika listens", "on", u.Host)
				break
			} else if !iter.Next(a.Context.Done()) {
				err = cErr
				break
			} else if cmd.Process.Signal(os.Signal(syscall.Signal(0))) != nil {
				err = cmd.Wait()
				break
			}
			slog.Warn("subprocess does not respond")
		}
		if err != nil {
			panic(err)
		}
	})
	return err
}

var strategy = retry.Strategy{Delay: time.Second, MaxDelay: 5 * time.Second, MaxDuration: 30 * time.Second, Factor: 1.5}

var errRetry = errors.New("retry")

type tikaResult struct {
	Content string `json:"X-TIKA:content"`
	Meta    map[string]json.RawMessage
}

// TextFromFile extracts text from a file. An empty typ is detected from the first
// bytes, as before.
func (a *Tika) TextFromFile(ctx context.Context, fn, typ string) (tikaResult, error) {
	if typ == "" {
		fh, err := os.Open(fn)
		if err != nil {
			return tikaResult{}, err
		}
		var a [4096]byte
		n, _ := fh.Read(a[:])
		fh.Close()
		if n != 0 {
			typ = http.DetectContentType(a[:n])
		}
	}
	return a.doRequest(ctx, typ, func() (io.ReadCloser, error) {
		return os.Open(fn)
	}, false)
}

// TextFromMIME extracts text from an in-memory MIME part. OCR is disabled for
// mail parts, matching the biztos-kb importer: scanned PDFs stay searchable by
// metadata only and are retried instead of spending minutes in Tesseract.
func (a *Tika) TextFromMIME(ctx context.Context, typ string, data []byte) (tikaResult, error) {
	if typ == "" {
		typ = http.DetectContentType(data)
	}
	return a.doRequest(ctx, typ, func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	}, true)
}

func (a *Tika) doRequest(ctx context.Context, typ string, open func() (io.ReadCloser, error), mail bool) (tikaResult, error) {
	if err := a.Prepare(); err != nil {
		return tikaResult{}, fmt.Errorf("prepare tika: %w", err)
	}
	var result tikaResult

	var resp *http.Response
	for iter := strategy.Start(); ; {
		if err := func() error {
			body, err := open()
			if err != nil {
				return err
			}
			defer body.Close()
			req, err := http.NewRequestWithContext(ctx, "PUT", a.URL+"/tika/text", body)
			if err != nil {
				return err
			}
			req.Header.Set("Content-Type", typ)
			if mail {
				req.Header.Set("X-Tika-OCRskipOcr", "true")
				req.Header.Set("X-Tika-PDFOcrStrategy", "no_ocr")
				req.Header.Set("X-Tika-PDFextractInlineImages", "false")
				req.Header.Set("X-Tika-OCRLanguage", "hun")
			}
			req.GetBody = func() (io.ReadCloser, error) { return open() }
			if resp, err = http.DefaultClient.Do(req); err == nil && resp.StatusCode != 503 {
				return nil
			}
			var status string
			if resp != nil {
				status = resp.Status
				resp.Body.Close()
				resp = nil
			}
			slog.Warn("doRequest", "request", req, "error", err)
			if err != nil {
				return fmt.Errorf("%w: %w", errRetry, err)
			}
			return fmt.Errorf("%w: status %s", errRetry, status)
		}(); err == nil {
			break
		} else if !errors.Is(err, errRetry) {
			return result, err
		} else if !iter.Next(ctx.Done()) {
			slog.Error("doRequest", "error", err)
			return result, err
		}
	}
	if resp.StatusCode >= 400 {
		defer resp.Body.Close()
		if resp.StatusCode == 422 {
			if result.Meta == nil {
				result.Meta = make(map[string]json.RawMessage, 1)
			}
			var err error
			result.Meta["error"], err = json.Marshal(resp.Status)
			return result, err
		}
		return result, fmt.Errorf("%s", resp.Status)
	}
	defer resp.Body.Close()
	var M map[string]json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&M); err != nil {
		return result, err
	}
	err := json.Unmarshal(M["X-TIKA:content"], &result.Content)
	delete(M, "X-TIKA:content")
	result.Meta = M
	if err != nil {
		return result, err
	}
	if b := M["X-TIKA:detectedEncoding"]; len(b) != 0 {
		var encName string
		if json.Unmarshal(b, &encName) == nil && encName != "" {
			if enc, err := htmlindex.Get(encName); err != nil {
				slog.Error("get", "encoding", encName, "error", err)
			} else {
				if result.Content, err = enc.NewDecoder().String(result.Content); err != nil {
					slog.Error("decode", "from", encName, "error", err)
				}
			}
		}
	}
	if !utf8.Valid([]byte(result.Content)) {
		result.Content, err = encoding.Replacement.NewEncoder().String(result.Content)
	}
	return result, err
}

// splitAt breaks text into chunks of at most length bytes, preferring the last
// whitespace inside the limit. It is shared with the legacy attachment indexer
// so chunk sizes and seq values stay compatible.
func splitAt(dest []string, text string, length int) []string {
	s := text
	for len(s) > length {
		if i := strings.LastIndexAny(s[:length], "\n\t\r "); i > 0 {
			dest = append(dest, s[:i+1])
			s = s[i+1:]
		} else {
			end := length
			for end > 0 && !utf8.RuneStart(s[end]) {
				end--
			}
			if end == 0 {
				_, end = utf8.DecodeRuneInString(s)
			}
			dest = append(dest, s[:end])
			s = s[end:]
		}
	}
	return append(dest, s)
}
