package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/rogpeppe/retry"
	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/htmlindex"
)

var strategy = retry.Strategy{Delay: time.Second, MaxDelay: 5 * time.Second, MaxDuration: 30 * time.Second, Factor: 1.5}

var errRetry = errors.New("retry")

type tikaResult struct {
	Content string `json:"X-TIKA:content"`
	Meta    map[string]json.RawMessage
}

// tikaFile extracts text from a file. An empty typ is detected from the first
// bytes, as before.
func tikaFile(ctx context.Context, tikaURL, fn, typ string) (tikaResult, error) {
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
	return tikaRequest(ctx, tikaURL, typ, func() (io.ReadCloser, error) {
		return os.Open(fn)
	}, false)
}

// tikaBytes extracts text from an in-memory MIME part. OCR is disabled for
// mail parts, matching the biztos-kb importer: scanned PDFs stay searchable by
// metadata only and are retried instead of spending minutes in Tesseract.
func tikaBytes(ctx context.Context, tikaURL, typ string, data []byte) (tikaResult, error) {
	if typ == "" {
		typ = http.DetectContentType(data)
	}
	return tikaRequest(ctx, tikaURL, typ, func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	}, true)
}

func tikaRequest(ctx context.Context, tikaURL, typ string, open func() (io.ReadCloser, error), mail bool) (tikaResult, error) {
	var result tikaResult

	var resp *http.Response
	for iter := strategy.Start(); ; {
		if err := func() error {
			body, err := open()
			if err != nil {
				return err
			}
			defer body.Close()
			req, err := http.NewRequestWithContext(ctx, "PUT", tikaURL+"/tika/text", body)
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
			log.Printf("WARN %v: %+v", req, err)
			if err != nil {
				return fmt.Errorf("%w: %w", errRetry, err)
			}
			return fmt.Errorf("%w: status %s", errRetry, status)
		}(); err == nil {
			break
		} else if !errors.Is(err, errRetry) {
			return result, err
		} else if !iter.Next(ctx.Done()) {
			log.Printf("ERROR: %+v", err)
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
				log.Printf("get encoding %q: %+v", encName, err)
			} else {
				if result.Content, err = enc.NewDecoder().String(result.Content); err != nil {
					log.Printf("decode from %q: %+v", encName, err)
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
