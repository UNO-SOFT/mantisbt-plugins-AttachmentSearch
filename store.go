// Copyright 2026 Tamás Gulácsi. All rights reserved.
//
// SPDX-License-Identifier: AGPL-3.0

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
)

// indexer owns the write connection. Reads for the attachment walk use a
// separate connection (see main.go) so an open result set does not block the
// transactional inserts performed while walking it.
type indexer struct {
	conn        *pgx.Conn
	tika        *Tika
	concurrency int
	mu          sync.Mutex
}

type mailSource struct {
	key    string
	kind   string
	title  string
	media  string
	bugID  *int
	fileID *int
	raw    []byte
}

func hashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (ix *indexer) extract(ctx context.Context, raw []byte, media string) (string, error) {
	media, _, _ = strings.Cut(media, ";")
	media = strings.TrimSpace(media)
	res, err := ix.tika.TextFromMIME(ctx, media, raw)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(res.Content) == "" {
		return "", errEmptyExtract
	}
	if len(res.Content) > maxPartContent {
		res.Content = res.Content[:maxPartContent]
	}
	return sanitizeUTF8(res.Content), nil
}

func putBlob(ctx context.Context, tx pgx.Tx, data []byte) (string, error) {
	h := hashBytes(data)
	_, err := tx.Exec(ctx,
		`INSERT INTO mantis_plugin_attachment_search_blob (hash, size, bytes)
		 VALUES ($1, $2, $3) ON CONFLICT (hash) DO NOTHING`,
		h, len(data), data)
	if err != nil {
		return "", fmt.Errorf("store blob %s (%d bytes): %w", h, len(data), err)
	}
	return h, nil
}

// indexMail replaces the parts of src with a freshly parsed set. Unchanged
// message bytes are a no-op. The source points to the current bytes while older part IDs stay
// available to citations and downloads.
func (ix *indexer) indexMail(ctx context.Context, src mailSource) error {
	src.key = sanitizeUTF8(src.key)
	src.title = sanitizeUTF8(src.title)
	src.media = sanitizeUTF8(src.media)
	rawHash := hashBytes(src.raw)
	var previous string
	ix.mu.Lock()
	err := ix.conn.QueryRow(ctx,
		`SELECT raw_hash FROM mantis_plugin_attachment_search_source WHERE source_key = $1`,
		src.key).Scan(&previous)
	ix.mu.Unlock()
	switch {
	case err == nil && previous == rawHash:
		return nil
	case err != nil && !errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("look up source %q: %w", src.key, err)
	}

	var parts []part
	if err := parseMail(ctx, ix, src.raw, "mime.1", &parts); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		slog.Warn("parse mail", "key", src.key, "error", err)
		parts = []part{{
			loc:    "mime.1",
			title:  src.title,
			media:  src.media,
			status: "error",
			err:    err.Error(),
			raw:    src.raw,
		}}
	}

	ix.mu.Lock()
	defer ix.mu.Unlock()
	tx, err := ix.conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	sourceHash, err := putBlob(ctx, tx, src.raw)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx,
		`INSERT INTO mantis_plugin_attachment_search_source
			(source_key, source_kind, bug_id, file_id, raw_hash, title)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 ON CONFLICT (source_key) DO UPDATE SET
			source_kind = EXCLUDED.source_kind,
			bug_id = EXCLUDED.bug_id,
			file_id = EXCLUDED.file_id,
			raw_hash = EXCLUDED.raw_hash,
			title = EXCLUDED.title,
			observed_at = now()`,
		src.key, src.kind, src.bugID, src.fileID, sourceHash, src.title); err != nil {
		return fmt.Errorf("save source %q: %w", src.key, err)
	}

	for i := range parts {
		p := &parts[i]
		p.title = sanitizeUTF8(p.title)
		p.date = sanitizeUTF8(p.date)
		p.media = sanitizeUTF8(p.media)
		p.err = sanitizeUTF8(p.err)
		blobHash, err := putBlob(ctx, tx, p.raw)
		if err != nil {
			return err
		}
		var headers any
		if hb, err := headersJSON(p.headers); err != nil {
			return fmt.Errorf("encode headers of %s: %w", p.loc, err)
		} else if hb != nil {
			headers = string(hb)
		}
		var partID int64
		body := p.body
		if err = tx.QueryRow(ctx,
			`INSERT INTO mantis_plugin_attachment_search_part
				(source_key, message_hash, bug_id, locator, parent_locator, title,
				 source_date, headers, media, status, blob_hash, body, error)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $10, $11, $12, $13)
			 ON CONFLICT (source_key, message_hash, locator) DO NOTHING RETURNING id`,
			src.key, sourceHash, src.bugID, p.loc, p.parent, p.title,
			p.date, headers, p.media, p.status, blobHash, p.body, p.err).Scan(&partID); errors.Is(err, pgx.ErrNoRows) {
			// A message can return to an already retained version. Reuse its
			// part ID and stored extract, including any successful retries.
			if err = tx.QueryRow(ctx, `SELECT id,body FROM mantis_plugin_attachment_search_part
				WHERE source_key=$1 AND message_hash=$2 AND locator=$3`, src.key, sourceHash, p.loc).
				Scan(&partID, &body); err != nil {
				return fmt.Errorf("load retained part %s of %q: %w", p.loc, src.key, err)
			}
		} else if err != nil {
			return fmt.Errorf("insert part %s of %q: %w", p.loc, src.key, err)
		}
		if err := writeChunks(ctx, tx, partID, body); err != nil {
			return err
		}
	}
	// A successfully parsed EML attachment replaces its flattened legacy row,
	// so the same email does not appear both as one file and as its parts.
	if src.fileID != nil {
		if _, err = tx.Exec(ctx,
			`DELETE FROM mantis_plugin_attachment_search_table WHERE file_id = $1`, *src.fileID); err != nil {
			return fmt.Errorf("drop legacy rows of file %d: %w", *src.fileID, err)
		}
	}
	return tx.Commit(ctx)
}

func writeChunks(ctx context.Context, tx pgx.Tx, partID int64, body string) error {
	if strings.TrimSpace(body) == "" {
		return nil
	}
	chunks := splitAt(nil, body, 1<<19)
	for i, chunk := range chunks {
		if i > 32767 {
			return fmt.Errorf("part %d has too many chunks", partID)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO mantis_plugin_attachment_search_chunk (part_id, seq, content, tsvec)
			 VALUES ($1, $2, $3, to_tsvector('hungarian', $3))
			 ON CONFLICT (part_id,seq) DO NOTHING`,
			partID, i, sanitizeUTF8(chunk)); err != nil {
			return fmt.Errorf("insert chunk %d of part %d: %w", i, partID, err)
		}
	}
	return nil
}

// retry re-extracts only parts whose text extraction failed. The raw bytes are
// kept, so a temporarily unavailable Tika or a fixed parser can recover
// without re-importing the source.
func (ix *indexer) retry(ctx context.Context) error {
	rows, err := ix.conn.Query(ctx,
		`SELECT P.id, P.media
		   FROM mantis_plugin_attachment_search_part P
		   JOIN mantis_plugin_attachment_search_source S
		     ON S.source_key=P.source_key AND S.raw_hash=P.message_hash
		  WHERE P.status = 'retry'
		  ORDER BY P.id`)
	if err != nil {
		return err
	}
	type pending struct {
		media string
		id    int64
	}
	var list []pending
	for rows.Next() {
		var p pending
		if err = rows.Scan(&p.id, &p.media); err != nil {
			rows.Close()
			return err
		}
		list = append(list, p)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}

	var failed int
	for _, p := range list {
		if err := ctx.Err(); err != nil {
			return err
		}
		var raw []byte
		if err := ix.conn.QueryRow(ctx,
			`SELECT B.bytes FROM mantis_plugin_attachment_search_part P
			   JOIN mantis_plugin_attachment_search_blob B ON B.hash = P.blob_hash
			  WHERE P.id = $1`, p.id).Scan(&raw); err != nil {
			err = fmt.Errorf("load bytes: %w", err)
			failed++
			if _, e := ix.conn.Exec(ctx,
				`UPDATE mantis_plugin_attachment_search_part
				    SET retry_count = retry_count + 1, error = $2, updated_at = now()
				  WHERE id = $1`, p.id, err.Error()); e != nil {
				return e
			}
			slog.Warn("retry", "part", p.id, "media", p.media, "error", err)
			continue
		}
		body, err := ix.extract(ctx, raw, p.media)
		if err != nil {
			failed++
			if _, e := ix.conn.Exec(ctx,
				`UPDATE mantis_plugin_attachment_search_part
				    SET retry_count = retry_count + 1, error = $2, updated_at = now()
				  WHERE id = $1`, p.id, err.Error()); e != nil {
				return e
			}
			slog.Warn("retry", "part", p.id, "media", p.media, "error", err)
			continue
		}
		tx, err := ix.conn.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx,
			`DELETE FROM mantis_plugin_attachment_search_chunk WHERE part_id = $1`, p.id); err != nil {
			tx.Rollback(ctx)
			return err
		}
		if err = writeChunks(ctx, tx, p.id, body); err != nil {
			tx.Rollback(ctx)
			return err
		}
		if _, err = tx.Exec(ctx,
			`UPDATE mantis_plugin_attachment_search_part
			    SET body = $2, status = 'ok', error = '', retry_count = retry_count + 1,
			        updated_at = now()
			  WHERE id = $1`, p.id, body); err != nil {
			tx.Rollback(ctx)
			return err
		}
		if err = tx.Commit(ctx); err != nil {
			return err
		}
		slog.Info("retried", "part", p.id, "media", p.media)
	}
	if failed > 0 {
		return fmt.Errorf("%d extractions still pending", failed)
	}
	return nil
}
