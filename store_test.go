// Copyright 2026 Tamás Gulácsi. All rights reserved.
//
// SPDX-License-Identifier: AGPL-3.0

package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestIndexMailPostgres is an end-to-end storage test. It runs only when
// DATABASE_URL is set, e.g.:
//
//	minipg init /tmp/asearch.pgdb
//	minipg run /tmp/asearch.pgdb -- go test ./...
func TestIndexMailPostgres(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("set DATABASE_URL (for example with `minipg run <db.pgdb> -- go test ./...`)")
	}
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %+v", err)
	}
	defer conn.Close(ctx)

	schema := fmt.Sprintf("asearch_test_%d", time.Now().UnixNano())
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema: %+v", err)
	}
	defer conn.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	if _, err := conn.Exec(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatalf("set search_path: %+v", err)
	}
	if err := ensureSchema(ctx, conn); err != nil {
		t.Fatalf("ensureSchema: %+v", err)
	}

	ix := &indexer{conn: conn, tika: &Tika{URL: "http://127.0.0.1:1"}}
	src := mailSource{
		key:   "eml:test:message.eml",
		kind:  "eml",
		title: "message.eml",
		media: "message/rfc822",
		raw: []byte("From: a@example.hu\nTo: b@example.hu\nSubject: Teszt\n" +
			"MIME-Version: 1.0\nContent-Type: multipart/alternative; boundary=\"b\"\n\n" +
			"--b\nContent-Type: text/plain; charset=utf-8\n\nKeresesi szoveg.\n" +
			"--b\nContent-Type: text/plain; charset=utf-8\n\nMasodik resz.\n--b--\n"),
	}
	if err := ix.indexMail(ctx, src); err != nil {
		t.Fatalf("indexMail: %+v", err)
	}
	assertCounts := func(wantParts, wantHits int) {
		t.Helper()
		var sources, parts, hits int
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM mantis_plugin_attachment_search_source").Scan(&sources); err != nil {
			t.Fatalf("count sources: %+v", err)
		}
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM mantis_plugin_attachment_search_part").Scan(&parts); err != nil {
			t.Fatalf("count parts: %+v", err)
		}
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM mantis_plugin_attachment_search_chunk C JOIN mantis_plugin_attachment_search_part P ON P.id=C.part_id JOIN mantis_plugin_attachment_search_source S ON S.source_key=P.source_key AND S.raw_hash=P.message_hash WHERE content LIKE '%Keresesi%'").Scan(&hits); err != nil {
			t.Fatalf("count hits: %+v", err)
		}
		if sources != 1 || parts != wantParts || hits != wantHits {
			t.Fatalf("counts = sources %d, parts %d, hits %d; want 1, %d, %d", sources, parts, hits, wantParts, wantHits)
		}
	}
	assertCounts(3, 1)

	// Unchanged bytes must be a no-op.
	if err := ix.indexMail(ctx, src); err != nil {
		t.Fatalf("re-indexMail: %+v", err)
	}
	assertCounts(3, 1)

	original := src.raw
	// Changed bytes retain the old parts and replace the searched text.
	src.raw = []byte(strings.Replace(string(src.raw), "Keresesi szoveg.", "Modositott szoveg.", 1))
	if err := ix.indexMail(ctx, src); err != nil {
		t.Fatalf("changed indexMail: %+v", err)
	}
	assertCounts(6, 0)

	originalHash := hashBytes(original)
	if _, err := conn.Exec(ctx, `UPDATE mantis_plugin_attachment_search_part SET status='retry'
		WHERE message_hash=$1 AND locator='mime.1/part=2'`, originalHash); err != nil {
		t.Fatal(err)
	}
	if err := ix.retry(ctx); err != nil {
		t.Fatalf("superseded retry parts must not be sent to Tika: %v", err)
	}

	if _, err := conn.Exec(ctx, `DELETE FROM mantis_plugin_attachment_search_chunk c
		USING mantis_plugin_attachment_search_part p
		WHERE p.id=c.part_id AND p.message_hash=$1 AND p.locator='mime.1/part=1'`, originalHash); err != nil {
		t.Fatal(err)
	}
	src.raw = original
	if err := ix.indexMail(ctx, src); err != nil {
		t.Fatalf("re-index retained version: %v", err)
	}
	assertCounts(6, 1)
}
