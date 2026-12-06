package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// schemaStatements is idempotent and may run on every indexer start. The PHP
// plugin creates the materialized view and the legacy grants; the EML tables
// are created here so the indexer's database role owns them and keeps write
// access when the web user and the indexer user differ.
//
// Prefixes are kept short enough for PostgreSQL's 63-byte identifier limit.
var schemaStatements = []string{
	`CREATE TABLE IF NOT EXISTS mantis_plugin_attachment_search_table (
		file_id INTEGER, seq SMALLINT, meta JSONB, content TEXT, tsvec TSVECTOR)`,
	`CREATE INDEX IF NOT EXISTS mantis_plugin_attachment_search_table_idx_file_id
		ON mantis_plugin_attachment_search_table(file_id)`,
	`CREATE INDEX IF NOT EXISTS mantis_plugin_attachment_search_table_idx_tsvec
		ON mantis_plugin_attachment_search_table USING GIN (tsvec)`,

	// Content-addressed storage for raw message and part bytes. A part may be
	// served for download or re-extracted by -retry, so the bytes must remain
	// available even when the original Mantis attachment is deleted.
	`CREATE TABLE IF NOT EXISTS mantis_plugin_attachment_search_blob (
		hash TEXT PRIMARY KEY,
		size BIGINT NOT NULL,
		bytes BYTEA NOT NULL)`,
	`CREATE TABLE IF NOT EXISTS mantis_plugin_attachment_search_source (
		source_key TEXT PRIMARY KEY,
		source_kind TEXT NOT NULL,
		bug_id INTEGER,
		file_id INTEGER,
		raw_hash TEXT NOT NULL REFERENCES mantis_plugin_attachment_search_blob(hash),
		title TEXT NOT NULL DEFAULT '',
		observed_at TIMESTAMPTZ NOT NULL DEFAULT now())`,
	`CREATE INDEX IF NOT EXISTS mantis_plugin_attachment_search_source_idx_file
		ON mantis_plugin_attachment_search_source(file_id)`,
	`CREATE TABLE IF NOT EXISTS mantis_plugin_attachment_search_part (
		id BIGSERIAL PRIMARY KEY,
		source_key TEXT NOT NULL REFERENCES mantis_plugin_attachment_search_source(source_key) ON DELETE CASCADE,
		message_hash TEXT NOT NULL,
		bug_id INTEGER,
		locator TEXT NOT NULL,
		parent_locator TEXT NOT NULL DEFAULT '',
		title TEXT NOT NULL DEFAULT '',
		source_date TEXT NOT NULL DEFAULT '',
		headers JSONB,
		media TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'ok',
		blob_hash TEXT NOT NULL REFERENCES mantis_plugin_attachment_search_blob(hash),
		body TEXT NOT NULL DEFAULT '',
		error TEXT NOT NULL DEFAULT '',
		retry_count INTEGER NOT NULL DEFAULT 0,
		updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		UNIQUE (source_key, message_hash, locator))`,
	`CREATE INDEX IF NOT EXISTS mantis_plugin_attachment_search_part_idx_source
		ON mantis_plugin_attachment_search_part(source_key)`,
	`CREATE INDEX IF NOT EXISTS mantis_plugin_attachment_search_part_idx_bug
		ON mantis_plugin_attachment_search_part(bug_id)`,
	`CREATE INDEX IF NOT EXISTS mantis_plugin_attachment_search_part_idx_retry
		ON mantis_plugin_attachment_search_part(status) WHERE status = 'retry'`,
	`CREATE TABLE IF NOT EXISTS mantis_plugin_attachment_search_chunk (
		part_id BIGINT NOT NULL REFERENCES mantis_plugin_attachment_search_part(id) ON DELETE CASCADE,
		seq SMALLINT NOT NULL,
		content TEXT NOT NULL,
		tsvec TSVECTOR NOT NULL,
		PRIMARY KEY (part_id, seq))`,
	`CREATE INDEX IF NOT EXISTS mantis_plugin_attachment_search_chunk_idx_tsvec
		ON mantis_plugin_attachment_search_chunk USING GIN (tsvec)`,

	`REVOKE SELECT ON mantis_plugin_attachment_search_table, mantis_plugin_attachment_search_blob,
		mantis_plugin_attachment_search_source, mantis_plugin_attachment_search_part,
		mantis_plugin_attachment_search_chunk FROM PUBLIC`,
	`GRANT SELECT ON mantis_plugin_attachment_search_table TO mantis`,
	`GRANT SELECT ON mantis_plugin_attachment_search_blob,
		mantis_plugin_attachment_search_source,
		mantis_plugin_attachment_search_part,
		mantis_plugin_attachment_search_chunk TO mantis`,
}

func ensureSchema(ctx context.Context, conn *pgx.Conn) error {
	for _, qry := range schemaStatements {
		if _, err := conn.Exec(ctx, qry); err != nil {
			return fmt.Errorf("%s: %w", qry, err)
		}
	}
	return nil
}
