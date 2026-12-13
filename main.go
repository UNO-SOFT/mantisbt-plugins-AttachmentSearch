// Copyright 2026 Tamás Gulácsi. All rights reserved.
//
// SPDX-License-Identifier: AGPL-3.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/UNO-SOFT/zlog/v2"
	"github.com/jackc/pgx/v5"
)

func main() {
	if err := Main(); err != nil {
		slog.Error("Main", "error", err)
		os.Exit(1)
	}
}

func Main() error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	tika := &Tika{Context: ctx}
	ix := indexer{tika: tika}
	verbose := zlog.VerboseVar(1)
	flag.Var(&verbose, "v", "verbosity")
	flag.StringVar(&tika.URL, "tika", defaultTikaURL, "Tika URL")
	flag.IntVar(&ix.concurrency, "concurrency", runtime.GOMAXPROCS(-1)/2, "concurrency")
	flagEML := flag.String("eml", "", "import .eml files from a directory or ZIP archive")
	flagEMLLabel := flag.String("eml-label", "", "stable source label for -eml (default: base name)")
	flagEMLMax := flag.Int64("eml-max", 256<<20, "maximum size of a single .eml, in bytes")
	flagRetry := flag.Bool("retry", false, "retry failed text extractions")
	flagEMLOnly := flag.Bool("eml-only", false, "import only -eml mail, do not walk Mantis attachments")
	flagNoEML := flag.Bool("no-eml", false, "do not parse EML attachments found in Mantis (legacy behaviour)")
	flagRefresh := flag.Bool("refresh", false, "refresh mw_tsvec after indexing (requires permission to refresh the view)")
	flagWebRole := flag.String("web-role", "", "grant indexed-table SELECT to this PostgreSQL role and revoke PUBLIC SELECT (run as an owner)")
	flag.Parse()
	logger := zlog.NewLogger(zlog.MaybeConsoleHandler(&verbose, os.Stderr)).SLog()
	slog.SetDefault(logger)
	connString := flag.Arg(0)
	if connString != "" && !strings.ContainsAny(connString, "=/ ") {
		connString = "database=" + connString
	}
	qConn, err := pgx.Connect(ctx, connString)
	if err != nil {
		return errors.New("connect to PostgreSQL: check the connection settings")
	}
	defer qConn.Close(context.Background())

	iConn, err := pgx.Connect(ctx, connString)
	if err != nil {
		return errors.New("connect PostgreSQL writer: check the connection settings")
	}
	defer iConn.Close(context.Background())
	if err := ensureSchema(ctx, iConn); err != nil {
		return err
	}
	if *flagWebRole != "" {
		if err := grantWebRead(ctx, iConn, *flagWebRole); err != nil {
			return err
		}
	}
	ix.conn = iConn

	var retryErr error
	if *flagRetry {
		if retryErr = ix.retry(ctx); retryErr != nil {
			slog.Warn("retry", "error", retryErr)
		}
	}
	if *flagEML != "" {
		if err := ix.importMailPath(ctx, *flagEML, *flagEMLLabel, *flagEMLMax); err != nil {
			return err
		}
	}
	if *flagEMLOnly {
		return retryErr
	}
	if err := indexAttachments(ctx, qConn, iConn, &ix, *flagEMLMax, !*flagNoEML); err != nil {
		return err
	}
	if *flagRefresh {
		retryErr = errors.Join(retryErr, refreshIssueSearch(ctx, iConn))
	}
	return retryErr
}

func indexAttachments(ctx context.Context, qConn, iConn *pgx.Conn, ix *indexer, maxSize int64, parseEML bool) error {
	if parseEML {
		if err := indexEMLAttachments(ctx, qConn, ix, maxSize); err != nil {
			return err
		}
	}

	const iQry = `INSERT INTO mantis_plugin_attachment_search_table (file_id, seq, meta, content, tsvec) VALUES ($1, $2, $3, $4, to_tsvector('hungarian', $4))`
	if _, err := iConn.Prepare(ctx, "insQry", iQry); err != nil {
		return fmt.Errorf("%s: %w", iQry, err)
	}

	emlFilter := ""
	if parseEML {
		// Handled by indexEMLAttachments; do not flatten them into one file.
		emlFilter = `
		      COALESCE(lower(A.filename), '') NOT LIKE '%.eml' AND
		      COALESCE(lower(A.file_type), '') NOT LIKE 'message/rfc822%' AND
		      COALESCE(lower(A.file_type), '') NOT LIKE 'application/eml%' AND`
	}
	qry := `SELECT id, folder, diskfile, file_type FROM mantis_bug_file_table A TABLESAMPLE SYSTEM(10)
		WHERE NOT EXISTS (SELECT 1 FROM mantis_plugin_attachment_search_table X WHERE X.file_id = A.id) AND
		      NOT EXISTS (SELECT 1 FROM mantis_plugin_attachment_search_source S WHERE S.file_id = A.id) AND` + emlFilter + `
		      file_type NOT LIKE 'image/%' AND file_type NOT LIKE 'video/%' AND file_type NOT LIKE 'application/x-executable%' AND
		      file_type NOT IN ('application/x-java-archive')
	UNION
	SELECT id, folder, diskfile, file_type FROM mantis_bug_file_table A
		WHERE NOT EXISTS (SELECT 1 FROM mantis_plugin_attachment_search_source S WHERE S.file_id = A.id) AND` + emlFilter + `
		      file_type NOT LIKE 'image/%' AND file_type NOT LIKE 'video/%' AND file_type NOT LIKE 'application/x-executable%' AND
		      file_type NOT IN ('application/x-java-archive') AND
		      A.id > COALESCE((SELECT MAX(file_id) FROM mantis_plugin_attachment_search_table), 0)`
	rows, err := qConn.Query(ctx, qry)
	if err != nil {
		return fmt.Errorf("%s: %w", qry, err)
	}
	defer rows.Close()
	var buf bytes.Buffer
	content := make([]string, 0, 10)
	enc := json.NewEncoder(&buf)
	for rows.Next() {
		var fileID int
		var folder, fn, typ string
		if err = rows.Scan(&fileID, &folder, &fn, &typ); err != nil {
			return fmt.Errorf("scan %s: %w", qry, err)
		}
		if folder != "" && strings.IndexByte(fn, '/') < 0 {
			fn = filepath.Join(folder, fn)
		}
		typ, _, _ = strings.Cut(typ, ";")
		if pre, post, found := strings.Cut(typ, "/application/"); found {
			typ = pre + "/" + post
		}
		res, err := ix.tika.TextFromFile(ctx, fn, typ)
		if err != nil {
			slog.Warn("TextFromFile", "file", fn, "typ", typ, "error", err)
			continue
			// return fmt.Errorf("tikaFile(%q): %w", fn, err)
		}
		buf.Reset()
		for k, v := range res.Meta {
			if bytes.Contains(v, []byte("\\u0000")) {
				res.Meta[k] = bytes.ReplaceAll(v, []byte("\\u0000"), nil)
			}
		}
		if err = enc.Encode(res.Meta); err != nil {
			return err
		}
		if len(res.Content) > 20<<20 {
			res.Content = res.Content[:20<<20]
		}
		for length := 1048575; length > 16384; length /= 2 {
			content = splitAt(content[:0], res.Content, length)
			if len(content) > 100 {
				break
			}
			tx, err := iConn.BeginTx(ctx, pgx.TxOptions{})
			if err != nil {
				return err
			}
			if err = func() error {
				for i, c := range content {
					if _, err := tx.Exec(ctx, "insQry", fileID, i, buf.Bytes(), c); err != nil {
						slog.Error("insert", "file", fileID, "i", i, "length", len(c), "error", err)
						return fmt.Errorf("index attachment %d chunk %d (%d bytes): %w", fileID, i, len(c), err)
					}
					slog.Debug("insert", "file", fileID, "i", i, "length", len(c))
				}
				return nil
			}(); err == nil {
				if err := tx.Commit(ctx); err != nil {
					return err
				}
				break
			}
			if rollbackErr := tx.Rollback(ctx); rollbackErr != nil {
				return errors.Join(err, rollbackErr)
			}
			if ec, ok := errors.AsType[interface {
				error
				SQLState() string
			}](err); ok && ec.SQLState() == "22021" {
				break
			}
			slog.Warn("indexAttachments", "error", err)
		}
	}
	err = rows.Err()
	rows.Close()
	return err
}

// indexEMLAttachments parses .eml attachments of existing issues into MIME
// parts before the legacy walk. Files already present in the source table are
// skipped; a re-run only handles new or previously failed mail.
func indexEMLAttachments(ctx context.Context, qConn *pgx.Conn, ix *indexer, maxSize int64) error {
	const qry = `SELECT A.id, A.bug_id, COALESCE(A.folder, ''), COALESCE(A.diskfile, ''),
			COALESCE(A.filename, ''), COALESCE(A.file_type, '')
		FROM mantis_bug_file_table A
		WHERE (lower(COALESCE(A.filename, '')) LIKE '%.eml'
		       OR lower(COALESCE(A.file_type, '')) LIKE 'message/rfc822%'
		       OR lower(COALESCE(A.file_type, '')) LIKE 'application/eml%')
		  AND NOT EXISTS (SELECT 1 FROM mantis_plugin_attachment_search_source S WHERE S.file_id = A.id)
		ORDER BY A.id`
	rows, err := qConn.Query(ctx, qry)
	if err != nil {
		return fmt.Errorf("%s: %w", qry, err)
	}
	type attachment struct {
		folder, diskfile, filename, fileType string
		fileID, bugID                        int
	}
	var list []attachment
	for rows.Next() {
		var a attachment
		if err = rows.Scan(&a.fileID, &a.bugID, &a.folder, &a.diskfile, &a.filename, &a.fileType); err != nil {
			rows.Close()
			return fmt.Errorf("scan %s: %w", qry, err)
		}
		list = append(list, a)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	// Do not hold a database snapshot open while Tika extracts long messages.
	for _, a := range list {
		fn := a.diskfile
		if a.folder != "" && strings.IndexByte(fn, '/') < 0 {
			fn = filepath.Join(a.folder, fn)
		}
		raw, err := readMailFile(fn, maxSize)
		if err != nil {
			slog.Warn("EML attachment", "file", a.fileID, "error", err)
			continue
		}
		title := a.filename
		if title == "" {
			title = filepath.Base(fn)
		}
		if err := ix.indexMail(ctx, mailSource{
			key:    fmt.Sprintf("mantis_file:%d", a.fileID),
			kind:   "mantis",
			title:  title,
			media:  a.fileType,
			bugID:  &a.bugID,
			fileID: &a.fileID,
			raw:    raw,
		}); err != nil {
			slog.Warn("index EML attachment", "file", a.fileID, "error", err)
		}
	}
	return nil
}

func refreshIssueSearch(ctx context.Context, conn *pgx.Conn) error {
	// PostgreSQL 12 requires ownership. Leave the optional refresh to the
	// view's owner when the indexer is run with a separate database role.
	if _, err := conn.Exec(ctx, `DO $$
	DECLARE populated boolean;
	BEGIN
		SELECT relispopulated INTO populated FROM pg_class WHERE oid=to_regclass('mw_tsvec') AND relkind='m';
		IF populated IS NULL THEN
			RAISE EXCEPTION 'mw_tsvec is missing; initialize the Mantis plugin first';
		ELSIF populated THEN
			REFRESH MATERIALIZED VIEW CONCURRENTLY mw_tsvec;
		ELSE
			REFRESH MATERIALIZED VIEW mw_tsvec;
		END IF;
	END $$`); err != nil {
		return fmt.Errorf("refresh mw_tsvec: %w", err)
	}
	return nil
}
