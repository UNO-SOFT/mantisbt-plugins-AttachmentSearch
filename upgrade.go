package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// upgradeEML imports data written by the upstream EML indexer without parsing
// mail again. Standalone archives are assigned to the selected Mantis project.
// Attachment sources always inherit the current project of their issue.
func (a *app) upgradeEML(ctx context.Context, label string) error {
	var legacy bool
	if err := a.db.QueryRow(ctx, "SELECT to_regclass('public.mantis_plugin_attachment_search_part') IS NOT NULL").Scan(&legacy); err != nil {
		return err
	}
	if !legacy {
		return nil
	}
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// Serialize migrations, including concurrent attempts to assign an archive
	// to different projects. Each original part ID has a single destination.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(617110255)"); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT s.source_key,s.file_id,coalesce(b.id,0),coalesce(b.project_id,$1)
	FROM public.mantis_plugin_attachment_search_source s
	LEFT JOIN public.mantis_bug_file_table f ON f.id=s.file_id
	LEFT JOIN public.mantis_bug_table b ON b.id=f.bug_id
	WHERE (s.file_id IS NULL AND s.source_kind='eml' AND ($2='' OR starts_with(s.source_key,'eml:'||$2||':')))
	OR (s.file_id IS NOT NULL AND b.id IS NOT NULL)
	ORDER BY s.source_key`, a.project, label)
	if err != nil {
		return fmt.Errorf("list previous EML sources: %w", err)
	}
	sources, err := pgx.CollectRows(rows, pgx.RowToStructByPos[legacyMail])
	if err != nil {
		return err
	}
	for _, source := range sources {
		if err := migrateMail(ctx, tx, source); err != nil {
			return fmt.Errorf("migrate %q: %w", source.Key, err)
		}
	}
	return tx.Commit(ctx)
}

type legacyMail struct {
	Key     string
	File    *int
	Bug     int
	Project int
}

func migrateMail(ctx context.Context, tx pgx.Tx, source legacyMail) error {
	kind := "eml"
	key := source.Key
	if source.File != nil {
		kind = "file"
		key = fmt.Sprint(*source.File)
	}
	rows, err := tx.Query(ctx, `SELECT p.id,p.locator FROM public.mantis_plugin_attachment_search_part p
	LEFT JOIN attachmentsearch.legacy_evidence l ON l.namespace='upstream-eml' AND l.old_id=p.id
	WHERE p.source_key=$1 AND l.old_id IS NULL ORDER BY p.id`, source.Key)
	if err != nil {
		return err
	}
	type legacyPart struct {
		ID      int64
		Locator string
	}
	parts, err := pgx.CollectRows(rows, pgx.RowToStructByPos[legacyPart])
	if err != nil || len(parts) == 0 {
		return err
	}
	var revision *int64
	err = tx.QueryRow(ctx, `SELECT attachmentsearch.new_revision($1,$2,$3,nullif($4::integer,0),$5,b.bytes)
	FROM public.mantis_plugin_attachment_search_source s
	JOIN public.mantis_plugin_attachment_search_blob b ON b.hash=s.raw_hash
	WHERE s.source_key=$6`, source.Project, kind, key, source.Bug, source.File, source.Key).Scan(&revision)
	if err != nil {
		return err
	}
	if revision == nil {
		err = tx.QueryRow(ctx, `SELECT r.id FROM attachmentsearch.source s
		JOIN attachmentsearch.revision r ON r.source_id=s.id
		WHERE s.project_id=$1 AND s.kind=$2 AND s.source_key=$3 ORDER BY r.id DESC LIMIT 1`,
			source.Project, kind, key).Scan(&revision)
		if err != nil {
			return err
		}
	}
	for _, p := range parts {
		_, err := tx.Exec(ctx, `WITH migrated AS (
			INSERT INTO attachmentsearch.evidence(revision_id,locator,title,source_date,media,raw_hash,body,status,parent_locator,headers)
			SELECT $1,p.locator,p.title,p.source_date,p.media,attachmentsearch.put_blob(b.bytes),p.body,
				CASE WHEN p.status IN ('retry','error') THEN p.status||': '||p.error ELSE p.status END,p.parent_locator,p.headers
			FROM public.mantis_plugin_attachment_search_part p
			JOIN public.mantis_plugin_attachment_search_blob b ON b.hash=p.blob_hash WHERE p.id=$2
			ON CONFLICT(revision_id,locator) DO UPDATE SET locator=excluded.locator RETURNING id)
			INSERT INTO attachmentsearch.legacy_evidence(namespace,old_id,evidence_id)
			SELECT 'upstream-eml',$2,id FROM migrated`, *revision, p.ID)
		if err != nil {
			return fmt.Errorf("part %s: %w", p.Locator, err)
		}
	}
	return nil
}
