# Mantis AttachmentSearch

Full-text search for MantisBT attachments, bug text and — since 0.1.0 — email
messages (`.eml` / `message/rfc822`) imported from Mantis itself or from a
mail archive directory / ZIP.

The repository contains two cooperating pieces:

* `AttachmentSearch.php` and `pages/` — a Mantis 2.x plugin that adds the
  search page and a viewer for individual MIME parts.
* `main.go` and friends — a Go indexer that extracts text with Apache Tika and
  writes it to the Mantis PostgreSQL database.

The indexer is intentionally a separate process: Tika is slow and runs best
outside PHP request handling, and the Mantis database user needs only `SELECT`
for the plugin.

## Legacy attachment search

The indexer walks `mantis_bug_file_table`, sends each file to Tika
(`PUT /tika/text`) and stores the extracted text in
`mantis_plugin_attachment_search_table`, chunked by `seq`. The plugin's
`mw_tsvec` materialized view covers summaries, bug text fields and bugnotes;
`do_query()` unions it with the attachment table using
`websearch_to_tsquery('hungarian', …)`.

## EML import

An attachment whose original file name ends in `.eml` (or whose content type is
`message/rfc822` / `application/eml`) is parsed instead of being fed to Tika as
one opaque file. Following the `biztos-kb` importer, every message becomes a set
of parts:

| Locator | Content |
| --- | --- |
| `mime.1.headers` | decoded Subject/From/To/Cc/Date/Message-ID/… |
| `mime.1` | the root body (plain text or Tika output) |
| `mime.1/part=N` | multipart child N |
| `mime.1/part=N.message` | nested `message/rfc822` |
| `mime.1/part=N.message.headers` | headers of the nested message |

Transfer encodings (base64, quoted-printable) and declared charsets are decoded.
Text parts are indexed directly; HTML, PDF and office attachments go through
Tika. OCR is disabled for mail parts (`X-Tika-PDFOcrStrategy: no_ocr`, …), so
scanned PDFs stay in `retry` status instead of blocking the import.

The original message and every part are stored content-addressed in
`mantis_plugin_attachment_search_blob`, so identical bodies are stored once and
failed extractions can be retried with `-retry`. Because the whole message and
its parts are both kept for download/retry, expect storage close to twice the
size of large mail archives.

A successfully parsed EML attachment replaces the flattened legacy row for the
same `file_id`, so an email is not searchable twice.

### Standalone mail archives

    ./attachment-search -eml /archive/customer-a/mail -eml-label customer-a 'database=mantis …'
    ./attachment-search -eml /archive/customer-a/mail.zip -eml-label customer-a 'database=mantis …'

Only `.eml` files are considered. A source key is
`eml:<label>:<relative-path>`; re-importing the same tree is a no-op, while a
changed message replaces its parts. ZIP entries with absolute or `..` paths,
symlinks, encrypted entries and entries larger than `-eml-max` are rejected.
Legacy (non-UTF-8) ZIP file names are decoded as ISO-8859-2 or CP852.

Standalone parts are not attached to a bug. The viewer requires the global
access level configured in the plugin option `standalone_threshold`
(`ADMINISTRATOR` by default). Bug-linked parts use Mantis' normal
`view_bug_threshold`, and search results are filtered per row in the page.

## Schema

New tables (created idempotently by the Go indexer, which owns them as the
writing role):

* `mantis_plugin_attachment_search_blob(hash, size, bytes)`
* `mantis_plugin_attachment_search_source(source_key, source_kind, bug_id, file_id, raw_hash, title, observed_at)`
* `mantis_plugin_attachment_search_part(id, source_key, message_hash, bug_id, locator, parent_locator, title, source_date, headers, media, status, blob_hash, body, error, retry_count, updated_at)`
* `mantis_plugin_attachment_search_chunk(part_id, seq, content, tsvec)`

The existing table names and result links are stable. The plugin creates the
knowledge-base tables (see below); it deliberately does not create the EML
tables, keeping them owned by the indexer's database role to avoid
write-permission surprises when the web user and the indexer user differ.
Until the indexer has run once, the search page simply omits EML results.

## Deployment order

Back up the database, deploy the plugin (enable it in Mantis so `init()`
creates the materialized view and knowledge-base tables), then run the indexer. The indexer creates the
EML tables on its first run. Existing attachments are untouched; EML
attachments that were already indexed as one flattened file are re-parsed on
the next run.

## Running

Build with the module's Go version and run from the Mantis installation root
(so `folder/diskfile` paths resolve):

    go build -o attachment-search .
    ./attachment-search -tika http://127.0.0.1:9998 'database=mantis host=… user=…'

Useful flags:

* `-eml DIR|ZIP` — also import a mail archive.
* `-eml-label NAME` — stable namespace for the archive (default: its base name).
* `-eml-max BYTES` — maximum size of one message (default 256 MiB).
* `-retry` — re-extract only parts whose status is `retry`.
* `-eml-only` — import `-eml` mail and skip the Mantis attachment walk.
* `-refresh` — refresh the issue search view after indexing. Run as the view owner on PostgreSQL 12.
* `-web-role NAME` — grant an explicit PostgreSQL role read access to the indexed tables and remove their public read grant. Run as a role that can grant on every indexed table (owner or member of the owner role).
* `-no-eml` — keep the old behaviour and do not parse EML attachments found in Mantis.

On a large instance, schedule the indexer (cron/systemd timer) with `flock`, as
with the previous version:

    flock -n /srv/mantis/search.lock ./attachment-search 'database=mantis …'

## Testing

    go test ./...                 # parser and chunking unit tests

The database test is skipped unless `DATABASE_URL` is set. A throwaway
PostgreSQL can be created with
[minipg](https://github.com/progrium/minipg):

    minipg init /tmp/asearch.pgdb
    minipg run /tmp/asearch.pgdb --stop -- go test -v ./...

It creates a unique schema, indexes a text-only message twice (unchanged and
changed) and drops the schema afterwards.

## Security

The plugin has no separate authorization layer: it uses the Mantis session and
Mantis access API. Part text is HTML-escaped in the viewer; raw bytes are served
with `Content-Disposition: attachment` and `X-Content-Type-Options: nosniff`.
The search page filters results with `access_has_bug_level()` (or the
standalone threshold) before rendering snippets. Search snippets themselves are
generated by PostgreSQL with marker-based highlighting and escaped in PHP.

The database contains original mail bodies and attachments, including personal
data. Apply the same retention and backup rules as for Mantis itself.

## Knowledge base

Apply `psql -v ON_ERROR_STOP=1 -f sql/knowledge.sql` as the Mantis database role
only when the Mantis role is not allowed to run the migration; normally the
plugin creates the knowledge-base tables automatically when it is enabled or
upgraded (schema version 4). If another role applies the file, grant the Mantis
role `SELECT` on the new tables. Select a Mantis project and open
**Üzleti szabályok** or **Mentett témák** from AttachmentSearch. The knowledge
base is optional for installations that only use search and EML indexing; when
its tables are missing or the web role cannot read them, the pages deny cleanly
instead of showing a database error.

- Search groups matches by Mantis issue or email and checks access before applying
  the group limit. Notes link to the Mantis note ID. **Hasonló ügyek** uses the
  open issue's title and description as search terms.
- Topic reviewers can save a query and include or dismiss individual sources.
  Search results display the source type and numeric ID.
- Managers can approve a scoped rule with an effective date, a decision date and
  one or more exact quotations. Each citation identifies its source by
  `kind`, `bug_id` and `object_id`. For a standalone imported email part, use
  `P`, `0` and the part number printed next to the result; standalone mail also
  requires the configured `standalone_threshold` (global `ADMINISTRATOR` by
  default), so only users at that level can cite or view it. Mantis records the
  signed-in reviewer and stores the approved quotation with its visibility
  metadata. The register supports date queries, withdrawals, comments and
  DokuWiki export.
- Standalone email keeps the existing global visibility threshold and archive
  namespace. Changed mail retains its previous part IDs for citations and
  downloads. Ordinary search matches only the current message. Installations
  that used earlier versions can keep using their existing source and part IDs.

The access check for bug-linked attachments includes the owning note. Search
considers at most 1,000 ranked candidates, then applies Mantis visibility and
the display limit. Very broad searches may omit lower-ranked hits.

Indexing preserves existing PostgreSQL grants by default. In a split-role
deployment, run the worker with `-web-role <actual_web_role>` as a role that can
grant on every indexed table (the owner, a member of the owner role, or a
superuser). Grants are applied per table, so mixed ownership works when the
worker can act as each owner; otherwise the error names the tables to unify with
`ALTER TABLE ... OWNER TO`. The worker grants `SELECT` and revokes the legacy
`PUBLIC` grant in one transaction. The Mantis web role also needs permission to
read `mw_tsvec`; its owner can grant that separately.

When the web role cannot read the optional legacy or EML tables, search omits
those result types instead of failing; bug-text search continues to work.

View refresh is opt-in. If the worker runs without refresh privileges, schedule
`REFRESH MATERIALIZED VIEW CONCURRENTLY mw_tsvec` separately as the view owner.
A concurrent refresh needs a populated view and the unique index created by
the PHP plugin. The worker's `-refresh` flag performs a normal refresh for an
unpopulated view.

Import the original directory or ZIP with `-eml` to reuse mail previously
indexed by biztos-kb. The worker takes EML files as input. Historical SQLite
rows require a separate migration. New citations retain only the approved
quotation and its visibility metadata.

The supported installation uses `sql/knowledge.sql`. If you ran the former
experimental `install.sql`, removing its files does not remove its database
triggers. After checking that those triggers belong to the experimental
schema, a database owner can detach them while retaining the stored data:

```sql
BEGIN;
DROP TRIGGER IF EXISTS as_capture ON public.mantis_bug_table;
DROP TRIGGER IF EXISTS as_capture ON public.mantis_bug_text_table;
DROP TRIGGER IF EXISTS as_capture ON public.mantis_bugnote_table;
DROP TRIGGER IF EXISTS as_capture ON public.mantis_bugnote_text_table;
DROP TRIGGER IF EXISTS as_file_change ON public.mantis_bug_file_table;
COMMIT;
```
