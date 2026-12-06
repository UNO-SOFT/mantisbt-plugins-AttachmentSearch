-- PostgreSQL 12+, default Mantis table names. Apply as the Mantis database owner.
BEGIN;
CREATE SCHEMA IF NOT EXISTS attachmentsearch;
SET LOCAL search_path = attachmentsearch, public, pg_catalog;
CREATE TABLE IF NOT EXISTS payload (
    hash bytea PRIMARY KEY, bytes bytea NOT NULL,
    CHECK (hash = sha256(bytes))
);
CREATE TABLE IF NOT EXISTS source (
    id bigserial PRIMARY KEY, project_id integer NOT NULL CHECK(project_id > 0),
    kind text NOT NULL CHECK(kind IN ('issue','note','file','eml')),
    source_key text NOT NULL, bug_id integer, object_id integer,
    UNIQUE(project_id,kind,source_key)
);
CREATE TABLE IF NOT EXISTS revision (
    id bigserial PRIMARY KEY, source_id bigint NOT NULL REFERENCES source,
    raw_hash bytea NOT NULL REFERENCES payload, observed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE revision ADD COLUMN IF NOT EXISTS visibility jsonb;
CREATE INDEX IF NOT EXISTS as_revision_latest ON revision(source_id,id DESC);
CREATE TABLE IF NOT EXISTS evidence (
    id bigserial PRIMARY KEY, revision_id bigint NOT NULL REFERENCES revision,
    locator text NOT NULL, title text NOT NULL, source_date text NOT NULL DEFAULT '',
    media text NOT NULL DEFAULT '', raw_hash bytea NOT NULL REFERENCES payload,
    body text NOT NULL, status text NOT NULL, parent_locator text NOT NULL DEFAULT '', headers jsonb, UNIQUE(revision_id,locator)
);
ALTER TABLE evidence ADD COLUMN IF NOT EXISTS parent_locator text NOT NULL DEFAULT '';
ALTER TABLE evidence ADD COLUMN IF NOT EXISTS headers jsonb;
CREATE TABLE IF NOT EXISTS passage (
    evidence_id bigint NOT NULL REFERENCES evidence, seq integer NOT NULL,
    fragment text NOT NULL, terms tsvector NOT NULL, PRIMARY KEY(evidence_id,seq)
);
CREATE INDEX IF NOT EXISTS as_passage_terms ON passage USING gin(terms);
CREATE OR REPLACE FUNCTION index_part() RETURNS trigger LANGUAGE plpgsql
SET search_path=attachmentsearch,pg_catalog AS $$
BEGIN
    DELETE FROM passage WHERE evidence_id=NEW.id;
    INSERT INTO passage
    SELECT NEW.id, pos, fragment,
           setweight(to_tsvector('pg_catalog.hungarian',left(NEW.title,1000)), 'A')
           || to_tsvector('pg_catalog.hungarian',fragment)
    FROM generate_series(1,greatest(1,length(NEW.body)),12000) pos
    CROSS JOIN LATERAL (SELECT substring(NEW.body FROM pos FOR 12128) AS fragment) f;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS as_index_part ON evidence;
CREATE TRIGGER as_index_part AFTER INSERT OR UPDATE OF body,title ON evidence
FOR EACH ROW EXECUTE PROCEDURE index_part();

CREATE OR REPLACE FUNCTION put_blob(data bytea) RETURNS bytea LANGUAGE plpgsql
SET search_path=attachmentsearch,pg_catalog AS $$
DECLARE h bytea := sha256(data);
BEGIN
    INSERT INTO payload VALUES(h,data) ON CONFLICT DO NOTHING;
    RETURN h;
END $$;

-- Serialize imports per source. NULL means another run already stored these bytes.
CREATE OR REPLACE FUNCTION new_revision(project integer, typ text, skey text, bug integer,
    obj integer, data bytea) RETURNS bigint LANGUAGE plpgsql SET search_path=attachmentsearch,pg_catalog AS $$
DECLARE sid bigint; prev bytea; rid bigint;
BEGIN
    INSERT INTO source(project_id,kind,source_key,bug_id,object_id)
    VALUES(project,typ,skey,bug,obj) ON CONFLICT DO NOTHING;
    SELECT id INTO STRICT sid FROM source WHERE project_id=project AND kind=typ AND source_key=skey FOR UPDATE;
    SELECT raw_hash INTO prev FROM revision WHERE source_id=sid ORDER BY id DESC LIMIT 1;
    IF prev=sha256(data) THEN RETURN NULL; END IF;
    INSERT INTO revision(source_id,raw_hash) VALUES(sid,put_blob(data)) RETURNING id INTO rid;
    RETURN rid;
END $$;

CREATE TABLE IF NOT EXISTS rule_version (
    id bigserial PRIMARY KEY, project_id integer NOT NULL, customer text NOT NULL,
    rule_key text NOT NULL, scope text NOT NULL, valid_from date NOT NULL,
    decision_date date NOT NULL, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    reviewer integer NOT NULL, state text NOT NULL CHECK(state IN ('applies','withdrawn')),
    wording text NOT NULL, decision_hash text NOT NULL UNIQUE
);
CREATE INDEX IF NOT EXISTS as_rule_timeline ON rule_version(project_id,customer,rule_key,scope,valid_from DESC,id DESC);
CREATE TABLE IF NOT EXISTS citation (
    version_id bigint REFERENCES rule_version, evidence_id bigint REFERENCES evidence,
    quote text NOT NULL, position integer NOT NULL, PRIMARY KEY(version_id,position)
);
CREATE TABLE IF NOT EXISTS rule_comment (
    id bigserial PRIMARY KEY, version_id bigint NOT NULL REFERENCES rule_version,
    author_id integer NOT NULL, body text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS topic (
    id bigserial PRIMARY KEY, project_id integer NOT NULL, name text NOT NULL, query text NOT NULL,
    UNIQUE(project_id,name)
);
CREATE TABLE IF NOT EXISTS topic_source (
    topic_id bigint REFERENCES topic, source_id bigint REFERENCES source, evidence_id bigint NOT NULL REFERENCES evidence,
    disposition text NOT NULL CHECK(disposition IN ('include','dismiss')), reason text NOT NULL,
    reviewer integer NOT NULL, PRIMARY KEY(topic_id,source_id)
);

CREATE TABLE IF NOT EXISTS legacy_evidence (
    namespace text NOT NULL, old_id bigint NOT NULL, evidence_id bigint NOT NULL REFERENCES evidence,
    PRIMARY KEY(namespace,old_id)
);

CREATE OR REPLACE VIEW detail AS
SELECT e.*,r.observed_at,r.source_id,s.project_id,s.kind,s.source_key,s.bug_id,s.object_id,r.visibility
FROM evidence e JOIN revision r ON r.id=e.revision_id JOIN source s ON s.id=r.source_id;

CREATE OR REPLACE VIEW native AS
SELECT b.project_id, 'issue'::text kind, b.id bug_id,b.id object_id,b.summary title,
       to_timestamp(b.date_submitted)::text source_date,
       concat_ws(E'\n',b.summary,t.description,t.steps_to_reproduce,t.additional_information) body,
       jsonb_build_object('issue',to_jsonb(b),'text',to_jsonb(t)) manifest,
       jsonb_build_object('issue',jsonb_build_object('view_state',b.view_state,'reporter_id',b.reporter_id)) visibility
FROM mantis_bug_table b JOIN mantis_bug_text_table t ON t.id=b.bug_text_id
UNION ALL
SELECT b.project_id,'note',b.id,n.id,b.summary,to_timestamp(n.date_submitted)::text,nt.note,
       jsonb_build_object('note',to_jsonb(n)-'time_tracking','text',nt.note,
            'issue_access',jsonb_build_object('view_state',b.view_state,'reporter_id',b.reporter_id)),
       jsonb_build_object('note',jsonb_build_object('view_state',n.view_state,'reporter_id',n.reporter_id),
                          'issue',jsonb_build_object('view_state',b.view_state,'reporter_id',b.reporter_id))
FROM mantis_bugnote_table n JOIN mantis_bugnote_text_table nt ON nt.id=n.bugnote_text_id
JOIN mantis_bug_table b ON b.id=n.bug_id;

CREATE OR REPLACE FUNCTION capture_native(bug integer, typ text, obj integer) RETURNS void
LANGUAGE plpgsql SET search_path=attachmentsearch,public,pg_catalog SET timezone='UTC' AS $$
DECLARE n record; rid bigint;
BEGIN
    FOR n IN SELECT * FROM native v WHERE v.bug_id=bug AND (typ IS NULL OR v.kind=typ)
        AND (obj IS NULL OR v.object_id=obj) LOOP
        rid := new_revision(n.project_id,n.kind,n.object_id::text,bug,n.object_id,convert_to(n.manifest::text,'UTF8'));
        IF rid IS NOT NULL THEN
            UPDATE revision SET visibility=n.visibility WHERE id=rid;
            INSERT INTO evidence(revision_id,locator,title,source_date,media,raw_hash,body,status)
            VALUES(rid, n.kind||'.'||n.object_id,coalesce(n.title,''),n.source_date,'text/plain',
              put_blob(convert_to(coalesce(n.body,''),'UTF8')),coalesce(n.body,''),'ok');
        END IF;
    END LOOP;
END $$;

CREATE OR REPLACE FUNCTION native_change() RETURNS trigger LANGUAGE plpgsql
SET search_path=attachmentsearch,public,pg_catalog AS $$
DECLARE b integer; n record;
BEGIN
    CASE TG_TABLE_NAME
    WHEN 'mantis_bug_table' THEN
        IF TG_OP='UPDATE' AND (NEW.project_id<>OLD.project_id OR NEW.view_state<>OLD.view_state) THEN
            PERFORM capture_native(NEW.id,NULL,NULL);
            INSERT INTO file_queue(file_id) SELECT id FROM mantis_bug_file_table WHERE bug_id=NEW.id
                ON CONFLICT(file_id) DO UPDATE SET generation=excluded.generation;
        ELSE PERFORM capture_native(NEW.id,'issue',NEW.id); END IF;
    WHEN 'mantis_bug_text_table' THEN
        FOR b IN SELECT id FROM mantis_bug_table WHERE bug_text_id=NEW.id LOOP
            PERFORM capture_native(b,'issue',b);
        END LOOP;
    WHEN 'mantis_bugnote_table' THEN PERFORM capture_native(NEW.bug_id,'note',NEW.id);
    WHEN 'mantis_bugnote_text_table' THEN
        FOR n IN SELECT bug_id,id FROM mantis_bugnote_table WHERE bugnote_text_id=NEW.id LOOP
            PERFORM capture_native(n.bug_id,'note',n.id);
        END LOOP;
    END CASE;
    RETURN NEW;
END $$;

-- Generation tokens prevent a slow extractor from overwriting a newer upload.
CREATE SEQUENCE IF NOT EXISTS file_generation;
CREATE TABLE IF NOT EXISTS file_queue (
    file_id integer PRIMARY KEY, generation bigint NOT NULL DEFAULT nextval('attachmentsearch.file_generation')
);
CREATE OR REPLACE FUNCTION queue_file() RETURNS trigger LANGUAGE plpgsql
SET search_path=attachmentsearch,pg_catalog AS $$
BEGIN
    IF TG_OP='DELETE' THEN DELETE FROM file_queue WHERE file_id=OLD.id; RETURN OLD; END IF;
    INSERT INTO file_queue(file_id) VALUES(NEW.id) ON CONFLICT(file_id)
    DO UPDATE SET generation=excluded.generation;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS as_file_change ON mantis_bug_file_table;
CREATE TRIGGER as_file_change AFTER INSERT OR UPDATE OR DELETE ON mantis_bug_file_table
FOR EACH ROW EXECUTE PROCEDURE queue_file();
INSERT INTO file_queue(file_id)
SELECT f.id FROM mantis_bug_file_table f WHERE NOT EXISTS (
    SELECT FROM source s JOIN mantis_bug_table b ON b.project_id=s.project_id
    WHERE b.id=f.bug_id AND s.kind='file' AND s.object_id=f.id)
ON CONFLICT DO NOTHING;

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['mantis_bug_table','mantis_bug_text_table','mantis_bugnote_table','mantis_bugnote_text_table'] LOOP
        EXECUTE format('DROP TRIGGER IF EXISTS as_capture ON public.%I',t);
        EXECUTE format('CREATE TRIGGER as_capture AFTER INSERT OR UPDATE ON public.%I FOR EACH ROW EXECUTE PROCEDURE attachmentsearch.native_change()',t);
    END LOOP;
    FOREACH t IN ARRAY ARRAY['mantis_plugin_attachment_search_blob','mantis_plugin_attachment_search_source',
        'mantis_plugin_attachment_search_part','mantis_plugin_attachment_search_chunk'] LOOP
        IF to_regclass('public.'||t) IS NOT NULL THEN
            EXECUTE format('REVOKE SELECT ON public.%I FROM PUBLIC',t);
        END IF;
    END LOOP;
    IF to_regclass('public.mw_tsvec') IS NOT NULL THEN REVOKE SELECT ON public.mw_tsvec FROM PUBLIC; END IF;
    IF to_regclass('public.mantis_plugin_attachment_search_table') IS NOT NULL THEN
        REVOKE SELECT ON public.mantis_plugin_attachment_search_table FROM PUBLIC;
    END IF;
END $$;
COMMIT;
