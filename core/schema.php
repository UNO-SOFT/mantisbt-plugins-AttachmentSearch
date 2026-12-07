<?php
# Knowledge-base tables. Applied automatically by
# AttachmentSearchPlugin::init() when the plugin schema version reaches 4.
# sql/knowledge.sql is the manual equivalent for provisioning outside Mantis;
# keep the two lists in sync.
function as_knowledge_schema_statements() {
	return array(
		"CREATE TABLE IF NOT EXISTS mantis_plugin_attachment_search_rule (
			id BIGSERIAL PRIMARY KEY,
			project_id INTEGER NOT NULL,
			customer TEXT NOT NULL,
			rule_key TEXT NOT NULL,
			scope TEXT NOT NULL,
			valid_from DATE NOT NULL,
			decision_date DATE NOT NULL,
			recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			reviewer INTEGER NOT NULL,
			state TEXT NOT NULL CHECK (state IN ('applies', 'withdrawn')),
			wording TEXT NOT NULL,
			decision_hash TEXT NOT NULL UNIQUE
		)",
		"CREATE INDEX IF NOT EXISTS mantis_attachment_search_rule_dates
			ON mantis_plugin_attachment_search_rule(project_id, customer, rule_key, scope, valid_from DESC, id DESC)",
		"CREATE TABLE IF NOT EXISTS mantis_plugin_attachment_search_citation (
			rule_id BIGINT NOT NULL REFERENCES mantis_plugin_attachment_search_rule(id),
			position INTEGER NOT NULL,
			kind TEXT NOT NULL CHECK (kind IN ('Bs', 'Td', 'Ts', 'Ta', 'N', 'F', 'P')),
			bug_id INTEGER NOT NULL,
			object_id BIGINT NOT NULL,
			quote TEXT NOT NULL,
			captured_body TEXT NOT NULL,
			visibility JSONB NOT NULL,
			PRIMARY KEY (rule_id, position)
		)",
		"CREATE TABLE IF NOT EXISTS mantis_plugin_attachment_search_comment (
			id BIGSERIAL PRIMARY KEY,
			rule_id BIGINT NOT NULL REFERENCES mantis_plugin_attachment_search_rule(id),
			author INTEGER NOT NULL,
			body TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)",
		"CREATE TABLE IF NOT EXISTS mantis_plugin_attachment_search_topic (
			id BIGSERIAL PRIMARY KEY,
			project_id INTEGER NOT NULL,
			name TEXT NOT NULL,
			query TEXT NOT NULL,
			UNIQUE (project_id, name)
		)",
		"CREATE TABLE IF NOT EXISTS mantis_plugin_attachment_search_topic_ref (
			topic_id BIGINT NOT NULL REFERENCES mantis_plugin_attachment_search_topic(id),
			kind TEXT NOT NULL CHECK (kind IN ('Bs', 'Td', 'Ts', 'Ta', 'N', 'F', 'P')),
			bug_id INTEGER NOT NULL,
			object_id BIGINT NOT NULL,
			decision TEXT NOT NULL CHECK (decision IN ('include', 'dismiss')),
			reason TEXT NOT NULL,
			PRIMARY KEY (topic_id, kind, object_id)
		)",
	);
}

function as_knowledge_tables_present() {
	$t_result = db_query( "SELECT
		to_regclass('mantis_plugin_attachment_search_rule') IS NOT NULL
		AND to_regclass('mantis_plugin_attachment_search_citation') IS NOT NULL
		AND to_regclass('mantis_plugin_attachment_search_comment') IS NOT NULL
		AND to_regclass('mantis_plugin_attachment_search_topic') IS NOT NULL
		AND to_regclass('mantis_plugin_attachment_search_topic_ref') IS NOT NULL AS present" );
	$t_row = db_fetch_array( $t_result );
	return $t_row && as_db_bool( $t_row['present'] ?? null );
}

function as_can_create_table() {
	$t_result = db_query( "SELECT has_schema_privilege(current_schema(), 'CREATE') AS writable" );
	$t_row = db_fetch_array( $t_result );
	return $t_row && as_db_bool( $t_row['writable'] ?? null );
}
