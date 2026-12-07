<?php
# :vim set noet:

if ( !defined( 'MANTIS_DIR' ) ) {
	define( 'MANTIS_DIR', dirname(__FILE__) . '/../..' );
}
if ( !defined( 'MANTIS_CORE' ) ) {
	define( 'MANTIS_CORE', MANTIS_DIR . '/core' );
}

require_once( MANTIS_DIR . '/core.php' );
require_once( config_get( 'class_path' ) . 'MantisPlugin.class.php' );
// require_once( dirname(__FILE__).'/core/sla_api.php' );

require_api( 'install_helper_functions_api.php' );
require_api( 'authentication_api.php');
require_api( 'string_api.php');

require_api( 'http_api.php' );
require_once( __DIR__ . '/core/source_api.php' );
require_once( __DIR__ . '/core/schema.php' );

class AttachmentSearchPlugin extends MantisPlugin {

	function register() {
		$this->name = 'AttachmentSearch';	# Proper name of plugin
		$this->description = 'Search attachments, full text and imported EML parts';	# Short description of the plugin
		$this->page = '';		   # Default plugin page

		$this->version = '0.2.0';	 # Plugin version string
		$this->requires = array(	# Plugin dependencies, array of basename => version pairs
			'MantisCore' => '2.0.0'
		);

		$this->author = 'Tamás Gulácsi';		 # Author/team name
		$this->contact = 'T.Gulacsi@unosoft.hu';		# Author/team e-mail address
		$this->url = 'http://www.unosoft.hu';			# Support webpage
	}

	function config() {
		return array(
			# Standalone EML imports (not attached to a bug) are visible to
			# users with this global access level. Bug-linked parts use the
			# normal bug view threshold instead.
			'standalone_threshold' => ADMINISTRATOR,
			'review_threshold' => MANAGER,
		);
	}

	function hooks(): array {
		return array(
			'EVENT_MENU_MAIN_FRONT'    => 'sidebar',
			'EVENT_VIEW_BUG_EXTRA'     => 'similar_issues',
		);
	}

	function sidebar( $p_event ): array {
		if ( access_get_project_level() < UPDATER ) {
			return array( );
		}
		return array( array( 
			'url' => plugin_page( 'attachment_search' ),
			'title' => 'attachment_search',
			'icon' => 'file-text-o',
		) );
	}

	function similar_issues( $p_event, $p_bug_id ) {
		if( as_can_read_bug( $p_bug_id ) && as_can_search( bug_get_field( $p_bug_id, 'project_id' ) ) ) {
			$t_url = plugin_page( 'attachment_search' ) . '&seed=' . (int)$p_bug_id .
				'&project=' . (int)bug_get_field( $p_bug_id, 'project_id' );
			echo '<p><a href="' . string_attribute( $t_url ) . '">Hasonló ügyek</a></p>';
		}
	}

	function init( ) {
		# These statements are idempotent, but running DDL on every request is
		# unnecessary. The EML tables belong to the Go indexer (the writing
		# role) and are deliberately not created here; the knowledge-base
		# tables are created below because the Mantis role owns and uses them.
		$t_version = (int)plugin_config_get( 'schema_version', 0 );
		if( $t_version >= 4 ) {
			return;
		}
		if( $t_version < 3 ) {
			foreach( array(
"
CREATE MATERIALIZED VIEW IF NOT EXISTS mw_tsvec AS 
  SELECT id AS bug_id, 'Bs' AS typ, id, to_tsvector('hungarian', summary) AS tsvec 
    FROM mantis_bug_table
  UNION ALL
  SELECT B.id AS bug_id, 'Td' AS typ, A.id, to_tsvector('hungarian', A.description) AS tsvec
    FROM mantis_bug_text_table A 
         INNER JOIN mantis_bug_table B ON B.bug_text_id = A.id
  UNION ALL
  SELECT B.id AS bug_id, 'Ta' AS typ, A.id, to_tsvector('hungarian', A.additional_information) AS tsvec
    FROM mantis_bug_text_table A 
         INNER JOIN mantis_bug_table B ON B.bug_text_id = A.id
  UNION ALL
  SELECT B.id AS bug_id, 'Ts' AS typ, A.id, to_tsvector('hungarian', A.steps_to_reproduce) AS tsvec
    FROM mantis_bug_text_table A 
         INNER JOIN mantis_bug_table B ON B.bug_text_id = A.id
  UNION ALL
  SELECT B.bug_id, 'N' AS typ, A.id, to_tsvector('hungarian', A.note) AS tsvec
    FROM mantis_bugnote_text_table A
         INNER JOIN mantis_bugnote_table B ON B.bugnote_text_id = A.id 
",
			"CREATE UNIQUE INDEX IF NOT EXISTS U_mw_tsvec ON mw_tsvec(bug_id, typ, id)", // kell a CONCURRENT REFRESH-hez
			"CREATE INDEX IF NOT EXISTS mw_tsvec_gin ON mw_tsvec USING GIN (tsvec)",
			) as $t_qry ) {
				$t_result = db_query( $t_qry );
				if( !$t_result ) {
					db_error( $t_qry );
				}
			}
		}
		# The knowledge-base tables are owned by the Mantis database role,
		# which also reads and writes them from the plugin pages. If they were
		# provisioned manually, only record the version. If this role cannot
		# create tables, leave the migration to the operator so search and EML
		# indexing keep working; the knowledge pages deny cleanly until then.
		if( as_knowledge_tables_present() ) {
			plugin_config_set( 'schema_version', 4, NO_USER, ALL_PROJECTS );
			return;
		}
		if( as_can_create_table() ) {
			foreach( as_knowledge_schema_statements() as $t_qry ) {
				$t_result = db_query( $t_qry );
				if( !$t_result ) {
					db_error( $t_qry );
				}
			}
			plugin_config_set( 'schema_version', 4, NO_USER, ALL_PROJECTS );
		}
  	}

	function do_query( $p_query, $p_limit = 10, $p_exclude_bug = 0, $p_dismissed = array(), $p_project = 0 ) {
		$p_limit = (int)($p_limit);
		if( !$p_limit || $p_limit < 1 ) {
			$p_limit = 10;
		}
		$p_limit = min( 100, $p_limit );
		# Highlight markers are replaced with <b> after HTML-escaping the
		# headline, so document contents cannot inject markup.
		$t_headline = "ts_headline('hungarian', A.document, query, 'StartSel=[[[HL]]], StopSel=[[[/HL]]], MaxWords=30, MinWords=10')";
		# Build only the branches the current database role can read. The EML
		# and legacy tables are optional; a split-role deployment that has not
		# granted them yet still gets bug-text search instead of an SQL error.
		$t_branches = array();
		if( as_table_readable( 'mw_tsvec' ) ) {
			$t_branches[] = "
SELECT A.bug_id AS bug_id, A.typ, A.id, ROUND(ts_rank_cd(A.tsvec, query, 16)*100) AS rank, 
       B.summary AS document, NULL::text AS source_key, NULL::text AS source_kind, NULL::integer AS file_id
  FROM mw_tsvec A INNER JOIN mantis_bug_table B ON B.id = A.id, query
  WHERE A.tsvec @@ query AND A.typ = 'Bs'";
			$t_branches[] = "
SELECT A.bug_id, A.typ, A.id, ROUND(ts_rank_cd(A.tsvec, query, 16)*100) AS rank, 
       B.description AS document, NULL::text AS source_key, NULL::text AS source_kind, NULL::integer AS file_id
  FROM mw_tsvec A INNER JOIN mantis_bug_text_table B ON B.id = A.id, query
  WHERE A.tsvec @@ query AND A.typ = 'Td'";
			$t_branches[] = "
SELECT A.bug_id, A.typ, A.id, ROUND(ts_rank_cd(A.tsvec, query, 16)*100) AS rank, 
       B.additional_information AS document, NULL::text AS source_key, NULL::text AS source_kind, NULL::integer AS file_id
  FROM mw_tsvec A INNER JOIN mantis_bug_text_table B ON B.id = A.id, query
  WHERE A.tsvec @@ query AND A.typ = 'Ta'";
			$t_branches[] = "
SELECT A.bug_id, A.typ, A.id, ROUND(ts_rank_cd(A.tsvec, query, 16)*100) AS rank, 
       B.steps_to_reproduce AS document, NULL::text AS source_key, NULL::text AS source_kind, NULL::integer AS file_id
  FROM mw_tsvec A INNER JOIN mantis_bug_text_table B ON B.id = A.id, query
  WHERE A.tsvec @@ query AND A.typ = 'Ts'";
			$t_branches[] = "
SELECT A.bug_id, A.typ, N.id, ROUND(ts_rank_cd(A.tsvec, query, 16)*100) AS rank,
       B.note AS document, NULL::text AS source_key, NULL::text AS source_kind, NULL::integer AS file_id
  FROM mw_tsvec A INNER JOIN mantis_bugnote_text_table B ON B.id = A.id
       INNER JOIN mantis_bugnote_table N ON N.bugnote_text_id = B.id AND N.bug_id = A.bug_id, query
  WHERE A.tsvec @@ query AND A.typ = 'N'";
		}
		if( as_table_readable( 'mantis_plugin_attachment_search_table' ) ) {
			$t_branches[] = "
SELECT B.bug_id, 'F' AS typ, A.file_id AS id, ROUND(ts_rank_cd(A.tsvec, query, 16)*100) AS rank,
       A.content AS document, NULL::text AS source_key, NULL::text AS source_kind, B.id AS file_id
  FROM mantis_plugin_attachment_search_table A
       INNER JOIN mantis_bug_file_table B ON B.id = A.file_id, query
  WHERE A.tsvec @@ query";
		}
		if( as_table_readable( 'mantis_plugin_attachment_search_chunk' ) &&
			as_table_readable( 'mantis_plugin_attachment_search_part' ) &&
			as_table_readable( 'mantis_plugin_attachment_search_source' ) ) {
			$t_branches[] = "
SELECT P.bug_id, 'P' AS typ, P.id AS id, ROUND(ts_rank_cd(C.tsvec, query, 16)*100) AS rank,
       C.content AS document, P.source_key, S.source_kind, S.file_id
  FROM mantis_plugin_attachment_search_chunk C
       INNER JOIN mantis_plugin_attachment_search_part P ON P.id = C.part_id
       INNER JOIN mantis_plugin_attachment_search_source S ON S.source_key = P.source_key AND S.raw_hash = P.message_hash, query
  WHERE C.tsvec @@ query AND P.status = 'ok'";
		}
		if( !$t_branches ) {
			return array();
		}
		db_param_push();
		$t_qry = "
WITH query AS (SELECT websearch_to_tsquery('hungarian', " . db_param() . ") AS query),
matches AS (" . implode( " UNION ALL ", $t_branches ) . "
),
candidates AS MATERIALIZED (
  SELECT M.* FROM matches M LEFT JOIN {bug} B ON B.id = M.bug_id
  WHERE (" . db_param() . "::integer = 0 OR B.project_id = " . db_param() . " OR M.bug_id IS NULL)
    AND (" . db_param() . "::integer = 0 OR M.bug_id IS DISTINCT FROM " . db_param() . "::integer)
  ORDER BY M.rank DESC, M.bug_id DESC, M.typ, M.id
  LIMIT 1000
)
SELECT A.bug_id, A.typ, A.id, A.source_key, A.source_kind, A.file_id,
       F.user_id, F.bugnote_id, " . $t_headline . " AS headline
  FROM candidates A
  LEFT JOIN {bug_file} F ON F.id = A.file_id AND F.bug_id = A.bug_id
  CROSS JOIN query
ORDER BY A.rank DESC, A.bug_id DESC, A.typ, A.id";

		$t_result = db_query( $t_qry, array( $p_query, $p_project, $p_project, $p_exclude_bug, $p_exclude_bug ) );
		if( !$t_result ) {
			return db_error( $t_qry );
		}
		$t_rows = array();
		$t_groups = array();
		$t_seen = array();
		while( TRUE ) {
			$t_row = db_fetch_array( $t_result );
			if( !$t_row ) {
				break;
			}
			$t_kind = $t_row['typ'];
			$t_id = (int)$t_row['id'];
			$t_bug_id = (int)$t_row['bug_id'];
			$t_key = $t_kind . ':' . $t_id;
			$t_group = $t_bug_id ? 'bug:' . $t_bug_id : 'mail:' . $t_row['source_key'];
			if( isset( $p_dismissed[$t_key] ) || isset( $t_seen[$t_key] ) ||
				( !isset( $t_groups[$t_group] ) && count( $t_groups ) >= $p_limit ) ||
				( $t_groups[$t_group] ?? 0 ) >= 3 ) {
				continue;
			}
			$t_seen[$t_key] = true;
			if( !as_can_read_result( $t_kind, $t_bug_id, $t_id, $t_kind === 'P' ? $t_row : null, $t_row ) ) {
				continue;
			}
			$t_groups[$t_group] = ( $t_groups[$t_group] ?? 0 ) + 1;
			$t_row['group'] = $t_group;
			$t_rows[$t_group][] = $t_row;
		}
		return $t_rows ? array_merge( ...array_values( $t_rows ) ) : array();
	}
}

// vim: set noet:
