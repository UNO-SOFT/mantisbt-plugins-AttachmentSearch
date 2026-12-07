<?php

require_api( 'access_api.php' );
require_api( 'bug_api.php' );
require_api( 'bugnote_api.php' );
require_api( 'file_api.php' );

function as_get_part( $p_id ) {
	db_param_push();
	$t_result = db_query(
		'SELECT P.*, S.source_kind, S.title AS source_title, S.file_id
		   FROM mantis_plugin_attachment_search_part P
		   JOIN mantis_plugin_attachment_search_source S ON S.source_key = P.source_key
		  WHERE P.id = ' . db_param(),
		array( $p_id )
	);
	return db_fetch_array( $t_result );
}

# PostgreSQL booleans arrive as true/false or 't'/'f' depending on the driver.
function as_db_bool( $p_value ) {
	return $p_value === true || $p_value === 1 || $p_value === '1' ||
		$p_value === 't' || $p_value === 'true';
}

# True when the table exists and the current database role can SELECT from it.
# Optional result sources are skipped when this is false, so a split-role
# deployment degrades to the sources it can read instead of failing an SQL query.
function as_table_readable( $p_table ) {
	static $s_cache = array();
	if( isset( $s_cache[$p_table] ) ) {
		return $s_cache[$p_table];
	}
	db_param_push();
	$t_result = db_query(
		"SELECT has_table_privilege(to_regclass(" . db_param() . "::text), 'SELECT') AS readable",
		array( $p_table )
	);
	$t_row = db_fetch_array( $t_result );
	$s_cache[$p_table] = $t_row && as_db_bool( $t_row['readable'] ?? null );
	return $s_cache[$p_table];
}

function as_can_read_bug( $p_id ) {
	return bug_exists( $p_id ) &&
		access_has_bug_level( config_get( 'view_bug_threshold', null, null, bug_get_field( $p_id, 'project_id' ) ), $p_id );
}

function as_can_search( $p_project ) {
	return access_has_project_level( UPDATER, $p_project ) ||
		access_has_global_level( (int)plugin_config_get( 'standalone_threshold', ADMINISTRATOR ) );
}

function as_can_read_result( $p_kind, $p_bug_id, $p_id, $p_part = null, $p_file = null ) {
	if( $p_kind === 'P' ) {
		if( !$p_part ) {
			return false;
		}
		$p_bug_id = (int)$p_part['bug_id'];
		if( $p_part['source_kind'] === 'eml' && !$p_bug_id && !(int)$p_part['file_id'] ) {
			return access_has_global_level( (int)plugin_config_get( 'standalone_threshold', ADMINISTRATOR ) );
		}
		$p_id = (int)$p_part['file_id'];
		$p_kind = 'F';
	}
	if( !$p_bug_id || !as_can_read_bug( $p_bug_id ) ) {
		return false;
	}
	$t_project = bug_get_field( $p_bug_id, 'project_id' );
	$t_threshold = config_get( 'view_bug_threshold', null, null, $t_project );
	if( $p_kind === 'N' ) {
		return bugnote_exists( $p_id ) && (int)bugnote_get_field( $p_id, 'bug_id' ) === $p_bug_id &&
			access_has_bugnote_level( $t_threshold, $p_id );
	}
	if( $p_kind === 'Bs' ) {
		return $p_id === $p_bug_id;
	}
	if( in_array( $p_kind, array( 'Td', 'Ts', 'Ta' ), true ) ) {
		return $p_id === (int)bug_get_field( $p_bug_id, 'bug_text_id' );
	}
	if( $p_kind !== 'F' ) {
		return false;
	}
	$t_file = $p_file;
	if( $t_file === null ) {
		db_param_push();
		$t_result = db_query( 'SELECT user_id, bugnote_id FROM {bug_file} WHERE id=' . db_param() .
			' AND bug_id=' . db_param(), array( $p_id, $p_bug_id ) );
		$t_file = db_fetch_array( $t_result );
	}
	if( !isset( $t_file['user_id'] ) || !file_can_download_bug_attachments( $p_bug_id, $t_file['user_id'] ) ) {
		return false;
	}
	$t_note = (int)$t_file['bugnote_id'];
	return !$t_note || ( bugnote_exists( $t_note ) && (int)bugnote_get_field( $t_note, 'bug_id' ) === $p_bug_id &&
		access_has_bugnote_level( $t_threshold, $t_note ) &&
		file_can_download_bugnote_attachments( $t_note, $t_file['user_id'], $p_bug_id ) );
}

function as_source_url( $p_kind, $p_bug_id, $p_id ) {
	if( $p_kind === 'P' ) {
		return plugin_page( 'part' ) . '&id=' . (int)$p_id;
	}
	$t_suffix = array( 'N' => '#c', 'F' => '#f' );
	return helper_mantis_url( 'view.php?id=' . (int)$p_bug_id .
		( isset( $t_suffix[$p_kind] ) ? $t_suffix[$p_kind] . (int)$p_id : '' ) );
}

function as_source_text( $p_kind, $p_bug_id, $p_id, $p_part ) {
	switch( $p_kind ) {
		case 'P': return $p_part['body'];
		case 'Bs': return bug_get_field( $p_bug_id, 'summary' );
		case 'Td': return bug_get_text_field( $p_bug_id, 'description' );
		case 'Ts': return bug_get_text_field( $p_bug_id, 'steps_to_reproduce' );
		case 'Ta': return bug_get_text_field( $p_bug_id, 'additional_information' );
		case 'N': return bugnote_get_text( $p_id );
		case 'F':
			db_param_push();
			$t_result = db_query(
				"SELECT string_agg(content, '' ORDER BY seq) AS body
				   FROM mantis_plugin_attachment_search_table WHERE file_id=" . db_param(),
				array( $p_id )
			);
			$t_row = db_fetch_array( $t_result );
			return $t_row['body'] ?? '';
	}
	return '';
}

# The rule page checks both present Mantis permissions and the visibility that
# applied to the cited text when the reviewer approved it.
function as_source_visibility( $p_kind, $p_bug_id, $p_id, $p_part ) {
	if( !$p_bug_id ) {
		return array();
	}
	$t_levels = array(
		'private_bug_threshold' => array( bug_get_field( $p_bug_id, 'view_state' ), bug_get_field( $p_bug_id, 'reporter_id' ) ),
	);
	$t_note = $p_kind === 'N' ? $p_id : 0;
	if( $p_kind === 'F' || $p_kind === 'P' ) {
		$t_note = (int)file_get_field( $p_kind === 'F' ? $p_id : $p_part['file_id'], 'bugnote_id' );
	}
	if( $t_note ) {
		$t_levels['private_bugnote_threshold'] = array(
			bugnote_get_field( $t_note, 'view_state' ), bugnote_get_field( $t_note, 'reporter_id' )
		);
	}
	return $t_levels;
}
