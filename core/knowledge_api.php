<?php

require_once( __DIR__ . '/source_api.php' );
require_api( 'form_api.php' );

function as_knowledge_query( $p_sql, $p_values ) {
	db_param_push();
	$t_sql = preg_replace_callback( '/\?/', function() { return db_param(); }, $p_sql );
	return db_query( $t_sql, $p_values );
}

function as_knowledge_one( $p_sql, $p_values ) {
	$t_result = as_knowledge_query( $p_sql, $p_values );
	return db_fetch_array( $t_result );
}

# The knowledge base is optional. Deny cleanly when the tables have not been
# migrated yet or the web role cannot read them.
function as_knowledge_ready() {
	foreach( array( 'rule', 'citation', 'comment', 'topic', 'topic_ref' ) as $t_table ) {
		if( !as_table_readable( 'mantis_plugin_attachment_search_' . $t_table ) ) {
			return false;
		}
	}
	return true;
}

function as_project( $p_review = false ) {
	$t_project = gpc_get_int( 'project', helper_get_current_project() );
	$t_threshold = $p_review ? plugin_config_get( 'review_threshold', MANAGER, false, null, $t_project ) : UPDATER;
	if( $t_project <= 0 || !project_exists( $t_project ) || !access_has_project_level( $t_threshold, $t_project ) ) {
		access_denied();
	}
	return $t_project;
}

function as_project_source( $p_ref, $p_project ) {
	$t_part = $p_ref['kind'] === 'P' ? as_get_part( $p_ref['object_id'] ) : null;
	$t_bug = (int)$p_ref['bug_id'];
	if( $t_part && $t_bug !== (int)$t_part['bug_id'] ) {
		return false;
	}
	if( !as_can_read_result( $p_ref['kind'], $t_bug, (int)$p_ref['object_id'], $t_part ) ||
		( $t_bug && (int)bug_get_field( $t_bug, 'project_id' ) !== $p_project ) ) {
		return false;
	}
	return true;
}

function as_citations( $p_rule, $p_project ) {
	$t_result = as_knowledge_query( 'SELECT position,kind,bug_id,object_id,quote,visibility FROM mantis_plugin_attachment_search_citation WHERE rule_id=? ORDER BY position', array( $p_rule ) );
	$t_refs = array();
	while( $t_ref = db_fetch_array( $t_result ) ) {
		if( !as_project_source( $t_ref, $p_project ) ) {
			return array();
		}
		foreach( json_decode( $t_ref['visibility'], true ) as $t_key => list( $t_view, $t_reporter ) ) {
			if( (int)$t_view === VS_PRIVATE && (int)$t_reporter !== auth_get_current_user_id() &&
				!access_has_project_level( config_get( $t_key, null, null, $p_project ), $p_project ) ) {
				return array();
			}
		}
		$t_refs[] = $t_ref;
	}
	return $t_refs;
}

function as_reference( $p_input, $p_project ) {
	if( !is_array( $p_input ) || !isset( $p_input['kind'], $p_input['bug_id'], $p_input['object_id'] ) ||
		!in_array( $p_input['kind'], array( 'Bs', 'Td', 'Ts', 'Ta', 'N', 'F', 'P' ), true ) ) {
		throw new InvalidArgumentException( 'Érvénytelen forráshivatkozás.' );
	}
	$t_ref = array(
		'kind' => $p_input['kind'],
		'bug_id' => (int)$p_input['bug_id'],
		'object_id' => (int)$p_input['object_id'],
	);
	if( $t_ref['object_id'] <= 0 || !as_project_source( $t_ref, $p_project ) ) {
		throw new InvalidArgumentException( 'A forrás nem érhető el ebben a projektben.' );
	}
	return $t_ref;
}

function as_date( $p_value ) {
	$t_date = DateTimeImmutable::createFromFormat( '!Y-m-d', $p_value );
	if( !$t_date || $t_date->format( 'Y-m-d' ) !== $p_value ) {
		throw new InvalidArgumentException( 'Érvénytelen dátum. Használja az ÉÉÉÉ-HH-NN formátumot.' );
	}
	return $p_value;
}

function as_approve( $p_project, $p_input ) {
	$t_decision = json_decode( $p_input, true );
	foreach( array( 'customer', 'key', 'scope', 'valid_from', 'decision_date', 'state', 'wording' ) as $t_key ) {
		if( !isset( $t_decision[$t_key] ) || !is_string( $t_decision[$t_key] ) || trim( $t_decision[$t_key] ) === '' ) {
			throw new InvalidArgumentException( 'Hiányzó vagy hibás mező: ' . $t_key );
		}
	}
	if( !in_array( $t_decision['state'], array( 'applies', 'withdrawn' ), true ) ||
		empty( $t_decision['citations'] ) || !is_array( $t_decision['citations'] ) ) {
		throw new InvalidArgumentException( 'Adjon meg döntést és legalább egy idézetet.' );
	}
	$t_refs = array();
	foreach( $t_decision['citations'] as $t_input ) {
		$t_ref = as_reference( $t_input, $p_project );
		$t_part = $t_ref['kind'] === 'P' ? as_get_part( $t_ref['object_id'] ) : null;
		$t_body = as_source_text( $t_ref['kind'], $t_ref['bug_id'], $t_ref['object_id'], $t_part );
		$t_quote = $t_input['quote'] ?? '';
		if( !is_string( $t_quote ) || trim( $t_quote ) === '' || strpos( $t_body, $t_quote ) === false ) {
			throw new InvalidArgumentException( 'Az idézetnek pontosan szerepelnie kell a forrásban.' );
		}
		$t_ref['quote'] = $t_quote;
		$t_ref['visibility'] = as_source_visibility( $t_ref['kind'], $t_ref['bug_id'], $t_ref['object_id'], $t_part );
		$t_refs[] = $t_ref;
	}
	$t_values = array( $p_project, $t_decision['customer'], $t_decision['key'], $t_decision['scope'],
		as_date( $t_decision['valid_from'] ), as_date( $t_decision['decision_date'] ), auth_get_current_user_id(),
		$t_decision['state'], $t_decision['wording'] );
	$t_values[] = hash( 'sha256', json_encode( array( $t_values, $t_refs ) ) );
	$t_values[] = json_encode( $t_refs );
	as_knowledge_query(
		"WITH version AS (
		   INSERT INTO mantis_plugin_attachment_search_rule
			(project_id,customer,rule_key,scope,valid_from,decision_date,reviewer,state,wording,decision_hash)
		   VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(decision_hash) DO NOTHING RETURNING id
		 )
		 INSERT INTO mantis_plugin_attachment_search_citation
		   (rule_id,position,kind,bug_id,object_id,quote,captured_body,visibility)
		 SELECT version.id, refs.pos, refs.ref->>'kind', (refs.ref->>'bug_id')::integer,
		   (refs.ref->>'object_id')::bigint, refs.ref->>'quote', refs.ref->>'quote', refs.ref->'visibility'
		   FROM version, jsonb_array_elements(?::jsonb) WITH ORDINALITY AS refs(ref,pos)", $t_values
	);
}

function as_wiki_literal( $p_text ) {
	return '<nowiki>' . str_ireplace( '</nowiki', '&lt;/nowiki', preg_replace( '/\s+/u', ' ', $p_text ) ) . '</nowiki>';
}
