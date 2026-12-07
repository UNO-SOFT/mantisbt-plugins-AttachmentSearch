<?php

require_once( dirname( __DIR__ ) . '/core/knowledge_api.php' );
auth_ensure_user_authenticated();
if( !as_knowledge_ready() ) {
	access_denied();
}
$t_project = as_project();
$f_id = gpc_get_int( 'id', 0 );
$t_review = access_has_project_level( plugin_config_get( 'review_threshold', MANAGER, false, null, $t_project ), $t_project );
$t_url = plugin_page( 'topics' ) . '&project=' . $t_project;
$t_topic = $f_id ? as_knowledge_one(
	'SELECT * FROM mantis_plugin_attachment_search_topic WHERE id=? AND project_id=?', array( $f_id, $t_project )
) : null;
if( $f_id && !$t_topic ) {
	access_denied();
}

$t_error = '';
if( $_SERVER['REQUEST_METHOD'] === 'POST' ) {
	as_project( true );
	form_security_validate( 'attachment_search_topic' );
	try {
		if( gpc_get_string( 'action' ) === 'save' ) {
			$t_name = trim( gpc_get_string( 'name' ) );
			$t_query = trim( gpc_get_string( 'query' ) );
			if( $t_name === '' || $t_query === '' ) {
				throw new InvalidArgumentException( 'Adjon meg nevet és keresőkifejezést.' );
			}
			$t_saved = as_knowledge_one(
				'INSERT INTO mantis_plugin_attachment_search_topic(project_id,name,query) VALUES(?,?,?)
				 ON CONFLICT(project_id,name) DO UPDATE SET query=excluded.query RETURNING id',
				array( $t_project, $t_name, $t_query )
			);
			$f_id = (int)$t_saved['id'];
		} elseif( $t_topic ) {
			$t_ref = as_reference( array(
				'kind' => gpc_get_string( 'kind' ),
				'bug_id' => gpc_get_int( 'bug_id' ),
				'object_id' => gpc_get_int( 'object_id' ),
			), $t_project );
			$t_decision = gpc_get_string( 'decision' );
			if( !in_array( $t_decision, array( 'include', 'dismiss' ), true ) ) {
				throw new InvalidArgumentException( 'Érvénytelen döntés.' );
			}
			as_knowledge_query(
				'INSERT INTO mantis_plugin_attachment_search_topic_ref(topic_id,kind,bug_id,object_id,decision,reason)
				 VALUES(?,?,?,?,?,?) ON CONFLICT(topic_id,kind,object_id)
				 DO UPDATE SET decision=excluded.decision,reason=excluded.reason',
				array( $f_id, $t_ref['kind'], $t_ref['bug_id'], $t_ref['object_id'], $t_decision, gpc_get_string( 'reason', '' ) )
			);
		}
		form_security_purge( 'attachment_search_topic' );
		print_header_redirect( $t_url . '&id=' . $f_id );
	} catch( InvalidArgumentException $t_exception ) {
		$t_error = $t_exception->getMessage();
	}
}

layout_page_header_begin( 'Mentett témák' );
layout_page_header_end();
layout_page_begin( __FILE__ );
echo '<h2>Mentett témák</h2>';
if( $t_error !== '' ) {
	echo '<p class="alert alert-warning">' . string_html_specialchars( $t_error ) . '</p>';
}
$t_rows = as_knowledge_query(
	'SELECT id,name FROM mantis_plugin_attachment_search_topic WHERE project_id=? ORDER BY name', array( $t_project )
);
echo '<ul>';
while( $t_row = db_fetch_array( $t_rows ) ) {
	echo '<li><a href="' . string_attribute( $t_url . '&id=' . (int)$t_row['id'] ) . '">' .
		string_html_specialchars( $t_row['name'] ) . '</a></li>';
}
echo '</ul>';
if( $t_topic ) {
	echo '<h3>' . string_html_specialchars( $t_topic['name'] ) . '</h3>';
	$t_search = plugin_page( 'attachment_search' ) . '&project=' . $t_project . '&topic=' . $f_id;
	echo '<p><a href="' . string_attribute( $t_search ) . '">Keresés futtatása</a></p><ul>';
	$t_refs = as_knowledge_query(
		'SELECT * FROM mantis_plugin_attachment_search_topic_ref WHERE topic_id=? ORDER BY kind,object_id', array( $f_id )
	);
	while( $t_ref = db_fetch_array( $t_refs ) ) {
		if( as_project_source( $t_ref, $t_project ) ) {
			echo '<li><a href="' . string_attribute( as_source_url( $t_ref['kind'], $t_ref['bug_id'], $t_ref['object_id'] ) ) .
				'">' . string_html_specialchars( $t_ref['kind'] . ':' . $t_ref['object_id'] ) . '</a> · ' .
				string_html_specialchars( $t_ref['decision'] . ' · ' . $t_ref['reason'] ) . '</li>';
		}
	}
	echo '</ul>';
}
if( $t_review ) {
	?>
	<form method="post" action="<?php echo string_attribute( $t_url ); ?>">
		<?php echo form_security_field( 'attachment_search_topic' ); ?>
		<input type="hidden" name="action" value="save"/>
		<label>Név <input name="name" required value="<?php echo string_attribute( $t_topic['name'] ?? '' ); ?>"/></label>
		<label>Keresés <input name="query" required value="<?php echo string_attribute( $t_topic['query'] ?? '' ); ?>"/></label>
		<button type="submit">Mentés</button>
	</form>
	<?php if( $t_topic ) { ?>
	<form method="post" action="<?php echo string_attribute( $t_url . '&id=' . $f_id ); ?>">
		<?php echo form_security_field( 'attachment_search_topic' ); ?>
		<input type="hidden" name="action" value="review"/>
		<label>Típus <input name="kind" required/></label>
		<label>Mantis-jegy (0 az importált EML-hez) <input name="bug_id" type="number" min="0" required/></label>
		<label>Forrásazonosító <input name="object_id" type="number" min="1" required/></label>
		<label>Indoklás <input name="reason"/></label>
		<button type="submit" name="decision" value="include">Felvétel</button>
		<button type="submit" name="decision" value="dismiss">Kizárás</button>
	</form>
	<?php
	}
}
layout_page_end();
