<?php

if ( !defined( 'MANTIS_DIR' ) ) {
	define( 'MANTIS_DIR', dirname(__FILE__) . '/../../..' );
}
if ( !defined( 'MANTIS_CORE' ) ) {
	define( 'MANTIS_CORE', MANTIS_DIR . '/core' );
}

require_once( MANTIS_DIR . '/core.php' );
// require_once( config_get( 'class_path' ) . 'MantisPlugin.class.php' );
require_once( MANTIS_CORE . '/plugin_api.php' );

$P = plugin_get( );

require_once( MANTIS_CORE . '/bug_api.php' );

auth_ensure_user_authenticated();
$t_project = gpc_get_int( 'project', helper_get_current_project() );
$f_topic = gpc_get_int( 'topic', 0 );
if( $t_project < 0 || ( $t_project && !project_exists( $t_project ) ) || !as_can_search( $t_project ) ) {
	access_denied();
}

compress_enable();
html_robots_noindex();

layout_page_header_begin( plugin_lang_get( 'attachment_search' ) );
layout_page_header_end();

layout_page_begin( __FILE__ );

$f_query = gpc_get_string( 'query', '' );
$f_seed = gpc_get_int( 'seed', 0 );
if( $f_seed ) {
	if( !as_can_read_bug( $f_seed ) ) {
		access_denied();
	}
	if( $f_query === '' ) {
		$t_words = preg_split( '/[^\p{L}\p{N}]+/u', bug_get_field( $f_seed, 'summary' ) . ' ' .
			bug_get_text_field( $f_seed, 'description' ), -1, PREG_SPLIT_NO_EMPTY );
		$t_words = array_filter( array_unique( $t_words ), function( $p_word ) { return mb_strlen( $p_word ) >= 5; } );
		$f_query = implode( ' OR ', array_slice( $t_words, 0, 15 ) );
	}
}
$t_dismissed = array();
$t_knowledge = false;
if( $t_project && access_has_project_level( UPDATER, $t_project ) ) {
	require_once( dirname( __DIR__ ) . '/core/knowledge_api.php' );
	$t_knowledge = as_knowledge_ready();
}
if( $t_knowledge ) {
	echo '<p><a href="' . string_attribute( plugin_page( 'rules' ) . '&project=' . $t_project ) .
		'">Üzleti szabályok</a> · <a href="' . string_attribute( plugin_page( 'topics' ) . '&project=' . $t_project ) .
		'">Mentett témák</a></p>';
	if( $f_topic ) {
		$t_topic = as_knowledge_one(
			'SELECT query FROM mantis_plugin_attachment_search_topic WHERE id=? AND project_id=?', array( $f_topic, $t_project )
		);
		if( !$t_topic ) {
			access_denied();
		}
		$f_query = gpc_get_string( 'query', $t_topic['query'] );
		$t_refs = as_knowledge_query(
			"SELECT kind,object_id FROM mantis_plugin_attachment_search_topic_ref WHERE topic_id=? AND decision='dismiss'", array( $f_topic )
		);
		while( $t_ref = db_fetch_array( $t_refs ) ) {
			$t_dismissed[$t_ref['kind'] . ':' . $t_ref['object_id']] = true;
		}
	}
} elseif( $f_topic ) {
	access_denied();
}
$f_limit = gpc_get_int( 'limit', 10 );
$f_limit = max( 3, min( 100, $f_limit ) );
?>
<div>
<form id="query" method="post" action="<?php echo plugin_page( 'attachment_search' ); ?>">
	<input type="hidden" name="project" value="<?php echo $t_project; ?>" />
	<input type="hidden" name="topic" value="<?php echo $f_topic; ?>" />
	<input type="hidden" name="seed" value="<?php echo $f_seed; ?>" />
	<div>
	<label for="query"><a href="https://www.postgresql.org/docs/12/textsearch-controls.html#TEXTSEARCH-PARSING-QUERIES">websearch_to_tsquery</a></label>
	<input type="text" id="query" name="query" size="80" value="<?php echo htmlspecialchars( $f_query, ENT_QUOTES, 'UTF-8' ); ?>" />
	<label for="limit">limit</label>
	<input id="limit" name="limit" type="number" max="100" min="3" step="1" value="<?php echo (int)$f_limit; ?>" />
	</div>
	<div>
	<input type="submit" value="<?php echo plugin_lang_get( 'search' ); ?>" />
	</div>
</form>
</div>
<?php
if( $f_query ) {
	$t_rows = $P->do_query( $f_query, $f_limit, $f_seed, $t_dismissed, $t_project );
	if( !is_array( $t_rows ) || count( $t_rows ) === 0 ) {
		echo '<p>Nincs találat.</p>';
	} else {
		echo "<table><thead><tr><th>ID</th><th>Tipus</th><th>Talalat</th></tr></thead>\n<tbody>";
		foreach( $t_rows as $t_row ) {
			$t_typ = (string)$t_row['typ'];
			$t_bug_id = (int)$t_row['bug_id'];
			$t_id = (int)$t_row['id'];

			$t_headline = str_replace(
				array( '[[[HL]]]', '[[[/HL]]]' ),
				array( '<b>', '</b>' ),
				htmlspecialchars( (string)$t_row['headline'], ENT_QUOTES, 'UTF-8' )
			);
			$t_url = as_source_url( $t_typ, $t_bug_id, $t_id );
			$t_label = $t_typ === 'P' ? 'P#' . $t_id : (string)$t_bug_id;
			echo '<tr><td><a target="_blank" href="' . htmlspecialchars( $t_url, ENT_QUOTES, 'UTF-8' ) . '">'
				. htmlspecialchars( $t_label, ENT_QUOTES, 'UTF-8' )
				. '</a></td><td>' . htmlspecialchars( $t_typ . ':' . $t_id, ENT_QUOTES, 'UTF-8' )
				. '</td><td><p>' . $t_headline . '</p></td></tr>' . "\n";
		}
		echo "</tbody></table>\n";
	}
}
layout_page_end();
