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

if ( access_get_project_level() < UPDATER ) {
    return;
}

compress_enable();
html_robots_noindex();

layout_page_header_begin( plugin_lang_get( 'attachment_search' ) );
layout_page_header_end();

layout_page_begin( __FILE__ );

$f_query = gpc_get_string( 'query', '' );
$f_limit = gpc_get_int( 'limit', 10 );
$f_limit = max( 3, min( 100, $f_limit ) );
?>
<div>
<form id="query" method="post" action="<?php echo plugin_page( 'attachment_search' ); ?>">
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
	$t_rows = $P->do_query( $f_query, $f_limit );
	if( !is_array( $t_rows ) || count( $t_rows ) === 0 ) {
		echo '<p>Nincs találat.</p>';
	} else {
		echo "<table><thead><tr><th>ID</th><th>Tipus</th><th>Talalat</th></tr></thead>\n<tbody>";
		foreach( $t_rows as $t_row ) {
			$t_typ = (string)$t_row['typ'];
			$t_bug_id = (int)$t_row['bug_id'];
			$t_id = (int)$t_row['id'];

			# Do not leak snippets or links across project boundaries. Parts
			# imported without a bug are visible only to the configured level.
			if( $t_bug_id > 0 ) {
				if( !bug_exists( $t_bug_id ) || !access_has_bug_level( config_get( 'view_bug_threshold' ), $t_bug_id ) ) {
					continue;
				}
			} elseif( !access_has_global_level( (int)plugin_config_get( 'standalone_threshold', ADMINISTRATOR ) ) ) {
				continue;
			}

			$t_headline = str_replace(
				array( '[[[HL]]]', '[[[/HL]]]' ),
				array( '<b>', '</b>' ),
				htmlspecialchars( (string)$t_row['headline'], ENT_QUOTES, 'UTF-8' )
			);
			if( $t_typ === 'P' ) {
				$t_url = plugin_page( 'part' ) . '&id=' . $t_id;
				$t_label = 'P#' . $t_id;
			} else {
				$t_frag = '';
				switch( $t_typ ) {
					case 'F': $t_frag = '#f' . $t_id; break;
					case 'N': $t_frag = '#c' . $t_id; break;
				}
				$t_url = 'view.php?id=' . $t_bug_id . $t_frag;
				$t_label = (string)$t_bug_id;
			}
			echo '<tr><td><a target="_blank" href="' . htmlspecialchars( $t_url, ENT_QUOTES, 'UTF-8' ) . '">'
				. htmlspecialchars( $t_label, ENT_QUOTES, 'UTF-8' )
				. '</a></td><td>' . htmlspecialchars( $t_typ, ENT_QUOTES, 'UTF-8' )
				. '</td><td><p>' . $t_headline . '</p></td></tr>' . "\n";
		}
		echo "</tbody></table>\n";
	}
}
layout_page_end();
