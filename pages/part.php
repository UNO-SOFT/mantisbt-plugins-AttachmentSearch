<?php

if ( !defined( 'MANTIS_DIR' ) ) {
	define( 'MANTIS_DIR', dirname(__FILE__) . '/../../..' );
}
if ( !defined( 'MANTIS_CORE' ) ) {
	define( 'MANTIS_CORE', MANTIS_DIR . '/core' );
}

require_once( MANTIS_DIR . '/core.php' );
require_once( MANTIS_CORE . '/plugin_api.php' );
require_api( 'authentication_api.php' );
require_api( 'access_api.php' );
require_api( 'gpc_api.php' );
require_api( 'string_api.php' );

auth_ensure_user_authenticated();

if( !db_table_exists( 'mantis_plugin_attachment_search_part' ) ) {
	access_denied();
}

$f_id = gpc_get_int( 'id', 0 );
$t_row = false;
if( $f_id > 0 ) {
	$t_result = db_query(
		'SELECT P.*, S.source_kind, S.title AS source_title, S.file_id
		   FROM mantis_plugin_attachment_search_part P
		   INNER JOIN mantis_plugin_attachment_search_source S ON S.source_key = P.source_key
		  WHERE P.id = ' . db_param(),
		array( $f_id )
	);
	if( $t_result ) {
		$t_row = db_fetch_array( $t_result );
	}
}
if( !$t_row ) {
	access_denied();
}

$t_bug_id = (int)$t_row['bug_id'];
if( $t_bug_id > 0 ) {
	access_ensure_bug_level( config_get( 'view_bug_threshold' ), $t_bug_id );
} else {
	access_ensure_global_level( (int)plugin_config_get( 'standalone_threshold', ADMINISTRATOR ) );
}

$t_title = $t_row['title'] !== '' ? $t_row['title'] : $t_row['locator'];
layout_page_header_begin( $t_title );
layout_page_header_end();
layout_page_begin( __FILE__ );

$t_raw_url = plugin_page( 'part_raw' ) . '&id=' . $f_id;
?>
<div class="col-md-12 col-xs-12">
<h3><?php echo htmlspecialchars( $t_title, ENT_QUOTES, 'UTF-8' ); ?>
	<small><?php echo htmlspecialchars( $t_row['locator'], ENT_QUOTES, 'UTF-8' ); ?></small></h3>
<dl class="dl-horizontal">
<?php if( $t_bug_id > 0 ) { ?>
	<dt>Bug</dt><dd><a href="view.php?id=<?php echo $t_bug_id; ?>"><?php echo $t_bug_id; ?></a></dd>
<?php } ?>
	<dt>Source</dt><dd><?php echo htmlspecialchars( $t_row['source_kind'], ENT_QUOTES, 'UTF-8' ); ?>
<?php if( $t_row['source_title'] !== '' ) { ?>
		– <?php echo htmlspecialchars( $t_row['source_title'], ENT_QUOTES, 'UTF-8' ); ?>
<?php } ?></dd>
<?php if( $t_row['source_date'] !== '' ) { ?>
	<dt>Date</dt><dd><?php echo htmlspecialchars( $t_row['source_date'], ENT_QUOTES, 'UTF-8' ); ?></dd>
<?php } ?>
<?php if( $t_row['media'] !== '' ) { ?>
	<dt>Media</dt><dd><?php echo htmlspecialchars( $t_row['media'], ENT_QUOTES, 'UTF-8' ); ?></dd>
<?php } ?>
	<dt>Status</dt><dd><?php echo htmlspecialchars( $t_row['status'], ENT_QUOTES, 'UTF-8' ); ?>
		<a href="<?php echo htmlspecialchars( $t_raw_url, ENT_QUOTES, 'UTF-8' ); ?>">download raw</a></dd>
<?php if( $t_row['status'] !== 'ok' && $t_row['error'] !== '' ) { ?>
	<dt>Error</dt><dd><?php echo htmlspecialchars( $t_row['error'], ENT_QUOTES, 'UTF-8' ); ?></dd>
<?php } ?>
<?php if( (int)$t_row['file_id'] > 0 ) { ?>
	<dt>Attachment</dt><dd><a href="file_download.php?file_id=<?php echo (int)$t_row['file_id']; ?>&amp;type=bug">original file</a></dd>
<?php } ?>
</dl>
<?php
$t_headers = json_decode( (string)$t_row['headers'], true );
if( is_array( $t_headers ) && count( $t_headers ) > 0 ) {
	echo '<h4>Headers</h4><pre>';
	foreach( $t_headers as $t_name => $t_value ) {
		echo htmlspecialchars( $t_name . ': ' . $t_value, ENT_QUOTES, 'UTF-8' ) . "\n";
	}
	echo '</pre>';
}
?>
<h4>Text</h4>
<pre style="white-space: pre-wrap;"><?php echo htmlspecialchars( (string)$t_row['body'], ENT_QUOTES, 'UTF-8' ); ?></pre>
</div>
<?php
layout_page_end();
