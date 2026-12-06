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

auth_ensure_user_authenticated();

if( !db_table_exists( 'mantis_plugin_attachment_search_blob' ) ) {
	access_denied();
}

$f_id = gpc_get_int( 'id', 0 );
$t_row = false;
if( $f_id > 0 ) {
	$t_result = db_query(
		'SELECT P.title, P.media, P.bug_id, B.bytes
		   FROM mantis_plugin_attachment_search_part P
		   INNER JOIN mantis_plugin_attachment_search_blob B ON B.hash = P.blob_hash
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

$t_name = basename( (string)$t_row['title'] );
if( $t_name === '' || $t_name === '.' || $t_name === '..' ) {
	$t_name = 'part';
}
$t_name = str_replace( array( '"', "\r", "\n" ), '_', $t_name );
$t_media = $t_row['media'] !== '' ? $t_row['media'] : 'application/octet-stream';
$t_bytes = (string)$t_row['bytes'];

header( 'Content-Type: ' . $t_media );
header( 'Content-Disposition: attachment; filename="' . $t_name . '"' );
header( 'X-Content-Type-Options: nosniff' );
header( 'Content-Length: ' . strlen( $t_bytes ) );
echo $t_bytes;
exit;
