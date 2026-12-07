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

require_once( dirname( __DIR__ ) . '/core/source_api.php' );

auth_ensure_user_authenticated();

if( !as_table_readable( 'mantis_plugin_attachment_search_part' ) ||
	!as_table_readable( 'mantis_plugin_attachment_search_source' ) ||
	!as_table_readable( 'mantis_plugin_attachment_search_blob' ) ) {
	access_denied();
}

$f_id = gpc_get_int( 'id', 0 );
$t_row = as_get_part( $f_id );
$t_bug_id = (int)( $t_row['bug_id'] ?? 0 );
if( !as_can_read_result( 'P', $t_bug_id, $f_id, $t_row ) ) {
	access_denied();
}

$t_name = basename( (string)$t_row['title'] );
if( $t_name === '' || $t_name === '.' || $t_name === '..' ) {
	$t_name = 'part';
}
$t_name = preg_replace( '/[[:cntrl:]]/', '_', str_replace( array( '"', '\\', ';' ), '_', $t_name ) );
$t_source = gpc_get_bool( 'source', false );
db_param_push();
$t_result = db_query( "SELECT encode(bytes, 'base64') AS data FROM mantis_plugin_attachment_search_blob
	WHERE hash = " . db_param(), array( $t_source ? $t_row['message_hash'] : $t_row['blob_hash'] ) );
$t_blob = db_fetch_array( $t_result );
if( !$t_blob ) {
	access_denied();
}
$t_bytes = base64_decode( $t_blob['data'] );
if( $t_source ) {
	$t_name = 'original.eml';
}

$t_media = $t_source ? 'message/rfc822' : strtolower( trim( explode( ';', $t_row['media'], 2 )[0] ) );
if( !preg_match( '~^(?:application|audio|image|message|text|video)/[a-z0-9][a-z0-9.+_-]*$~D', $t_media ) ) {
	$t_media = 'application/octet-stream';
}
header( 'Content-Type: ' . $t_media );
header( "Content-Disposition: attachment; filename=\"part\"; filename*=UTF-8''" . rawurlencode( $t_name ) );
header( 'X-Content-Type-Options: nosniff' );
header( 'Content-Length: ' . strlen( $t_bytes ) );
echo $t_bytes;
exit;
