<?php

require_once( dirname( __DIR__ ) . '/core/knowledge_api.php' );
auth_ensure_user_authenticated();
$t_project = as_project();
$f_rule = gpc_get_int( 'rule' );
$f_position = gpc_get_int( 'position' );
$t_rule = as_knowledge_one(
	'SELECT id FROM mantis_plugin_attachment_search_rule WHERE id=? AND project_id=?', array( $f_rule, $t_project )
);
$t_citation = false;
if( $t_rule ) {
	foreach( as_citations( $f_rule, $t_project ) as $t_ref ) {
		if( (int)$t_ref['position'] === $f_position ) {
			$t_citation = $t_ref;
			break;
		}
	}
}
if( !$t_citation ) {
	access_denied();
}
$t_url = as_source_url( $t_citation['kind'], $t_citation['bug_id'], $t_citation['object_id'] );
layout_page_header_begin( 'Jóváhagyott forrás' );
layout_page_header_end();
layout_page_begin( __FILE__ );
?>
<h3>Jóváhagyott forrás</h3>
<p><a href="<?php echo string_attribute( $t_url ); ?>">Forrás megnyitása</a></p>
<blockquote><?php echo string_html_specialchars( $t_citation['quote'] ); ?></blockquote>
<pre style="white-space: pre-wrap;"><?php echo string_html_specialchars( $t_citation['captured_body'] ); ?></pre>
<?php
layout_page_end();
