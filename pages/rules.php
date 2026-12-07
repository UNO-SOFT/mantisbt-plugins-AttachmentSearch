<?php

require_once( dirname( __DIR__ ) . '/core/knowledge_api.php' );
auth_ensure_user_authenticated();
if( !as_knowledge_ready() ) {
	access_denied();
}
$t_project = as_project();
$t_review = access_has_project_level( plugin_config_get( 'review_threshold', MANAGER, false, null, $t_project ), $t_project );
$f_customer = gpc_get_string( 'customer', '' );
$f_date = gpc_get_string( 'date', date( 'Y-m-d' ) );
$f_history = gpc_get_bool( 'history', false );
$f_wiki = gpc_get_bool( 'wiki', false );
$f_decision = gpc_get_string( 'decision', '' );
$t_error = '';

try {
	as_date( $f_date );
	if( $_SERVER['REQUEST_METHOD'] === 'POST' ) {
		form_security_validate( 'attachment_search_rule' );
		if( gpc_get_string( 'action' ) === 'comment' ) {
			$f_rule = gpc_get_int( 'rule' );
			$t_rule = as_knowledge_one(
				'SELECT id FROM mantis_plugin_attachment_search_rule WHERE id=? AND project_id=?', array( $f_rule, $t_project )
			);
			if( !$t_rule || !as_citations( $f_rule, $t_project ) ) {
				access_denied();
			}
			$t_comment = trim( gpc_get_string( 'comment' ) );
			if( $t_comment === '' ) {
				throw new InvalidArgumentException( 'A hozzászólás üres.' );
			}
			as_knowledge_query(
				'INSERT INTO mantis_plugin_attachment_search_comment(rule_id,author,body) VALUES(?,?,?)',
				array( $f_rule, auth_get_current_user_id(), $t_comment )
			);
		} else {
			as_project( true );
			as_approve( $t_project, $f_decision );
		}
		form_security_purge( 'attachment_search_rule' );
		print_header_redirect( plugin_page( 'rules' ) . '&project=' . $t_project );
	}
} catch( InvalidArgumentException $t_exception ) {
	$t_error = $t_exception->getMessage();
	$f_wiki = false;
}

$t_url = plugin_page( 'rules' ) . '&project=' . $t_project;
$t_rows = false;
if( $t_error === '' ) {
	$t_filter = $f_history && !$f_wiki ? '' : "WHERE rank = 1 AND state = 'applies'";
	$t_rows = as_knowledge_query(
		"WITH ranked AS (
		    SELECT r.*, row_number() OVER (PARTITION BY customer,rule_key,scope ORDER BY valid_from DESC,id DESC) AS rank
		      FROM mantis_plugin_attachment_search_rule r
		     WHERE project_id=? AND valid_from<=? AND (? = '' OR customer=?)
		 )
		 SELECT * FROM ranked $t_filter ORDER BY customer,rule_key,scope,valid_from DESC,id DESC",
		array( $t_project, $f_date, $f_customer, $f_customer )
	);
}

if( $f_wiki ) {
	header( 'Content-Type: text/plain; charset=UTF-8' );
	header( 'Content-Disposition: attachment; filename="szabalyok.txt"' );
	echo "====== Üzleti szabályok ======\n\n$f_date\n";
} else {
	html_robots_noindex();
	layout_page_header_begin( 'Üzleti szabályok' );
	layout_page_header_end();
	layout_page_begin( __FILE__ );
	?>
	<h2>Üzleti szabályok</h2>
	<form method="get" action="<?php echo string_attribute( $t_url ); ?>">
		<input type="hidden" name="page" value="AttachmentSearch/rules"/>
		<input type="hidden" name="project" value="<?php echo $t_project; ?>"/>
		<label>Biztosító <input name="customer" value="<?php echo string_attribute( $f_customer ); ?>"/></label>
		<label>Hatálynap <input name="date" type="date" value="<?php echo string_attribute( $f_date ); ?>"/></label>
		<label><input name="history" type="checkbox" value="1"<?php echo $f_history ? ' checked' : ''; ?>/> Előzmények</label>
		<button type="submit">Lekérés</button> <button type="submit" name="wiki" value="1">DokuWiki-export</button>
	</form>
	<?php
	if( $t_error !== '' ) {
		echo '<p class="alert alert-warning">' . string_html_specialchars( $t_error ) . '</p>';
	}
}
while( $t_rows && ( $t_rule = db_fetch_array( $t_rows ) ) ) {
	$t_refs = as_citations( $t_rule['id'], $t_project );
	if( !$t_refs ) {
		continue;
	}
	$t_title = implode( ' · ', array( $t_rule['customer'], $t_rule['rule_key'], $t_rule['scope'], $t_rule['valid_from'] ) );
	if( $f_wiki ) {
		echo "\n" . as_wiki_literal( $t_title ) . "\n\n" . as_wiki_literal( $t_rule['wording'] ) . "\n";
	} else {
		echo '<h3>' . string_html_specialchars( $t_title ) . '</h3><p>' . string_html_specialchars(
			$t_rule['state'] . ' · ' . $t_rule['decision_date'] . ' · ' . user_get_name( $t_rule['reviewer'] )
		) . '</p><p>' . nl2br( string_html_specialchars( $t_rule['wording'] ) ) . '</p><ul>';
	}
	foreach( $t_refs as $t_ref ) {
		$t_link = plugin_page( 'citation' ) . '&project=' . $t_project . '&rule=' . (int)$t_rule['id'] .
			'&position=' . (int)$t_ref['position'];
		if( $f_wiki ) {
			$t_link = rtrim( config_get_global( 'path' ), '/' ) . '/plugin.php?' . parse_url( $t_link, PHP_URL_QUERY );
			echo '  * [[' . $t_link . '|Forrás]] ' . as_wiki_literal( $t_ref['quote'] ) . "\n";
		} else {
			echo '<li><a href="' . string_attribute( $t_link ) . '">Forrás</a> ' . string_html_specialchars( $t_ref['quote'] ) . '</li>';
		}
	}
	if( $f_wiki ) {
		continue;
	}
	echo '</ul>';
	$t_comments = as_knowledge_query(
		'SELECT * FROM mantis_plugin_attachment_search_comment WHERE rule_id=? ORDER BY id', array( $t_rule['id'] )
	);
	while( $t_comment = db_fetch_array( $t_comments ) ) {
		echo '<p>' . string_html_specialchars( user_get_name( $t_comment['author'] ) . ' · ' . $t_comment['body'] ) . '</p>';
	}
	?>
	<form method="post" action="<?php echo string_attribute( $t_url ); ?>">
		<?php echo form_security_field( 'attachment_search_rule' ); ?>
		<input type="hidden" name="action" value="comment"/>
		<input type="hidden" name="rule" value="<?php echo (int)$t_rule['id']; ?>"/>
		<label>Hozzászólás <input name="comment" required/></label> <button type="submit">Hozzáadás</button>
	</form>
	<?php
}

if( $f_wiki ) {
	exit;
}
if( $t_review ) {
	if( $f_decision === '' ) {
		$f_decision = json_encode( array(
			'customer' => $f_customer, 'key' => '', 'scope' => '', 'valid_from' => $f_date, 'decision_date' => $f_date,
			'state' => 'applies', 'wording' => '',
			'citations' => array( array( 'kind' => 'P', 'bug_id' => 0, 'object_id' => 0, 'quote' => '' ) ),
		), JSON_PRETTY_PRINT | JSON_UNESCAPED_UNICODE );
	}
	?>
	<h3>Döntés jóváhagyása</h3>
	<form method="post" action="<?php echo string_attribute( $t_url ); ?>">
		<?php echo form_security_field( 'attachment_search_rule' ); ?>
		<input type="hidden" name="action" value="approve"/>
		<textarea name="decision" aria-label="Döntés JSON" rows="12" cols="72"><?php echo string_html_specialchars( $f_decision ); ?></textarea>
		<button type="submit">Jóváhagyás</button>
	</form>
	<?php
}
layout_page_end();
