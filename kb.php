<?php
require_api('access_api.php');
require_api('authentication_api.php');
require_api('bug_api.php');
require_api('bugnote_api.php');
require_api('file_api.php');
require_api('project_api.php');
require_api('user_api.php');
require_api('print_api.php');
require_api('form_api.php');

function kb_h($value) {
	return htmlspecialchars((string)$value, ENT_QUOTES | ENT_SUBSTITUTE, 'UTF-8');
}

function kb_url($page, $params = array()) {
	return plugin_page($page) . ($params ? '&' . http_build_query($params) : '');
}

function kb_link($page, $params, $label) {
	return '<a href="' . kb_h(kb_url($page, $params)) . '">' . kb_h($label) . '</a>';
}

// Placeholder order belongs to each query, including queries nested in result rendering.
function kb_query($sql, $args = array()) {
	if ($args) { db_param_push(); }
	$sql = preg_replace_callback('/\?/', function () { return db_param(); }, $sql);
	return db_query($sql, $args);
}

function kb_one($sql, $args = array()) {
	$result = kb_query($sql, $args);
	return db_fetch_array($result);
}

function kb_deny() {
	access_denied();
	exit;
}

function kb_project($id, $review = false) {
	$id = (int)$id;
	if ($id <= 0 || !project_exists($id) ||
		!access_has_project_level(plugin_config_get($review ? 'review_threshold' : 'read_threshold', null, false, null, $id), $id)) {
		kb_deny();
	}
	return $id;
}

function kb_visible($e) {
	if (!$e || !project_exists($e['project_id']) ||
		!access_has_project_level(plugin_config_get('read_threshold', null, false, null, $e['project_id']), $e['project_id'])) {
		return false;
	}
	if ($e['kind'] === 'eml') {
		return true;
	}
	$bug = (int)$e['bug_id'];
	if (!bug_exists($bug) || (int)bug_get_field($bug, 'project_id') !== (int)$e['project_id']
		|| !access_has_bug_level(config_get('view_bug_threshold', null, null, $e['project_id']), $bug)) {
		return false;
	}
	$id = (int)$e['object_id'];
	if (isset($e['id']) && !kb_historic_visibility($e)) { return false; }
	if ($e['kind'] === 'issue') {
		return true;
	}
	if ($e['kind'] === 'note') {
		return bugnote_exists($id) && (int)bugnote_get_field($id, 'bug_id') === $bug
			&& access_has_bugnote_level(config_get('view_bug_threshold', null, null, $e['project_id']), $id);
	}
	if ($e['kind'] !== 'file') {
		return false;
	}
	$f = kb_one('SELECT user_id, bugnote_id FROM ' . db_get_table('bug_file') . ' WHERE id=? AND bug_id=?', array($id,$bug));
	if (!$f || !file_can_download_bug_attachments($bug, $f['user_id'])) {
		return false;
	}
	$n = (int)$f['bugnote_id'];
	return !$n || (bugnote_exists($n) && (int)bugnote_get_field($n,'bug_id') === $bug
		&& access_has_bugnote_level(config_get('view_bug_threshold', null, null, $e['project_id']), $n)
		&& file_can_download_bugnote_attachments($n,$f['user_id'],$bug));
}

function kb_evidence($id) {
	$e = kb_one('SELECT * FROM attachmentsearch.detail WHERE id=?', array((int)$id));
	if (!kb_visible($e)) { kb_deny(); }
	return $e;
}

function kb_start($title, $project) {
	layout_page_header_begin($title);
	layout_page_header_end();
	layout_page_begin(__FILE__);
	echo '<main class="container-fluid"><h1>' . kb_h($title) . '</h1><p>';
	echo kb_link('attachment_search',array('project'=>$project),'Keresés') . ' · ';
	echo kb_link('rules',array('project'=>$project),'Szabályok és döntések');
	echo '</p>';
}
function kb_end() {
	echo '</main>';
	layout_page_end();
}

function kb_form($page,$project,$post=false) {
	// Mantis dispatches via the page query parameter. A GET form must include it.
	echo '<form method="' . ($post?'post':'get') . '" action="' . kb_h(kb_url($page)) . '">';
	if (!$post) { echo '<input type="hidden" name="page" value="AttachmentSearch/' . kb_h($page) . '">'; }
	echo '<input type="hidden" name="project" value="' . (int)$project . '">';
	if ($post) { echo form_security_field('attachmentsearch_'.$page); }
}
function kb_post($page) {
	if ($_SERVER['REQUEST_METHOD'] !== 'POST') { kb_deny(); }
	form_security_validate('attachmentsearch_'.$page);
	form_security_purge('attachmentsearch_'.$page);
}
function kb_field($label,$name,$value='',$type='text') {
	echo '<label>' . kb_h($label) . ' <input type="' . kb_h($type) . '" name="' . kb_h($name)
		. '" value="' . kb_h($value) . '"></label> ';
}
function kb_required($key) {
	$value=trim(gpc_get_string($key,''));
	if ($value==='') { throw new RuntimeException('Hiányzó mező: '.$key); }
	return $value;
}
function kb_date($value) {
	$d=DateTimeImmutable::createFromFormat('!Y-m-d',$value);
	if (!$d || $d->format('Y-m-d')!==$value) { throw new RuntimeException('Érvénytelen dátum'); }
	return $value;
}

function kb_historic_visibility($e) {
	// Keep the permissions that applied when the revision was observed.
	$data=json_decode($e['visibility']??'',true);
	if (!is_array($data)) {
		return access_has_project_level(MANAGER,$e['project_id']);
	}
	foreach (array('issue'=>'private_bug_threshold','note'=>'private_bugnote_threshold') as $kind=>$threshold) {
		$source=$data[$kind]??null;
		if ($source && (int)$source['view_state']===VS_PRIVATE &&
			(int)$source['reporter_id']!==auth_get_current_user_id() &&
			!access_has_project_level(config_get($threshold,null,null,$e['project_id']),$e['project_id'])) {
			return false;
		}
	}
	return true;
}
