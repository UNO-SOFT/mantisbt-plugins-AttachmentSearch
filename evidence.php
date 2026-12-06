<?php
require_once(dirname(__DIR__).'/core/kb.php');
auth_ensure_user_authenticated();
$e = kb_evidence(gpc_get_int('id'));
$download = gpc_get_string('download','');
if ($download === 'part' || $download === 'source') {
	if ($download==='source' && $e['kind']==='note' &&
		!access_has_bug_level(config_get('time_tracking_view_threshold',null,null,$e['project_id']),$e['bug_id'])) {
		kb_deny();
	}
	if ($download==='source' && $e['kind']==='file') {
		$row=kb_one("SELECT encode(p.bytes,'base64') AS data,e.title FROM attachmentsearch.evidence e
			JOIN attachmentsearch.payload p ON p.hash=e.raw_hash WHERE e.revision_id=? AND e.locator=?",
			array($e['revision_id'],'file.'.$e['object_id']));
		if (!$row) {
			$row=kb_one("SELECT encode(p.bytes,'base64') AS data,s.source_key AS title FROM attachmentsearch.revision r
				JOIN attachmentsearch.payload p ON p.hash=r.raw_hash JOIN attachmentsearch.source s ON s.id=r.source_id WHERE r.id=?",
				array($e['revision_id']));
		}
		$name=$row['title'];
	} else {
		$sql = $download === 'part'
			? "SELECT encode(p.bytes,'base64') AS data FROM attachmentsearch.evidence e JOIN attachmentsearch.payload p ON p.hash=e.raw_hash WHERE e.id=?"
			: "SELECT encode(p.bytes,'base64') AS data FROM attachmentsearch.revision r JOIN attachmentsearch.payload p ON p.hash=r.raw_hash WHERE r.id=?";
		$row=kb_one($sql,array($download==='part'?$e['id']:$e['revision_id']));
		$name=$download==='part'?$e['title']:($e['kind']==='eml'?basename($e['source_key']):'source.json');
	}
	header('Content-Type: application/octet-stream');
	header('Content-Disposition: attachment; filename="evidence"; filename*=UTF-8\'\''.rawurlencode($name));
	header('X-Content-Type-Options: nosniff');
	echo base64_decode($row['data']);
	return;
}
kb_start('Forrás E'.$e['id'],$e['project_id']);
echo '<h2>'.kb_h($e['title']).'</h2><p>'.kb_h($e['source_key'].' · '.$e['locator'].' · '.$e['source_date'].' · '.$e['status']).'</p>';
if ($e['bug_id']) {
	$href='view.php?id='.(int)$e['bug_id'];
	if ($e['kind']==='note') { $href.='#c'.(int)$e['object_id']; }
	if ($e['kind']==='file') { $href.='#f'.(int)$e['object_id']; }
	echo '<a href="'.kb_h($href).'">Mantis #'.(int)$e['bug_id'].'</a> · ';
}
foreach (array('part'=>'Eredeti rész','source'=>'Teljes forrás') as $k=>$label) {
	echo kb_link('evidence',array('id'=>$e['id'],'download'=>$k),$label).' ';
}
echo '<pre>'.kb_h($e['body']).'</pre><h2>Forrásváltozatok és részek</h2><ul>';
$rows=kb_query('SELECT * FROM attachmentsearch.detail WHERE source_id=? ORDER BY revision_id DESC,id',array($e['source_id']));
while ($p=db_fetch_array($rows)) {
	if (!kb_visible($p)) { continue; }
	echo '<li>'.kb_link('evidence',array('id'=>$p['id']),$p['observed_at'].' · '.$p['locator'].' · '.$p['title']).'</li>';
}
echo '</ul>';
kb_end();
