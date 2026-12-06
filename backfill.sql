-- Safe to rerun after install. Triggers handle subsequent changes.
-- psql executes each batch in its own transaction.
SELECT format('SELECT attachmentsearch.capture_native(id,NULL,NULL) FROM public.mantis_bug_table WHERE id BETWEEN %s AND %s ORDER BY id;', lo,lo+199)
FROM generate_series(0,(SELECT coalesce(max(id),0) FROM public.mantis_bug_table),200) lo
\gexec
