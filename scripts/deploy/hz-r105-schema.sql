-- HZ R105 predecessor and the only supported successor schema (0285).
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout='8000ms';
SET LOCAL lock_timeout='1000ms';
SET LOCAL idle_in_transaction_session_timeout='15s';
WITH t AS (SELECT to_regclass('public.progressive_publication_rechecks') AS rel),
journal AS (SELECT created_at::text AS stamp,hash FROM drizzle.__drizzle_migrations
  WHERE created_at>=1797879600000 ORDER BY created_at LIMIT 10),
prerequisites AS (SELECT unnest(ARRAY['field_render_cache_path_job_idx',
      'progressive_cfd_units_unresolved_precise_idx',
      'progressive_remote_reports_result_payload_hash_idx',
      'progressive_worker_archive_reclaims_completed_owner_idx',
      'progressive_worker_hub_archive_candidates_idx',
      'progressive_worker_reports_result_payload_hash_idx',
      'remote_asset_references_cached_path_job_idx',
      'remote_asset_references_local_path_job_idx',
      'result_attempts_archive_manifest_idx',
      'result_attempts_precise_candidate_idx',
      'result_media_path_job_idx',
      'sim_jobs_closed_progressive_first_attempt_idx',
      'sim_jobs_recent_media_ingestion_idx',
      'solver_evidence_artifacts_engine_job_idx',
      'solver_evidence_artifacts_path_job_idx',
      'solver_evidence_artifacts_sim_job_idx']) AS name),
indexes AS (SELECT c.relname, i.indisvalid AND i.indisready AND i.indislive AS usable,
    q.name IS NOT NULL AS prerequisite, pg_get_indexdef(c.oid) AS definition
  FROM pg_class c JOIN pg_index i ON i.indexrelid=c.oid
  LEFT JOIN prerequisites q ON q.name=c.relname
  WHERE c.relnamespace='public'::regnamespace AND
    (q.name IS NOT NULL OR i.indrelid=(SELECT rel FROM t) OR c.relname='progressive_publication_rechecks_due')),
funcs AS (SELECT p.proname, encode(sha256(convert_to(p.prosrc,'UTF8')),'hex') AS digest,
    p.pronargs=0 AND p.prorettype='trigger'::regtype AND NOT p.prosecdef
    AND p.proconfig=ARRAY['search_path=pg_catalog, public, pg_temp'] AND l.lanname='plpgsql' AS shape
  FROM pg_proc p JOIN pg_language l ON p.prolang=l.oid
  WHERE p.pronamespace='public'::regnamespace AND p.proname IN
    ('enqueue_progressive_publication_recheck','finish_progressive_publication_recheck')),
triggers AS (SELECT g.tgname AS name, c.relname AS relation, g.tgtype::int AS kind, p.proname AS fn,
    g.tgenabled='O' AND NOT g.tgdeferrable AND g.tgoldtable IS NULL AND g.tgnewtable IS NULL AND g.tgqual IS NULL AND p.pronamespace='public'::regnamespace AND
      g.tgnargs=0 AND NOT g.tgisinternal AS valid,
    ARRAY(SELECT a.attname FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum=ANY(g.tgattr) ORDER BY a.attname) AS attrs
  FROM pg_trigger g JOIN pg_class c ON c.oid=g.tgrelid JOIN pg_proc p ON p.oid=g.tgfoid
  WHERE c.relnamespace='public'::regnamespace AND
    (g.tgname IN ('publication_recheck_proved','publication_recheck_revoked','progressive_selected_publication_recheck')
     OR p.proname IN ('enqueue_progressive_publication_recheck','finish_progressive_publication_recheck'))),
cols AS (SELECT a.attname AS name, format_type(a.atttypid,a.atttypmod) AS type, a.attnotnull AS required,
    pg_get_expr(d.adbin,d.adrelid) AS default_expr, a.attnum AS pos
  FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
  WHERE a.attrelid=(SELECT rel FROM t) AND a.attnum>0 AND NOT a.attisdropped),
rules AS (SELECT con.contype AS kind, pg_get_constraintdef(con.oid) AS definition, con.convalidated AS valid
  FROM pg_constraint con WHERE con.conrelid=(SELECT rel FROM t) AND con.contype IN ('p','f','c','u','x'))
SELECT json_build_object(
 'readOnly', current_setting('transaction_read_only'),
 'journal',(SELECT json_agg(json_build_array(stamp,hash) ORDER BY stamp) FROM journal),
 'indexBuilds',(SELECT count(*) FROM pg_stat_progress_create_index WHERE datname=current_database()),
 'legacyColumns',(SELECT count(*) FROM pg_attribute WHERE attrelid IN
    ('public.progressive_worker_reports'::regclass,'public.progressive_remote_reports'::regclass)
    AND attname='result_payload_hash' AND NOT attisdropped),
 'indexes',(SELECT json_agg(indexes ORDER BY relname) FROM indexes),
 'relation',(SELECT rel IS NOT NULL FROM t),
 'functions',coalesce((SELECT json_agg(funcs ORDER BY proname) FROM funcs),'[]'),
 'triggers',coalesce((SELECT json_agg(triggers ORDER BY name) FROM triggers),'[]'),
 'columns',coalesce((SELECT json_agg(cols ORDER BY pos) FROM cols),'[]'),
 'rules',coalesce((SELECT json_agg(rules ORDER BY definition) FROM rules),'[]'));
COMMIT;
