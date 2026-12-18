-- Migration 0261: populated installations explicitly run
-- scripts/deploy/prepare-terminal-rank-reference-indexes.ts --apply first.
-- Online preparation uses a reserved autocommit session and CONCURRENTLY;
-- each build scans its heap twice. Never run that work in a migration.
-- Existing public indexes are inspected without write-blocking table locks.
-- Empty LIKE heaps compile the identical key/predicate and check immutability.
-- Compare PostgreSQL's parsed catalog definitions, not stripped SQL text.
-- Fresh empty public heaps alone may be indexed here, after a NOWAIT lock and
-- physical-size recheck. Partitioned/inherited or nonpermanent sources refuse.
-- No solver rows, migration-history rows or acceptance rules are changed here.
DO $terminal_rank_indexes$
DECLARE
  spec record;
  source_oid oid;
  catalog jsonb;
  installed jsonb;
  expected jsonb;
  pending jsonb := '[]'::jsonb;
  prior_search_path text := current_setting('search_path');
  prior_lock_timeout text := current_setting('lock_timeout');
BEGIN
  -- Conflicts with the preparer's session lock as well as another migration.
  IF NOT pg_catalog.pg_try_advisory_xact_lock(261::int,1) THEN
    RAISE EXCEPTION 'Terminal-rank 0261 index preparation or migration is already active';
  END IF;
  PERFORM set_config('search_path','pg_catalog, public',true),
    set_config('lock_timeout',CASE WHEN prior_lock_timeout::interval > interval '0'
      AND prior_lock_timeout::interval < interval '5 seconds' THEN prior_lock_timeout ELSE '5s' END,true);
  -- Preflight every contract before creating any public index.
  -- Whole inventories order by uuid_send(id) so only the partial indexes
  -- provide that order directly. Keep their exact membership predicates.
  FOR spec IN SELECT * FROM (VALUES
      ('result_media_rank_read_path_idx','result_media',$ddl$CREATE INDEX result_media_rank_read_path_idx ON public.result_media USING btree ((uuid_send(id)))
  WHERE (storage_key) ~ '(processor|%)'::text OR (engine_url) ~ '(processor|%)'::text$ddl$),
      ('solver_evidence_artifacts_rank_read_path_idx','solver_evidence_artifacts',$ddl$CREATE INDEX solver_evidence_artifacts_rank_read_path_idx ON public.solver_evidence_artifacts USING btree ((uuid_send(id)))
  WHERE (storage_key) ~ '(processor|%)'::text OR (engine_url) ~ '(processor|%)'::text OR (metadata ->> 'evidenceBase') ~ '(processor|%)'::text$ddl$),
      ('field_render_cache_rank_read_path_idx','field_render_cache',$ddl$CREATE INDEX field_render_cache_rank_read_path_idx ON public.field_render_cache USING btree ((uuid_send(id)))
  WHERE (storage_key) ~ '(processor|%)'::text OR (engine_url) ~ '(processor|%)'::text$ddl$),
      ('remote_asset_references_rank_read_path_idx','remote_asset_references',$ddl$CREATE INDEX remote_asset_references_rank_read_path_idx ON public.remote_asset_references USING btree ((uuid_send(id)))
  WHERE (local_storage_key) ~ '(processor|%)'::text OR (cached_storage_key) ~ '(processor|%)'::text
    OR (remote_download_url) ~ '(processor|%)'::text OR (remote_render_url) ~ '(processor|%)'::text$ddl$),
      ('solver_evidence_orphan_quarantines_rank_read_path_idx','solver_evidence_orphan_quarantines',$ddl$CREATE INDEX solver_evidence_orphan_quarantines_rank_read_path_idx ON public.solver_evidence_orphan_quarantines USING btree ((uuid_send(id)))
  WHERE (evidence_path) ~ '(processor|%)'::text$ddl$),
      ('solver_evidence_incomplete_quarantines_rank_read_path_idx','solver_evidence_incomplete_quarantines',$ddl$CREATE INDEX solver_evidence_incomplete_quarantines_rank_read_path_idx ON public.solver_evidence_incomplete_quarantines USING btree ((uuid_send(id)))
  WHERE (evidence_path) ~ '(processor|%)'::text$ddl$),
      ('sim_jobs_rank_registrations_idx','sim_jobs',$ddl$CREATE INDEX sim_jobs_rank_registrations_idx ON public.sim_jobs USING btree ((uuid_send(id)))
  WHERE strip_report ?| ARRAY['closedProcessorFileRead'::text, 'closedWorkingFileRead'::text, 'processorRegistered'::text]$ddl$),
      ('sim_jobs_rank_continuation_0_idx','sim_jobs',$ddl$CREATE INDEX sim_jobs_rank_continuation_0_idx ON public.sim_jobs USING btree ((CASE WHEN octet_length(request_payload #>> '{engineRequest,continue_from,engine_job_id}'::text[]) <= 36 THEN request_payload #>> '{engineRequest,continue_from,engine_job_id}'::text[] ELSE NULL::text END))
  WHERE (CASE WHEN octet_length(request_payload #>> '{engineRequest,continue_from,engine_job_id}'::text[]) <= 36 THEN request_payload #>> '{engineRequest,continue_from,engine_job_id}'::text[] ELSE NULL::text END) IS NOT NULL$ddl$),
      ('sim_jobs_rank_continuation_1_idx','sim_jobs',$ddl$CREATE INDEX sim_jobs_rank_continuation_1_idx ON public.sim_jobs USING btree ((CASE WHEN octet_length(request_payload #>> '{remoteProgressiveExecution,request,continue_from,engine_job_id}'::text[]) <= 36 THEN request_payload #>> '{remoteProgressiveExecution,request,continue_from,engine_job_id}'::text[] ELSE NULL::text END))
  WHERE (CASE WHEN octet_length(request_payload #>> '{remoteProgressiveExecution,request,continue_from,engine_job_id}'::text[]) <= 36 THEN request_payload #>> '{remoteProgressiveExecution,request,continue_from,engine_job_id}'::text[] ELSE NULL::text END) IS NOT NULL$ddl$),
      ('result_attempts_rank_engine_job_idx','result_attempts',$ddl$CREATE INDEX result_attempts_rank_engine_job_idx ON public.result_attempts USING btree (engine_job_id) WHERE engine_job_id IS NOT NULL$ddl$),
      ('remote_asset_references_rank_local_row_idx','remote_asset_references',$ddl$CREATE INDEX remote_asset_references_rank_local_row_idx ON public.remote_asset_references USING btree (local_row_id) WHERE local_row_id IS NOT NULL$ddl$),
      ('attempt_evidence_events_rank_archive_idx','attempt_evidence_storage_events',$ddl$CREATE INDEX attempt_evidence_events_rank_archive_idx ON public.attempt_evidence_storage_events USING btree (archive_id) WHERE archive_id IS NOT NULL$ddl$),
      ('progressive_budget_extensions_rank_engine_idx','progressive_cfd_budget_extensions',$ddl$CREATE INDEX progressive_budget_extensions_rank_engine_idx ON public.progressive_cfd_budget_extensions USING btree (source_engine_job_id) WHERE source_engine_job_id IS NOT NULL$ddl$),
      ('sim_urans_requests_rank_job_idx','sim_urans_requests',$ddl$CREATE INDEX sim_urans_requests_rank_job_idx ON public.sim_urans_requests USING btree (sim_job_id) WHERE sim_job_id IS NOT NULL$ddl$),
      ('sim_urans_requests_rank_source_result_idx','sim_urans_requests',$ddl$CREATE INDEX sim_urans_requests_rank_source_result_idx ON public.sim_urans_requests USING btree (continue_from_result_id) WHERE continue_from_result_id IS NOT NULL$ddl$),
      ('sim_urans_verify_rank_precalc_result_idx','sim_urans_verify_queue',$ddl$CREATE INDEX sim_urans_verify_rank_precalc_result_idx ON public.sim_urans_verify_queue USING btree (precalc_result_id) WHERE precalc_result_id IS NOT NULL$ddl$),
      ('sim_urans_verify_rank_verify_result_idx','sim_urans_verify_queue',$ddl$CREATE INDEX sim_urans_verify_rank_verify_result_idx ON public.sim_urans_verify_queue USING btree (verify_result_id) WHERE verify_result_id IS NOT NULL$ddl$),
      ('sim_urans_verify_rank_latest_attempt_idx','sim_urans_verify_queue',$ddl$CREATE INDEX sim_urans_verify_rank_latest_attempt_idx ON public.sim_urans_verify_queue USING btree (latest_result_attempt_id) WHERE latest_result_attempt_id IS NOT NULL$ddl$),
      ('result_interpretation_recovery_rank_result_idx','result_interpretation_recovery_actions',$ddl$CREATE INDEX result_interpretation_recovery_rank_result_idx ON public.result_interpretation_recovery_actions USING btree (result_id) WHERE result_id IS NOT NULL$ddl$),
      ('result_interpretation_recovery_rank_archive_idx','result_interpretation_recovery_actions',$ddl$CREATE INDEX result_interpretation_recovery_rank_archive_idx ON public.result_interpretation_recovery_actions USING btree (source_archive_id) WHERE source_archive_id IS NOT NULL$ddl$),
      ('legacy_urans_recovery_rank_result_idx','legacy_urans_archive_gap_recovery_actions',$ddl$CREATE INDEX legacy_urans_recovery_rank_result_idx ON public.legacy_urans_archive_gap_recovery_actions USING btree (result_id) WHERE result_id IS NOT NULL$ddl$),
      ('progressive_recovery_rank_parent_idx','progressive_cfd_recovery_plans',$ddl$CREATE INDEX progressive_recovery_rank_parent_idx ON public.progressive_cfd_recovery_plans USING btree (parent_job_id) WHERE parent_job_id IS NOT NULL$ddl$),
      ('progressive_recovery_rank_attempt_idx','progressive_cfd_recovery_plans',$ddl$CREATE INDEX progressive_recovery_rank_attempt_idx ON public.progressive_cfd_recovery_plans USING btree (diagnostic_attempt_id) WHERE diagnostic_attempt_id IS NOT NULL$ddl$)
  ) AS specs(index_name,table_name,ddl) LOOP
    SELECT c.oid INTO source_oid FROM pg_catalog.pg_class c
    WHERE c.oid=to_regclass('public.'||spec.table_name) AND c.relkind='r' AND c.relpersistence='p'
      AND NOT EXISTS(SELECT FROM pg_catalog.pg_inherits h WHERE h.inhparent=c.oid OR h.inhrelid=c.oid);
    IF NOT FOUND THEN
      RAISE EXCEPTION 'Terminal-rank source public.% must be an ordinary permanent heap with its prerequisite schema',spec.table_name;
    END IF;
    EXECUTE format('CREATE TEMP TABLE terminal_rank_reference_expected (LIKE public.%I) ON COMMIT DROP',spec.table_name);
    EXECUTE replace(spec.ddl,format('CREATE INDEX %I ON public.%I',spec.index_name,spec.table_name),
      'CREATE INDEX terminal_rank_reference_expected_idx ON pg_temp.terminal_rank_reference_expected');
    -- Keep this signature identical to the concurrent preparer. In addition
    -- to exact key/predicate expressions, reject uniqueness, included columns,
    -- a different access method, collation, operator class, sort or storage option.
    SELECT jsonb_object_agg(
      CASE WHEN c.relnamespace=pg_my_temp_schema() THEN 'expected' ELSE 'installed' END,
      jsonb_build_object('relkind',c.relkind,'table_oid',i.indrelid::text,
        'usable',i.indisvalid AND i.indisready AND i.indislive,'live',i.indislive,
        'protected',i.indisreplident OR i.indisclustered OR i.indisexclusion OR EXISTS
          (SELECT FROM pg_catalog.pg_constraint k WHERE k.conindid=c.oid),
        'signature',CASE WHEN c.relkind='i' THEN jsonb_build_array(am.amname,i.indnatts,i.indnkeyatts,
          i.indisunique,i.indnullsnotdistinct,i.indisprimary,i.indisexclusion,i.indimmediate,
          i.indcollation::text,i.indclass::text,i.indoption::text,
          pg_catalog.pg_get_indexdef(c.oid,1,false),
          pg_catalog.pg_get_expr(i.indpred,i.indrelid,false),c.reloptions) END)) INTO catalog
    FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_index i ON i.indexrelid=c.oid
    LEFT JOIN pg_catalog.pg_am am ON am.oid=c.relam
    WHERE (c.relnamespace='public'::regnamespace AND c.relname=spec.index_name)
      OR c.oid=to_regclass('pg_temp.terminal_rank_reference_expected_idx');
    installed := catalog->'installed';
    expected := catalog->'expected';
    IF expected->>'usable' IS DISTINCT FROM 'true' THEN
      RAISE EXCEPTION 'Could not compile terminal-rank index contract %',spec.index_name;
    END IF;
    DROP TABLE pg_temp.terminal_rank_reference_expected;
    IF installed IS NOT NULL THEN
      IF installed->>'relkind' IS DISTINCT FROM 'i' OR installed->>'table_oid' IS DISTINCT FROM source_oid::text
        OR installed->>'usable' IS DISTINCT FROM 'true' OR installed->>'live' IS DISTINCT FROM 'true'
        OR installed->>'protected' IS DISTINCT FROM 'false'
        OR installed->'signature' IS DISTINCT FROM expected->'signature' THEN
        RAISE EXCEPTION 'Terminal-rank index % is unusable, protected or differs from its source-owned definition; inspect it with the reviewed concurrent preparer',spec.index_name;
      END IF;
    ELSE
      IF pg_catalog.pg_relation_size(source_oid) IS DISTINCT FROM 0::bigint THEN
        RAISE EXCEPTION 'Prepare terminal-rank index % CONCURRENTLY before migrating populated %',spec.index_name,spec.table_name;
      END IF;
      pending := pending || jsonb_build_array(jsonb_build_object('table_name',spec.table_name,'ddl',spec.ddl));
    END IF;
  END LOOP;
  FOR spec IN SELECT * FROM jsonb_to_recordset(pending) AS missing(table_name text,ddl text) LOOP
    EXECUTE format('LOCK TABLE public.%I IN SHARE MODE NOWAIT',spec.table_name);
    IF pg_catalog.pg_relation_size(to_regclass('public.'||spec.table_name)) IS DISTINCT FROM 0::bigint THEN
      RAISE EXCEPTION 'Terminal-rank source % became populated; use the concurrent preparer',spec.table_name;
    END IF;
    -- No IF NOT EXISTS: a racing or incompatible name must never be accepted.
    EXECUTE spec.ddl;
  END LOOP;
  PERFORM set_config('search_path',prior_search_path,true),set_config('lock_timeout',prior_lock_timeout,true);
END;
$terminal_rank_indexes$;
