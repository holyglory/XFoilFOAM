-- Retained experiment ownership is immutable result provenance, not another
-- campaign. Original plan, generation, work, unit, attempt and job IDs survive.
CREATE TABLE retained_fast_v2_benchmarks (
  original_campaign_id uuid PRIMARY KEY,
  benchmark_id text NOT NULL CONSTRAINT retained_fast_v2_benchmarks_benchmark_id_unique UNIQUE,
  source_campaign_id uuid NOT NULL REFERENCES sim_campaigns(id),
  proof_hash text NOT NULL CHECK (proof_hash ~ '^[a-f0-9]{64}$'),
  proof jsonb NOT NULL CHECK (jsonb_typeof(proof)='object'),
  retained_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  database_actor text NOT NULL DEFAULT current_user,
  CHECK (original_campaign_id<>source_campaign_id),
  CHECK (benchmark_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,119}$')
);
--> statement-breakpoint
ALTER TABLE sim_campaign_plan_revisions
  ALTER COLUMN campaign_id DROP NOT NULL,
  ADD COLUMN retained_benchmark_campaign_id uuid REFERENCES retained_fast_v2_benchmarks(original_campaign_id),
  ADD CONSTRAINT campaign_plan_retained_owner_check CHECK (
    (campaign_id IS NOT NULL AND retained_benchmark_campaign_id IS NULL)
    OR (campaign_id IS NULL AND retained_benchmark_campaign_id IS NOT NULL));
--> statement-breakpoint
CREATE UNIQUE INDEX campaign_plan_retained_revision_uq
  ON sim_campaign_plan_revisions(retained_benchmark_campaign_id,revision_number)
  WHERE retained_benchmark_campaign_id IS NOT NULL;
--> statement-breakpoint
ALTER TABLE progressive_generations
  ALTER COLUMN campaign_id DROP NOT NULL,
  ADD COLUMN retained_benchmark_campaign_id uuid REFERENCES retained_fast_v2_benchmarks(original_campaign_id),
  ADD CONSTRAINT progressive_generation_retained_owner_check CHECK (
    (campaign_id IS NOT NULL AND retained_benchmark_campaign_id IS NULL)
    OR (campaign_id IS NULL AND retained_benchmark_campaign_id IS NOT NULL
      AND benchmark_only AND stage=2 AND status IN ('attention','complete')));
--> statement-breakpoint
CREATE UNIQUE INDEX progressive_generation_retained_scope_uq
  ON progressive_generations(epoch_id,retained_benchmark_campaign_id,scope_key)
  WHERE retained_benchmark_campaign_id IS NOT NULL;
--> statement-breakpoint
-- Fingerprint full rows in PostgreSQL, including raw/archived evidence, without
-- returning payloads to the operator. Hash order is independent of query plans.
-- The caller holds a serializable transaction; parent/child row locks also
-- prevent concurrent FK attachments while the dependency census is made.
CREATE FUNCTION finished_benchmark_row_inventory(
  relation_ regclass, column_ name, ids_ uuid[], ignored_ text[] DEFAULT ARRAY[]::text[],
  check_activity_ boolean DEFAULT false
) RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $$
DECLARE n bigint; answer jsonb;
BEGIN
  IF NOT EXISTS (SELECT FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace
    JOIN pg_attribute a ON a.attrelid=c.oid
    WHERE c.oid=relation_ AND ns.nspname='public' AND c.relkind='r'
      AND a.attname=column_ AND NOT a.attisdropped AND a.atttypid='uuid'::regtype)
    THEN RAISE EXCEPTION 'Unsupported benchmark dependency identity'; END IF;
  EXECUTE format('SELECT count(*) FROM (SELECT FROM %s r WHERE r.%I=ANY($1)
    ORDER BY r.ctid FOR UPDATE) locked',relation_,column_) INTO n USING ids_;
  EXECUTE format($query$
    SELECT jsonb_build_object('count',count(*),'sha256',
      encode(sha256(convert_to(coalesce(string_agg(h,'' ORDER BY h),''),'UTF8')),'hex'),
      'unsettled',count(*) FILTER (WHERE $3 AND (
        doc->>'state' IN ('pending','requested','queued','submitted','running','leased','pushing','retry_wait','claimed')
        OR doc->>'status' IN ('pending','queued','submitted','running','ingesting','active')
        OR doc->>'outcome'='running'
        OR doc->>'engine_state' IN ('pending','running','cancelling')
        OR doc->>'claim_token' IS NOT NULL OR doc->>'lease_token' IS NOT NULL
        OR doc->>'lease_owner' IS NOT NULL OR doc->>'ingest_lease_token' IS NOT NULL
        OR doc->>'reclaim_claim_token' IS NOT NULL)))
    FROM (SELECT to_jsonb(r) AS doc,
      encode(sha256(convert_to((to_jsonb(r)-$2)::text,'UTF8')),'hex') AS h
      FROM %s r WHERE r.%I=ANY($1)) rows
  $query$,relation_,column_) INTO answer USING ids_,ignored_,check_activity_;
  RETURN answer;
END;
$$;
--> statement-breakpoint
CREATE FUNCTION finished_fast_v2_benchmark_proof(
  campaign_ uuid, benchmark_ text, source_ uuid
) RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  c sim_campaigns%ROWTYPE; source_doc jsonb; notes_ jsonb;
  plans_ jsonb; generations_ jsonb; plan_ids uuid[]; generation_ids uuid[];
  condition_ids uuid[]; work_ids uuid[]; unit_ids uuid[]; token_ids uuid[];
  job_ids uuid[]; raw_ids uuid[]; result_ids uuid[]; promise_ids uuid[]; revision_ids uuid[];
  archive_ids uuid[]; blob_ids uuid[];
  dependencies_ jsonb:='{}'; retained_ jsonb:='{}'; retained_scopes jsonb:='{}'; ids_doc jsonb;
  edge record; parent_ regclass; ids_ uuid[]; allowed_ text[]; inv jsonb;
  key_ text; foreign_ boolean; r record; ignored_ text[];
BEGIN
  IF current_setting('transaction_isolation')<>'serializable' THEN
    RAISE EXCEPTION 'Benchmark proof requires a serializable transaction';
  END IF;
  IF campaign_ IS NULL OR source_ IS NULL OR campaign_=source_ OR benchmark_ IS NULL
    OR benchmark_ !~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,119}$'
    THEN RAISE EXCEPTION 'An exact benchmark and distinct source campaign are required'; END IF;
  -- Match launch serialization: no replay may recreate work during removal.
  PERFORM pg_advisory_xact_lock(hashtextextended('fast-v2-benchmark-launch',0));
  SELECT * INTO c FROM sim_campaigns WHERE id=campaign_ FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'Benchmark campaign does not exist'; END IF;
  SELECT to_jsonb(s) INTO source_doc FROM sim_campaigns s WHERE id=source_ FOR SHARE;
  IF source_doc IS NULL THEN RAISE EXCEPTION 'Source campaign does not exist'; END IF;
  BEGIN notes_:=c.notes::jsonb;
  EXCEPTION WHEN invalid_text_representation THEN
    RAISE EXCEPTION 'Campaign has no authentic benchmark provenance';
  END;
  IF c.name IS DISTINCT FROM 'Fast-v2 benchmark '||benchmark_
    OR c.slug IS DISTINCT FROM 'fast-v2-benchmark-'||benchmark_
    OR c.idempotency_key IS DISTINCT FROM 'fast-v2-benchmark:'||benchmark_
    OR notes_ IS DISTINCT FROM jsonb_build_object('kind','progressive-fast-v2-benchmark-v1',
      'benchmarkId',benchmark_,'sourceCampaignId',source_::text)
    OR c.status NOT IN ('attention','completed')
    THEN RAISE EXCEPTION 'Campaign is not the exact finished benchmark'; END IF;
  IF EXISTS(SELECT FROM retained_fast_v2_benchmarks
    WHERE original_campaign_id=campaign_ OR benchmark_id=benchmark_)
    THEN RAISE EXCEPTION 'Benchmark already has retained ownership'; END IF;

  PERFORM FROM sim_campaign_plan_revisions WHERE campaign_id=campaign_ ORDER BY id FOR UPDATE;
  SELECT array_agg(id ORDER BY id),jsonb_agg(to_jsonb(p) ORDER BY id)
    INTO plan_ids,plans_ FROM sim_campaign_plan_revisions p WHERE campaign_id=campaign_;
  IF coalesce(cardinality(plan_ids),0)=0 OR c.current_plan_revision_id IS NULL
    OR NOT c.current_plan_revision_id=ANY(plan_ids)
    OR EXISTS(SELECT FROM sim_campaign_plan_revisions p WHERE p.id=ANY(plan_ids)
      AND (p.retained_benchmark_campaign_id IS NOT NULL
        OR p.summary->>'kind' IS DISTINCT FROM 'progressive-fast-v2-benchmark-v1'
        OR p.summary->>'sourceCampaignId' IS DISTINCT FROM source_::text
        OR jsonb_typeof(p.summary->'profileIds') IS DISTINCT FROM 'array'
        OR jsonb_typeof(p.summary->'conditionIds') IS DISTINCT FROM 'array'))
    THEN RAISE EXCEPTION 'Benchmark plan provenance changed or is unresolved'; END IF;
  PERFORM FROM progressive_generations WHERE campaign_id=campaign_ ORDER BY id FOR UPDATE;
  SELECT array_agg(id ORDER BY id),jsonb_agg(to_jsonb(g) ORDER BY id)
    INTO generation_ids,generations_ FROM progressive_generations g WHERE campaign_id=campaign_;
  IF cardinality(generation_ids) IS DISTINCT FROM 2
    OR EXISTS(SELECT FROM progressive_generations g WHERE g.id=ANY(generation_ids)
      AND (NOT g.benchmark_only OR g.retained_benchmark_campaign_id IS NOT NULL
        OR g.plan_revision_id<>c.current_plan_revision_id OR g.stage<>2
        OR g.status NOT IN ('attention','complete')
        OR g.scope_key NOT IN ('fast-v2-benchmark:'||benchmark_||':current-fast',
          'fast-v2-benchmark:'||benchmark_||':fast-v2')))
    OR (SELECT count(DISTINCT scope_key) FROM progressive_generations WHERE id=ANY(generation_ids))<>2
    OR (SELECT count(DISTINCT epoch_id) FROM progressive_generations WHERE id=ANY(generation_ids))<>1
    THEN RAISE EXCEPTION 'Exactly the two original finished benchmark generations are required'; END IF;
  SELECT coalesce(array_agg(id ORDER BY id),ARRAY[]::uuid[]) INTO condition_ids
    FROM sim_campaign_conditions WHERE campaign_id=campaign_;

  -- Only these scheduling dependencies may cascade. Everything else, including
  -- new FK consumers added by a later migration, refuses removal when present.
  FOR parent_,ids_,allowed_ IN
    SELECT 'sim_campaigns'::regclass,ARRAY[campaign_],ARRAY[
      'sim_campaign_plan_revisions','progressive_generations','sim_jobs',
      'sim_campaign_airfoils','sim_campaign_conditions','sim_campaign_progress',
      'sim_campaign_lifecycle_events','campaign_catalog_boundaries','campaign_catalog_snapshot',
      'campaign_profile_expansions','progressive_scope_requests',
      'campaign_progressive_execution_policies','progressive_cfd_claim_turns']
    UNION ALL SELECT 'sim_campaign_plan_revisions'::regclass,plan_ids,ARRAY[
      'sim_campaigns','sim_campaign_conditions','campaign_condition_scopes',
      'progressive_generations','progressive_cfd_claim_turns']
    UNION ALL SELECT 'sim_campaign_conditions'::regclass,condition_ids,ARRAY[
      'sim_campaign_conditions','campaign_condition_scopes','sim_campaign_progress']
    UNION ALL SELECT 'progressive_generations'::regclass,generation_ids,ARRAY[
      'progressive_generation_targets','progressive_generation_cohorts',
      'progressive_generation_cohort_targets','progressive_scope_requests']
  LOOP
    FOR edge IN SELECT k.conrelid::regclass AS relation_,a.attname AS column_,t.relname AS table_
      FROM pg_constraint k JOIN pg_attribute a ON a.attrelid=k.conrelid AND a.attnum=k.conkey[1]
      JOIN pg_class t ON t.oid=k.conrelid
      WHERE k.contype='f' AND k.confrelid=parent_ AND cardinality(k.conkey)=1
      ORDER BY k.conrelid,a.attname
    LOOP
      inv:=finished_benchmark_row_inventory(edge.relation_,edge.column_,ids_);
      key_:=parent_::text||':'||edge.relation_::text||'.'||edge.column_;
      dependencies_:=dependencies_||jsonb_build_object(key_,inv);
      IF (inv->>'count')::bigint=0 THEN CONTINUE; END IF;
      IF NOT edge.table_=ANY(allowed_) THEN
        RAISE EXCEPTION 'Unsupported benchmark dependency: %',key_;
      END IF;
      -- A FK to an experiment plan/condition/generation must not be a back
      -- door to another campaign, regardless of its ON DELETE behavior.
      IF parent_<>'sim_campaigns'::regclass THEN
        EXECUTE format('SELECT EXISTS(SELECT FROM %s r WHERE r.%I=ANY($1)
          AND ((to_jsonb(r) ? ''campaign_id'' AND
            to_jsonb(r)->>''campaign_id'' IS DISTINCT FROM $2::text)
            OR ($3 AND to_jsonb(r)->>''id'' IS DISTINCT FROM $2::text)))',
          edge.relation_,edge.column_) INTO foreign_ USING ids_,campaign_,edge.table_='sim_campaigns';
        IF foreign_ THEN RAISE EXCEPTION 'Foreign campaign depends on benchmark ownership: %',key_; END IF;
      END IF;
      IF edge.table_='campaign_condition_scopes' AND EXISTS(
        SELECT FROM campaign_condition_scopes s WHERE s.source_plan_revision_id=ANY(plan_ids)
          AND NOT s.condition_id=ANY(condition_ids))
        THEN RAISE EXCEPTION 'Foreign condition depends on the benchmark plan'; END IF;
    END LOOP;
    -- Composite references to these single-column identities are unexpected.
    IF EXISTS(SELECT FROM pg_constraint k WHERE k.contype='f' AND k.confrelid=parent_
      AND cardinality(k.conkey)<>1)
      THEN RAISE EXCEPTION 'Unreviewed composite benchmark ownership dependency'; END IF;
  END LOOP;

  -- Both variants must own the same real low-Mach targets, in the source
  -- campaign's selected geometry and setup scope. No stock or substitute data.
  IF (SELECT count(*) FROM progressive_generation_targets WHERE generation_id=generation_ids[1])
      NOT BETWEEN 1 AND 32
    OR EXISTS(SELECT target_id,revision_id,angles FROM progressive_generation_targets
      WHERE generation_id=generation_ids[1] EXCEPT
      SELECT target_id,revision_id,angles FROM progressive_generation_targets WHERE generation_id=generation_ids[2])
    OR EXISTS(SELECT target_id,revision_id,angles FROM progressive_generation_targets
      WHERE generation_id=generation_ids[2] EXCEPT
      SELECT target_id,revision_id,angles FROM progressive_generation_targets WHERE generation_id=generation_ids[1])
    OR EXISTS(SELECT FROM progressive_generation_targets s
      JOIN progressive_generations g ON g.id=s.generation_id
      JOIN polar_analysis_targets t ON t.id=s.target_id
      WHERE s.generation_id=ANY(generation_ids) AND (
        t.mach IS NULL OR NOT (t.mach>=0 AND t.mach<1)
        OR NOT EXISTS(SELECT FROM sim_campaign_airfoils a
          WHERE a.campaign_id=source_ AND a.airfoil_id=t.airfoil_id)
        OR NOT EXISTS(SELECT FROM sim_campaign_conditions sc
          WHERE sc.campaign_id=source_ AND sc.simulation_preset_revision_id=s.revision_id)
        OR (g.scope_key LIKE '%:fast-v2' AND (
          s.recipes#>>'{fast,publication}' IS DISTINCT FROM 'benchmark_only'
          OR s.recipes#>>'{fast,recipe_id}' IS DISTINCT FROM 'openfoam-fast-v2-benchmark'))))
    THEN RAISE EXCEPTION 'Benchmark target or recipe provenance is unresolved'; END IF;
  IF EXISTS(SELECT FROM sim_campaign_airfoils a
      JOIN sim_campaign_plan_revisions p ON p.id=c.current_plan_revision_id
      WHERE a.campaign_id=campaign_ AND NOT (p.summary->'profileIds' ? a.airfoil_id::text))
    OR EXISTS(SELECT FROM sim_campaign_conditions cloned
      JOIN sim_campaign_plan_revisions p ON p.id=c.current_plan_revision_id
      WHERE cloned.campaign_id=campaign_ AND NOT EXISTS(
        SELECT FROM sim_campaign_conditions original
        JOIN campaign_condition_scopes original_scope ON original_scope.condition_id=original.id
        JOIN campaign_condition_scopes cloned_scope ON cloned_scope.condition_id=cloned.id
        WHERE original.campaign_id=source_ AND p.summary->'conditionIds' ? original.id::text
          AND original.ord=cloned.ord AND original.flow_condition_id=cloned.flow_condition_id
          AND original.reference_geometry_profile_id=cloned.reference_geometry_profile_id
          AND original.preset_id=cloned.preset_id
          AND original.simulation_preset_revision_id=cloned.simulation_preset_revision_id
          AND original.reynolds=cloned.reynolds AND original.mach IS NOT DISTINCT FROM cloned.mach
          AND original_scope.angles=cloned_scope.angles))
    THEN RAISE EXCEPTION 'Benchmark membership or cloned source conditions changed'; END IF;

  PERFORM FROM progressive_work WHERE generation_id=ANY(generation_ids) ORDER BY id FOR UPDATE;
  SELECT coalesce(array_agg(id ORDER BY id),ARRAY[]::uuid[]) INTO work_ids
    FROM progressive_work WHERE generation_id=ANY(generation_ids);
  PERFORM FROM progressive_cfd_units WHERE work_id=ANY(work_ids) ORDER BY id FOR UPDATE;
  SELECT coalesce(array_agg(id ORDER BY id),ARRAY[]::uuid[]) INTO unit_ids
    FROM progressive_cfd_units WHERE work_id=ANY(work_ids);
  PERFORM FROM progressive_cfd_attempts WHERE unit_id=ANY(unit_ids) ORDER BY token FOR UPDATE;
  SELECT coalesce(array_agg(token ORDER BY token),ARRAY[]::uuid[]) INTO token_ids
    FROM progressive_cfd_attempts WHERE unit_id=ANY(unit_ids);
  PERFORM FROM sim_jobs WHERE campaign_id=campaign_ ORDER BY id FOR UPDATE;
  SELECT coalesce(array_agg(id ORDER BY id),ARRAY[]::uuid[]) INTO job_ids
    FROM sim_jobs WHERE campaign_id=campaign_;
  IF EXISTS(SELECT FROM progressive_work WHERE id=ANY(work_ids)
      AND (stage NOT IN (1,2) OR state NOT IN ('complete','gap') OR (stage=1 AND state<>'complete')))
    OR EXISTS(SELECT FROM progressive_generation_targets s JOIN progressive_generations g ON g.id=s.generation_id
      WHERE s.generation_id=ANY(generation_ids) AND (
        NOT EXISTS(SELECT FROM progressive_work baseline
          JOIN progressive_prediction_links link ON link.work_id=baseline.id
          JOIN neuralfoil_predictions prediction ON prediction.id=link.prediction_id
          WHERE baseline.generation_id=s.generation_id AND baseline.target_id=s.target_id
            AND baseline.stage=1 AND baseline.state='complete'
            AND prediction.target_id=s.target_id AND prediction.epoch_id=g.epoch_id)
        OR NOT EXISTS(SELECT FROM progressive_work fast WHERE fast.generation_id=s.generation_id
          AND fast.target_id=s.target_id AND fast.stage=2 AND fast.state IN ('complete','gap'))))
    OR EXISTS(SELECT FROM progressive_cfd_units u JOIN progressive_work w ON w.id=u.work_id
      WHERE u.id=ANY(unit_ids) AND (w.stage<>2 OR u.purpose='precise'
        OR u.state NOT IN ('complete','gap','cancelled')))
    OR EXISTS(SELECT FROM progressive_generation_cohorts WHERE generation_id=ANY(generation_ids)
      AND (stage<>2 OR status NOT IN ('attention','complete')))
    OR EXISTS(SELECT FROM progressive_scope_requests WHERE campaign_id=campaign_
      AND (requested_version<>processed_version OR error IS NOT NULL
        OR (generation_id IS NOT NULL AND NOT generation_id=ANY(generation_ids))))
    OR EXISTS(SELECT FROM sim_campaign_progress WHERE campaign_id=campaign_ AND running<>0)
    THEN RAISE EXCEPTION 'Benchmark still has unfinished scheduling work'; END IF;
  IF EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.unit_id=ANY(unit_ids)
      AND (a.outcome='running' OR a.finished_at IS NULL
        OR (a.sim_job_id IS NOT NULL AND NOT a.sim_job_id=ANY(job_ids))))
    OR EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=ANY(job_ids)
      AND NOT a.unit_id=ANY(unit_ids))
    OR EXISTS(SELECT FROM sim_jobs j WHERE j.id=ANY(job_ids) AND (
      j.status NOT IN ('done','failed','cancelled') OR j.ingest_lease_token IS NOT NULL
      OR j.ingest_lease_expires_at IS NOT NULL
      OR j.engine_state IN ('pending','running','cancelling')
      OR (j.status='done' AND j."ingestedAt" IS NULL)
      OR j.request_payload#>>'{progressive,stage}' IS DISTINCT FROM '2'
      OR j.request_payload#>>'{progressive,executionContract}' IS DISTINCT FROM 'progressive-cfd-v1'
      OR NOT coalesce((j.request_payload#>>'{progressive,generationId}')::uuid=ANY(generation_ids),false)
      OR j.request_payload#>>'{progressive,executionId}' IS DISTINCT FROM j.id::text
      OR j.request_payload#>>'{engineRequest,execution_id}' IS DISTINCT FROM j.id::text
      OR jsonb_typeof(j.request_payload#>'{progressive,units}') IS DISTINCT FROM 'array'
      OR jsonb_array_length(j.request_payload#>'{progressive,units}')<>
        (SELECT count(*) FROM progressive_cfd_attempts a WHERE a.sim_job_id=j.id)
      OR EXISTS(SELECT FROM jsonb_array_elements(j.request_payload#>'{progressive,units}') member
        WHERE NOT EXISTS(SELECT FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
          JOIN progressive_work w ON w.id=u.work_id
          JOIN progressive_generations g ON g.id=w.generation_id
          JOIN progressive_cfd_execution_recipes recipe ON recipe.id=a.execution_recipe_id
          JOIN progressive_generation_targets scope ON scope.generation_id=g.id AND scope.target_id=w.target_id
          JOIN polar_analysis_targets target ON target.id=w.target_id
          WHERE a.sim_job_id=j.id AND a.token::text=member->>'token' AND u.id::text=member->>'unitId'
            AND u.aoa_deg=(member->>'alpha')::double precision AND a.token=ANY(token_ids)
            AND g.id::text=j.request_payload#>>'{progressive,generationId}'
            AND g.epoch_id::text=j.request_payload#>>'{progressive,epochId}'
            AND w.target_id=j.request_payload#>>'{progressive,targetId}' AND w.stage=2
            AND recipe.id=j.request_payload#>>'{progressive,recipeId}'
            AND recipe.source_revision_id=scope.revision_id
            AND recipe.execution_revision_id=j.simulation_preset_revision_id AND target.airfoil_id=j.airfoil_id))
      OR (j.engine_job_id IS NOT NULL AND j.engine_job_id<>j.id::text)
      OR (j.engine_job_id IS NOT NULL AND NOT EXISTS(
        SELECT FROM progressive_cfd_execution_stops stopped
        JOIN progressive_generations g ON g.id=(j.request_payload#>>'{progressive,generationId}')::uuid
        WHERE stopped.sim_job_id=j.id AND stopped.engine_job_id=j.engine_job_id AND stopped.epoch_id=g.epoch_id
          AND stopped.proof->>'job_id'=j.id::text AND stopped.proof->>'version'='1'
          AND stopped.proof->'execution_stopped'='true'::jsonb
          AND stopped.proof->'producer_stopped'='true'::jsonb
          AND stopped.proof->'namespace_verified'='true'::jsonb
          AND stopped.proof->'remaining'='[]'::jsonb AND stopped.proof->'error'='null'::jsonb
          AND stopped.proof->>'fence' IN ('cancel_marker','terminal_result')
          AND (stopped.proof->>'ownership_basis' IS NULL
            OR stopped.proof->>'ownership_basis' IN ('recorded_execution_namespace','never_started_cancellation_fence'))
          AND (stopped.proof->>'ownership_basis' IS DISTINCT FROM 'never_started_cancellation_fence'
            OR stopped.proof->>'fence'='cancel_marker')))
      OR NOT EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=j.id AND a.unit_id=ANY(unit_ids))))
    OR EXISTS(SELECT FROM sim_jobs WHERE parent_job_id=ANY(job_ids) AND NOT id=ANY(job_ids))
    OR EXISTS(SELECT FROM sim_jobs WHERE id=ANY(job_ids) AND parent_job_id IS NOT NULL AND NOT parent_job_id=ANY(job_ids))
    OR EXISTS(SELECT FROM progressive_cfd_evidence_reuses
      WHERE source_generation_id=ANY(generation_ids)
        OR (source_attempt_token=ANY(token_ids) AND NOT successor_unit_id=ANY(unit_ids)))
    THEN RAISE EXCEPTION 'Benchmark has live, foreign or unresolved execution ownership'; END IF;

  PERFORM FROM result_attempts WHERE sim_job_id=ANY(job_ids) ORDER BY id FOR UPDATE;
  SELECT coalesce(array_agg(id ORDER BY id),ARRAY[]::uuid[]) INTO raw_ids
    FROM result_attempts WHERE sim_job_id=ANY(job_ids);
  SELECT coalesce(array_agg(DISTINCT result_id ORDER BY result_id),ARRAY[]::uuid[]) INTO result_ids
    FROM result_attempts WHERE id=ANY(raw_ids);
  PERFORM FROM results WHERE id=ANY(result_ids) ORDER BY id FOR UPDATE;
  -- Archive blobs and member mappings do not carry result/attempt identities.
  -- Resolve every archive version before the census so their complete rows
  -- participate in both the reviewed proof and the post-transfer recheck.
  PERFORM FROM solver_evidence_archives
    WHERE result_attempt_id=ANY(raw_ids) OR result_id=ANY(result_ids)
    ORDER BY id FOR UPDATE;
  SELECT coalesce(array_agg(id ORDER BY id),ARRAY[]::uuid[]),
    coalesce(array_agg(DISTINCT blob_id ORDER BY blob_id),ARRAY[]::uuid[])
    INTO archive_ids,blob_ids FROM solver_evidence_archives
    WHERE result_attempt_id=ANY(raw_ids) OR result_id=ANY(result_ids);
  IF EXISTS(SELECT FROM progressive_cfd_evidence e JOIN progressive_cfd_attempts a ON a.token=e.attempt_token
      JOIN progressive_cfd_units u ON u.id=a.unit_id
      LEFT JOIN result_attempts raw ON raw.id=e.result_attempt_id
      WHERE a.token=ANY(token_ids) AND (raw.id IS NULL OR raw.sim_job_id IS DISTINCT FROM a.sim_job_id
        OR raw.aoa_deg<>u.aoa_deg OR NOT raw.id=ANY(raw_ids)))
    OR EXISTS(SELECT FROM result_attempts raw JOIN sim_jobs j ON j.id=raw.sim_job_id
      WHERE raw.id=ANY(raw_ids) AND (j."ingestedAt" IS NULL
        OR raw.airfoil_id<>j.airfoil_id
        OR raw.simulation_preset_revision_id IS DISTINCT FROM j.simulation_preset_revision_id
        OR NOT EXISTS(SELECT FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
          WHERE a.sim_job_id=raw.sim_job_id AND a.token=ANY(token_ids) AND u.aoa_deg=raw.aoa_deg)))
    THEN RAISE EXCEPTION 'Benchmark evidence does not have exact settled attempt ownership'; END IF;
  PERFORM FROM sync_sweep_promises p WHERE p.id IN (
      SELECT promise_id FROM progressive_remote_dispatches WHERE sim_job_id=ANY(job_ids))
    OR p.request_payload->>'progressiveExecutionId' IN (SELECT unnest(job_ids)::text)
    ORDER BY p.id FOR UPDATE;
  SELECT coalesce(array_agg(p.id ORDER BY p.id),ARRAY[]::uuid[]) INTO promise_ids
    FROM sync_sweep_promises p WHERE p.id IN (
      SELECT promise_id FROM progressive_remote_dispatches WHERE sim_job_id=ANY(job_ids))
    OR p.request_payload->>'progressiveExecutionId' IN (SELECT unnest(job_ids)::text);
  SELECT coalesce(array_agg(DISTINCT id ORDER BY id),ARRAY[]::uuid[]) INTO revision_ids FROM (
    SELECT revision_id AS id FROM progressive_generation_targets WHERE generation_id=ANY(generation_ids)
    UNION SELECT recipe.source_revision_id FROM progressive_cfd_execution_recipes recipe
      JOIN progressive_cfd_attempts a ON a.execution_recipe_id=recipe.id WHERE a.token=ANY(token_ids)
    UNION SELECT recipe.execution_revision_id FROM progressive_cfd_execution_recipes recipe
      JOIN progressive_cfd_attempts a ON a.execution_recipe_id=recipe.id WHERE a.token=ANY(token_ids)
  ) revisions;

  -- Frozen scientific graph, including every FK consumer and non-FK report
  -- inventory carrying one of these stable UUID identities. Scheduling rows
  -- are deliberately inventoried separately, and may be deleted only above.
  FOR r IN SELECT cl.oid::regclass AS relation_,cl.relname AS table_,a.attname AS column_,
      coalesce(CASE a.attname WHEN 'generation_id' THEN 'generations' WHEN 'work_id' THEN 'work'
        WHEN 'unit_id' THEN 'units' WHEN 'attempt_token' THEN 'tokens' WHEN 'sim_job_id' THEN 'jobs'
        WHEN 'result_attempt_id' THEN 'resultAttempts' WHEN 'result_id' THEN 'results' WHEN 'promise_id' THEN 'promises' END,
        fk.id_set) AS id_set
    FROM pg_class cl JOIN pg_namespace ns ON ns.oid=cl.relnamespace
    JOIN pg_attribute a ON a.attrelid=cl.oid AND NOT a.attisdropped
    LEFT JOIN LATERAL (
      SELECT CASE k.confrelid WHEN 'progressive_generations'::regclass THEN 'generations'
        WHEN 'progressive_work'::regclass THEN 'work' WHEN 'progressive_cfd_units'::regclass THEN 'units'
        WHEN 'progressive_cfd_attempts'::regclass THEN 'tokens' WHEN 'sim_jobs'::regclass THEN 'jobs'
        WHEN 'result_attempts'::regclass THEN 'resultAttempts' WHEN 'results'::regclass THEN 'results'
        WHEN 'sync_sweep_promises'::regclass THEN 'promises' END AS id_set
      FROM pg_constraint k WHERE k.contype='f' AND k.conrelid=cl.oid
        AND cardinality(k.conkey)=1 AND k.conkey[1]=a.attnum
        AND k.confrelid IN ('progressive_generations'::regclass,'progressive_work'::regclass,
          'progressive_cfd_units'::regclass,'progressive_cfd_attempts'::regclass,'sim_jobs'::regclass,
          'result_attempts'::regclass,'results'::regclass,'sync_sweep_promises'::regclass)
      ORDER BY k.oid LIMIT 1
    ) fk ON true
    WHERE ns.nspname='public' AND cl.relkind='r' AND a.atttypid='uuid'::regtype
      AND (a.attname IN ('generation_id','work_id','unit_id','attempt_token','sim_job_id',
        'result_attempt_id','result_id','promise_id') OR fk.id_set IS NOT NULL)
      AND cl.relname NOT IN ('progressive_scope_requests','progressive_cfd_claim_turns')
    ORDER BY cl.oid,a.attname
  LOOP
    ids_:=CASE r.id_set WHEN 'generations' THEN generation_ids WHEN 'work' THEN work_ids
      WHEN 'units' THEN unit_ids WHEN 'tokens' THEN token_ids WHEN 'jobs' THEN job_ids
      WHEN 'resultAttempts' THEN raw_ids WHEN 'results' THEN result_ids WHEN 'promises' THEN promise_ids END;
    ignored_:=CASE r.table_ WHEN 'sim_jobs' THEN ARRAY['campaign_id']
      ELSE ARRAY[]::text[] END;
    inv:=finished_benchmark_row_inventory(r.relation_,r.column_,ids_,ignored_,true);
    IF (inv->>'unsettled')::bigint<>0 THEN
      RAISE EXCEPTION 'Benchmark has an unsettled dependency: %.%',r.table_,r.column_;
    END IF;
    retained_:=retained_||jsonb_build_object(r.table_||'.'||r.column_,inv);
    retained_scopes:=retained_scopes||jsonb_build_object(r.table_||'.'||r.column_,
      jsonb_build_object('idSet',r.id_set,'ignoredColumns',ignored_));
  END LOOP;
  FOR r IN SELECT * FROM (VALUES
    ('sim_jobs','id',job_ids,ARRAY['campaign_id'],'jobs'),
    ('results','id',result_ids,ARRAY[]::text[],'results'),
    ('result_attempts','id',raw_ids,ARRAY[]::text[],'resultAttempts'),
    ('solver_evidence_archives','id',archive_ids,ARRAY[]::text[],'evidenceArchives'),
    ('solver_evidence_blobs','id',blob_ids,ARRAY[]::text[],'evidenceBlobs'),
    ('solver_evidence_artifact_members','archive_id',archive_ids,ARRAY[]::text[],'evidenceArchives'),
    ('sync_sweep_promises','id',promise_ids,ARRAY[]::text[],'promises'),
    ('simulation_preset_revisions','id',revision_ids,ARRAY[]::text[],'presetRevisions'),
    ('progressive_work','id',work_ids,ARRAY[]::text[],'work'),
    ('progressive_cfd_units','id',unit_ids,ARRAY[]::text[],'units'),
    ('progressive_cfd_attempts','token',token_ids,ARRAY[]::text[],'tokens'),
    ('sim_campaign_plan_revisions','id',plan_ids,ARRAY['campaign_id','retained_benchmark_campaign_id'],'plans'),
    ('progressive_generations','id',generation_ids,ARRAY['campaign_id','retained_benchmark_campaign_id'],'generations')
  ) roots(table_,column_,ids_,ignored_,id_set)
  LOOP
    inv:=finished_benchmark_row_inventory(r.table_::regclass,r.column_::name,r.ids_,r.ignored_,true);
    IF (inv->>'unsettled')::bigint<>0 THEN RAISE EXCEPTION 'Benchmark has unsettled %',r.table_; END IF;
    retained_:=retained_||jsonb_build_object(r.table_||'.'||r.column_,inv);
    retained_scopes:=retained_scopes||jsonb_build_object(r.table_||'.'||r.column_,
      jsonb_build_object('idSet',r.id_set,'ignoredColumns',r.ignored_));
  END LOOP;
  IF EXISTS(SELECT FROM sync_sweep_promises WHERE id=ANY(promise_ids) AND status='active')
    THEN RAISE EXCEPTION 'Benchmark still has an active remote promise'; END IF;
  IF EXISTS(SELECT FROM registered_short_work_windows WHERE work_id=ANY(work_ids) AND ended_at IS NULL)
    THEN RAISE EXCEPTION 'Benchmark still owns a short-work scheduling window'; END IF;
  IF EXISTS(SELECT FROM result_media_repairs WHERE result_id=ANY(result_ids)
    AND state='done' AND downstream_finalized_at IS NULL)
    THEN RAISE EXCEPTION 'Benchmark media settlement still has unfinished downstream work'; END IF;
  -- Source inputs are read-only and fingerprinted too; normal main-campaign
  -- execution may continue and is never detached or rewritten by this method.
  SELECT jsonb_build_object('campaign',source_doc,
    'plans',coalesce((SELECT jsonb_agg(to_jsonb(p) ORDER BY p.id)
      FROM sim_campaign_plan_revisions p WHERE p.campaign_id=source_),'[]'::jsonb),
    'airfoils',coalesce((SELECT jsonb_agg(to_jsonb(a) ORDER BY a.airfoil_id)
      FROM sim_campaign_airfoils a WHERE a.campaign_id=source_),'[]'::jsonb),
    'conditions',coalesce((SELECT jsonb_agg(to_jsonb(sc) ORDER BY sc.id)
      FROM sim_campaign_conditions sc WHERE sc.campaign_id=source_),'[]'::jsonb),
    'targets',coalesce((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.id)
      FROM polar_analysis_targets t WHERE t.id IN (
        SELECT target_id FROM progressive_generation_targets WHERE generation_id=ANY(generation_ids))),'[]'::jsonb),
    'executionRecipes',coalesce((SELECT jsonb_agg(to_jsonb(recipe) ORDER BY recipe.id)
      FROM progressive_cfd_execution_recipes recipe WHERE recipe.id IN (
        SELECT execution_recipe_id FROM progressive_cfd_attempts WHERE token=ANY(token_ids))),'[]'::jsonb))
    INTO source_doc;
  ids_doc:=jsonb_build_object('plans',plan_ids,'generations',generation_ids,'conditions',condition_ids,
    'work',work_ids,'units',unit_ids,'tokens',token_ids,'jobs',job_ids,'resultAttempts',raw_ids,'results',result_ids,
    'evidenceArchives',archive_ids,'evidenceBlobs',blob_ids,'promises',promise_ids,'presetRevisions',revision_ids);
  RETURN jsonb_build_object('version',1,'benchmarkId',benchmark_,'sourceCampaignId',source_,
    'campaign',to_jsonb(c),'plans',plans_,'generations',generations_,'ids',ids_doc,
    'source',source_doc,'dependencies',dependencies_,'retained',retained_,'retainedScopes',retained_scopes);
END;
$$;
--> statement-breakpoint
-- A retained owner can be created only from the same complete, current proof
-- that authorized the removal. It cannot be edited or deleted afterwards.
CREATE FUNCTION guard_retained_fast_v2_benchmark() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE actual jsonb;
BEGIN
  IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Retained benchmark ownership is immutable'; END IF;
  actual:=finished_fast_v2_benchmark_proof(NEW.original_campaign_id,NEW.benchmark_id,NEW.source_campaign_id);
  IF NEW.proof IS DISTINCT FROM actual
    OR NEW.proof_hash IS DISTINCT FROM encode(sha256(convert_to(actual::text,'UTF8')),'hex')
    THEN RAISE EXCEPTION 'Benchmark removal proof changed before ownership transfer'; END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER retained_fast_v2_benchmarks_guard BEFORE INSERT OR UPDATE OR DELETE
  ON retained_fast_v2_benchmarks FOR EACH ROW EXECUTE FUNCTION guard_retained_fast_v2_benchmark();
--> statement-breakpoint
CREATE FUNCTION guard_retained_benchmark_recreation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.idempotency_key LIKE 'fast-v2-benchmark:%' AND
    (TG_OP='INSERT' OR NEW.idempotency_key IS DISTINCT FROM OLD.idempotency_key)
    THEN PERFORM pg_advisory_xact_lock(hashtextextended('fast-v2-benchmark-launch',0)); END IF;
  IF EXISTS(SELECT FROM retained_fast_v2_benchmarks b WHERE b.original_campaign_id=NEW.id
    OR NEW.idempotency_key='fast-v2-benchmark:'||b.benchmark_id)
    THEN RAISE EXCEPTION 'A removed benchmark cannot be recreated from retained ownership'; END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER campaign_retained_benchmark_recreation_guard BEFORE INSERT OR UPDATE
  ON sim_campaigns FOR EACH ROW EXECUTE FUNCTION guard_retained_benchmark_recreation();
--> statement-breakpoint
CREATE FUNCTION guard_benchmark_ownership_transfer() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE old_doc jsonb; new_doc jsonb; saved jsonb; collection_ text;
BEGIN
  IF TG_OP='INSERT' THEN
    IF NEW.retained_benchmark_campaign_id IS NOT NULL THEN
      RAISE EXCEPTION 'Retained benchmark rows must transfer their original ownership';
    END IF;
    RETURN NEW;
  END IF;
  IF OLD.retained_benchmark_campaign_id IS NOT NULL THEN
    RAISE EXCEPTION 'Retained benchmark plans and generations are immutable';
  END IF;
  IF TG_OP='DELETE' THEN RETURN OLD; END IF;
  IF NEW.retained_benchmark_campaign_id IS NULL THEN
    -- Nullable parent ownership is never an escape hatch for ordinary work.
    IF NEW.campaign_id IS NULL THEN RAISE EXCEPTION 'Campaign ownership is required'; END IF;
    RETURN NEW;
  END IF;
  old_doc:=to_jsonb(OLD); new_doc:=to_jsonb(NEW);
  IF OLD.campaign_id IS NULL OR NEW.campaign_id IS NOT NULL
    OR NEW.retained_benchmark_campaign_id<>OLD.campaign_id
    OR (old_doc-ARRAY['campaign_id','retained_benchmark_campaign_id'])
      IS DISTINCT FROM (new_doc-ARRAY['campaign_id','retained_benchmark_campaign_id'])
    THEN RAISE EXCEPTION 'Only the original benchmark parent pointer may detach'; END IF;
  collection_:=CASE TG_TABLE_NAME WHEN 'progressive_generations' THEN 'generations' ELSE 'plans' END;
  SELECT item INTO saved FROM retained_fast_v2_benchmarks owner,
    LATERAL jsonb_array_elements(owner.proof->collection_) item
    WHERE owner.original_campaign_id=OLD.campaign_id AND item->>'id'=OLD.id::text;
  IF saved IS DISTINCT FROM old_doc THEN
    RAISE EXCEPTION 'Original benchmark row does not match the retained proof';
  END IF;
  IF TG_TABLE_NAME='progressive_generations' AND NOT EXISTS(
    SELECT FROM sim_campaign_plan_revisions p WHERE p.id=(old_doc->>'plan_revision_id')::uuid
      AND coalesce(p.campaign_id,p.retained_benchmark_campaign_id)=OLD.campaign_id)
    THEN RAISE EXCEPTION 'Benchmark generation lost its original plan'; END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER campaign_plan_benchmark_owner_guard BEFORE INSERT OR UPDATE OR DELETE
  ON sim_campaign_plan_revisions FOR EACH ROW EXECUTE FUNCTION guard_benchmark_ownership_transfer();
--> statement-breakpoint
CREATE TRIGGER progressive_generation_benchmark_owner_guard BEFORE INSERT OR UPDATE OR DELETE
  ON progressive_generations FOR EACH ROW EXECUTE FUNCTION guard_benchmark_ownership_transfer();
--> statement-breakpoint
CREATE FUNCTION remove_finished_fast_v2_benchmark(
  campaign_ uuid, benchmark_ text, source_ uuid, mode_ text, expected_proof_hash_ text DEFAULT NULL
) RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $$
DECLARE proof_ jsonb; hash_ text; ids_ uuid[]; ignored_ text[]; inv jsonb;
  entry_ record; parts_ text[]; n bigint; source_doc jsonb; scope_ jsonb;
BEGIN
  IF current_setting('transaction_isolation')<>'serializable' THEN
    RAISE EXCEPTION 'Benchmark removal requires a serializable transaction';
  END IF;
  IF mode_ NOT IN ('dry-run','apply') OR mode_ IS NULL
    OR (mode_='apply' AND (expected_proof_hash_ IS NULL OR expected_proof_hash_ !~ '^[a-f0-9]{64}$'))
    THEN RAISE EXCEPTION 'Benchmark apply requires an exact dry-run proof hash'; END IF;
  proof_:=finished_fast_v2_benchmark_proof(campaign_,benchmark_,source_);
  hash_:=encode(sha256(convert_to(proof_::text,'UTF8')),'hex');
  IF mode_='apply' THEN
    IF hash_ IS DISTINCT FROM expected_proof_hash_ THEN
      RAISE EXCEPTION 'Benchmark removal proof changed; obtain and review a new dry-run';
    END IF;
    INSERT INTO retained_fast_v2_benchmarks(original_campaign_id,benchmark_id,source_campaign_id,proof_hash,proof)
      VALUES(campaign_,benchmark_,source_,hash_,proof_);
    UPDATE progressive_generations SET campaign_id=NULL,retained_benchmark_campaign_id=campaign_
      WHERE campaign_id=campaign_;
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n<>2 THEN RAISE EXCEPTION 'Benchmark generation ownership changed'; END IF;
    UPDATE sim_campaign_plan_revisions SET campaign_id=NULL,retained_benchmark_campaign_id=campaign_
      WHERE campaign_id=campaign_;
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n<>jsonb_array_length(proof_->'plans') THEN RAISE EXCEPTION 'Benchmark plan ownership changed'; END IF;
    -- The complete immutable request payload and the exact attempt/job graph
    -- remain intact. This is the existing optional scheduling association only.
    UPDATE sim_jobs SET campaign_id=NULL WHERE campaign_id=campaign_;
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n<>jsonb_array_length(proof_#>'{ids,jobs}') THEN RAISE EXCEPTION 'Benchmark job ownership changed'; END IF;
    DELETE FROM sim_campaigns WHERE id=campaign_;
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n<>1 THEN RAISE EXCEPTION 'Benchmark campaign ownership changed'; END IF;

    -- Recheck every preserved row, not just row counts or coefficient values.
    -- Any unexpected cascade, trigger side effect or changed current pointer
    -- aborts the same transaction, including deletion of scheduling metadata.
    FOR entry_ IN SELECT key,value FROM jsonb_each(proof_->'retained') ORDER BY key LOOP
      parts_:=string_to_array(entry_.key,'.');
      scope_:=proof_->'retainedScopes'->entry_.key;
      SELECT coalesce(array_agg(value::uuid),ARRAY[]::uuid[]) INTO ids_
        FROM jsonb_array_elements_text(proof_->'ids'->(scope_->>'idSet'));
      SELECT coalesce(array_agg(value),ARRAY[]::text[]) INTO ignored_
        FROM jsonb_array_elements_text(scope_->'ignoredColumns');
      inv:=finished_benchmark_row_inventory(parts_[1]::regclass,parts_[2]::name,ids_,ignored_,true);
      IF inv IS DISTINCT FROM entry_.value THEN
        RAISE EXCEPTION 'Preserved benchmark dependency changed: %',entry_.key;
      END IF;
    END LOOP;
    SELECT jsonb_build_object('campaign',to_jsonb(s),
      'plans',coalesce((SELECT jsonb_agg(to_jsonb(p) ORDER BY p.id)
        FROM sim_campaign_plan_revisions p WHERE p.campaign_id=source_),'[]'::jsonb),
      'airfoils',coalesce((SELECT jsonb_agg(to_jsonb(a) ORDER BY a.airfoil_id)
        FROM sim_campaign_airfoils a WHERE a.campaign_id=source_),'[]'::jsonb),
      'conditions',coalesce((SELECT jsonb_agg(to_jsonb(sc) ORDER BY sc.id)
        FROM sim_campaign_conditions sc WHERE sc.campaign_id=source_),'[]'::jsonb),
      'targets',coalesce((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.id)
        FROM polar_analysis_targets t WHERE t.id IN (
          SELECT target_id FROM progressive_generation_targets WHERE generation_id IN (
            SELECT value::uuid FROM jsonb_array_elements_text(proof_#>'{ids,generations}')))),'[]'::jsonb),
      'executionRecipes',coalesce((SELECT jsonb_agg(to_jsonb(recipe) ORDER BY recipe.id)
        FROM progressive_cfd_execution_recipes recipe WHERE recipe.id IN (
          SELECT execution_recipe_id FROM progressive_cfd_attempts WHERE token IN (
            SELECT value::uuid FROM jsonb_array_elements_text(proof_#>'{ids,tokens}')))),'[]'::jsonb))
      INTO source_doc FROM sim_campaigns s WHERE s.id=source_;
    IF source_doc IS DISTINCT FROM proof_->'source'
      OR EXISTS(SELECT FROM sim_jobs WHERE campaign_id=campaign_)
      OR EXISTS(SELECT FROM progressive_generations WHERE campaign_id=campaign_)
      OR EXISTS(SELECT FROM sim_campaign_plan_revisions WHERE campaign_id=campaign_)
      THEN RAISE EXCEPTION 'Benchmark removal changed shared inputs or left scheduling ownership'; END IF;
  END IF;
  RETURN jsonb_build_object('mode',mode_,'status',CASE mode_ WHEN 'apply' THEN 'removed' ELSE 'ready' END,
    'campaignId',campaign_,'benchmarkId',benchmark_,'sourceCampaignId',source_,'proofHash',hash_,
    'retainedGenerationIds',proof_#>'{ids,generations}','retainedPlanRevisionIds',proof_#>'{ids,plans}',
    'counts',jsonb_build_object('jobs',jsonb_array_length(proof_#>'{ids,jobs}'),
      'resultAttempts',jsonb_array_length(proof_#>'{ids,resultAttempts}'),
      'currentResults',(SELECT count(*) FROM results WHERE current_result_attempt_id IN
        (SELECT value::uuid FROM jsonb_array_elements_text(proof_#>'{ids,resultAttempts}')))),
    'dependencies',proof_->'dependencies','retained',proof_->'retained');
END;
$$;
