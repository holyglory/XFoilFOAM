-- Derived, disposable publication evidence only. No credit, fit, result or
-- selection changes on migration. 0281 must already be installed.
CREATE TABLE public.progressive_model_publications (
  model_id text PRIMARY KEY REFERENCES public.progressive_polar_models(id) ON DELETE CASCADE,
  policy_sha256 text NOT NULL CHECK (policy_sha256 ~ '^[0-9a-f]{64}$'),
  allowed boolean NOT NULL,
  dependencies uuid[] NOT NULL CHECK (cardinality(dependencies) BETWEEN 1 AND 1537),
  checked_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
--> statement-breakpoint
-- Exact reverse keys, including the archive even when the member is absent.
-- No pending list scan on every archive registration.
CREATE INDEX progressive_model_publications_dependencies
  ON public.progressive_model_publications USING gin (dependencies) WITH (fastupdate=off);
--> statement-breakpoint
-- Changing a source must serialize with the *first* publication even when
-- there is no visible certificate to delete. Fixed-size lock stripes avoid
-- one persistent write per incoming fact. Collisions only serialize, never
-- broaden invalidation. Writers take SHARE, reviewers try NO KEY UPDATE.
CREATE TABLE public.progressive_publication_fences (
  slot integer PRIMARY KEY CHECK (slot BETWEEN 0 AND 65535),
  marker boolean NOT NULL DEFAULT false
) WITH (fillfactor=75);
--> statement-breakpoint
INSERT INTO public.progressive_publication_fences(slot) SELECT generate_series(0,65535);
--> statement-breakpoint
CREATE FUNCTION public.progressive_publication_slots(keys uuid[]) RETURNS integer[]
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path=pg_catalog AS $$
  SELECT ARRAY(SELECT DISTINCT hashtext(k::text) & 65535 FROM unnest(keys) k WHERE k IS NOT NULL ORDER BY 1)
$$;
--> statement-breakpoint
CREATE FUNCTION public.progressive_publication_keys(wanted text) RETURNS uuid[]
LANGUAGE plpgsql STABLE STRICT SET search_path=pg_catalog,public,pg_temp AS $$
BEGIN
  RETURN ARRAY(
    SELECT DISTINCT value FROM (
      SELECT left(wanted,32)::uuid AS value
      UNION ALL
      SELECT key.value
      FROM (SELECT result_attempt_id FROM progressive_polar_model_evidence
            WHERE model_id=wanted LIMIT 257) m
      JOIN result_attempts a ON a.id=m.result_attempt_id
      LEFT JOIN solver_evidence_archives ar ON ar.result_attempt_id=a.id AND ar.state='current'
      LEFT JOIN solver_evidence_artifact_members d ON d.archive_id=ar.id AND d.member_path='openfoam/system/fvSchemes'
      CROSS JOIN LATERAL unnest(ARRAY[a.id,a.result_id,a.sim_job_id,ar.id,ar.blob_id,d.artifact_id]) key(value)
    ) facts WHERE value IS NOT NULL ORDER BY value);
END
$$;
--> statement-breakpoint
-- Frozen inline requestedOrderModelSql() from 0281. The application queries
-- only the exact policy hash it implements. The integration test compares
-- this expression to Drizzle's rendering, including all dictionary witnesses.
CREATE FUNCTION public.progressive_publication_check(wanted text) RETURNS boolean
LANGUAGE plpgsql STABLE STRICT SET search_path=pg_catalog,public,pg_temp AS $policy$
BEGIN
RETURN (
SELECT
NOT EXISTS (
    SELECT FROM progressive_polar_model_evidence scheme_input
    WHERE scheme_input.model_id="model".id
    AND CASE COALESCE((
    SELECT CASE
      -- The forensic dictionary reader proves its own reason even when
      -- the same attempt has an independent permanent publication hold.
      WHEN EXISTS (SELECT FROM result_wall_withdrawals wall
        WHERE wall.result_attempt_id=scheme_raw.id) THEN 'crossed_wall'
      WHEN scheme_raw.regime IS DISTINCT FROM 'rans' OR scheme_raw.unsteady
        OR scheme_raw.evidence_payload->>'fidelity' IN ('urans_precalc','urans_full')
        THEN 'not_applicable'
      -- Only the separately proved, attempt-specific endpoint withdrawal is
      -- durable here. A missing historical clock is never a negative finding.
      WHEN EXISTS (
        SELECT FROM result_classifications field_review
        WHERE field_review.result_attempt_id=scheme_raw.id AND field_review.state='rejected'
          AND 'rans-stale-terminal-fields'=ANY(field_review.reasons)
      ) THEN 'stale_fields'
      WHEN scheme_raw.first_order_fallback OR scheme_raw.evidence_payload->'first_order_fallback'='true'::jsonb
        THEN 'declared_fallback'
      -- Pre-contract evidence has no requested momentum order. Density-based
      -- reconstruction and transient schemes have separate physical gates.
      WHEN (scheme_job.has_request IS NOT TRUE AND scheme_raw.solver_runtime_build_id IS NULL)
        OR (scheme_job.solver)->>'flow_solver_family' IN ('rhoCentralFoam','rhoPimpleFoam')
        THEN 'not_applicable'
      WHEN (scheme_job.solver)->>'momentum_scheme' IN ('linearUpwind','upwind') THEN (
        SELECT CASE WHEN witness.momentum=(scheme_job.solver)->>'momentum_scheme' THEN 'matched' ELSE 'mismatch' END
        FROM solver_evidence_archives scheme_ar
        JOIN solver_evidence_blobs scheme_blob ON scheme_blob.id=scheme_ar.blob_id
          AND scheme_blob."verifiedAt" IS NOT NULL AND scheme_blob.backend='gcs' AND scheme_blob.compression='zstd'
          AND scheme_blob.mime_type='application/zstd' AND btrim(scheme_blob.bucket)<>''
          AND scheme_blob.generation ~ '^[1-9][0-9]{0,19}$' AND scheme_blob.byte_size>0
          AND scheme_blob.sha256 ~ '^[0-9a-f]{64}$'
        JOIN solver_evidence_artifact_members scheme_member ON scheme_member.archive_id=scheme_ar.id
          AND scheme_member.member_path='openfoam/system/fvSchemes'
        JOIN solver_evidence_artifacts scheme_dict ON scheme_dict.id=scheme_member.artifact_id
          AND scheme_dict.result_attempt_id=scheme_ar.result_attempt_id AND scheme_dict.result_id=scheme_ar.result_id
          AND scheme_dict.kind='dictionary' AND scheme_dict.role='dictionary'
        JOIN (VALUES
  ('simpleFoam','linearUpwind',1386,'134ada53a61513d991946f7e548e1de8c8bf82e8ec3a14bea0367d39737b145e'),
  ('simpleFoam','upwind',1372,'2f372f6296f60f1ad91e242fac0402af1f5d8ef36b7c235588a262b6d9763cde'),
  ('rhoSimpleFoam','linearUpwind',1666,'167be2b16c6ae8830a357a20a0f4e760b6192f94e516f1fdb99cc23f40fd552c'),
  ('rhoSimpleFoam','upwind',1610,'9e0f41ea07301e17a2d3b29473a31acacda9dd764aa01bb93b36362d8cd59256')
) AS witness(family, momentum, bytes, digest) ON witness.family=(scheme_job.solver)->>'flow_solver_family'
          AND witness.digest=scheme_dict.sha256 AND witness.bytes=scheme_dict.byte_size
        WHERE scheme_ar.result_attempt_id=scheme_raw.id AND scheme_ar.result_id=scheme_raw.result_id
          AND scheme_ar.state='current' AND scheme_dict.sim_job_id=scheme_job.id
          AND scheme_dict.airfoil_id=scheme_raw.airfoil_id AND scheme_dict.aoa_deg=scheme_raw.aoa_deg
          AND scheme_job.engine_job_id=scheme_raw.engine_job_id AND scheme_job.airfoil_id=scheme_raw.airfoil_id
          AND scheme_dict.engine_job_id=scheme_raw.engine_job_id
          AND scheme_dict.engine_case_slug=scheme_raw.engine_case_slug
          AND scheme_dict.solver_implementation_id=scheme_raw.solver_implementation_id
          AND scheme_dict.solver_runtime_build_id=scheme_raw.solver_runtime_build_id
          AND scheme_dict.method_key=scheme_raw.method_key AND scheme_raw.method_key='openfoam.rans'
      )
    END
    FROM result_attempts scheme_raw
    -- Read only this execution. Materialize its small solver object once
    -- instead of inflating the whole request at each comparison.
    LEFT JOIN LATERAL (
      SELECT job.id, job.engine_job_id, job.airfoil_id, job.request_payload ? 'engineRequest' AS has_request,
        job.request_payload#>'{engineRequest,solver}' AS solver
      FROM sim_jobs job WHERE job.id=scheme_raw.sim_job_id OFFSET 0
    ) scheme_job ON true
    WHERE scheme_raw.id=scheme_input.result_attempt_id::uuid
  ),'unverified')
      WHEN 'matched' THEN false
      WHEN 'not_applicable' THEN false
      ELSE (
        (SELECT count(*)=1 AND bool_and(observation->'eligible'='false'::jsonb
            AND observation->'coefficients'='null'::jsonb AND observation->'standard_error'='null'::jsonb
            AND observation->>'exclusion_reason' IN ('rans-declared-first-order-fallback',
              'rans-momentum-scheme-mismatch','rans-unverified-momentum-scheme','ambiguous-rans-force-generation',
              'rans-stale-terminal-fields','crossed-airfoil-wall-v1'))
          FROM jsonb_array_elements("model".request->'observations') observation
          WHERE observation->>'attempt_id'=scheme_input.result_attempt_id::text) IS NOT TRUE
        OR EXISTS (SELECT FROM jsonb_array_elements("model".request->'histories') history
          WHERE history#>>'{observation,attempt_id}'=scheme_input.result_attempt_id::text)
        OR EXISTS (SELECT FROM jsonb_array_elements("model".response#>'{estimate,contributors}') contribution
          WHERE contribution->>'attempt_id'=scheme_input.result_attempt_id::text)
      )
    END
  )
FROM progressive_polar_models model WHERE model.id=wanted
);
END
$policy$;
--> statement-breakpoint
-- The inserted model ID is the only input. Even a direct INSERT cannot
-- supply its verdict, version or reverse dependencies. Never accept a
-- request/history/contributor orphaned by a missing membership.
CREATE FUNCTION public.prove_progressive_publication() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
DECLARE
  keys uuid[] := progressive_publication_keys(NEW.model_id);
  slots integer[] := progressive_publication_slots(keys);
  members text[];
  locked integer;
  linked boolean;
BEGIN
  IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
    RETURN NULL;
  END IF;
  -- Skip a busy publication instead of holding a solver writer hostage.
  -- Bump the locked rows so a concurrent repeatable-read source writer
  -- cannot silently invalidate against a snapshot predating this proof.
  BEGIN
    PERFORM slot FROM progressive_publication_fences WHERE slot=ANY(slots)
      ORDER BY slot FOR NO KEY UPDATE NOWAIT;
    UPDATE progressive_publication_fences SET marker=NOT marker WHERE slot=ANY(slots);
    GET DIAGNOSTICS locked = ROW_COUNT;
    IF locked <> cardinality(slots)
      THEN RAISE EXCEPTION 'Missing model publication fence'; END IF;
  EXCEPTION WHEN lock_not_available THEN
    RETURN NULL;
  END;
  -- A fresh statement snapshot after all locks. A changed dependency set
  -- needs another pass, even if the new proof would otherwise look sound.
  IF keys IS DISTINCT FROM progressive_publication_keys(NEW.model_id) THEN RETURN NULL; END IF;
  members := ARRAY(SELECT result_attempt_id::text FROM progressive_polar_model_evidence
                   WHERE model_id=NEW.model_id LIMIT 257);
  IF cardinality(members)>256 THEN RETURN NULL; END IF;
  SELECT NOT EXISTS (
    SELECT FROM (
      SELECT o->>'attempt_id' AS id FROM jsonb_array_elements(m.request->'observations') o
      UNION ALL SELECT h#>>'{observation,attempt_id}' FROM jsonb_array_elements(m.request->'histories') h
      UNION ALL SELECT c->>'attempt_id' FROM jsonb_array_elements(m.response#>'{estimate,contributors}') c
    ) inputs WHERE (inputs.id=ANY(members)) IS NOT TRUE
  ) INTO STRICT linked FROM progressive_polar_models m WHERE m.id=NEW.model_id;
  NEW.dependencies := keys;
  NEW.policy_sha256 := 'e383931f23f45d78ad1ce7f94d0da6183ade9c310f22773a9edf7b0b49c97698';
  NEW.allowed := linked AND progressive_publication_check(NEW.model_id) IS TRUE;
  NEW.checked_at := clock_timestamp();
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER progressive_publication_proof BEFORE INSERT ON public.progressive_model_publications
  FOR EACH ROW EXECUTE FUNCTION public.prove_progressive_publication();
--> statement-breakpoint
CREATE TRIGGER progressive_publication_immutable BEFORE UPDATE ON public.progressive_model_publications
  FOR EACH ROW EXECUTE FUNCTION public.reject_progressive_artifact_update();
--> statement-breakpoint
-- New writers and a writer still draining during control cutover both use
-- the same proof at publication. The existing geometry and fit checks remain
-- live joins, including for a policy refresh that retains the old pointer.
CREATE FUNCTION public.publish_progressive_fit_order() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
DECLARE
  wanted text := CASE WHEN NEW.state='ready' THEN NEW.model_id ELSE NEW.policy_refresh_model_id END;
BEGIN
  IF wanted IS NOT NULL AND NOT EXISTS (SELECT FROM progressive_model_publications WHERE model_id=wanted) THEN
    INSERT INTO progressive_model_publications(model_id) VALUES(wanted) ON CONFLICT DO NOTHING;
  END IF;
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER progressive_selected_order AFTER INSERT OR UPDATE OF model_id,policy_refresh_model_id,state
  ON public.progressive_polar_fit_work FOR EACH ROW
  WHEN (NEW.model_id IS NOT NULL OR NEW.policy_refresh_model_id IS NOT NULL)
  EXECUTE FUNCTION public.publish_progressive_fit_order();
--> statement-breakpoint
CREATE FUNCTION public.revoke_progressive_publications() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public,pg_temp AS $$
DECLARE
  keys uuid[];
  slots integer[];
  locked integer;
BEGIN
  IF TG_OP='TRUNCATE' THEN
    DELETE FROM progressive_model_publications;
    RETURN NULL;
  END IF;
  CASE TG_TABLE_NAME
    WHEN 'progressive_polar_model_evidence' THEN
      keys := ARRAY[left(OLD.model_id,32)::uuid,left(NEW.model_id,32)::uuid];
    WHEN 'progressive_polar_models' THEN
      keys := ARRAY[left(OLD.id,32)::uuid,left(NEW.id,32)::uuid];
    WHEN 'solver_evidence_artifact_members' THEN
      keys := ARRAY[OLD.archive_id,NEW.archive_id];
    WHEN 'solver_evidence_archives' THEN
      keys := ARRAY[OLD.result_attempt_id,NEW.result_attempt_id];
    WHEN 'result_classifications','result_wall_withdrawals' THEN
      keys := ARRAY[coalesce(OLD.result_attempt_id,OLD.result_id),coalesce(NEW.result_attempt_id,NEW.result_id)];
    WHEN 'result_review_verdicts' THEN
      keys := ARRAY[OLD.result_id,NEW.result_id];
    ELSE
      keys := ARRAY[OLD.id,NEW.id];
  END CASE;
  keys := array_remove(keys,NULL);
  IF cardinality(keys)=0 THEN RETURN NULL; END IF;
  slots := progressive_publication_slots(keys);
  -- Even on an empty cache: a first proof could still be uncommitted.
  PERFORM slot FROM progressive_publication_fences WHERE slot=ANY(slots) ORDER BY slot FOR SHARE;
  GET DIAGNOSTICS locked = ROW_COUNT;
  IF locked<>cardinality(slots) THEN RAISE EXCEPTION 'Missing model publication fence'; END IF;
  -- Separate volatile statement, hence a fresh snapshot after waiting.
  DELETE FROM progressive_model_publications WHERE dependencies && keys;
  RETURN NULL;
END $$;
--> statement-breakpoint
CREATE TRIGGER publication_member_change AFTER INSERT OR UPDATE OR DELETE ON public.progressive_polar_model_evidence
  FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_model_change AFTER UPDATE ON public.progressive_polar_models
  FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_execution_change AFTER UPDATE OF id,engine_job_id,airfoil_id,request_payload
  OR DELETE ON public.sim_jobs FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_attempt_change AFTER UPDATE OR DELETE ON public.result_attempts
  FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_result_change AFTER UPDATE OR DELETE ON public.results
  FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_quality_change AFTER INSERT OR UPDATE OF result_attempt_id,result_id,state,reasons,
  regime,airfoil_id,simulation_preset_revision_id,classifier_version,aoa_deg,superseded_by_result_id
  OR DELETE ON public.result_classifications FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_wall_change AFTER INSERT OR UPDATE OR DELETE ON public.result_wall_withdrawals
  FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_review_change AFTER INSERT OR UPDATE OR DELETE ON public.result_review_verdicts
  FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_archive_change AFTER INSERT OR UPDATE OR DELETE ON public.solver_evidence_archives
  FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_dictionary_add AFTER INSERT ON public.solver_evidence_artifact_members
  FOR EACH ROW WHEN (NEW.member_path='openfoam/system/fvSchemes')
  EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_dictionary_remove AFTER DELETE ON public.solver_evidence_artifact_members
  FOR EACH ROW WHEN (OLD.member_path='openfoam/system/fvSchemes')
  EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
-- Linked artifacts, memberships and blobs are already immutable (0067).
-- Cover changes independently of the write guards.
CREATE TRIGGER publication_dictionary_change AFTER UPDATE ON public.solver_evidence_artifact_members
  FOR EACH ROW WHEN ('openfoam/system/fvSchemes' IN (OLD.member_path,NEW.member_path))
  EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_artifact_change AFTER UPDATE ON public.solver_evidence_artifacts
  FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
CREATE TRIGGER publication_blob_change AFTER UPDATE OR DELETE ON public.solver_evidence_blobs
  FOR EACH ROW EXECUTE FUNCTION public.revoke_progressive_publications();
--> statement-breakpoint
DO $$
DECLARE relation_name text;
BEGIN
  FOREACH relation_name IN ARRAY ARRAY['progressive_polar_model_evidence','result_attempts','results',
    'sim_jobs','result_classifications','result_wall_withdrawals','result_review_verdicts',
    'solver_evidence_archives','solver_evidence_artifact_members','solver_evidence_artifacts','solver_evidence_blobs']
  LOOP
    EXECUTE format('CREATE TRIGGER publication_truncate AFTER TRUNCATE ON public.%I
      FOR EACH STATEMENT EXECUTE FUNCTION public.revoke_progressive_publications()', relation_name);
  END LOOP;
END $$;
