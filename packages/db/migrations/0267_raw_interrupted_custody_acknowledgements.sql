-- Private manual preservation catalogue. These rows own no result, attempt,
-- publication, replay, scheduling or deletion authority. Raw histories remain
-- exclusively in the three immutable Google objects, never in PostgreSQL.
CREATE TABLE public.raw_interrupted_custody_acknowledgements (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  sim_job_id uuid NOT NULL REFERENCES public.sim_jobs(id) ON DELETE RESTRICT,
  dispatch_epoch_id uuid NOT NULL REFERENCES public.calculation_epochs(id) ON DELETE RESTRICT,
  dispatch_generation_id uuid NOT NULL REFERENCES public.progressive_generations(id) ON DELETE RESTRICT,
  promise_id uuid NOT NULL REFERENCES public.sync_sweep_promises(id) ON DELETE RESTRICT,
  registered_solver_id uuid NOT NULL REFERENCES public.registered_remote_solvers(id) ON DELETE RESTRICT,
  source_instance_id text NOT NULL,
  engine_job_id text NOT NULL,
  scope_sha256 text NOT NULL,
  acknowledgement_sha256 text NOT NULL UNIQUE,
  anchors text NOT NULL,
  verified_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CONSTRAINT raw_interrupted_custody_job_scope_uq UNIQUE (sim_job_id, scope_sha256),
  CHECK (engine_job_id = sim_job_id::text AND source_instance_id ~ '^[A-Za-z0-9._:-]{1,200}$'),
  CHECK (scope_sha256 ~ '^[a-f0-9]{64}$' AND acknowledgement_sha256 ~ '^[a-f0-9]{64}$'
    AND octet_length(anchors) BETWEEN 1 AND 262144
    AND encode(sha256(convert_to(anchors,'UTF8')),'hex') = acknowledgement_sha256)
);
--> statement-breakpoint
CREATE OR REPLACE FUNCTION public.enforce_raw_interrupted_custody_owner()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
DECLARE
  a jsonb := NEW.anchors::jsonb;
  s jsonb;
  b jsonb;
  r record;
  selected_alpha double precision;
  selected_unit text;
  object jsonb;
  item jsonb;
  key text;
  prefix text := 'solver-evidence-forensic-held-hz/v1/raw-interrupted/v2/';
BEGIN
  IF jsonb_typeof(a) <> 'object' OR
    (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(a) k) IS DISTINCT FROM
    ARRAY['authorizesCleanup','authorizesPublication','authorizesReplay','binding','hubInstanceId','objects','operator','owners','pins','purpose','readers','schemaVersion','scope','verification']::text[]
    OR a->>'purpose' <> 'raw-interrupted-hub-custody-ack-v1' OR a->'schemaVersion' IS DISTINCT FROM '1'::jsonb
    OR a->'authorizesCleanup' IS DISTINCT FROM 'false'::jsonb OR a->'authorizesPublication' IS DISTINCT FROM 'false'::jsonb
    OR a->'authorizesReplay' IS DISTINCT FROM 'false'::jsonb
    OR jsonb_typeof(a->'hubInstanceId') IS DISTINCT FROM 'string'
    OR a->>'hubInstanceId' !~ '^[A-Za-z0-9._:-]{1,200}$' THEN
    RAISE EXCEPTION 'Invalid raw interrupted custody document';
  END IF;
  s := convert_from(decode(a->>'scope','base64'),'UTF8')::jsonb;
  b := s->'binding';
  IF encode(sha256(decode(a->>'scope','base64')),'hex') IS DISTINCT FROM NEW.scope_sha256
    OR a#>>'{pins,scopeSha256}' IS DISTINCT FROM NEW.scope_sha256
    OR encode(sha256(decode(a->>'binding','base64')),'hex') IS DISTINCT FROM a#>>'{pins,bindingSha256}'
    OR convert_from(decode(a->>'binding','base64'),'UTF8')::jsonb IS DISTINCT FROM b
    OR s->>'purpose' <> 'raw-interrupted-forensic-copy-v1' OR s->'schemaVersion' IS DISTINCT FROM '1'::jsonb
    OR b->>'engineJobId' IS DISTINCT FROM NEW.engine_job_id
    OR b->>'sourceInstanceId' IS DISTINCT FROM NEW.source_instance_id
    OR b->>'epochId' IS DISTINCT FROM NEW.dispatch_epoch_id::text
    OR b->>'generationId' IS DISTINCT FROM NEW.dispatch_generation_id::text
    OR b->>'promiseId' IS DISTINCT FROM NEW.promise_id::text
    OR b->>'registeredSolverId' IS DISTINCT FROM NEW.registered_solver_id::text THEN
    RAISE EXCEPTION 'Raw interrupted custody scope differs';
  END IF;
  IF jsonb_typeof(b->'engineSourceSha256') IS DISTINCT FROM 'string'
    OR b->>'engineSourceSha256' !~ '^[a-f0-9]{64}$'
    OR jsonb_typeof(b->'assignmentSignature') IS DISTINCT FROM 'string'
    OR b->>'assignmentSignature' !~ '^[a-f0-9]{64}$'
    OR jsonb_typeof(b->'completedCases') IS DISTINCT FROM 'number'
    OR (b->>'completedCases')::integer NOT BETWEEN 0 AND 511
    OR jsonb_typeof(b#>'{stop,sequence}') IS DISTINCT FROM 'number'
    OR (b#>>'{stop,sequence}')::bigint NOT BETWEEN 1 AND 100000
    OR jsonb_typeof(b#>'{stop,contentSignature}') IS DISTINCT FROM 'string'
    OR b#>>'{stop,contentSignature}' !~ '^[a-f0-9]{64}$'
    OR jsonb_typeof(s#>'{selection,roots}') IS DISTINCT FROM 'array'
    OR jsonb_array_length(s#>'{selection,roots}') NOT BETWEEN 1 AND 64
    OR EXISTS(SELECT FROM jsonb_array_elements(s#>'{selection,roots}') path
      WHERE jsonb_typeof(path) IS DISTINCT FROM 'string' OR length(path#>>'{}') NOT BETWEEN 1 AND 240
        OR path#>>'{}' !~ '^[A-Za-z0-9_./-]+$'
        OR EXISTS(SELECT FROM unnest(string_to_array(path#>>'{}','/')) part WHERE part IN ('','.','..')))
    OR (SELECT count(DISTINCT path) FROM jsonb_array_elements(s#>'{selection,roots}') path)
       <> jsonb_array_length(s#>'{selection,roots}') THEN
    RAISE EXCEPTION 'Invalid raw custody scope values';
  END IF;
  IF (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(a->'pins') k) IS DISTINCT FROM
    ARRAY['authorizationSha256','bindingSha256','captureSha256','cloudSha256','envelopeSha256',
      'historicalCloudRuntimeSha256','historicalPackageSha256','historicalServersSha256','hubSemanticSha256','hzSemanticSha256','inventorySha256',
      'manualRestoreSha256','pointsSha256','rawReceiptSha256','reportsSha256','resultSha256','reviewSha256','scopeSha256',
      'semanticOwnerSha256','statusSha256','stopSha256','terminalSha256']::text[]
    OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(a->'verification') k) IS DISTINCT FROM
      ARRAY['dualReaderSha256','envelopeBytes','envelopeFormat','envelopeSha256','restoredFiles','streamBytes','streamSha256','verifiedLinks']::text[]
    OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(s) k) IS DISTINCT FROM ARRAY['binding','purpose','schemaVersion','selection']::text[]
    OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(b) k) IS DISTINCT FROM
      ARRAY['assignmentSignature','completedCases','engineJobId','engineSourceSha256','epochId','generationId','promiseId','registeredSolverId','sourceInstanceId','stop','units']::text[]
    OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(s->'selection') k) IS DISTINCT FROM ARRAY['kind','roots','unitId']::text[]
    OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(b->'stop') k) IS DISTINCT FROM
      ARRAY['assignmentSignature','contentSignature','sequence','simJobId','stoppedEngineJobId']::text[] THEN
    RAISE EXCEPTION 'Raw custody metadata fields differ';
  END IF;
  FOR key IN SELECT jsonb_object_keys(a->'pins') LOOP
    IF jsonb_typeof(a->'pins'->key) <> 'string' OR a->'pins'->>key !~ '^[a-f0-9]{64}$'
      THEN RAISE EXCEPTION 'Invalid raw custody digest'; END IF;
  END LOOP;
  IF (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(a->'readers') k) IS DISTINCT FROM ARRAY['current','historical']::text[]
    OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(a->'owners') k) IS DISTINCT FROM ARRAY['captured','current','historical']::text[]
    OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(a->'operator') k) IS DISTINCT FROM ARRAY['actor','operationId','reason']::text[]
    OR a#>>'{operator,operationId}' !~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
    OR jsonb_typeof(a#>'{operator,operationId}') IS DISTINCT FROM 'string'
    OR jsonb_typeof(a#>'{operator,actor}') IS DISTINCT FROM 'string'
    OR jsonb_typeof(a#>'{operator,reason}') IS DISTINCT FROM 'string'
    OR length(a#>>'{operator,actor}') NOT BETWEEN 1 AND 500
    OR length(a#>>'{operator,reason}') NOT BETWEEN 1 AND 500
    OR a#>>'{operator,actor}' !~ '^[ -~]+$' OR a#>>'{operator,reason}' !~ '^[ -~]+$'
    OR a#>>'{readers,historical,packageSha256}' IS DISTINCT FROM a#>>'{pins,historicalPackageSha256}' THEN
    RAISE EXCEPTION 'Raw custody reader or operator metadata differs';
  END IF;
  FOR item IN SELECT value FROM jsonb_each(a->'readers') LOOP
    IF (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(item) k) IS DISTINCT FROM
      ARRAY['baseSha256','hubEngineRevision','hubNodeRevision','hzEngineRevision','hzNodeRevision','ownerSha256','packageSha256','rawSha256','revision']::text[]
      OR EXISTS(SELECT FROM jsonb_each(item) t(k,v) WHERE jsonb_typeof(v) IS DISTINCT FROM 'string')
      OR EXISTS(SELECT FROM jsonb_each_text(item) t(k,v)
        WHERE (k='revision' OR k LIKE '%Revision') AND v !~ '^[a-f0-9]{40}$'
          OR k<>'revision' AND k NOT LIKE '%Revision' AND v !~ '^[a-f0-9]{64}$') THEN
      RAISE EXCEPTION 'Invalid raw custody reader pin';
    END IF;
  END LOOP;
  FOR item IN SELECT value FROM jsonb_each(a->'owners') LOOP
    IF (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(item) k) IS DISTINCT FROM ARRAY['hub','hz']::text[] THEN
      RAISE EXCEPTION 'Invalid raw custody owner pair';
    END IF;
    FOR object IN SELECT value FROM jsonb_each(item) LOOP
      IF (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(object) k) IS DISTINCT FROM ARRAY['nodeRuntimeSha256','ownerSha256']::text[]
        OR EXISTS(SELECT FROM jsonb_each(object) t(k,v) WHERE jsonb_typeof(v) IS DISTINCT FROM 'string')
        OR object->>'nodeRuntimeSha256' !~ '^[a-f0-9]{64}$' OR object->>'ownerSha256' !~ '^[a-f0-9]{64}$' THEN
        RAISE EXCEPTION 'Invalid raw custody owner pin';
      END IF;
    END LOOP;
  END LOOP;
  IF jsonb_typeof(b->'units') <> 'array' OR jsonb_array_length(b->'units') NOT BETWEEN 1 AND 512
    OR (SELECT count(DISTINCT u->>'unitId') FROM jsonb_array_elements(b->'units') u) <> jsonb_array_length(b->'units')
    OR (SELECT count(DISTINCT u->>'token') FROM jsonb_array_elements(b->'units') u) <> jsonb_array_length(b->'units') THEN
    RAISE EXCEPTION 'Invalid raw custody units';
  END IF;
  FOR item IN SELECT value FROM jsonb_array_elements(b->'units') LOOP
    IF (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(item) k) IS DISTINCT FROM ARRAY['alpha','token','unitId']::text[]
      OR item->>'unitId' !~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      OR item->>'token' !~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      OR jsonb_typeof(item->'alpha') <> 'number' OR (item->>'alpha')::double precision NOT BETWEEN -180 AND 180 THEN
      RAISE EXCEPTION 'Invalid raw custody unit';
    END IF;
  END LOOP;
  IF a#>>'{verification,envelopeFormat}' <> 'raw-interrupted-ustar-gzip-v2'
    OR EXISTS(SELECT FROM jsonb_each(a->'verification') t(k,v) WHERE
      (k IN ('envelopeFormat','envelopeSha256','streamSha256','dualReaderSha256') AND jsonb_typeof(v) IS DISTINCT FROM 'string')
      OR (k NOT IN ('envelopeFormat','envelopeSha256','streamSha256','dualReaderSha256') AND jsonb_typeof(v) IS DISTINCT FROM 'number'))
    OR a#>>'{verification,envelopeSha256}' !~ '^[a-f0-9]{64}$'
    OR a#>>'{verification,streamSha256}' !~ '^[a-f0-9]{64}$'
    OR a#>>'{verification,dualReaderSha256}' !~ '^[a-f0-9]{64}$'
    OR (a#>>'{verification,envelopeBytes}')::bigint < 18
    OR (a#>>'{verification,envelopeBytes}')::bigint >
      (a#>>'{verification,streamBytes}')::bigint + ceil((a#>>'{verification,streamBytes}')::numeric/1000) + 65536
    OR (a#>>'{verification,streamBytes}')::bigint NOT BETWEEN 10240 AND 17315823616
    OR (a#>>'{verification,restoredFiles}')::integer NOT BETWEEN 1 AND 100000
    OR (a#>>'{verification,verifiedLinks}')::integer NOT BETWEEN 0 AND 100000 THEN
    RAISE EXCEPTION 'Incomplete raw custody restoration';
  END IF;
  FOR key, object IN SELECT * FROM jsonb_each(a->'objects') LOOP
    IF key NOT IN ('archive','proof','capture') OR jsonb_typeof(object) <> 'object'
      OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(object) k) IS DISTINCT FROM
        ARRAY['bucket','byteSize','crc32c','generation','key','sha256']::text[]
      OR EXISTS(SELECT FROM jsonb_each(object) t(k,v) WHERE
        (k='byteSize' AND jsonb_typeof(v) IS DISTINCT FROM 'number')
        OR (k<>'byteSize' AND jsonb_typeof(v) IS DISTINCT FROM 'string'))
      OR object->>'bucket' !~ '^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$'
      OR object->>'sha256' !~ '^[a-f0-9]{64}$' OR jsonb_typeof(object->'generation') <> 'string'
      OR object->>'generation' !~ '^[1-9][0-9]{0,19}$'
      OR (object->>'generation')::numeric > 18446744073709551615
      OR object->>'crc32c' !~ '^[A-Za-z0-9+/]{6}==$'
      OR encode(decode(object->>'crc32c','base64'),'base64') <> object->>'crc32c'
      OR (object->>'byteSize')::bigint <= 0
      OR (key<>'archive' AND (object->>'byteSize')::bigint > 16777216)
      OR object->>'key' <> prefix || NEW.scope_sha256 || '/' || (object->>'sha256') ||
        (CASE key WHEN 'archive' THEN '.tar.gz' WHEN 'proof' THEN '.json' ELSE '.capture.json' END)
      OR object->>'bucket' <> a#>>'{objects,archive,bucket}' THEN
      RAISE EXCEPTION 'Invalid immutable raw custody object';
    END IF;
  END LOOP;
  IF (SELECT count(*) FROM jsonb_object_keys(a->'objects')) <> 3
    OR a#>>'{objects,archive,sha256}' <> a#>>'{verification,envelopeSha256}'
    OR a#>>'{objects,archive,byteSize}' <> a#>>'{verification,envelopeBytes}'
    OR a#>>'{objects,capture,sha256}' <> a#>>'{pins,captureSha256}' THEN
    RAISE EXCEPTION 'Raw custody object association differs';
  END IF;

  SELECT j.*, d.content_signature, d.envelope INTO r
  FROM public.sim_jobs j
  JOIN public.progressive_remote_dispatches d ON d.sim_job_id=j.id
  JOIN public.sync_sweep_promises p ON p.id=d.promise_id AND p.registered_solver_id=d.solver_id
    AND p.source_instance_id=NEW.source_instance_id AND p.status IN ('cancelled','expired')
  JOIN public.registered_remote_solvers solver ON solver.id=d.solver_id
    AND solver.instance_id=p.source_instance_id AND solver.revoked_at IS NULL
  JOIN public.progressive_generations g ON g.id=NEW.dispatch_generation_id
    AND g.campaign_id=j.campaign_id AND g.epoch_id=NEW.dispatch_epoch_id AND g.status IN ('active','attention')
  JOIN public.calculation_epochs e ON e.id=g.epoch_id AND e.current
  JOIN public.sim_campaigns c ON c.id=j.campaign_id AND c.current_plan_revision_id=g.plan_revision_id
    AND c.status IN ('active','attention','paused')
  JOIN public.sync_api_settings cfg ON cfg.id=1 AND NOT cfg.remote_solver_enabled
    AND cfg.instance_id::text=a->>'hubInstanceId'
  WHERE j.id=NEW.sim_job_id AND j.engine_job_id=NEW.engine_job_id
    AND j.status IN ('cancelled','failed','done') AND j.engine_state IN ('cancelled','failed','completed')
    AND j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL
    AND j.ingest_lease_token IS NULL AND j.ingest_lease_expires_at IS NULL
    AND d.promise_id=NEW.promise_id AND d.solver_id=NEW.registered_solver_id
    AND d.content_signature=b->>'assignmentSignature'
    AND d.envelope#>>'{scope,epochId}'=NEW.dispatch_epoch_id::text
    AND d.envelope#>>'{scope,generationId}'=NEW.dispatch_generation_id::text
    AND j.request_payload->'engineRequest'=d.envelope->'request'
    AND j.request_payload#>>'{remoteStartAuthorization,kind}'='authorized'
    AND j.request_payload#>>'{remoteStartAuthorization,executionId}'=j.id::text
    AND j.request_payload#>>'{remoteStartAuthorization,contentSignature}'=d.content_signature
    AND j.completed_cases=(b->>'completedCases')::integer
    AND j.total_cases=jsonb_array_length(b->'units') AND j.completed_cases<j.total_cases
  FOR SHARE OF d,p,solver,g,e,c,cfg NOWAIT;
  IF NOT FOUND THEN RAISE EXCEPTION 'No exact current Hub raw custody owner'; END IF;
  IF (SELECT jsonb_agg(jsonb_build_object('unitId',u->'unitId','token',u->'token','alpha',u->'alpha') ORDER BY n)
      FROM jsonb_array_elements(r.envelope#>'{scope,units}') WITH ORDINALITY t(u,n)) <> b->'units'
    OR b#>>'{stop,simJobId}' <> NEW.sim_job_id::text
    OR b#>>'{stop,stoppedEngineJobId}' <> NEW.engine_job_id
    OR b#>>'{stop,assignmentSignature}' <> r.content_signature THEN
    RAISE EXCEPTION 'Raw custody dispatch or stop differs';
  END IF;
  SELECT (u->>'alpha')::double precision,u->>'unitId' INTO selected_alpha,selected_unit
    FROM jsonb_array_elements(b->'units') WITH ORDINALITY t(u,n) WHERE n=r.completed_cases+1;
  IF s#>>'{selection,kind}'='whole-unreported-job' THEN
    IF r.completed_cases<>0 OR s#>'{selection,roots}'<>'["cases","meshes"]'::jsonb
      OR s#>'{selection,unitId}'<>'null'::jsonb THEN RAISE EXCEPTION 'Invalid whole raw scope'; END IF;
    selected_alpha := NULL;
  ELSIF s#>>'{selection,kind}'='next-unreported-angle' THEN
    IF s#>>'{selection,unitId}' IS DISTINCT FROM selected_unit
      OR s#>>'{selection,roots,0}' !~ ('^cases/[A-Za-z0-9_.-]+/transient_a'||r.completed_cases::text||'$')
      OR EXISTS(SELECT FROM jsonb_array_elements_text(s#>'{selection,roots}') WITH ORDINALITY t(path,n)
        WHERE n>1 AND path !~ '^meshes/[A-Za-z0-9_.-]+(/recipe-[a-f0-9]{64}/constant/polyMesh)?$')
      THEN RAISE EXCEPTION 'Invalid next raw angle'; END IF;
  ELSE RAISE EXCEPTION 'Unsupported raw custody selection'; END IF;
  IF NOT EXISTS(SELECT FROM public.progressive_remote_reports report WHERE report.sim_job_id=NEW.sim_job_id
      AND report.sequence=(b#>>'{stop,sequence}')::bigint AND report.content_signature=b#>>'{stop,contentSignature}')
    OR EXISTS(SELECT FROM public.progressive_remote_report_obligations WHERE sim_job_id=NEW.sim_job_id)
    OR EXISTS(SELECT FROM public.result_attempts x WHERE (x.sim_job_id=NEW.sim_job_id OR x.engine_job_id=NEW.engine_job_id)
      AND (selected_alpha IS NULL OR x.aoa_deg=selected_alpha))
    OR EXISTS(SELECT FROM public.results x WHERE (x.sim_job_id=NEW.sim_job_id OR x.engine_job_id=NEW.engine_job_id)
      AND (selected_alpha IS NULL OR x.aoa_deg=selected_alpha))
    OR EXISTS(SELECT FROM public.solver_evidence_artifacts x WHERE (x.sim_job_id=NEW.sim_job_id OR x.engine_job_id=NEW.engine_job_id)
      AND (selected_alpha IS NULL OR x.aoa_deg=selected_alpha))
    OR EXISTS(SELECT FROM public.progressive_cfd_attempts WHERE sim_job_id=NEW.sim_job_id AND outcome='running')
    OR EXISTS(SELECT FROM public.sync_brokered_evidence_uploads WHERE engine_job_id=NEW.engine_job_id
      AND (claim_expires_at>clock_timestamp() OR state<>'bound' OR revoked_at IS NOT NULL))
    OR EXISTS(SELECT FROM public.sim_jobs child WHERE child.id<>NEW.sim_job_id
      AND child.status IN ('pending','submitted','running','ingesting') AND
      (child.parent_job_id=NEW.sim_job_id OR child.engine_job_id=NEW.engine_job_id
        OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=NEW.engine_job_id)) THEN
    RAISE EXCEPTION 'Raw custody has changed report, scientific or live ownership';
  END IF;
  IF NOT (SELECT count(*)=(b#>>'{stop,sequence}')::bigint AND count(DISTINCT sequence)=count(*)
      AND min(sequence)=1 AND max(sequence)=(b#>>'{stop,sequence}')::bigint AND count(*)<=100000
    FROM public.progressive_remote_reports WHERE sim_job_id=NEW.sim_job_id) THEN
    RAISE EXCEPTION 'Raw custody report prefix is incomplete';
  END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER raw_interrupted_custody_owner BEFORE INSERT ON public.raw_interrupted_custody_acknowledgements
  FOR EACH ROW EXECUTE FUNCTION public.enforce_raw_interrupted_custody_owner();
--> statement-breakpoint
CREATE OR REPLACE FUNCTION public.reject_raw_interrupted_custody_mutation()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN RAISE EXCEPTION 'Raw interrupted custody acknowledgements are immutable'; END $$;
--> statement-breakpoint
CREATE TRIGGER raw_interrupted_custody_immutable BEFORE UPDATE OR DELETE ON public.raw_interrupted_custody_acknowledgements
  FOR EACH ROW EXECUTE FUNCTION public.reject_raw_interrupted_custody_mutation();
--> statement-breakpoint
CREATE TRIGGER raw_interrupted_custody_no_truncate BEFORE TRUNCATE ON public.raw_interrupted_custody_acknowledgements
  FOR EACH STATEMENT EXECUTE FUNCTION public.reject_raw_interrupted_custody_mutation();
--> statement-breakpoint
CREATE UNIQUE INDEX raw_interrupted_custody_archive_uq ON public.raw_interrupted_custody_acknowledgements
  (((anchors::jsonb)#>>'{objects,archive,bucket}'),((anchors::jsonb)#>>'{objects,archive,key}'),((anchors::jsonb)#>>'{objects,archive,generation}'));
