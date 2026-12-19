-- A disposal fence, not a scheduler lock or a change to scientific evidence.
-- Empty until the exact operator prepares it. No data scans or remote I/O run
-- while installing the guards. The operator drains pre-preparation transactions
-- by observation, then adopts under this one private row lock.
CREATE TABLE retired_fast_v2_scratch_fence (
  campaign_id uuid PRIMARY KEY CHECK (campaign_id='745a31d2-ea7c-4784-84d5-c1a06613fbbf'),
  proof_hash text NOT NULL CHECK (proof_hash ~ '^[a-f0-9]{64}$'),
  role text NOT NULL CHECK (role IN ('hub','hz')),
  plan text NOT NULL CHECK (plan ~ '^[a-f0-9]{64}$'),
  source_hash text NOT NULL CHECK (source_hash ~ '^[a-f0-9]{64}$'),
  scope jsonb NOT NULL CHECK (jsonb_typeof(scope)='object'),
  prepared_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  visible_after timestamptz,
  publication_xid xid,
  active_at timestamptz
);
--> statement-breakpoint
CREATE TABLE retired_fast_v2_scratch_keys (
  kind text NOT NULL,
  id text NOT NULL CHECK (id ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'),
  PRIMARY KEY (kind,id)
);
--> statement-breakpoint
CREATE INDEX retired_fast_v2_scratch_keys_id_idx ON retired_fast_v2_scratch_keys(id,kind);
--> statement-breakpoint
-- Prepared identities are already expressly retired. Polling workers skip
-- them; the trigger remains the final check for races and explicit recovery.
CREATE FUNCTION retired_fast_v2_scratch_contains(kind_ text,id_ text)
RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT EXISTS(SELECT FROM retired_fast_v2_scratch_keys WHERE kind=kind_ AND id=id_)
$$;
--> statement-breakpoint
-- Include composite FK columns as well as the non-FK engine/report identities.
-- Shared airfoils, targets, recipes and setup revisions are deliberately absent.
CREATE FUNCTION retired_fast_v2_scratch_rules(schema_ text DEFAULT current_schema())
RETURNS TABLE(relation_ regclass, rules_ jsonb) LANGUAGE sql STABLE AS $$
  WITH roots(table_,column_,kind_) AS (VALUES
    ('sim_jobs','id','jobs'),('results','id','results'),
    ('result_attempts','id','resultAttempts'),
    ('solver_evidence_artifacts','id','evidenceArtifacts'),('result_media','id','media'),
    ('progressive_generations','id','generations'),
    ('sim_campaign_plan_revisions','id','plans'),('progressive_work','id','work'),
    ('progressive_cfd_units','id','units'),('progressive_cfd_attempts','token','tokens'),
    ('sync_sweep_promises','id','promises'),
    ('solver_evidence_archives','id','evidenceArchives'),
    ('solver_evidence_blobs','id','evidenceBlobs')),
  columns_ AS (
    SELECT c.oid,a.attname,coalesce(root.kind_,fk.kind_,CASE a.attname
      WHEN 'generation_id' THEN 'generations' WHEN 'source_generation_id' THEN 'generations'
      WHEN 'work_id' THEN 'work' WHEN 'unit_id' THEN 'units'
      WHEN 'attempt_token' THEN 'tokens' WHEN 'source_attempt_token' THEN 'tokens'
      WHEN 'sim_job_id' THEN 'jobs' WHEN 'engine_job_id' THEN 'jobs'
      WHEN 'source_engine_job_id' THEN 'jobs' WHEN 'execution_id' THEN 'jobs'
      WHEN 'result_id' THEN 'results' WHEN 'result_attempt_id' THEN 'resultAttempts'
      WHEN 'promise_id' THEN 'promises'
      WHEN 'storage_key' THEN 'jobPath' WHEN 'object_key' THEN 'jobPath'
      WHEN 'local_storage_key' THEN 'jobPath' WHEN 'source_storage_key' THEN 'jobPath'
      ELSE CASE WHEN a.atttypid IN ('json'::regtype,'jsonb'::regtype)
        AND a.attname IN ('request_payload','envelope','authorization','proof','metadata','source_context')
        AND c.relname NOT IN ('registered_remote_solvers','sync_remote_instances','sync_settings','calculation_epochs')
        THEN 'document' END END) AS kind_
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
    LEFT JOIN roots root ON root.table_=c.relname AND root.column_=a.attname
    LEFT JOIN LATERAL (
      SELECT r.kind_ FROM pg_constraint k
      CROSS JOIN LATERAL unnest(k.conkey,k.confkey) cols(child_,parent_)
      JOIN pg_class parent ON parent.oid=k.confrelid
      JOIN pg_namespace pn ON pn.oid=parent.relnamespace AND pn.nspname=schema_
      JOIN pg_attribute pa ON pa.attrelid=parent.oid AND pa.attnum=cols.parent_
      JOIN roots r ON r.table_=parent.relname AND r.column_=pa.attname
      WHERE k.contype='f' AND k.conrelid=c.oid AND cols.child_=a.attnum
      ORDER BY r.kind_ LIMIT 1
    ) fk ON true
    WHERE n.nspname=schema_ AND c.relkind='r'
      AND c.relname NOT IN ('retired_fast_v2_scratch_fence','retired_fast_v2_scratch_keys')
      AND (a.atttypid IN ('uuid'::regtype,'text'::regtype,'json'::regtype,'jsonb'::regtype))
  )
  SELECT oid::regclass,jsonb_agg(jsonb_build_object('column',attname,'kind',kind_) ORDER BY attname)
  FROM columns_ WHERE kind_ IS NOT NULL GROUP BY oid ORDER BY oid
$$;
--> statement-breakpoint
CREATE FUNCTION guard_retired_fast_v2_scratch() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE rule_ jsonb; doc_ jsonb; value_ text; matched_ boolean:=false; active_ timestamptz; n_ bigint;
BEGIN
  IF TG_OP='UPDATE' AND NEW IS NOT DISTINCT FROM OLD THEN RETURN NEW; END IF;
  -- The empty-key check is indexed and does not lock a production writer.
  EXECUTE format('SELECT EXISTS(SELECT FROM %I.retired_fast_v2_scratch_keys)',TG_TABLE_SCHEMA)
    INTO matched_;
  IF NOT matched_ THEN
    IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
  END IF;
  matched_:=false;
  FOR doc_ IN SELECT value FROM jsonb_array_elements(CASE TG_OP
    WHEN 'INSERT' THEN jsonb_build_array(to_jsonb(NEW))
    WHEN 'DELETE' THEN jsonb_build_array(to_jsonb(OLD))
    ELSE jsonb_build_array(to_jsonb(OLD),to_jsonb(NEW)) END)
  LOOP
    FOR rule_ IN SELECT value FROM jsonb_array_elements(TG_ARGV[0]::jsonb) LOOP
      IF rule_->>'kind'='document' THEN
        EXECUTE format($query$
          SELECT EXISTS(SELECT FROM jsonb_path_query($1,'$.** ? (@.type() == "string")') v,
            %I.retired_fast_v2_scratch_keys k
            WHERE v#>>'{}'=k.id OR (k.kind='jobs' AND
              k.id=substring(v#>>'{}' FROM '(?:^|/)jobs/([a-f0-9-]{36})(?:/|$)')))
        $query$,TG_TABLE_SCHEMA) INTO matched_ USING doc_->(rule_->>'column');
      ELSE
        value_:=doc_->>(rule_->>'column');
        IF value_ IS NULL THEN CONTINUE; END IF;
        EXECUTE format('SELECT EXISTS(SELECT FROM %I.retired_fast_v2_scratch_keys
          WHERE (kind=$1 AND id=$2) OR ($1=''jobPath'' AND kind=''jobs''
            AND id=substring($2 FROM ''(?:^|/)jobs/([a-f0-9-]{36})(?:/|$)'')))',TG_TABLE_SCHEMA)
          INTO matched_ USING rule_->>'kind',value_;
      END IF;
      EXIT WHEN matched_;
    END LOOP;
    EXIT WHEN matched_;
  END LOOP;
  IF matched_ THEN
    -- Older snapshots cannot ignore a newly committed fence. Activation also
    -- refuses every transaction predating key publication, including 2PC.
    IF current_setting('transaction_isolation')<>'read committed' THEN
      RAISE EXCEPTION 'Retired Fast-v2 scratch mutation requires a current read-committed snapshot';
    END IF;
    EXECUTE format('SELECT active_at FROM %I.retired_fast_v2_scratch_fence FOR SHARE',TG_TABLE_SCHEMA)
      INTO active_;
    GET DIAGNOSTICS n_=ROW_COUNT;
    IF n_<>1 OR active_ IS NOT NULL THEN
      RAISE EXCEPTION 'Retired Fast-v2 scratch is durably fenced';
    END IF;
  END IF;
  IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END;
$$;
--> statement-breakpoint
CREATE FUNCTION install_retired_fast_v2_scratch_guard(target_ regclass,schema_ text DEFAULT current_schema())
RETURNS text LANGUAGE plpgsql AS $$
DECLARE rules_ jsonb;
BEGIN
  SELECT r.rules_ INTO rules_ FROM retired_fast_v2_scratch_rules(schema_) r WHERE r.relation_=target_;
  IF rules_ IS NULL THEN RAISE EXCEPTION 'No reviewed scratch identity columns on this relation'; END IF;
  IF EXISTS(SELECT FROM pg_trigger t WHERE t.tgrelid=target_ AND t.tgname='retired_fast_v2_scratch_guard'
    AND t.tgenabled='O' AND t.tgtype=31 AND t.tgfoid='guard_retired_fast_v2_scratch()'::regprocedure
    AND t.tgargs=convert_to(rules_::text,'UTF8')||decode('00','hex')) THEN RETURN 'current'; END IF;
  BEGIN
    EXECUTE format('CREATE OR REPLACE TRIGGER retired_fast_v2_scratch_guard BEFORE INSERT OR UPDATE OR DELETE
      ON %s FOR EACH ROW EXECUTE FUNCTION guard_retired_fast_v2_scratch(%L)',target_,rules_::text);
    EXECUTE format('ALTER TABLE %s ENABLE TRIGGER retired_fast_v2_scratch_guard',target_);
  EXCEPTION WHEN lock_not_available THEN RETURN 'held-busy'; END;
  RETURN 'installed';
END;
$$;
--> statement-breakpoint
-- Installation is deliberately NOT part of the migration transaction. The
-- operator calls the single-table installer in separate autocommit statements
-- with a short lock timeout, never accumulating DDL locks across shared tables.
CREATE FUNCTION retired_fast_v2_scratch_guards_ready(schema_ text DEFAULT current_schema())
RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT NOT EXISTS(SELECT FROM retired_fast_v2_scratch_rules(schema_) r WHERE NOT EXISTS (
    SELECT FROM pg_trigger t WHERE t.tgrelid=r.relation_ AND t.tgname='retired_fast_v2_scratch_guard'
      AND t.tgenabled='O' AND t.tgtype=31
      AND t.tgfoid='guard_retired_fast_v2_scratch()'::regprocedure
      AND t.tgargs=convert_to(r.rules_::text,'UTF8')||decode('00','hex')))
$$;
--> statement-breakpoint
CREATE FUNCTION check_retired_fast_v2_scratch_guards(schema_ text DEFAULT current_schema())
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  IF NOT retired_fast_v2_scratch_guards_ready(schema_)
    THEN RAISE EXCEPTION 'Retired Fast-v2 scratch guard coverage changed'; END IF;
END;
$$;
--> statement-breakpoint
-- A newly introduced FK consumer is not licensed by an old ownership proof.
-- Compare bounded, indexed counts without the row locks used during the old
-- campaign transfer. The controller runs this again under the private fence.
CREATE FUNCTION retired_fast_v2_scratch_reference_holds(ids_ jsonb, baseline_ jsonb,
  schema_ text DEFAULT current_schema()) RETURNS jsonb LANGUAGE plpgsql STABLE AS $$
DECLARE r record; rule_ jsonb; actual_ bigint; expected_ bigint; key_ text; answer_ jsonb:='{}';
BEGIN
  FOR r IN SELECT * FROM retired_fast_v2_scratch_rules(schema_) LOOP
    FOR rule_ IN SELECT value FROM jsonb_array_elements(r.rules_) LOOP
      IF NOT ids_ ? (rule_->>'kind') OR NOT EXISTS(SELECT FROM pg_attribute a
        WHERE a.attrelid=r.relation_ AND a.attname=rule_->>'column' AND a.atttypid='uuid'::regtype)
        THEN CONTINUE; END IF;
      key_:=(SELECT relname FROM pg_class WHERE oid=r.relation_)||'.'||(rule_->>'column');
      -- Explicit roots are inventoried by their exact current identity arrays.
      expected_:=CASE WHEN key_ IN ('sim_jobs.id','results.id','result_attempts.id',
        'solver_evidence_artifacts.id','result_media.id','progressive_generations.id',
        'sim_campaign_plan_revisions.id','progressive_work.id','progressive_cfd_units.id',
        'progressive_cfd_attempts.token','sync_sweep_promises.id',
        'solver_evidence_archives.id','solver_evidence_blobs.id')
        THEN jsonb_array_length(ids_->(rule_->>'kind'))
        WHEN key_='solver_evidence_archives.source_artifact_id'
          THEN coalesce(jsonb_array_length(ids_->'evidenceArchives'),0)
        WHEN key_='solver_evidence_artifact_members.artifact_id'
          THEN coalesce((baseline_->'solver_evidence_artifact_members.archive_id'->>'count')::bigint,0)
        WHEN key_ IN ('result_media_storage_bindings.result_media_id','result_media_storage_uploads.result_media_id')
          THEN coalesce(jsonb_array_length(ids_->'media'),0)
        ELSE coalesce((baseline_->key_->>'count')::bigint,0) END;
      EXECUTE format('SELECT count(*) FROM %s WHERE %I IN
        (SELECT value::uuid FROM jsonb_array_elements_text($1))',r.relation_,rule_->>'column')
        INTO actual_ USING ids_->(rule_->>'kind');
      IF actual_>expected_ THEN
        answer_:=answer_||jsonb_build_object(key_,jsonb_build_object('observed',actual_,'retained',expected_));
      END IF;
    END LOOP;
  END LOOP;
  RETURN answer_;
END;
$$;
--> statement-breakpoint
CREATE FUNCTION guard_retired_fast_v2_scratch_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE exists_ boolean;
BEGIN
  IF TG_TABLE_NAME='retired_fast_v2_scratch_keys' THEN
    EXECUTE format('SELECT EXISTS(SELECT FROM %I.retired_fast_v2_scratch_fence)',TG_TABLE_SCHEMA) INTO exists_;
    IF TG_OP<>'INSERT' OR exists_
      THEN RAISE EXCEPTION 'Retired Fast-v2 scratch keys are immutable'; END IF;
  ELSIF TG_OP<>'INSERT' THEN
    IF TG_OP='DELETE' OR OLD.active_at IS NOT NULL
      OR (to_jsonb(NEW)-ARRAY['visible_after','publication_xid','active_at']) IS DISTINCT FROM
         (to_jsonb(OLD)-ARRAY['visible_after','publication_xid','active_at'])
      OR (OLD.visible_after IS NOT NULL AND NEW.visible_after IS DISTINCT FROM OLD.visible_after)
      OR (OLD.publication_xid IS NOT NULL AND NEW.publication_xid IS DISTINCT FROM OLD.publication_xid)
      OR (NEW.active_at IS NOT NULL AND (NEW.visible_after IS NULL OR NEW.publication_xid IS NULL))
      THEN RAISE EXCEPTION 'Retired Fast-v2 scratch receipt is immutable'; END IF;
  END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER retired_fast_v2_scratch_keys_guard BEFORE INSERT OR UPDATE OR DELETE
  ON retired_fast_v2_scratch_keys FOR EACH ROW EXECUTE FUNCTION guard_retired_fast_v2_scratch_receipt();
--> statement-breakpoint
CREATE TRIGGER retired_fast_v2_scratch_receipt_guard BEFORE INSERT OR UPDATE OR DELETE
  ON retired_fast_v2_scratch_fence FOR EACH ROW EXECUTE FUNCTION guard_retired_fast_v2_scratch_receipt();
