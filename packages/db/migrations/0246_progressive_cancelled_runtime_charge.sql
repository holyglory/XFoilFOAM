-- Historical scheduler accounting only. Signed reports, observations, solver
-- evidence, claims, leases, acceptance and numerical/budget policy do not change.
CREATE TABLE progressive_cancelled_runtime_charges (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  campaign_id uuid NOT NULL REFERENCES sim_campaigns(id) ON DELETE CASCADE,
  unit_id uuid NOT NULL REFERENCES progressive_cfd_units(id) ON DELETE CASCADE,
  attempt_token uuid NOT NULL UNIQUE REFERENCES progressive_cfd_attempts(token) ON DELETE CASCADE,
  source_execution_id uuid NOT NULL REFERENCES sim_jobs(id) ON DELETE CASCADE,
  source_sequence bigint NOT NULL,
  source_signature text NOT NULL CHECK (source_signature ~ '^[a-f0-9]{64}$'),
  assignment_signature text NOT NULL CHECK (assignment_signature ~ '^[a-f0-9]{64}$'),
  stop_signature text NOT NULL CHECK (stop_signature ~ '^[a-f0-9]{64}$'),
  report_stop_signature text NOT NULL CHECK (report_stop_signature ~ '^[a-f0-9]{64}$'),
  observation_signature text NOT NULL CHECK (observation_signature ~ '^[a-f0-9]{64}$'),
  attempt_seconds_before double precision NOT NULL CHECK (attempt_seconds_before >= 0),
  unit_seconds_before double precision NOT NULL CHECK (unit_seconds_before >= attempt_seconds_before),
  target_seconds double precision NOT NULL CHECK (target_seconds > attempt_seconds_before AND target_seconds < 'Infinity'::double precision),
  attempt_seconds_after double precision NOT NULL CHECK (attempt_seconds_after = target_seconds),
  unit_seconds_after double precision NOT NULL CHECK (
    unit_seconds_after = unit_seconds_before + (target_seconds - attempt_seconds_before)
    AND unit_seconds_after > unit_seconds_before AND unit_seconds_after < 'Infinity'::double precision),
  preview_signature text NOT NULL UNIQUE CHECK (preview_signature ~ '^[a-f0-9]{64}$'),
  proof jsonb NOT NULL CHECK (jsonb_typeof(proof) = 'object' AND octet_length(proof::text) <= 32768),
  operator text NOT NULL CHECK (length(btrim(operator)) BETWEEN 1 AND 200),
  reason text NOT NULL CHECK (length(btrim(reason)) BETWEEN 1 AND 1000),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (source_execution_id, source_sequence)
    REFERENCES progressive_remote_reports(sim_job_id, sequence) ON DELETE CASCADE
);
--> statement-breakpoint
-- Appending the receipt and changing exactly the two derived counters is one
-- CAS operation, even if a caller attempts a duplicate/concurrent insertion.
CREATE FUNCTION guard_progressive_cancelled_runtime_charge() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
  IF TG_OP = 'DELETE' AND pg_trigger_depth() > 1 THEN RETURN OLD; END IF;
  IF TG_OP <> 'INSERT' THEN
    RAISE EXCEPTION 'cancelled runtime charge receipts are immutable';
  END IF;
  IF NOT pg_try_advisory_xact_lock(hashtextextended('progressive-cfd-admission',0)) THEN
    RAISE EXCEPTION 'cancelled runtime accounting admission is busy';
  END IF;
  PERFORM 1 FROM progressive_cfd_units u JOIN progressive_cfd_attempts a ON a.unit_id=u.id
    JOIN progressive_work w ON w.id=u.work_id JOIN progressive_generations g ON g.id=w.generation_id
    JOIN sim_jobs j ON j.id=a.sim_job_id
    JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
    JOIN progressive_remote_reports r ON r.sim_job_id=j.id AND r.sequence=NEW.source_sequence
    JOIN progressive_remote_progress_receipts applied ON applied.sim_job_id=r.sim_job_id AND applied.sequence=r.sequence
    JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=j.id
    WHERE a.token=NEW.attempt_token AND u.id=NEW.unit_id AND j.id=NEW.source_execution_id
      AND g.campaign_id=NEW.campaign_id AND j.campaign_id=g.campaign_id
      AND a.outcome='failed' AND a.finished_at IS NOT NULL AND u.state IN ('pending','gap','blocked')
      AND a.active_seconds=NEW.attempt_seconds_before AND u.active_seconds=NEW.unit_seconds_before
      AND u.lease_token IS NULL AND u.lease_owner IS NULL AND u.lease_until IS NULL
      AND j.status='cancelled' AND j.engine_state='cancelled' AND j."ingestedAt" IS NOT NULL
      AND j.ingest_lease_token IS NULL AND d.content_signature=NEW.assignment_signature
      AND r.content_signature=NEW.source_signature AND applied.content_signature=r.content_signature
      AND stopped.engine_job_id=j.id::text AND stopped.proof_signature=NEW.stop_signature
      AND NOT EXISTS (SELECT FROM progressive_remote_reports later WHERE later.sim_job_id=j.id AND later.sequence>r.sequence)
      AND NOT EXISTS (SELECT FROM progressive_report_archive_members later
        WHERE later.source_kind='remote' AND later.member_kind='report' AND later.sim_job_id=j.id AND later.sequence>r.sequence)
      AND NOT EXISTS (SELECT FROM progressive_unused_material_claims unused WHERE unused.unit_id=u.id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_evidence e WHERE e.attempt_token=a.token)
      AND NOT EXISTS (SELECT FROM result_attempts raw
        WHERE (raw.sim_job_id=j.id OR raw.engine_job_id=j.id::text) AND raw.aoa_deg=u.aoa_deg)
      AND NOT EXISTS (SELECT FROM solver_evidence_artifacts artifact
        WHERE (artifact.sim_job_id=j.id OR artifact.engine_job_id=j.id::text) AND artifact.aoa_deg=u.aoa_deg)
    FOR UPDATE OF u,a;
  IF NOT FOUND THEN RAISE EXCEPTION 'cancelled runtime charge lost its original counter/report pins'; END IF;
  UPDATE progressive_cfd_attempts SET active_seconds=NEW.attempt_seconds_after
    WHERE token=NEW.attempt_token AND active_seconds=NEW.attempt_seconds_before;
  IF NOT FOUND THEN RAISE EXCEPTION 'cancelled runtime attempt counter changed'; END IF;
  UPDATE progressive_cfd_units SET active_seconds=NEW.unit_seconds_after
    WHERE id=NEW.unit_id AND active_seconds=NEW.unit_seconds_before;
  IF NOT FOUND THEN RAISE EXCEPTION 'cancelled runtime unit counter changed'; END IF;
  RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER progressive_cancelled_runtime_charge_guard BEFORE INSERT OR UPDATE OR DELETE
  ON progressive_cancelled_runtime_charges FOR EACH ROW EXECUTE FUNCTION guard_progressive_cancelled_runtime_charge();
