-- Read-only screen; it does not certify or change evidence. Supply 1-32 exact
-- reviewed raw attempt UUIDs as a JSON array, including the reported case:
-- psql ... -X -v ON_ERROR_STOP=1 -v 'attempt_ids=["UUID",...]' -f this-file.sql
BEGIN READ ONLY;
SET LOCAL statement_timeout='10s';
SET LOCAL lock_timeout='2s';

WITH requested AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text(:'attempt_ids'::jsonb)
)
SELECT count(*) AS requested_count,count(DISTINCT requested.id) AS distinct_count,
  count(*) BETWEEN 1 AND 32 AND count(*)=count(DISTINCT requested.id) AS bounded_unique_scope,
  coalesce(jsonb_agg(requested.id) FILTER (WHERE raw.id IS NULL),'[]'::jsonb) AS missing_attempt_ids
FROM requested LEFT JOIN result_attempts raw ON raw.id=requested.id;

WITH requested AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text(:'attempt_ids'::jsonb)
), bounded AS (
  SELECT id FROM requested WHERE (SELECT count(*) BETWEEN 1 AND 32 AND count(*)=count(DISTINCT id) FROM requested)
), rows AS (
  SELECT raw.id,raw.sim_job_id,raw.result_id,raw.status,raw.valid_for_polar,raw.regime,raw.aoa_deg,
    raw.converged,raw.stalled,raw.unsteady,raw.first_order_fallback,raw.error AS raw_error,
    raw.iterations,raw.final_residual,raw.y_plus_avg,raw.y_plus_max,
    raw.evidence_payload->'rans_hold_certificate' AS reported_hold,
    raw.evidence_payload->'fast_wake_hold_guard' AS reported_guard,
    classification.state AS classification,classification.reasons,
    job.status AS job_status,job.engine_state,job."ingestedAt",job.ingest_lease_token,job.ingest_lease_expires_at,
    attempt.token,attempt.outcome,attempt.error AS claim_error,attempt.active_seconds,attempt.finished_at,
    unit.id AS unit_id,unit.state AS unit_state,unit.attempts,unit.lease_token,unit.lease_owner,unit.lease_until,
    work.stage,work.state AS work_state,generation.id AS generation_id,generation.status AS generation_status,
    epoch.current AS current_epoch,generation.plan_revision_id=campaign.current_plan_revision_id AS current_plan,
    campaign.status AS campaign_status,cell.status AS cell_status,cell.current_result_attempt_id,cell.sim_job_id AS cell_owner,
    remote.storage_only,remote.sequence,remote.point_content_signature,
    stopped.proof_signature,promise.status AS promise_status,
    NOT EXISTS (SELECT FROM progressive_cfd_attempts newer WHERE newer.unit_id=unit.id
      AND (newer.started_at,newer.token)>(attempt.started_at,attempt.token)) AS latest_claim,
    EXISTS (SELECT FROM progressive_fast_wake_claims spent WHERE spent.attempt_token=attempt.token) AS spent_wake,
    (SELECT count(*) FROM solver_evidence_archives archive WHERE archive.result_attempt_id=raw.id
      AND archive.state='current') AS current_archives,
    (SELECT count(*) FROM solver_evidence_artifacts artifact WHERE artifact.result_attempt_id=raw.id
      AND artifact.kind='manifest') AS manifest_count
  FROM bounded JOIN result_attempts raw ON raw.id=bounded.id
  JOIN sim_jobs job ON job.id=raw.sim_job_id JOIN results cell ON cell.id=raw.result_id
  LEFT JOIN result_classifications classification ON classification.result_attempt_id=raw.id
  LEFT JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id
  LEFT JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
  LEFT JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
  LEFT JOIN progressive_work work ON work.id=unit.work_id
  LEFT JOIN progressive_generations generation ON generation.id=work.generation_id
  LEFT JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id
  LEFT JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
  LEFT JOIN progressive_remote_evidence_receipts remote ON remote.result_attempt_id=raw.id
  LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=job.id
  LEFT JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=job.id
  LEFT JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id
)
SELECT *, CASE
  WHEN classification IS NOT NULL THEN 'already classified; inspect the actual verdict'
  WHEN "ingestedAt" IS NULL THEN 'ingestion unfinished'
  WHEN NOT current_epoch OR NOT current_plan OR generation_status<>'active' THEN 'obsolete authority'
  WHEN storage_only IS DISTINCT FROM false THEN 'not a canonical point receipt'
  WHEN current_archives<>1 OR manifest_count<>1 THEN 'missing or competing archive/manifest'
  WHEN NOT latest_claim THEN 'newer claim owns this unit'
  WHEN lease_token IS NOT NULL OR lease_owner IS NOT NULL OR lease_until IS NOT NULL THEN 'unit ownership remains'
  WHEN current_result_attempt_id IS NOT NULL OR cell_owner IS NOT NULL OR cell_status<>'pending' THEN 'canonical cell occupied'
  WHEN unit_state='complete' THEN 'completed unit; outside pointer-less gap recovery'
  WHEN work_state NOT IN ('pending','gap') THEN 'work already closed'
  WHEN stage=2 THEN 'old ingested classifier excluded FAST; full verifier still required'
  ELSE 'inspect the precise retained-classification guards'
END AS classification_lane_observation
FROM rows ORDER BY sim_job_id,id;
ROLLBACK;
