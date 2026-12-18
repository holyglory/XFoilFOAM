-- Operator-proposed, exact-job read-only diagnosis. It proves no cloud custody.
-- psql -v job=EXACT_JOB_UUID -f docs/worker-original-media-retirement-preflight.sql
BEGIN READ ONLY;
SET LOCAL statement_timeout='5s';
WITH scope AS MATERIALIZED (
  SELECT * FROM sim_jobs WHERE id=:'job'::uuid
), attempts AS MATERIALIZED (
  SELECT a.id,a.result_id,a.status,a.regime,a.valid_for_polar,a.converged
  FROM result_attempts a JOIN scope j ON a.sim_job_id=j.id OR a.engine_job_id=j.id::text
)
SELECT j.id,j.status,j.engine_state,
  (SELECT p.status FROM sync_sweep_promises p WHERE p.id::text=j.request_payload->>'syncPromiseId') AS promise_status,
  (SELECT s.remote_solver_transfer_paused FROM sync_api_settings s WHERE s.id=1) AS transfer_paused,
  j."ingestedAt" IS NOT NULL AS ingested,
  j.stripped_at IS NULL AS not_stripped,
  j.strip_report#>>'{closedProgressiveFiles,complete}' AS ordinary_complete,
  j.strip_report#>>'{closedProgressiveFiles,automaticVerification,state}' AS automatic_verification,
  j.strip_report ? 'closedWorkingFileRead' AS has_working_file_read,
  j.strip_report ? 'closedWorkingFileReverification' AS has_independent_reverification,
  (SELECT count(*) FROM attempts) AS stored_attempts,
  (SELECT count(*) FROM attempts a WHERE a.regime IS DISTINCT FROM 'urans'
    OR a.status NOT IN ('done','failed') OR (a.status='done' AND
      (a.valid_for_polar IS DISTINCT FROM true OR a.converged IS DISTINCT FROM true OR NOT EXISTS
        (SELECT FROM results r WHERE r.id=a.result_id AND r.current_result_attempt_id=a.id AND r.status='done')))) AS provisional_or_ineligible_attempts,
  (SELECT count(*) FROM result_media m WHERE m.result_attempt_id IN (SELECT id FROM attempts)
    OR m.storage_key LIKE 'jobs/'||j.id::text||'/%') AS local_media_rows,
  (SELECT count(*) FROM result_media m WHERE m.result_attempt_id IN (SELECT id FROM attempts)
    AND m.storage_key LIKE '%/scaled_media/%') AS scaled_rows_not_original_proof,
  (SELECT count(*) FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=j.id) AS acknowledged_points,
  (SELECT count(*) FROM progressive_worker_archive_receipts a JOIN progressive_worker_archive_reclaims r
    USING(sim_job_id,point_content_signature) WHERE a.sim_job_id=j.id AND r.completed_at IS NOT NULL) AS completed_science_custody,
  EXISTS(SELECT FROM progressive_worker_reports w WHERE w.sim_job_id=j.id AND w.acknowledged_at IS NULL) AS unacknowledged_reports,
  EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=j.id AND c.claim_expires_at>clock_timestamp()) AS live_delivery_claim,
  EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=j.id AND a.outcome='running') AS live_cfd_owner
FROM scope j;
ROLLBACK;
