-- Extend only the two disposable private owner schemas. Keep the actual key
-- tuples used by the production historical commit fence, including composites.
ALTER TABLE sim_jobs ADD COLUMN strip_report jsonb, ADD COLUMN stripped_at timestamptz;
ALTER TABLE results ADD COLUMN id uuid PRIMARY KEY;
ALTER TABLE result_attempts ADD COLUMN result_id uuid, ADD UNIQUE(id,result_id);
ALTER TABLE progressive_cfd_attempts ADD COLUMN token uuid, ADD COLUMN unit_id uuid, ADD COLUMN finished_at timestamptz,
  ADD FOREIGN KEY (sim_job_id) REFERENCES sim_jobs;
CREATE TABLE progressive_cfd_units (id uuid, lease_token uuid, aoa_deg float8);
CREATE TABLE progressive_cfd_evidence (result_attempt_id uuid REFERENCES result_attempts,attempt_token uuid);
CREATE TABLE progressive_cfd_recovery_plans (parent_job_id uuid REFERENCES sim_jobs,parent_attempt_token uuid);
CREATE TABLE progressive_cfd_budget_extensions (source_attempt_token uuid,claim_attempt_token uuid,source_result_attempt_id uuid,source_engine_job_id text,state text);
CREATE TABLE sim_urans_requests (sim_job_id uuid,continue_from_result_id uuid REFERENCES results);
CREATE TABLE sim_urans_verify_queue (sim_job_id uuid,latest_result_attempt_id uuid REFERENCES result_attempts);
CREATE TABLE sim_precalc_obligation_attempts (sim_job_id uuid);
CREATE TABLE result_interpretation_recovery_actions (result_attempt_id uuid,result_id uuid,FOREIGN KEY(result_attempt_id,result_id) REFERENCES result_attempts(id,result_id));
CREATE TABLE result_media_repairs (result_attempt_id uuid,result_id uuid,FOREIGN KEY(result_attempt_id,result_id) REFERENCES result_attempts(id,result_id));
CREATE TABLE sync_sweep_promise_points (promise_id uuid REFERENCES sync_sweep_promises,status text);
CREATE TABLE sync_remote_promise_cancellations (promise_id uuid,state text);
CREATE TABLE sync_remote_result_deliveries (sim_job_id uuid);
CREATE TABLE sync_import_conflicts (status text,incoming_payload jsonb,artifact_manifest jsonb);
CREATE TABLE progressive_publication_recoveries (sim_job_id uuid);
CREATE TABLE progressive_ingestion_ownership_recoveries (sim_job_id uuid);
CREATE TABLE registered_worker_original_media (execution_id uuid,original_path text);
CREATE TABLE result_media (storage_key text,engine_url text);
CREATE TABLE result_media_storage_bindings (local_storage_key text);
CREATE TABLE field_render_cache (storage_key text,engine_url text);
CREATE TABLE remote_asset_references (local_storage_key text,cached_storage_key text,remote_download_url text,remote_render_url text);
ALTER TABLE solver_evidence_artifacts ADD COLUMN result_attempt_id uuid, ADD COLUMN storage_key text, ADD COLUMN engine_url text, ADD COLUMN metadata jsonb;
CREATE TABLE solver_evidence_incomplete_quarantines (sim_job_id uuid,engine_job_id text,evidence_path text);
CREATE TABLE solver_evidence_orphan_quarantines (LIKE solver_evidence_incomplete_quarantines);
CREATE TABLE solver_evidence_interrupted_packages (sim_job_id uuid,engine_job_id text);
CREATE TABLE attempt_evidence_archives (sim_job_id uuid);
CREATE TABLE progressive_cfd_execution_stops (sim_job_id uuid,engine_job_id text,epoch_id uuid,proof jsonb,proof_signature text,observed_at timestamptz,acknowledged_at timestamptz);

ALTER TABLE progressive_worker_submission_intents ADD FOREIGN KEY(sim_job_id) REFERENCES sim_jobs;
ALTER TABLE progressive_worker_reports ADD COLUMN stopped_engine_job_id text, ADD COLUMN report jsonb, ADD PRIMARY KEY(sim_job_id,sequence),
  ADD FOREIGN KEY(sim_job_id) REFERENCES sim_jobs;
CREATE TABLE progressive_worker_evidence_receipts (sim_job_id uuid, sequence bigint, content_signature text,
  PRIMARY KEY(sim_job_id,sequence), FOREIGN KEY(sim_job_id,sequence) REFERENCES progressive_worker_reports);
ALTER TABLE progressive_worker_evidence_attempts ADD COLUMN sequence bigint, ADD PRIMARY KEY(sim_job_id,sequence,result_attempt_id),
  ADD FOREIGN KEY(sim_job_id,sequence) REFERENCES progressive_worker_evidence_receipts;
ALTER TABLE progressive_worker_evidence_delivery_claims ADD COLUMN sequence bigint, ADD COLUMN result_attempt_id uuid,
  ADD FOREIGN KEY(sim_job_id,sequence,result_attempt_id) REFERENCES progressive_worker_evidence_attempts;
ALTER TABLE progressive_worker_hub_receipts ADD COLUMN sequence bigint, ADD PRIMARY KEY(sim_job_id,point_content_signature),
  ADD FOREIGN KEY(sim_job_id,sequence,result_attempt_id) REFERENCES progressive_worker_evidence_attempts;
CREATE TABLE progressive_worker_archive_receipts (sim_job_id uuid,point_content_signature text,
  PRIMARY KEY(sim_job_id,point_content_signature),FOREIGN KEY(sim_job_id,point_content_signature) REFERENCES progressive_worker_hub_receipts);
ALTER TABLE progressive_worker_archive_deliveries ADD COLUMN point_content_signature text,
  ADD FOREIGN KEY(sim_job_id,point_content_signature) REFERENCES progressive_worker_hub_receipts;
ALTER TABLE progressive_worker_archive_reclaims ADD COLUMN point_content_signature text,
  ADD FOREIGN KEY(sim_job_id,point_content_signature) REFERENCES progressive_worker_archive_receipts;
ALTER TABLE progressive_worker_report_conflicts ADD FOREIGN KEY(sim_job_id) REFERENCES sim_jobs;
CREATE TABLE progressive_worker_delivery_failures (sim_job_id uuid);

ALTER TABLE progressive_remote_dispatches ADD PRIMARY KEY(sim_job_id), ADD FOREIGN KEY(sim_job_id) REFERENCES sim_jobs;
ALTER TABLE progressive_remote_reports ADD COLUMN report jsonb, ADD PRIMARY KEY(sim_job_id,sequence), ADD FOREIGN KEY(sim_job_id) REFERENCES progressive_remote_dispatches;
CREATE TABLE progressive_remote_progress_receipts (sim_job_id uuid,sequence bigint,content_signature text,
  FOREIGN KEY(sim_job_id,sequence) REFERENCES progressive_remote_reports ON DELETE CASCADE);
CREATE TABLE progressive_remote_report_inventories (sim_job_id uuid,sequence bigint,report_content_signature text,source_count int,
  PRIMARY KEY(sim_job_id,sequence),FOREIGN KEY(sim_job_id,sequence) REFERENCES progressive_remote_reports ON DELETE CASCADE);
INSERT INTO progressive_remote_progress_receipts SELECT sim_job_id,sequence,content_signature FROM progressive_remote_reports;
INSERT INTO progressive_remote_report_inventories SELECT sim_job_id,sequence,content_signature,0 FROM progressive_remote_reports;
ALTER TABLE progressive_remote_report_sources ADD COLUMN sequence bigint, ADD PRIMARY KEY(sim_job_id,sequence,point_content_signature),
  ADD FOREIGN KEY(sim_job_id,sequence) REFERENCES progressive_remote_report_inventories;
ALTER TABLE progressive_remote_evidence_receipts ADD COLUMN sequence bigint, ADD FOREIGN KEY(sim_job_id,sequence) REFERENCES progressive_remote_reports;
CREATE TABLE progressive_remote_diagnostic_receipts (sim_job_id uuid,sequence bigint,point_content_signature text,
  FOREIGN KEY(sim_job_id,sequence,point_content_signature) REFERENCES progressive_remote_report_sources);
CREATE TABLE progressive_historical_raw_archives (sim_job_id uuid,sequence bigint,point_content_signature text,
  FOREIGN KEY(sim_job_id,sequence,point_content_signature) REFERENCES progressive_remote_report_sources);
