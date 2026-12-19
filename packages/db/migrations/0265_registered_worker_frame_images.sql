-- Sync custody metadata for separately stored URANS frame originals.
-- Frame PNGs are solver_evidence_artifacts on HZ. They are intentionally not
-- result_media and the Hub need not have a matching frame row.
CREATE TABLE registered_worker_frame_images (
  solver_id uuid NOT NULL REFERENCES registered_remote_solvers(id) ON DELETE RESTRICT,
  source_instance_id text NOT NULL,
  execution_id uuid NOT NULL REFERENCES sim_jobs(id) ON DELETE RESTRICT,
  remote_frame_artifact_id uuid NOT NULL,
  original_path text NOT NULL,
  source_sha256 text NOT NULL CHECK (source_sha256 ~ '^[a-f0-9]{64}$'),
  source jsonb NOT NULL CHECK (jsonb_typeof(source)='object'),
  object_identity jsonb NOT NULL CHECK (coalesce(jsonb_typeof(object_identity)='object'
    AND object_identity->>'backend'='gcs'
    AND object_identity->>'generation' ~ '^[1-9][0-9]{0,19}$'
    AND object_identity->>'objectKey' = 'worker-frame-images/v1/sha256/' || left((source->>'sha256'),2) || '/' || (source->>'sha256')
    AND object_identity->>'sha256'=(source->>'sha256')
    AND object_identity->>'byteSize'=(source->>'byteSize')
    AND object_identity->>'mimeType'='image/png',false)),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (solver_id,source_instance_id,remote_frame_artifact_id),
  UNIQUE (solver_id,execution_id,original_path),
  CHECK (source_instance_id ~ '^[A-Za-z0-9._:-]{1,200}$'),
  CHECK (source->>'solverId'=solver_id::text
    AND source->>'sourceInstanceId'=source_instance_id
    AND source->>'executionId'=execution_id::text
    AND source->>'artifactId'=remote_frame_artifact_id::text
    AND source->>'path'=original_path
    AND source->>'role'='frame_image'
    AND source->>'mimeType'='image/png'
    AND source->>'manifestSha256' ~ '^[a-f0-9]{64}$'
    AND original_path LIKE 'jobs/' || execution_id::text || '/cases/%/frames/%'
    AND source->>'path' LIKE 'jobs/' || execution_id::text || '/cases/%/frames/%')
);
--> statement-breakpoint
CREATE INDEX registered_worker_frame_images_execution_idx
  ON registered_worker_frame_images (execution_id, original_path);
--> statement-breakpoint
CREATE TRIGGER registered_worker_frame_images_immutable BEFORE UPDATE OR DELETE
  ON registered_worker_frame_images FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
