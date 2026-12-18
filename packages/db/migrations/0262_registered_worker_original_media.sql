-- Sync custody metadata, independent of public result_media and its variants.
-- Remote UUIDs/paths survive removal of the worker's local job and media rows.
CREATE TABLE registered_worker_original_media (
  solver_id uuid NOT NULL REFERENCES registered_remote_solvers(id) ON DELETE RESTRICT,
  source_instance_id text NOT NULL,
  execution_id uuid NOT NULL REFERENCES sim_jobs(id) ON DELETE RESTRICT,
  remote_media_id uuid NOT NULL,
  original_path text NOT NULL,
  source_sha256 text NOT NULL CHECK (source_sha256 ~ '^[a-f0-9]{64}$'),
  source jsonb NOT NULL CHECK (jsonb_typeof(source)='object'),
  object_identity jsonb NOT NULL CHECK (coalesce(jsonb_typeof(object_identity)='object'
    AND object_identity->>'backend'='gcs'
    AND object_identity->>'generation' ~ '^[1-9][0-9]{0,19}$'
    AND object_identity->>'sha256'=source->>'sha256'
    AND object_identity->>'byteSize'=source->>'byteSize'
    AND object_identity->>'mimeType'=source->>'mimeType',false)),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (solver_id,source_instance_id,remote_media_id),
  UNIQUE (solver_id,execution_id,original_path),
  CHECK (coalesce(source->>'solverId'=solver_id::text AND source->>'sourceInstanceId'=source_instance_id
    AND source->>'executionId'=execution_id::text AND source->>'mediaId'=remote_media_id::text
    AND source->>'path'=original_path,false))
);
CREATE TRIGGER registered_worker_original_media_immutable BEFORE UPDATE OR DELETE
  ON registered_worker_original_media FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update();
