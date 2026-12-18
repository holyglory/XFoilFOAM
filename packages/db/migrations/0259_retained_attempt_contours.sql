-- Private immutable metadata for one explicit eight-PNG operator import.
-- PNGs are output attachments, not archive members, public result_media,
-- accepted CFD, canonical selections, promise fulfillment or repair requests.
-- Invoker rights throughout. Service DB privileges stay deployment-owned;
-- this migration neither creates roles nor grants a worker direct DB access.
CREATE FUNCTION public.retained_contour_bound_upload_valid(candidate public.sync_brokered_evidence_uploads)
RETURNS boolean LANGUAGE sql STABLE SET search_path=pg_catalog,public AS $$
 SELECT coalesce(candidate.state='bound' AND candidate.verified_at IS NOT NULL
  AND candidate.bound_at IS NOT NULL AND candidate.bound_at>=candidate.verified_at
  AND EXISTS(SELECT FROM public.registered_remote_solvers solver WHERE solver.id=candidate.solver_id
   AND solver.instance_id=candidate.source_instance_id AND solver.revoked_at IS NULL AND solver.auth_token_hash IS NOT NULL)
  AND (candidate.revoked_at IS NULL OR (
   candidate.revoked_at<candidate.verified_at
   AND public.is_exact_retained_progressive_archive(candidate))),false)
$$;
--> statement-breakpoint
COMMENT ON FUNCTION public.retained_contour_bound_upload_valid(public.sync_brokered_evidence_uploads) IS
 'Rechecks 0171 retry semantics without changing revocation: only an independently verified, subsequently bound exact retained upload may outlive its historical revocation timestamp. Current solver revocation is never bypassed.';
--> statement-breakpoint
CREATE FUNCTION public.retained_contour_source_input_valid(p_input jsonb)
RETURNS boolean LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,public AS $$
DECLARE image jsonb; scope jsonb:=p_input->'scope'; delivery jsonb:=scope->'delivery';
 fields text[]:='{}'; media_ids text[]:='{}'; root text; manifest_path text; expected_prefix text;
 field_name text; media_id text;
BEGIN
 IF jsonb_typeof(p_input) IS DISTINCT FROM 'object' OR octet_length(p_input::text)>131072
  OR NOT p_input ?& ARRAY['scope','images','provenance']
  OR p_input-ARRAY['scope','images','provenance']<>'{}'::jsonb
  OR jsonb_typeof(scope) IS DISTINCT FROM 'object'
  OR NOT scope ?& ARRAY['campaignId','resultId','resultAttemptId','sourceInstanceId','executionToken','delivery','receipt','custody','sourceManifest']
  OR scope-ARRAY['campaignId','resultId','resultAttemptId','sourceInstanceId','executionToken','delivery','receipt','custody','sourceManifest']<>'{}'::jsonb
  OR jsonb_typeof(delivery) IS DISTINCT FROM 'object'
  OR NOT delivery ?& ARRAY['solverId','promiseId','engineJobId','aoaDeg','engineCaseSlug','progressiveEvidence','remoteResultId','remoteResultAttemptId']
  OR delivery-ARRAY['solverId','promiseId','engineJobId','aoaDeg','engineCaseSlug','progressiveEvidence','remoteResultId','remoteResultAttemptId']<>'{}'::jsonb
  OR jsonb_typeof(delivery->'progressiveEvidence') IS DISTINCT FROM 'object'
  OR NOT (delivery->'progressiveEvidence') ?& ARRAY['sequence','reportContentSignature','pointContentSignature']
  OR (delivery->'progressiveEvidence')-ARRAY['sequence','reportContentSignature','pointContentSignature']<>'{}'::jsonb
  OR jsonb_typeof(scope->'sourceManifest') IS DISTINCT FROM 'object'
  OR NOT (scope->'sourceManifest') ?& ARRAY['artifactId','originalPath','sha256','byteSize']
  OR (scope->'sourceManifest')-ARRAY['artifactId','originalPath','sha256','byteSize']<>'{}'::jsonb
  OR jsonb_typeof(scope->'receipt') IS DISTINCT FROM 'object' OR jsonb_typeof(scope->'custody') IS DISTINCT FROM 'object'
  OR jsonb_typeof(p_input->'provenance') IS DISTINCT FROM 'object'
  OR NOT (p_input->'provenance') ?& ARRAY['operationId','actor','reason']
  OR (p_input->'provenance')-ARRAY['operationId','actor','reason']<>'{}'::jsonb
  OR jsonb_typeof(p_input->'images') IS DISTINCT FROM 'array' THEN RETURN false; END IF;
 IF jsonb_array_length(p_input->'images')<>8 THEN RETURN false; END IF;
 IF NOT coalesce(jsonb_typeof(delivery->'aoaDeg')='number' AND (delivery->>'aoaDeg')::numeric BETWEEN -180 AND 180
  AND jsonb_typeof(delivery#>'{progressiveEvidence,sequence}')='number'
  AND (delivery#>>'{progressiveEvidence,sequence}')::numeric BETWEEN 1 AND 9007199254740991
  AND trunc((delivery#>>'{progressiveEvidence,sequence}')::numeric)=(delivery#>>'{progressiveEvidence,sequence}')::numeric
  AND jsonb_typeof(scope#>'{sourceManifest,byteSize}')='number'
  AND (scope#>>'{sourceManifest,byteSize}')::numeric BETWEEN 1 AND 9007199254740991
  AND trunc((scope#>>'{sourceManifest,byteSize}')::numeric)=(scope#>>'{sourceManifest,byteSize}')::numeric,false)
 THEN RETURN false; END IF;
 IF NOT coalesce((p_input#>>'{provenance,operationId}') ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
  AND jsonb_typeof(p_input#>'{provenance,actor}')='string' AND length(p_input#>>'{provenance,actor}') BETWEEN 1 AND 200
  AND btrim(p_input#>>'{provenance,actor}')=p_input#>>'{provenance,actor}'
  AND jsonb_typeof(p_input#>'{provenance,reason}')='string' AND length(p_input#>>'{provenance,reason}') BETWEEN 1 AND 2000
  AND btrim(p_input#>>'{provenance,reason}')=p_input#>>'{provenance,reason}',false) THEN RETURN false; END IF;
 manifest_path:=scope#>>'{sourceManifest,originalPath}';
 expected_prefix:='jobs/'||(delivery->>'engineJobId')||'/cases/'||(delivery->>'engineCaseSlug')||'/';
 IF NOT coalesce(manifest_path ~ '^jobs/[a-f0-9-]{36}/cases/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/evidence/evidence_manifest[.]json$'
  AND left(manifest_path,length(expected_prefix))=expected_prefix
  AND position('/../' in manifest_path)=0 AND position('/./' in manifest_path)=0,false) THEN RETURN false; END IF;
 root:=left(manifest_path,length(manifest_path)-length('evidence/evidence_manifest.json'));
 FOR image IN SELECT value FROM jsonb_array_elements(p_input->'images') LOOP
  field_name:=image->>'field'; media_id:=image->>'remoteMediaId';
  IF NOT coalesce(jsonb_typeof(image)='object'
   AND image ?& ARRAY['remoteMediaId','field','role','originalPath','mimeType','sha256','byteSize','width','height','metadata']
   AND image-ARRAY['remoteMediaId','field','role','originalPath','mimeType','sha256','byteSize','width','height','metadata']='{}'::jsonb
   AND field_name=ANY(ARRAY['velocity_magnitude','velocity_x','velocity_y','pressure','pressure_coefficient','vorticity','turbulent_kinetic_energy','turbulent_viscosity'])
   AND NOT field_name=ANY(fields) AND media_id ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' AND NOT media_id=ANY(media_ids)
   AND image->>'role'='instantaneous' AND image->>'mimeType'='image/png'
   AND image->'width'='990'::jsonb AND image->'height'='660'::jsonb
   AND jsonb_typeof(image->'metadata')='object' AND image->>'sha256' ~ '^[a-f0-9]{64}$'
   AND jsonb_typeof(image->'byteSize')='number' AND (image->>'byteSize')::numeric BETWEEN 1 AND 9007199254740991
   AND trunc((image->>'byteSize')::numeric)=(image->>'byteSize')::numeric
   AND image->>'originalPath' IN (root||'images/'||field_name||'.png',root||'evidence/scaled_media/default_v1_zoom2/v16/'||field_name||'.png'),false)
  THEN RETURN false; END IF;
  fields:=array_append(fields,field_name); media_ids:=array_append(media_ids,media_id);
 END LOOP;
 RETURN true;
EXCEPTION WHEN invalid_text_representation OR invalid_parameter_value OR numeric_value_out_of_range THEN RETURN false;
END $$;
--> statement-breakpoint
CREATE FUNCTION public.retained_attempt_contour_inventory_valid(p_input jsonb,p_objects jsonb)
RETURNS boolean LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,public AS $$
DECLARE image jsonb; object jsonb; fields text[]:='{}'; media_ids text[]:='{}';
 root text; manifest_path text; expected_prefix text; field_name text; media_id text; n integer;
BEGIN
 IF NOT public.retained_contour_source_input_valid(p_input) THEN RETURN false; END IF;
 IF jsonb_typeof(p_input) IS DISTINCT FROM 'object'
  OR jsonb_typeof(p_input->'scope') IS DISTINCT FROM 'object'
  OR jsonb_typeof(p_input->'provenance') IS DISTINCT FROM 'object'
  OR jsonb_typeof(p_input->'images') IS DISTINCT FROM 'array'
  OR jsonb_typeof(p_objects) IS DISTINCT FROM 'array' THEN RETURN false; END IF;
 IF jsonb_array_length(p_input->'images')<>8 OR jsonb_array_length(p_objects)<>8 THEN RETURN false; END IF;
 manifest_path:=p_input#>>'{scope,sourceManifest,originalPath}';
 expected_prefix:='jobs/'||(p_input#>>'{scope,delivery,engineJobId}')||'/cases/'||(p_input#>>'{scope,delivery,engineCaseSlug}')||'/';
 IF NOT coalesce(manifest_path ~ '^jobs/[a-f0-9-]{36}/cases/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/evidence/evidence_manifest[.]json$'
  AND left(manifest_path,length(expected_prefix))=expected_prefix
  AND position('/../' in manifest_path)=0 AND position('/./' in manifest_path)=0,false) THEN RETURN false; END IF;
 root:=left(manifest_path,length(manifest_path)-length('evidence/evidence_manifest.json'));
 FOR n IN 0..7 LOOP
  image:=p_input->'images'->n; object:=p_objects->n;
  field_name:=image->>'field'; media_id:=image->>'remoteMediaId';
  IF NOT coalesce(jsonb_typeof(image)='object' AND jsonb_typeof(object)='object'
   AND image-ARRAY['remoteMediaId','field','role','originalPath','mimeType','sha256','byteSize','width','height','metadata']='{}'::jsonb
   AND object-ARRAY['remoteMediaId','backend','bucket','objectKey','generation','crc32c','mimeType','sha256','byteSize','width','height','verifiedAt']='{}'::jsonb
   AND field_name=ANY(ARRAY['velocity_magnitude','velocity_x','velocity_y','pressure','pressure_coefficient','vorticity','turbulent_kinetic_energy','turbulent_viscosity'])
   AND NOT field_name=ANY(fields) AND media_id ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' AND NOT media_id=ANY(media_ids)
   AND image->>'role'='instantaneous' AND image->>'mimeType'='image/png'
   AND image->'width'='990'::jsonb AND image->'height'='660'::jsonb
   AND jsonb_typeof(image->'metadata')='object' AND image->>'sha256' ~ '^[a-f0-9]{64}$'
   AND jsonb_typeof(image->'byteSize')='number' AND (image->>'byteSize')::numeric BETWEEN 1 AND 9007199254740991
   AND trunc((image->>'byteSize')::numeric)=(image->>'byteSize')::numeric
   AND image->>'originalPath' IN (root||'images/'||field_name||'.png',root||'evidence/scaled_media/default_v1_zoom2/v16/'||field_name||'.png')
   AND object->>'remoteMediaId'=media_id AND object->>'backend'='gcs'
   AND object->>'bucket' ~ '^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$'
   AND object->>'objectKey'='retained-attempt-contours/v1/sha256/'||left(image->>'sha256',2)||'/'||(image->>'sha256')
   AND jsonb_typeof(object->'generation')='string' AND object->>'generation' ~ '^[1-9][0-9]{0,19}$'
   AND (object->>'generation')::numeric<=18446744073709551615
   AND object->>'crc32c' ~ '^[A-Za-z0-9+/]{6}==$'
   AND encode(decode(object->>'crc32c','base64'),'base64')=object->>'crc32c'
   AND object->>'mimeType'=image->>'mimeType' AND object->>'sha256'=image->>'sha256'
   AND object->'byteSize'=image->'byteSize' AND object->'width'=image->'width' AND object->'height'=image->'height'
   AND jsonb_typeof(object->'verifiedAt')='string'
   AND object->>'verifiedAt' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}[.][0-9]{3}Z$'
   AND isfinite((object->>'verifiedAt')::timestamptz),false) THEN RETURN false; END IF;
  fields:=array_append(fields,field_name); media_ids:=array_append(media_ids,media_id);
 END LOOP;
 RETURN true;
EXCEPTION WHEN invalid_text_representation OR invalid_parameter_value OR invalid_datetime_format OR datetime_field_overflow OR numeric_value_out_of_range THEN RETURN false;
END $$;
--> statement-breakpoint
CREATE TABLE public.retained_attempt_contours (
 id uuid PRIMARY KEY NOT NULL DEFAULT gen_random_uuid(),
 version smallint NOT NULL DEFAULT 1,
 campaign_id uuid NOT NULL REFERENCES public.sim_campaigns(id),
 result_id uuid NOT NULL REFERENCES public.results(id),
 result_attempt_id uuid NOT NULL,
 sim_job_id uuid NOT NULL REFERENCES public.sim_jobs(id),
 execution_token uuid NOT NULL REFERENCES public.progressive_cfd_attempts(token),
 solver_id uuid NOT NULL REFERENCES public.registered_remote_solvers(id),
 promise_id uuid NOT NULL REFERENCES public.sync_sweep_promises(id),
 source_instance_id text NOT NULL,
 remote_result_id uuid NOT NULL,
 remote_result_attempt_id uuid NOT NULL,
 sequence bigint NOT NULL,
 point_content_signature text NOT NULL,
 report_content_signature text NOT NULL,
 manifest_artifact_id uuid NOT NULL,
 archive_id uuid NOT NULL,
 brokered_upload_id uuid NOT NULL REFERENCES public.sync_brokered_evidence_uploads(id),
 scope_signature text NOT NULL,
 inventory_signature text NOT NULL,
 import_signature text NOT NULL,
 registration_signature text NOT NULL,
 input jsonb NOT NULL,
 ownership jsonb NOT NULL,
 objects jsonb NOT NULL,
 registered_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
 CONSTRAINT retained_contours_version_check CHECK(version=1),
 CONSTRAINT retained_contours_attempt_uq UNIQUE(result_attempt_id),
 CONSTRAINT retained_contours_import_uq UNIQUE(import_signature),
 CONSTRAINT retained_contours_remote_uq UNIQUE(source_instance_id,remote_result_attempt_id),
 CONSTRAINT retained_contours_attempt_owner_fk FOREIGN KEY(result_attempt_id,result_id) REFERENCES public.result_attempts(id,result_id),
 CONSTRAINT retained_contours_receipt_fk FOREIGN KEY(sim_job_id,point_content_signature)
  REFERENCES public.progressive_remote_evidence_receipts(sim_job_id,point_content_signature),
 CONSTRAINT retained_contours_source_fk FOREIGN KEY(sim_job_id,sequence,point_content_signature)
  REFERENCES public.progressive_remote_report_sources(sim_job_id,sequence,point_content_signature),
 CONSTRAINT retained_contours_manifest_fk FOREIGN KEY(manifest_artifact_id,result_attempt_id,result_id)
  REFERENCES public.solver_evidence_artifacts(id,result_attempt_id,result_id),
 CONSTRAINT retained_contours_archive_fk FOREIGN KEY(archive_id,result_attempt_id) REFERENCES public.solver_evidence_archives(id,result_attempt_id),
 CONSTRAINT retained_contours_signatures_check CHECK(point_content_signature ~ '^[a-f0-9]{64}$'
  AND report_content_signature ~ '^[a-f0-9]{64}$' AND scope_signature ~ '^[a-f0-9]{64}$'
  AND inventory_signature ~ '^[a-f0-9]{64}$' AND import_signature ~ '^[a-f0-9]{64}$' AND registration_signature ~ '^[a-f0-9]{64}$'),
 CONSTRAINT retained_contours_source_check CHECK(source_instance_id ~ '^[A-Za-z0-9._:-]{1,200}$' AND sequence BETWEEN 1 AND 9007199254740991),
 CONSTRAINT retained_contours_shape_check CHECK(jsonb_typeof(ownership)='object' AND octet_length(input::text)<=131072
  AND public.retained_attempt_contour_inventory_valid(input,objects))
);
--> statement-breakpoint
CREATE TABLE public.retained_contour_sources (
 result_attempt_id uuid PRIMARY KEY NOT NULL,
 version smallint NOT NULL DEFAULT 1,
 campaign_id uuid NOT NULL REFERENCES public.sim_campaigns(id),
 result_id uuid NOT NULL REFERENCES public.results(id),
 sim_job_id uuid NOT NULL REFERENCES public.sim_jobs(id),
 execution_token uuid NOT NULL REFERENCES public.progressive_cfd_attempts(token),
 solver_id uuid NOT NULL REFERENCES public.registered_remote_solvers(id),
 promise_id uuid NOT NULL REFERENCES public.sync_sweep_promises(id),
 source_instance_id text NOT NULL,
 remote_result_id uuid NOT NULL,
 remote_result_attempt_id uuid NOT NULL,
 sequence bigint NOT NULL,
 point_content_signature text NOT NULL,
 report_content_signature text NOT NULL,
 manifest_artifact_id uuid NOT NULL,
 archive_id uuid NOT NULL,
 brokered_upload_id uuid NOT NULL REFERENCES public.sync_brokered_evidence_uploads(id),
 source_sha256 text NOT NULL,
 input jsonb NOT NULL,
 ownership jsonb NOT NULL,
 registered_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
 CONSTRAINT retained_contour_sources_version_check CHECK(version=1),
 CONSTRAINT retained_contour_sources_sha_uq UNIQUE(source_sha256),
 CONSTRAINT retained_contour_sources_remote_uq UNIQUE(source_instance_id,remote_result_attempt_id),
 CONSTRAINT retained_contour_sources_attempt_owner_fk FOREIGN KEY(result_attempt_id,result_id) REFERENCES public.result_attempts(id,result_id),
 CONSTRAINT retained_contour_sources_receipt_fk FOREIGN KEY(sim_job_id,point_content_signature)
  REFERENCES public.progressive_remote_evidence_receipts(sim_job_id,point_content_signature),
 CONSTRAINT retained_contour_sources_point_fk FOREIGN KEY(sim_job_id,sequence,point_content_signature)
  REFERENCES public.progressive_remote_report_sources(sim_job_id,sequence,point_content_signature),
 CONSTRAINT retained_contour_sources_manifest_fk FOREIGN KEY(manifest_artifact_id,result_attempt_id,result_id)
  REFERENCES public.solver_evidence_artifacts(id,result_attempt_id,result_id),
 CONSTRAINT retained_contour_sources_archive_fk FOREIGN KEY(archive_id,result_attempt_id) REFERENCES public.solver_evidence_archives(id,result_attempt_id),
 CONSTRAINT retained_contour_sources_signatures_check CHECK(source_sha256 ~ '^[a-f0-9]{64}$'
  AND point_content_signature ~ '^[a-f0-9]{64}$' AND report_content_signature ~ '^[a-f0-9]{64}$'),
 CONSTRAINT retained_contour_sources_instance_check CHECK(source_instance_id ~ '^[A-Za-z0-9._:-]{1,200}$' AND sequence BETWEEN 1 AND 9007199254740991),
 CONSTRAINT retained_contour_sources_shape_check CHECK(jsonb_typeof(ownership)='object' AND public.retained_contour_source_input_valid(input))
);
--> statement-breakpoint
COMMENT ON TABLE public.retained_contour_sources IS
 'Private immutable metadata attested by an authenticated existing registered worker for one exact pre-existing storage-only receipt. Distinct from original manifests and signed points, never an archive-member, acceptance, lease or public-media claim.';
--> statement-breakpoint
COMMENT ON TABLE public.retained_attempt_contours IS
 'Private immutable original PNG import receipts. Never public media, accepted CFD, archive membership or scheduling authority.';
--> statement-breakpoint
CREATE FUNCTION public.assert_retained_attempt_contour_owner() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE scope jsonb:=NEW.input->'scope'; delivery jsonb:=scope->'delivery'; retained jsonb:=scope->'receipt';
BEGIN
 IF NOT public.retained_contour_source_input_valid(NEW.input) THEN
  RAISE EXCEPTION 'Retained contours require one exact eight-PNG inventory' USING ERRCODE='23514';
 END IF;
 IF TG_TABLE_NAME='retained_attempt_contours' THEN
  IF NOT public.retained_attempt_contour_inventory_valid(NEW.input,NEW.objects) THEN
   RAISE EXCEPTION 'Retained contours require eight verified objects' USING ERRCODE='23514';
  END IF;
 END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended('result-evidence:'||NEW.result_id::text,0));
 -- Only the short metadata append is serialized; source and object I/O must
 -- finish before this transaction. This also protects cross-inventory IDs.
 PERFORM pg_advisory_xact_lock(hashtextextended('retained-attempt-contour-import-v1',0));
 IF NOT coalesce(scope->>'campaignId'=NEW.campaign_id::text AND scope->>'resultId'=NEW.result_id::text
  AND scope->>'resultAttemptId'=NEW.result_attempt_id::text AND scope->>'executionToken'=NEW.execution_token::text
  AND scope->>'sourceInstanceId'=NEW.source_instance_id AND delivery->>'engineJobId'=NEW.sim_job_id::text
  AND delivery->>'solverId'=NEW.solver_id::text AND delivery->>'promiseId'=NEW.promise_id::text
  AND delivery->>'remoteResultId'=NEW.remote_result_id::text AND delivery->>'remoteResultAttemptId'=NEW.remote_result_attempt_id::text
  AND delivery#>>'{progressiveEvidence,sequence}'=NEW.sequence::text
  AND delivery#>>'{progressiveEvidence,reportContentSignature}'=NEW.report_content_signature
  AND delivery#>>'{progressiveEvidence,pointContentSignature}'=NEW.point_content_signature
  AND scope#>>'{sourceManifest,artifactId}'=NEW.manifest_artifact_id::text
  AND scope#>>'{custody,brokeredUploadId}'=NEW.brokered_upload_id::text
  AND scope#>>'{custody,canonical,archiveId}'=NEW.archive_id::text
  AND scope#>>'{custody,canonical,resultId}'=NEW.result_id::text
  AND scope#>>'{custody,canonical,resultAttemptId}'=NEW.result_attempt_id::text
  AND scope#>>'{custody,kind}'='hub-progressive-evidence-custody' AND scope#>'{custody,schemaVersion}'='1'::jsonb
  AND scope#>'{custody,source}'=delivery
  AND retained->>'kind'='retained-progressive-attempt' AND retained->'version'='1'::jsonb
  AND retained->>'executionId'=NEW.sim_job_id::text AND retained->>'sequence'=NEW.sequence::text
  AND retained->>'pointContentSignature'=NEW.point_content_signature AND retained->'storageOnly'='true'::jsonb
  AND retained->>'resultId'=NEW.result_id::text AND retained->>'resultAttemptId'=NEW.result_attempt_id::text
  AND retained->>'remoteResultId'=NEW.remote_result_id::text AND retained->>'remoteResultAttemptId'=NEW.remote_result_attempt_id::text,false) THEN
  RAISE EXCEPTION 'Retained contour input differs from its exact receipt and archive owners' USING ERRCODE='23503';
 END IF;
 -- Attempt validity is immutable solver evidence, not a result selection.
 -- Only unclassified pending cells with no selection may retain these images.
 PERFORM 1 FROM public.result_attempts a JOIN public.results r ON r.id=a.result_id
  AND r.airfoil_id=a.airfoil_id AND r.bc_id=a.bc_id AND r.aoa_deg=a.aoa_deg
  AND r.simulation_preset_revision_id=a.simulation_preset_revision_id
 JOIN public.sim_jobs j ON j.id=a.sim_job_id AND j.id::text=a.engine_job_id AND j.engine_job_id=a.engine_job_id
  AND j.airfoil_id=a.airfoil_id AND j.simulation_preset_revision_id=a.simulation_preset_revision_id
  AND j.bc_ids ? a.bc_id::text
 JOIN public.progressive_remote_evidence_receipts receipt ON receipt.result_attempt_id=a.id AND receipt.sim_job_id=j.id
 JOIN public.progressive_remote_reports report ON report.sim_job_id=j.id AND report.sequence=receipt.sequence
 JOIN public.progressive_remote_report_sources source ON source.sim_job_id=report.sim_job_id AND source.sequence=report.sequence
  AND source.point_content_signature=receipt.point_content_signature AND source.aoa_deg=a.aoa_deg AND source.case_slug=a.engine_case_slug
 JOIN public.progressive_remote_report_inventories inventory ON inventory.sim_job_id=report.sim_job_id AND inventory.sequence=report.sequence
  AND inventory.report_content_signature=report.content_signature AND inventory.source_count>0
 JOIN public.progressive_remote_dispatches dispatch ON dispatch.sim_job_id=j.id AND dispatch.promise_id=NEW.promise_id AND dispatch.solver_id=NEW.solver_id
 JOIN public.registered_remote_solvers solver ON solver.id=dispatch.solver_id AND solver.instance_id=NEW.source_instance_id
  AND solver.revoked_at IS NULL AND solver.auth_token_hash IS NOT NULL
 JOIN public.sync_sweep_promises promise ON promise.id=dispatch.promise_id AND promise.registered_solver_id=solver.id
  AND promise.source_instance_id=solver.instance_id AND promise.status IN ('cancelled','expired','fulfilled')
 JOIN public.progressive_cfd_attempts execution ON execution.token=NEW.execution_token AND execution.sim_job_id=j.id AND execution.outcome<>'running'
 JOIN public.progressive_cfd_units unit ON unit.id=execution.unit_id AND unit.aoa_deg=a.aoa_deg
 JOIN public.progressive_work work ON work.id=unit.work_id
 JOIN public.progressive_generations generation ON generation.id=work.generation_id AND generation.campaign_id=NEW.campaign_id
 JOIN public.calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
 JOIN public.sim_campaigns campaign ON campaign.id=generation.campaign_id AND j.campaign_id=campaign.id
  AND campaign.current_plan_revision_id=generation.plan_revision_id AND campaign.status NOT IN ('cancelled','archived')
 JOIN public.sync_api_settings settings ON settings.id=1 AND NOT settings.remote_solver_enabled
 JOIN public.sync_brokered_evidence_uploads upload ON upload.id=NEW.brokered_upload_id AND public.retained_contour_bound_upload_valid(upload)
  AND upload.promise_id=promise.id AND upload.solver_id=solver.id AND upload.source_instance_id=solver.instance_id
  AND upload.canonical_result_id=r.id AND upload.canonical_result_attempt_id=a.id
  AND upload.remote_result_id=NEW.remote_result_id AND upload.remote_result_attempt_id=NEW.remote_result_attempt_id
  AND upload.engine_job_id=a.engine_job_id AND upload.engine_case_slug=a.engine_case_slug AND upload.aoa_deg=a.aoa_deg
 JOIN public.sync_sweep_promise_points point ON point.id=upload.promise_point_id AND point.promise_id=promise.id
  AND point.aoa_deg=a.aoa_deg AND point.airfoil_id=a.airfoil_id AND point.simulation_preset_revision_id=a.simulation_preset_revision_id
 JOIN public.solver_evidence_archives archive ON archive.id=NEW.archive_id AND archive.result_id=r.id AND archive.result_attempt_id=a.id
  AND archive.state='current' AND archive.source_artifact_id=upload.canonical_artifact_id
 JOIN public.solver_evidence_artifact_members member ON member.archive_id=archive.id AND member.member_path='evidence_manifest.json'
 JOIN public.solver_evidence_artifacts manifest ON manifest.id=member.artifact_id AND manifest.id=NEW.manifest_artifact_id
  AND manifest.result_id=r.id AND manifest.result_attempt_id=a.id AND manifest.kind='manifest'
  AND manifest.sha256=upload.manifest_sha256 AND manifest.byte_size=upload.manifest_byte_size
 WHERE a.id=NEW.result_attempt_id AND r.id=NEW.result_id AND j.id=NEW.sim_job_id
  AND a.status='done' AND a.source='solved' AND a.regime='urans' AND a.converged AND NOT a.stalled AND NOT a.unsteady AND a.valid_for_polar
  AND r.status='pending' AND r.current_result_attempt_id IS NULL
  AND generation.retained_benchmark_campaign_id IS NULL AND NOT generation.benchmark_only
  AND j.status IN ('done','failed','cancelled') AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
  AND a.aoa_deg=(delivery->>'aoaDeg')::float8 AND a.engine_case_slug=delivery->>'engineCaseSlug'
  AND receipt.storage_only AND receipt.sequence=NEW.sequence AND receipt.point_content_signature=NEW.point_content_signature
  AND receipt.remote_result_id=NEW.remote_result_id AND receipt.remote_result_attempt_id=NEW.remote_result_attempt_id
  AND (retained->>'receivedAt')::timestamptz=date_trunc('milliseconds',receipt.received_at)
  AND report.content_signature=NEW.report_content_signature
  AND NEW.ownership=jsonb_build_object('epochId',epoch.id,'generationId',generation.id,'planRevisionId',generation.plan_revision_id,
   'workId',work.id,'unitId',unit.id,'executionToken',execution.token,'targetId',work.target_id,'stage',work.stage,
   'assignmentSignature',dispatch.content_signature,'sourceInstanceId',solver.instance_id,
   'selectedAttemptId',r.current_result_attempt_id,'evidenceArchiveId',a.evidence_archive_id,'evidenceStorageEventId',a.evidence_storage_event_id)
  AND manifest.sha256=scope#>>'{sourceManifest,sha256}' AND manifest.byte_size=(scope#>>'{sourceManifest,byteSize}')::bigint
  AND scope#>'{custody,remote}'=jsonb_build_object('bucket',upload.bucket,'objectKey',upload.object_key,'generation',upload.generation,
   'crc32c',upload.crc32c,'storedSha256',upload.stored_sha256,'storedByteSize',upload.stored_byte_size,
   'tarSha256',upload.tar_sha256,'tarByteSize',upload.tar_byte_size,'manifestSha256',upload.manifest_sha256,
   'manifestByteSize',upload.manifest_byte_size,'zstdLevel',upload.zstd_level,'bundledFileCount',upload.bundled_file_count)
  AND scope#>>'{custody,canonical,artifactId}'=upload.canonical_artifact_id::text
  AND (scope#>>'{custody,boundAt}')::timestamptz=date_trunc('milliseconds',upload.bound_at)
  AND NOT EXISTS(SELECT FROM public.result_classifications classification
   WHERE classification.result_id=r.id OR classification.result_attempt_id=a.id)
  AND NOT EXISTS(SELECT FROM public.result_canonical_selections selected
   WHERE selected.result_id=r.id OR selected.result_attempt_id=a.id)
  AND NOT EXISTS(SELECT FROM public.progressive_cfd_evidence evidence WHERE evidence.result_attempt_id=a.id)
  AND NOT EXISTS(SELECT FROM public.progressive_cfd_evidence_reuses evidence WHERE evidence.source_result_attempt_id=a.id)
  AND NOT EXISTS(SELECT FROM public.progressive_polar_model_evidence evidence WHERE evidence.result_attempt_id=a.id)
 FOR SHARE OF a,r,j,receipt,report,source,inventory,dispatch,solver,promise,execution,unit,work,generation,epoch,campaign,settings,upload,point,archive,member,manifest;
 IF NOT FOUND THEN RAISE EXCEPTION 'Retained contours require the existing private closed receipt in its current campaign' USING ERRCODE='23503'; END IF;
 IF EXISTS(SELECT FROM public.retained_contour_sources previous
  WHERE (previous.result_attempt_id=NEW.result_attempt_id OR (previous.source_instance_id=NEW.source_instance_id
   AND (previous.remote_result_attempt_id=NEW.remote_result_attempt_id OR EXISTS(
    SELECT FROM jsonb_array_elements(previous.input->'images') old_image
    CROSS JOIN jsonb_array_elements(NEW.input->'images') new_image
    WHERE old_image->>'remoteMediaId'=new_image->>'remoteMediaId'))))
   AND (previous.result_attempt_id<>NEW.result_attempt_id OR previous.input<>NEW.input OR previous.ownership<>NEW.ownership)) THEN
  RAISE EXCEPTION 'Retained contours conflict with an immutable registered worker source' USING ERRCODE='23505';
 END IF;
 IF TG_TABLE_NAME='retained_contour_sources' THEN
  IF EXISTS(SELECT FROM public.retained_attempt_contours previous
   WHERE (previous.result_attempt_id=NEW.result_attempt_id OR (previous.source_instance_id=NEW.source_instance_id
    AND (previous.remote_result_attempt_id=NEW.remote_result_attempt_id OR EXISTS(
     SELECT FROM jsonb_array_elements(previous.input->'images') old_image
     CROSS JOIN jsonb_array_elements(NEW.input->'images') new_image
     WHERE old_image->>'remoteMediaId'=new_image->>'remoteMediaId'))))
    AND (previous.result_attempt_id<>NEW.result_attempt_id OR previous.input<>NEW.input OR previous.ownership<>NEW.ownership)) THEN
   RAISE EXCEPTION 'Retained worker source conflicts with an immutable contour inventory' USING ERRCODE='23505';
  END IF;
  RETURN NEW;
 END IF;
 IF EXISTS(SELECT FROM jsonb_array_elements(NEW.objects) object
  WHERE (object->>'verifiedAt')::timestamptz NOT BETWEEN clock_timestamp()-interval '120 seconds' AND clock_timestamp()+interval '5 seconds') THEN
  RAISE EXCEPTION 'Retained contours require fresh original PNG and pinned object verification' USING ERRCODE='23514';
 END IF;
 IF EXISTS(SELECT FROM public.retained_attempt_contours previous
  CROSS JOIN LATERAL jsonb_array_elements(previous.input->'images') old_image
  CROSS JOIN LATERAL jsonb_array_elements(NEW.input->'images') new_image
  WHERE previous.source_instance_id=NEW.source_instance_id AND old_image->>'remoteMediaId'=new_image->>'remoteMediaId') THEN
  RAISE EXCEPTION 'Original retained media identity is already registered' USING ERRCODE='23505';
 END IF;
 IF EXISTS(SELECT FROM public.retained_attempt_contours previous
  CROSS JOIN LATERAL jsonb_array_elements(previous.objects) old_object
  CROSS JOIN LATERAL jsonb_array_elements(NEW.objects) new_object
  WHERE old_object->>'bucket'=new_object->>'bucket' AND old_object->>'objectKey'=new_object->>'objectKey'
   AND old_object->>'generation'=new_object->>'generation'
   AND old_object-ARRAY['remoteMediaId','verifiedAt']<>new_object-ARRAY['remoteMediaId','verifiedAt']) THEN
  RAISE EXCEPTION 'Retained contour object conflicts with an immutable registered generation' USING ERRCODE='23505';
 END IF;
 RETURN NEW;
END $$;
--> statement-breakpoint
CREATE TRIGGER retained_contours_owner BEFORE INSERT ON public.retained_attempt_contours
 FOR EACH ROW EXECUTE FUNCTION public.assert_retained_attempt_contour_owner();
--> statement-breakpoint
CREATE TRIGGER retained_contour_sources_owner BEFORE INSERT ON public.retained_contour_sources
 FOR EACH ROW EXECUTE FUNCTION public.assert_retained_attempt_contour_owner();
--> statement-breakpoint
CREATE FUNCTION public.reject_retained_attempt_contour_mutation() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN RAISE EXCEPTION 'Retained attempt contour inventories are immutable'; END $$;
--> statement-breakpoint
CREATE TRIGGER retained_contours_immutable BEFORE UPDATE OR DELETE ON public.retained_attempt_contours
 FOR EACH ROW EXECUTE FUNCTION public.reject_retained_attempt_contour_mutation();
--> statement-breakpoint
CREATE TRIGGER retained_contours_no_truncate BEFORE TRUNCATE ON public.retained_attempt_contours
 FOR EACH STATEMENT EXECUTE FUNCTION public.reject_retained_attempt_contour_mutation();
--> statement-breakpoint
CREATE TRIGGER retained_contour_sources_immutable BEFORE UPDATE OR DELETE ON public.retained_contour_sources
 FOR EACH ROW EXECUTE FUNCTION public.reject_retained_attempt_contour_mutation();
--> statement-breakpoint
CREATE TRIGGER retained_contour_sources_no_truncate BEFORE TRUNCATE ON public.retained_contour_sources
 FOR EACH STATEMENT EXECUTE FUNCTION public.reject_retained_attempt_contour_mutation();
