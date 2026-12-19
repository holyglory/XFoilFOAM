import type {
  FrameImageCustodyReceipt,
  FrameImageObject,
  FrameImageSource,
} from "@aerodb/core/frame-image-custody";
import { frameImageSource } from "@aerodb/core/frame-image-custody";
import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { registeredWorkerArchiveOwner } from "./registered-worker-archive-owner";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import {
  prepareProgressiveRemoteEvidence,
  recheckPreparedEvidenceReport,
} from "./progressive-remote-evidence";

export interface FrameImageOwner {
  id: string;
  instanceId: string;
  authTokenHash: string | null;
}

export class FrameImageCustodyConflict extends Error {}

function requireCustody(value: unknown): asserts value {
  if (!value)
    throw new FrameImageCustodyConflict(
      "Frame image has no exact retained current campaign owner",
    );
}

function delivery(s: FrameImageSource) {
  return {
    solverId: s.solverId,
    promiseId: s.promiseId,
    engineJobId: s.executionId,
    aoaDeg: s.aoaDeg,
    engineCaseSlug: s.caseSlug,
    progressiveEvidence: {
      sequence: s.sequence,
      reportContentSignature: s.reportSignature,
      pointContentSignature: s.pointSignature,
    },
  };
}

/** Frame custody uses the same registered worker, retained report and current
 * campaign checks as original media. It deliberately does not require the Hub
 * to have a frame_image artifact row. */
export async function assertFrameImageOwner(
  db: DB,
  owner: FrameImageOwner,
  raw: FrameImageSource,
  lock = false,
) {
  const s = frameImageSource(raw);
  requireCustody(
    owner.authTokenHash &&
      owner.id === s.solverId &&
      owner.instanceId === s.sourceInstanceId,
  );
  const rows = await db.execute(sql`
    SELECT d.envelope,d.content_signature,a.result_id AS hub_result_id,a.id AS hub_attempt_id
    FROM progressive_remote_dispatches d
    JOIN registered_remote_solvers worker ON worker.id=d.solver_id AND worker.revoked_at IS NULL
      AND worker.instance_id=${owner.instanceId} AND worker.auth_token_hash=${owner.authTokenHash}
    JOIN sync_sweep_promises p ON p.id=d.promise_id AND p.registered_solver_id=worker.id
      AND p.source_instance_id=worker.instance_id AND p.status IN ('fulfilled','expired','cancelled')
    JOIN sim_jobs j ON j.id=d.sim_job_id AND j.engine_job_id=j.id::text
      AND j.status IN ('done','failed','cancelled') AND j.engine_state IN ('completed','failed','cancelled')
      AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
    JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id=j.id
      AND receipt.sequence=${s.sequence} AND receipt.point_content_signature=${s.pointSignature}
      AND receipt.remote_result_id=${s.remoteResultId}::uuid AND receipt.remote_result_attempt_id=${s.remoteAttemptId}::uuid
    JOIN result_attempts a ON a.id=receipt.result_attempt_id AND a.sim_job_id=j.id
      AND a.engine_job_id=j.engine_job_id AND a.engine_case_slug=${s.caseSlug} AND a.aoa_deg=${s.aoaDeg}
      AND a.airfoil_id=j.airfoil_id AND a.simulation_preset_revision_id=j.simulation_preset_revision_id
      AND j.bc_ids ? a.bc_id::text
    JOIN results result ON result.id=a.result_id AND result.airfoil_id=a.airfoil_id AND result.bc_id=a.bc_id
      AND result.simulation_preset_revision_id=a.simulation_preset_revision_id AND result.aoa_deg=a.aoa_deg
    JOIN progressive_remote_reports report ON report.sim_job_id=j.id AND report.sequence=receipt.sequence
      AND report.content_signature=${s.reportSignature}
    JOIN progressive_remote_report_inventories inventory ON inventory.sim_job_id=report.sim_job_id
      AND inventory.sequence=report.sequence AND inventory.report_content_signature=report.content_signature
    JOIN progressive_remote_report_sources source ON source.sim_job_id=report.sim_job_id AND source.sequence=report.sequence
      AND source.point_content_signature=receipt.point_content_signature AND source.aoa_deg=a.aoa_deg AND source.case_slug=a.engine_case_slug
    JOIN progressive_cfd_attempts execution ON execution.sim_job_id=j.id AND execution.outcome<>'running'
    JOIN progressive_cfd_units unit ON unit.id=execution.unit_id AND unit.aoa_deg=a.aoa_deg
    JOIN progressive_work work ON work.id=unit.work_id AND work.target_id=d.envelope#>>'{scope,targetId}'
    JOIN progressive_generations generation ON generation.id=work.generation_id
      AND generation.id::text=d.envelope#>>'{scope,generationId}'
    JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
      AND epoch.id::text=d.envelope#>>'{scope,epochId}'
    JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id AND campaign.id=j.campaign_id
      AND campaign.current_plan_revision_id=generation.plan_revision_id AND campaign.status NOT IN ('cancelled','archived')
    WHERE d.sim_job_id=${s.executionId}::uuid AND d.solver_id=${owner.id}::uuid AND d.promise_id=${s.promiseId}::uuid
      AND d.content_signature=${s.assignmentSignature} AND NOT generation.benchmark_only
      AND d.envelope#>'{scope,units}' @> jsonb_build_array(jsonb_build_object('token',execution.token,'unitId',unit.id,'alpha',unit.aoa_deg))
      AND NOT EXISTS(SELECT FROM progressive_cfd_attempts live WHERE live.sim_job_id=j.id AND live.outcome='running')
    ${lock ? sql`FOR SHARE OF d,worker,p,j,receipt,a,result,report,inventory,source,execution,unit,work,generation,epoch,campaign` : sql``}
  `);
  requireCustody(rows.length === 1);
  const row = rows[0]!;
  verifyProgressiveRemoteExecution(row.envelope, {
    solverId: owner.id,
    promiseId: s.promiseId,
    executionId: s.executionId,
    contentSignature: s.assignmentSignature,
  });
  return { hubResultId: String(row.hub_result_id), hubAttemptId: String(row.hub_attempt_id) };
}

export async function prepareFrameImageCustody(
  db: DB,
  owner: FrameImageOwner,
  source: FrameImageSource,
) {
  const ownership = await assertFrameImageOwner(db, owner, source);
  const input = delivery(source);
  const prepared = await prepareProgressiveRemoteEvidence(db, input);
  requireCustody(prepared && prepared.envelope.contentSignature === source.assignmentSignature);
  return { ownership, reference: input.progressiveEvidence };
}

export async function recheckFrameImageCustody(
  db: DB,
  owner: FrameImageOwner,
  source: FrameImageSource,
  prepared: Awaited<ReturnType<typeof prepareFrameImageCustody>>,
) {
  requireCustody(
    analysisContentHash(await assertFrameImageOwner(db, owner, source, true)) ===
      analysisContentHash(prepared.ownership),
  );
  requireCustody(await recheckPreparedEvidenceReport(db, prepared.reference));
}

export async function readFrameImageCustody(
  db: DB,
  owner: FrameImageOwner,
  executionId: string,
  artifactId: string,
): Promise<FrameImageCustodyReceipt | null> {
  const [row] = await db.execute(sql`SELECT source_sha256,source,object_identity
    FROM registered_worker_frame_images
    WHERE solver_id=${owner.id}::uuid AND source_instance_id=${owner.instanceId}
      AND execution_id=${executionId}::uuid AND remote_frame_artifact_id=${artifactId}::uuid`);
  if (!row) return null;
  const source = frameImageSource(row.source);
  requireCustody(analysisContentHash(source) === row.source_sha256);
  return { version: 1, sourceSha256: String(row.source_sha256), source, object: row.object_identity as FrameImageObject };
}

/** Create-only durable binding. The source and object can never be retargeted
 * to a different PNG or a later GCS generation. */
export async function recordFrameImageCustody(
  db: DB,
  owner: FrameImageOwner,
  source: FrameImageSource,
  object: FrameImageObject,
): Promise<FrameImageCustodyReceipt> {
  requireCustody(
    object.sha256 === source.sha256 &&
      object.byteSize === source.byteSize &&
      object.mimeType === source.mimeType,
  );
  const signature = analysisContentHash(source);
  await db.execute(sql`INSERT INTO registered_worker_frame_images
    (solver_id,source_instance_id,execution_id,remote_frame_artifact_id,original_path,source_sha256,source,object_identity)
    VALUES(${owner.id}::uuid,${owner.instanceId},${source.executionId}::uuid,${source.artifactId}::uuid,${source.path},${signature},
      ${JSON.stringify(source)}::jsonb,${JSON.stringify(object)}::jsonb) ON CONFLICT DO NOTHING`);
  const prior = await readFrameImageCustody(db, owner, source.executionId, source.artifactId);
  const content = ({ verifiedAt: _verifiedAt, ...rest }: FrameImageObject) => rest;
  requireCustody(
    prior &&
      prior.sourceSha256 === signature &&
      analysisContentHash(content(prior.object)) === analysisContentHash(content(object)),
  );
  return prior;
}
