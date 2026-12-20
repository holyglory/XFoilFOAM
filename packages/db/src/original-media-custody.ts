import type {
  OriginalMediaCustodyReceipt,
  OriginalMediaObject,
  OriginalMediaSource,
} from "@aerodb/core/original-media-custody";
import { originalMediaSource, originalMediaPointBinding as proofBinding } from "@aerodb/core/original-media-custody";
export { originalMediaPointBinding as proofBinding } from "@aerodb/core/original-media-custody";
import { sql } from "drizzle-orm";
import postgres from "postgres";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import {
  pinPreparedProgressiveRemoteReport,
  prepareProgressiveRemoteEvidence,
  takePreparedEvidenceReportProof,
  type PreparedEvidenceReportProof,
} from "./progressive-remote-evidence";

export interface OriginalMediaOwner {
  id: string;
  instanceId: string;
  authTokenHash: string | null;
}
export class OriginalMediaCustodyConflict extends Error {}

// Keep the driver's exact error object through postgres-js rollback. Only the
// campaign SELECT can mark a timeout for the read-only extended wait.
const campaignLockTimeouts = new WeakSet<postgres.PostgresError>();
export function originalMediaOwnerLockFailure(error: unknown) {
  if (!(error instanceof postgres.PostgresError)) return;
  if (error.code === "40P01") return "deadlock";
  if (error.code === "55P03")
    return campaignLockTimeouts.has(error) ? "campaign-timeout" : "lock-timeout";
}

function requireCustody(value: unknown): asserts value {
  if (!value)
    throw new OriginalMediaCustodyConflict(
      "Original media has no exact retained current campaign owner",
    );
}
function delivery(s: OriginalMediaSource) {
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

// Only this custody path reuses immutable proof across HTTP operations/media.
// Keep decoded bodies, request objects, credentials and current authority out.
const proofTtlMs = 120_000;
const maxProofs = 32;
const maxPendingProofs = 4;
const maxProofBytes = 8 * 1024;
interface OriginalMediaProofCache {
  ready: Map<string, { proof: PreparedEvidenceReportProof; expiresAt: number }>;
  pending: Map<string, Promise<PreparedEvidenceReportProof>>;
}
const originalMediaProofs = new WeakMap<DB, OriginalMediaProofCache>();
function proofCache(db: DB) {
  let cache = originalMediaProofs.get(db);
  if (!cache) {
    cache = { ready: new Map(), pending: new Map() };
    originalMediaProofs.set(db, cache);
  }
  const now = performance.now();
  for (const [key, entry] of cache.ready) {
    if (entry.expiresAt <= now) cache.ready.delete(key);
  }
  return cache;
}
function recheckReportProof(db: DB, proof: PreparedEvidenceReportProof) {
  return pinPreparedProgressiveRemoteReport(
    db,
    proof.report,
    proof.signature,
    proof.storage.version,
    proof.storage.member,
  );
}
async function prepareReportProof(
  db: DB,
  cache: OriginalMediaProofCache,
  key: string,
  input: ReturnType<typeof delivery>,
  assignmentSignature: string,
) {
  const ready = cache.ready.get(key);
  if (ready) return ready.proof;
  const pending = cache.pending.get(key);
  if (pending) return pending;
  if (cache.pending.size >= maxPendingProofs)
    throw new Error("Original media report proof preparation is busy");
  // Existing archive reads have their own bounded, cancellable cold deadline.
  // Never evict a running preparation to admit another decode.
  const preparation = (async () => {
    const source = await prepareProgressiveRemoteEvidence(db, input);
    requireCustody(
      source && source.envelope.contentSignature === assignmentSignature,
    );
    return takePreparedEvidenceReportProof(input.progressiveEvidence);
  })();
  cache.pending.set(key, preparation);
  try {
    const proof = await preparation;
    // At most 256 KiB of ready key/proof data, even for long storage keys.
    if (
      Buffer.byteLength(key) + Buffer.byteLength(JSON.stringify(proof)) <=
      maxProofBytes
    ) {
      while (cache.ready.size >= maxProofs)
        cache.ready.delete(cache.ready.keys().next().value!);
      cache.ready.set(key, {
        proof,
        expiresAt: performance.now() + proofTtlMs,
      });
    }
    return proof;
  } finally {
    cache.pending.delete(key);
  }
}

/** Existing worker auth and retained evidence are authority. A closed promise is
 * never renewed. Neither old epochs nor an unrelated same-alpha solve qualifies.
 * Media UUID/content are attested by that worker, independently of public renders.
 * security-assumptions.md preserves this registered-worker trust boundary. */
export async function assertOriginalMediaOwner(
  db: DB,
  owner: OriginalMediaOwner,
  raw: OriginalMediaSource,
  lock = false,
  beforeLock?: () => Promise<void>,
) {
  const s = originalMediaSource(raw);
  requireCustody(
    owner.authTokenHash &&
      owner.id === s.solverId &&
      owner.instanceId === s.sourceInstanceId,
  );
  let lockedScope: { epochId: string; campaignId: string } | undefined;
  if (lock) {
    // Settlement takes epoch, then campaign, before units or the job. Discover
    // only the exact assignment's scope here; the complete check below runs
    // afresh after both locks and must still match this pinned scope.
    await beforeLock?.();
    const scopes = await db.execute(sql`
      SELECT epoch.id AS epoch_id,generation.campaign_id
      FROM progressive_remote_dispatches d
      JOIN progressive_generations generation ON generation.id::text=d.envelope#>>'{scope,generationId}'
      JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
        AND epoch.id::text=d.envelope#>>'{scope,epochId}'
      JOIN sim_jobs j ON j.id=d.sim_job_id AND j.campaign_id=generation.campaign_id
      WHERE d.sim_job_id=${s.executionId}::uuid AND d.solver_id=${owner.id}::uuid
        AND d.promise_id=${s.promiseId}::uuid AND d.content_signature=${s.assignmentSignature}
      FOR SHARE OF epoch
    `);
    requireCustody(scopes.length === 1);
    lockedScope = {
      epochId: String(scopes[0]!.epoch_id),
      campaignId: String(scopes[0]!.campaign_id),
    };
    await beforeLock?.();
    try {
      const campaigns = await db.execute(sql`
        SELECT id FROM sim_campaigns WHERE id=${lockedScope.campaignId}::uuid FOR SHARE
      `);
      requireCustody(campaigns.length === 1);
    } catch (error) {
      if (error instanceof postgres.PostgresError && error.code === "55P03")
        campaignLockTimeouts.add(error);
      throw error;
    }
  }
  await beforeLock?.();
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
      ${lockedScope ? sql`AND epoch.id=${lockedScope.epochId}::uuid AND campaign.id=${lockedScope.campaignId}::uuid` : sql``}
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
  return {
    hubResultId: String(row.hub_result_id),
    hubAttemptId: String(row.hub_attempt_id),
  };
}

export async function prepareOriginalMediaCustody(
  db: DB,
  owner: OriginalMediaOwner,
  raw: OriginalMediaSource,
) {
  const s = originalMediaSource(raw);
  const key = proofBinding(s);
  const cache = proofCache(db);
  const discard = () => {
    cache.ready.delete(key);
  };
  try {
    const ownership = await assertOriginalMediaOwner(db, owner, s);
    const proof = await prepareReportProof(
      db,
      cache,
      key,
      delivery(s),
      s.assignmentSignature,
    );
    requireCustody(await recheckReportProof(db, proof));
    return { ownership, proof, key, discard };
  } catch (error) {
    discard();
    throw error;
  }
}
export async function recheckOriginalMediaCustody(
  db: DB,
  owner: OriginalMediaOwner,
  s: OriginalMediaSource,
  prepared: Awaited<ReturnType<typeof prepareOriginalMediaCustody>>,
  beforeLock?: () => Promise<void>,
) {
  try {
    requireCustody(proofBinding(originalMediaSource(s)) === prepared.key);
    requireCustody(
      analysisContentHash(
        await assertOriginalMediaOwner(db, owner, s, true, beforeLock),
      ) === analysisContentHash(prepared.ownership),
    );
    await beforeLock?.();
    requireCustody(await recheckReportProof(db, prepared.proof));
  } catch (error) {
    // Evict cross-request reuse. The in-flight caller still holds its frozen
    // proof and must repeat this entire check after any proven rollback.
    prepared.discard();
    throw error;
  }
}

export async function readOriginalMediaCustody(
  db: DB,
  owner: OriginalMediaOwner,
  executionId: string,
  mediaId: string,
): Promise<OriginalMediaCustodyReceipt | null> {
  const [row] =
    await db.execute(sql`SELECT source_sha256,source,object_identity FROM registered_worker_original_media
    WHERE solver_id=${owner.id}::uuid AND source_instance_id=${owner.instanceId}
      AND execution_id=${executionId}::uuid AND remote_media_id=${mediaId}::uuid`);
  if (!row) return null;
  const source = originalMediaSource(row.source);
  requireCustody(analysisContentHash(source) === row.source_sha256);
  return {
    version: 1,
    sourceSha256: String(row.source_sha256),
    source,
    object: row.object_identity as OriginalMediaObject,
  };
}

/** Call inside the locked post-readback transaction. Exact retries may reuse
 * their first generation, but may never replace it or retarget another source. */
export async function recordOriginalMediaCustody(
  db: DB,
  owner: OriginalMediaOwner,
  s: OriginalMediaSource,
  object: OriginalMediaObject,
): Promise<OriginalMediaCustodyReceipt> {
  requireCustody(
    object.sha256 === s.sha256 &&
      object.byteSize === s.byteSize &&
      object.mimeType === s.mimeType,
  );
  const signature = analysisContentHash(s);
  await db.execute(sql`INSERT INTO registered_worker_original_media
    (solver_id,source_instance_id,execution_id,remote_media_id,original_path,source_sha256,source,object_identity)
    VALUES (${owner.id}::uuid,${owner.instanceId},${s.executionId}::uuid,${s.mediaId}::uuid,${s.path},${signature},
      ${JSON.stringify(s)}::jsonb,${JSON.stringify(object)}::jsonb) ON CONFLICT DO NOTHING`);
  const prior = await readOriginalMediaCustody(
    db,
    owner,
    s.executionId,
    s.mediaId,
  );
  const content = ({ verifiedAt: _verifiedAt, ...rest }: OriginalMediaObject) =>
    rest;
  requireCustody(
    prior &&
      prior.sourceSha256 === signature &&
      analysisContentHash(content(prior.object)) ===
        analysisContentHash(content(object)),
  );
  return prior;
}
