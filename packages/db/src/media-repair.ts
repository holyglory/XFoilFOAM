/**
 * Durable missing-default-media work queue.
 *
 * The queue is mutable execution/output metadata. Solver coefficients,
 * attempts, manifests, and raw field artifacts remain untouched. Discovery is
 * idempotent per canonical result/evidence signature; claims use one atomic
 * SKIP LOCKED transition so multiple sweepers cannot render the same result.
 */

import { getTableColumns, sql, type SQL } from "drizzle-orm";

import type { DB } from "./client";
import { acquireResultEvidenceLock, acquireResultEvidenceLocks } from "./result-evidence-lock";
import { analysisContentHash } from "./analysis-target";
import { exactValidSolverManifestSql } from "./evidence-manifest";
import { effectiveProgressiveStageSql } from "./progressive-execution-policy";
import { unclaimedPreciseCompletionRetrySql } from "./progressive-completion-retry";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { acquireProgressiveAdmissionLock, tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import type { EngineExecutionStopProof } from "../../engine-client/src/types";
import type { SimulationSetupSnapshot } from "./simulation-setup";
import {
  recordSolverIncidentInTransaction,
  solverIncidentReason,
  URANS_RECOVERY_REMEDIATION_VERSION,
} from "./solver-incidents";
import { ALL_IMAGE_FIELDS, resultMediaRecoveryReceipts, resultMediaSelectedRecoveryGrants, resultMediaRepairs } from "./schema";
import { refreshFullUransRequestsForVerifyQueueInTransaction } from "./urans-ladder";

export const MAX_RESULT_MEDIA_REPAIR_ATTEMPTS = 3;

/** Reopen one bounded presentation attempt when a registered worker supplies
 * new original video for an archive the older renderer could not resolve. */
export async function requeueRestoredProgressiveMediaRepair(
  db: DB, resultId: string, attemptId: string, pointSignature: string,
): Promise<boolean> {
  const rows = await db.execute(sql`
    WITH ready AS (
      SELECT repair.id FROM result_media_repairs repair
      JOIN result_attempts raw ON raw.id=repair.result_attempt_id AND raw.result_id=repair.result_id
      JOIN results cell ON cell.id=raw.result_id AND cell.airfoil_id=raw.airfoil_id
        AND cell.simulation_preset_revision_id=raw.simulation_preset_revision_id
      JOIN result_classifications quality ON quality.result_attempt_id=raw.id
      JOIN sim_jobs job ON job.id=raw.sim_job_id AND job.engine_job_id=raw.engine_job_id
      JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=job.id AND stop.engine_job_id=job.engine_job_id
      JOIN progressive_remote_evidence_receipts received ON received.sim_job_id=job.id AND received.result_attempt_id=raw.id
        AND received.point_content_signature=${pointSignature} AND NOT received.storage_only
      JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id
      JOIN progressive_cfd_attempts source ON source.token=evidence.attempt_token AND source.sim_job_id=job.id
      JOIN progressive_cfd_units unit ON unit.id=source.unit_id AND unit.aoa_deg=raw.aoa_deg
      JOIN progressive_work work ON work.id=unit.work_id AND work.stage=3
      JOIN progressive_generations generation ON generation.id=work.generation_id AND NOT generation.benchmark_only
      JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
      JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id AND campaign.id=job.campaign_id
        AND campaign.current_plan_revision_id=generation.plan_revision_id
      JOIN solver_evidence_archives archive ON archive.result_attempt_id=raw.id AND archive.result_id=cell.id AND archive.state='current'
      JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id AND blob.backend='gcs' AND blob."verifiedAt" IS NOT NULL
      JOIN solver_evidence_artifacts bundle ON bundle.id=archive.source_artifact_id AND bundle.result_attempt_id=raw.id
      JOIN solver_evidence_artifact_members member ON member.archive_id=archive.id AND member.member_path='evidence_manifest.json'
      JOIN solver_evidence_artifacts manifest ON manifest.id=member.artifact_id AND manifest.kind='manifest'
        AND manifest.result_id=cell.id AND manifest.result_attempt_id=raw.id AND manifest.byte_size>0
        AND bundle.metadata->>'manifestSha256'=manifest.sha256 AND bundle.metadata->>'manifestByteSize'=manifest.byte_size::text
        AND coalesce(bundle.metadata->>'evidenceBase','')<>''
      WHERE repair.result_id=${resultId}::uuid AND repair.result_attempt_id=${attemptId}::uuid
        AND NOT retired_fast_v2_scratch_contains('results',repair.result_id::text)
        AND repair.selected_recovery_receipt_id IS NULL AND repair.state='blocked' AND repair.claim_token IS NULL AND repair.claim_expires_at IS NULL
        AND repair.attempt_count=repair.max_attempts
        AND repair.last_error='media-repair result '||cell.id::text||' has no usable stored evidence manifest'
        AND repair.evidence_signature=concat_ws(':',raw.engine_job_id,raw.engine_case_slug,manifest.sha256)
        AND raw.status='done' AND raw.source='solved' AND raw.valid_for_polar AND raw.converged
        AND raw.regime='urans' AND raw.unsteady AND raw.evidence_payload->>'fidelity'='urans_full'
        AND (quality.state='accepted' OR (quality.state='rejected' AND quality.reasons=ARRAY['missing-urans-video']::text[]))
        AND job.status IN ('done','failed','cancelled') AND job."ingestedAt" IS NOT NULL AND job.ingest_lease_token IS NULL
        AND stop.proof->>'ownership_basis'='recorded_execution_namespace'
        AND generation.status IN ('active','attention','complete') AND unit.lease_token IS NULL
        AND unit.lease_owner IS NULL AND unit.lease_until IS NULL AND source.finished_at IS NOT NULL
        AND source.outcome IN ('complete','failed','cancelled')
        AND (cell.sim_job_id IS NULL OR cell.sim_job_id=job.id)
        AND (cell.current_result_attempt_id IS NULL OR cell.current_result_attempt_id=raw.id)
        AND NOT EXISTS (SELECT FROM result_attempts newer WHERE newer.result_id=cell.id AND
          (newer."createdAt",newer.id)>(raw."createdAt",raw.id))
        AND NOT EXISTS (SELECT FROM progressive_cfd_attempts newer WHERE newer.unit_id=unit.id
          AND (newer.started_at,newer.token)>(source.started_at,source.token))
        AND NOT EXISTS (SELECT FROM solver_evidence_incomplete_quarantines quarantine
          WHERE quarantine.engine_job_id=raw.engine_job_id AND quarantine.engine_case_slug=raw.engine_case_slug)
        AND NOT EXISTS (SELECT FROM solver_evidence_orphan_quarantines quarantine
          WHERE quarantine.engine_job_id=raw.engine_job_id AND quarantine.engine_case_slug=raw.engine_case_slug)
        AND NOT EXISTS (SELECT FROM result_review_verdicts review WHERE review.result_id=cell.id
          AND review."revokedAt" IS NULL AND review.verdict IN ('exclude','defer'))
        AND EXISTS (SELECT FROM result_media video WHERE video.result_id=cell.id AND video.result_attempt_id=raw.id
          AND video.kind='video' AND video.evidence_sha256=manifest.sha256 AND video.sha256 ~ '^[0-9a-f]{64}$'
          AND video.byte_size>0 AND video."createdAt">repair."updatedAt")
      FOR UPDATE OF repair SKIP LOCKED
    )
    UPDATE result_media_repairs repair SET state='pending',attempt_count=repair.max_attempts-1,
      last_error=NULL,completed_at=NULL,downstream_finalized_at=NULL,
      next_attempt_at=clock_timestamp(),"updatedAt"=clock_timestamp()
    FROM ready WHERE repair.id=ready.id RETURNING repair.id
  `);
  return rows.length === 1;
}

export const RESULT_MEDIA_REPAIR_LEASE_MS = 10 * 60_000;
export const RESULT_MEDIA_REPAIR_BACKOFF_MS = [30_000, 2 * 60_000] as const;
export const RESULT_MEDIA_REPAIR_STORAGE_RETRY_MS = 2 * 60_000;
export const RESULT_MEDIA_REPAIR_ADMISSION_RETRY_MS = 1_000;
export const RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR =
  "render returned but complete media could not be proven and the repair obligation did not settle";

/** Only an admission-lock collision can preserve a selected render allowance.
 * Identity, lease, other database failures and renderer errors are not retries. */
export class SelectedResultMediaRepairContentionError extends Error {
  constructor(readonly recoveryReceiptId: string) {
    super("Selected media recovery waiting: solver admission is busy");
    this.name = "SelectedResultMediaRepairContentionError";
  }
}

/** Database-only write/read fence. Admission must precede evidence/row locks;
 * never put archive reads, rendering, uploads or byte verification in write.
 * Each retry rolls back first, then backs off without a transaction/connection. */
export async function withResultMediaRepairTransaction<T>(
  db: DB,
  selectedRecoveryReceiptId: string | undefined,
  write: (tx: DB) => Promise<T>,
): Promise<T> {
  const backoffMs = [100, 250, 500] as const;
  for (let retry = 0; ; retry++) {
    try {
      return await db.transaction(async rawTx => {
        const tx = rawTx as unknown as DB;
        if (selectedRecoveryReceiptId) {
          await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
          await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
          try {
            await acquireProgressiveAdmissionLock(tx);
          } catch (error) {
            // This catch surrounds only the admission query. Do not retry an
            // arbitrary row-lock timeout, deadlock or serialization failure.
            const failure = error as { code?: string; cause?: { code?: string } } | null;
            if (failure?.code === '55P03' || failure?.cause?.code === '55P03')
              throw new SelectedResultMediaRepairContentionError(selectedRecoveryReceiptId);
            throw error;
          }
        }
        return write(tx);
      });
    } catch (error) {
      if (!(error instanceof SelectedResultMediaRepairContentionError) ||
          error.recoveryReceiptId !== selectedRecoveryReceiptId || retry >= backoffMs.length) throw error;
      await new Promise<void>(resolve => setTimeout(resolve, backoffMs[retry]));
    }
  }
}

/** Frozen before R27 shipped. Never advance this cutoff: apply, claims,
 * failures and later completed-to-reclaimed cycles write a newer updatedAt,
 * so none can receive a second refund. The server clock must also have passed
 * the cutoff before apply may write its one remaining existing slot. */
export const RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF = "2026-12-15T05:29:06.000Z";

export interface ReclaimedRansScaleMediaIdentity {
  mediaId: string;
  colorScaleId: string;
  activeColorScaleId: string;
  colorScaleVersion: number;
  scaleVmin: number;
  scaleVmax: number;
  scalePolicy: string;
  activeColorScaleVersion: number;
  activeVmin: number;
  activeVmax: number;
  activePolicy: string;
  blobId: string;
  generation: string;
  storageKey: string;
  sha256: string;
  byteSize: number;
  /** Exact database timestamp text, preserving sub-millisecond precision. */
  reclaimedAt: string;
}

export interface ReclaimedRansScaleRepairTarget {
  resultId: string;
  resultAttemptId: string;
  repairId: string;
  revisionId: string;
  archiveId: string;
  archiveBlobId: string;
  archiveGeneration: string;
  evidenceSignature: string;
  blockedAt: string;
  staleMedia: readonly ReclaimedRansScaleMediaIdentity[];
}

/** Opt-in recovery of the old silent registration failure. Never called by
 * discovery. Both modes revalidate the complete pinned scope under locks; apply
 * refunds one existing presentation slot without changing the max-3 policy or
 * any evidence. Only blocks predating the frozen R27 cutoff can qualify;
 * post-apply failures and fresh reclaim cycles can never qualify again. */
export async function requeueReclaimedRansScaleRepairs(db: DB, opts: {
  mode: "dry-run" | "apply";
  targets: readonly ReclaimedRansScaleRepairTarget[];
  expectedCount: number;
  expectedSignature: string;
}) {
  const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
  const sha = /^[0-9a-f]{64}$/;
  const timestamp = (value: unknown) => typeof value === "string" && value.length <= 64 && Number.isFinite(Date.parse(value));
  if (!opts || !["dry-run", "apply"].includes(opts.mode) || !Array.isArray(opts.targets) ||
      opts.targets.length < 1 || opts.targets.length > 16 || opts.expectedCount !== opts.targets.length ||
      new Set(opts.targets.map(target => target?.resultId)).size !== opts.targets.length ||
      opts.targets.some(target => !target ||
        ![target.resultId, target.resultAttemptId, target.repairId, target.revisionId, target.archiveId, target.archiveBlobId].every(id => typeof id === "string" && uuid.test(id)) ||
        typeof target.evidenceSignature !== "string" || !target.evidenceSignature.length || target.evidenceSignature.length > 2048 ||
        !/^[1-9][0-9]{0,19}$/.test(target.archiveGeneration) || !timestamp(target.blockedAt) ||
        !Array.isArray(target.staleMedia) || target.staleMedia.length < 1 || target.staleMedia.length > ALL_IMAGE_FIELDS.length ||
        new Set(target.staleMedia.map((media: ReclaimedRansScaleMediaIdentity) => media?.mediaId)).size !== target.staleMedia.length ||
        target.staleMedia.some((media: ReclaimedRansScaleMediaIdentity) => !media ||
          ![media.mediaId, media.colorScaleId, media.activeColorScaleId, media.blobId].every(id => typeof id === "string" && uuid.test(id)) ||
          media.colorScaleId === media.activeColorScaleId || !/^[1-9][0-9]{0,19}$/.test(media.generation) ||
          !Number.isInteger(media.colorScaleVersion) || media.colorScaleVersion<1 ||
          !Number.isInteger(media.activeColorScaleVersion) || media.activeColorScaleVersion<=media.colorScaleVersion ||
          ![media.scaleVmin,media.scaleVmax,media.activeVmin,media.activeVmax].every(Number.isFinite) ||
          media.scaleVmin>media.scaleVmax || media.activeVmin>media.activeVmax ||
          !['sequential_zero','diverging_zero'].includes(media.scalePolicy) ||
          !['sequential_zero','diverging_zero'].includes(media.activePolicy) ||
          typeof media.storageKey !== "string" || !media.storageKey.trim() || media.storageKey.length > 2048 ||
          !sha.test(media.sha256) || !Number.isSafeInteger(media.byteSize) || media.byteSize <= 0 || !timestamp(media.reclaimedAt))) ||
      !sha.test(opts.expectedSignature) || analysisContentHash({ version: 1, kind: "reclaimed-rans-scale-repair",
        targets: opts.targets, expectedCount: opts.expectedCount }) !== opts.expectedSignature)
    throw new Error("Invalid pinned reclaimed RANS scale repair scope");

  return db.transaction(async rawTx => {
    const tx = rawTx as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
    if (!(await tryProgressiveAdmissionLock(tx))) throw new Error("Reclaimed RANS scale repair admission is busy");
    const ids = sql.join(opts.targets.map(target => sql`${target.resultId}::uuid`), sql`, `);
    const attemptIds = sql.join(opts.targets.map(target => sql`${target.resultAttemptId}::uuid`), sql`, `);
    // Follow progressive publication's epoch -> campaign -> source -> result
    // lock order. These are metadata-only locks, never solver ownership.
    const scope = sql`SELECT generation.epoch_id, generation.campaign_id
      FROM result_attempts raw JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id
      JOIN progressive_cfd_attempts original ON original.token=evidence.attempt_token
      JOIN progressive_cfd_units unit ON unit.id=original.unit_id
      JOIN progressive_work work ON work.id=unit.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id
      WHERE raw.id IN (${attemptIds}) AND raw.result_id IN (${ids})`;
    await tx.execute(sql`SELECT id FROM calculation_epochs WHERE id IN (SELECT epoch_id FROM (${scope}) owned)
      ORDER BY id FOR SHARE`);
    await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id IN (SELECT campaign_id FROM (${scope}) owned)
      ORDER BY id FOR UPDATE`);
    await tx.execute(sql`SELECT generation.id FROM result_attempts raw
      JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id
      JOIN progressive_cfd_attempts original ON original.token=evidence.attempt_token
      JOIN progressive_cfd_units unit ON unit.id=original.unit_id
      JOIN progressive_work work ON work.id=unit.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id
      JOIN sim_jobs producer ON producer.id=original.sim_job_id
      WHERE raw.id IN (${attemptIds}) AND raw.result_id IN (${ids}) ORDER BY raw.result_id
      FOR UPDATE OF generation,work,unit,original,producer`);
    await acquireResultEvidenceLocks(tx, opts.targets.map(target => target.resultId));
    await tx.execute(sql`SELECT id FROM results WHERE id IN (${ids}) ORDER BY id FOR UPDATE`);
    await tx.execute(sql`SELECT id FROM result_media_repairs WHERE result_id IN (${ids}) ORDER BY id FOR UPDATE`);

    for (const target of [...opts.targets].sort((a, b) => a.resultId.localeCompare(b.resultId))) {
      const [source] = await tx.execute(sql`
        SELECT target.id AS target_id, target.physical, recipe.id AS recipe_id, recipe.source_revision_id,
          recipe.recipe AS execution_recipe, unit.recipe AS unit_recipe, revision.snapshot,
          stopped.proof AS stop_proof, stopped.proof_signature AS stop_signature, producer.id AS job_id,
          dispatch.envelope, dispatch.content_signature AS assignment_signature, dispatch.solver_id, dispatch.promise_id,
          r.chord, r.speed, evidence.evidence_signature AS payload_signature, ${attemptDigestColumns(sql`attempt`, true)}
        FROM result_media_repairs repair
        JOIN results r ON r.id=repair.result_id AND r.simulation_preset_revision_id=${target.revisionId}::uuid
        JOIN result_attempts attempt ON attempt.id=repair.result_attempt_id AND attempt.result_id=r.id
          AND attempt.airfoil_id=r.airfoil_id AND attempt.aoa_deg=r.aoa_deg
          AND attempt.simulation_preset_revision_id=r.simulation_preset_revision_id
        JOIN result_classifications classification ON classification.result_attempt_id=attempt.id
          AND classification.state='accepted' AND cardinality(classification.reasons)=0
          AND classification.airfoil_id=attempt.airfoil_id AND classification.simulation_preset_revision_id=attempt.simulation_preset_revision_id
          AND classification.aoa_deg=attempt.aoa_deg
        JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=attempt.id
        JOIN progressive_cfd_attempts original ON original.token=evidence.attempt_token AND original.sim_job_id=attempt.sim_job_id
          AND original.outcome='failed' AND original.finished_at IS NOT NULL
        JOIN progressive_cfd_units unit ON unit.id=original.unit_id AND unit.aoa_deg=attempt.aoa_deg
          AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
        JOIN progressive_work work ON work.id=unit.work_id AND work.stage=3
        JOIN progressive_generations generation ON generation.id=work.generation_id AND NOT generation.benchmark_only
        JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
        JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id AND campaign.current_plan_revision_id=generation.plan_revision_id
        JOIN progressive_generation_targets scope ON scope.generation_id=generation.id AND scope.target_id=work.target_id
          AND attempt.aoa_deg=ANY(scope.angles)
        JOIN polar_analysis_targets target ON target.id=work.target_id AND target.airfoil_id=attempt.airfoil_id
        JOIN progressive_cfd_execution_recipes recipe ON recipe.id=original.execution_recipe_id
          AND recipe.source_revision_id=scope.revision_id AND recipe.execution_revision_id=attempt.simulation_preset_revision_id
        JOIN simulation_preset_revisions revision ON revision.id=attempt.simulation_preset_revision_id
        JOIN sim_jobs producer ON producer.id=original.sim_job_id AND producer.engine_job_id=attempt.engine_job_id
          AND producer.campaign_id=campaign.id AND producer.airfoil_id=attempt.airfoil_id
          AND producer.simulation_preset_revision_id=recipe.execution_revision_id
          AND producer.status IN ('done','failed','cancelled') AND producer."ingestedAt" IS NOT NULL
          AND (producer.ingest_lease_expires_at<=clock_timestamp() OR
            (producer.ingest_lease_token IS NULL AND producer.ingest_lease_expires_at IS NULL))
        JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=producer.id
          AND stopped.engine_job_id=producer.engine_job_id AND stopped.epoch_id=epoch.id
        JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=producer.id
        JOIN registered_remote_solvers sender ON sender.id=dispatch.solver_id AND sender.revoked_at IS NULL
        JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id AND promise.registered_solver_id=sender.id
          AND promise.status<>'active'
        JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id=producer.id
          AND receipt.result_attempt_id=attempt.id AND NOT receipt.storage_only
        JOIN solver_evidence_archives archive ON archive.id=${target.archiveId}::uuid
          AND archive.result_id=r.id AND archive.result_attempt_id=attempt.id AND archive.state='current'
        JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id AND blob.id=${target.archiveBlobId}::uuid
          AND blob.generation=${target.archiveGeneration} AND blob.backend='gcs' AND blob.compression='zstd'
          AND blob.mime_type='application/zstd' AND blob.generation ~ '^[1-9][0-9]{0,19}$'
          AND length(trim(blob.bucket))>0 AND length(trim(blob.object_key))>0
          AND blob."verifiedAt" IS NOT NULL AND blob.sha256 ~ '^[0-9a-f]{64}$' AND blob.byte_size>0
          AND blob.uncompressed_tar_sha256 ~ '^[0-9a-f]{64}$' AND blob.uncompressed_tar_byte_size>0
        JOIN solver_evidence_artifacts bundle ON bundle.id=archive.source_artifact_id
          AND bundle.result_id=r.id AND bundle.result_attempt_id=attempt.id AND bundle.kind IN ('engine_bundle','openfoam_bundle')
          AND bundle.airfoil_id=attempt.airfoil_id AND bundle.aoa_deg=attempt.aoa_deg
          AND bundle.sim_job_id=producer.id AND bundle.engine_job_id=attempt.engine_job_id AND bundle.engine_case_slug=attempt.engine_case_slug
          AND bundle.sha256=blob.sha256 AND bundle.byte_size=blob.byte_size
        JOIN solver_evidence_artifacts manifest ON manifest.result_id=r.id AND manifest.result_attempt_id=attempt.id
          AND manifest.kind='manifest' AND bundle.metadata->>'manifestSha256'=manifest.sha256
          AND bundle.metadata->>'manifestByteSize'=manifest.byte_size::text AND coalesce(bundle.metadata->>'evidenceBase','')<>''
        JOIN solver_evidence_artifact_members member ON member.archive_id=archive.id
          AND member.artifact_id=manifest.id AND member.member_path='evidence_manifest.json'
        JOIN sync_brokered_evidence_uploads upload ON upload.id::text=bundle.metadata->>'remoteEvidenceUploadId'
          AND upload.state='bound' AND upload.canonical_result_id=r.id AND upload.canonical_result_attempt_id=attempt.id
          AND upload.canonical_artifact_id=bundle.id AND upload.solver_id=sender.id AND upload.promise_id=promise.id
          AND upload.bucket=blob.bucket AND upload.object_key=blob.object_key AND upload.generation=blob.generation
          AND upload.stored_sha256=blob.sha256 AND upload.stored_byte_size=blob.byte_size
          AND upload.tar_sha256=blob.uncompressed_tar_sha256 AND upload.tar_byte_size=blob.uncompressed_tar_byte_size
          AND upload.crc32c=blob.crc32c AND upload.verified_at IS NOT NULL
          AND upload.manifest_sha256=manifest.sha256 AND upload.manifest_byte_size=manifest.byte_size
          AND upload.remote_result_id=receipt.remote_result_id AND upload.remote_result_attempt_id=receipt.remote_result_attempt_id
          AND upload.engine_job_id=attempt.engine_job_id AND upload.engine_case_slug=attempt.engine_case_slug AND upload.aoa_deg=attempt.aoa_deg
        WHERE repair.id=${target.repairId}::uuid AND repair.result_id=${target.resultId}::uuid
          AND repair.result_attempt_id=${target.resultAttemptId}::uuid AND repair.evidence_signature=${target.evidenceSignature}
          AND repair.state='blocked' AND repair.attempt_count=${MAX_RESULT_MEDIA_REPAIR_ATTEMPTS}
          AND repair.max_attempts=${MAX_RESULT_MEDIA_REPAIR_ATTEMPTS} AND repair.claim_token IS NULL AND repair.claim_expires_at IS NULL
          AND repair.claimed_at IS NULL AND repair.completed_at IS NULL AND repair.downstream_finalized_at IS NULL
          AND repair.last_error=${RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR} AND repair."updatedAt"=${target.blockedAt}::timestamptz
          AND repair.selected_recovery_receipt_id IS NULL
          AND NOT EXISTS (SELECT FROM result_media_selected_recovery_grants prior_grant
            WHERE prior_grant.result_attempt_id=repair.result_attempt_id)
          AND repair."updatedAt"<${RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF}::timestamptz
          AND clock_timestamp()>=${RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF}::timestamptz
          AND repair.evidence_signature=concat_ws(':',attempt.engine_job_id,attempt.engine_case_slug,manifest.sha256)
          AND attempt.status='done' AND attempt.source='solved' AND attempt.regime='rans'
          AND attempt.evidence_payload->>'fidelity'='rans' AND attempt.valid_for_polar AND attempt.converged
          AND attempt.unsteady IS NOT TRUE AND attempt.stalled IS NOT TRUE AND attempt.error IS NULL
          AND ${exactValidSolverManifestSql(sql`r.id`, sql`attempt.id`)}
          AND producer.request_payload->'progressive'=dispatch.envelope->'scope'
          AND producer.request_payload->'engineRequest'=dispatch.envelope->'request'
          AND producer.engine_job_id=producer.id::text
          AND producer.request_payload#>>'{progressive,executionId}'=producer.id::text
          AND producer.request_payload#>>'{engineRequest,execution_id}'=producer.id::text
          AND producer.request_payload#>>'{progressive,epochId}'=epoch.id::text
          AND producer.request_payload#>>'{progressive,generationId}'=generation.id::text
          AND producer.request_payload#>>'{progressive,targetId}'=work.target_id
          AND producer.request_payload#>>'{progressive,stage}'='3'
          AND producer.request_payload#>>'{progressive,recipeId}'=recipe.id
          AND (producer.request_payload#>'{progressive,tokens}') ? original.token::text
          AND producer.request_payload#>>'{engineRequest,solver,flow_solver_family}'=recipe.recipe#>>'{selection,solver}'
          AND coalesce(producer.request_payload#>'{engineRequest,solver,force_transient}','false'::jsonb)='false'::jsonb
          AND (
            (r.status='pending' AND r.current_result_attempt_id IS NULL AND r.sim_job_id IS NULL
              AND (unit.state='gap' OR ${unclaimedPreciseCompletionRetrySql("original")})
              AND work.state IN ('pending','gap') AND ${effectiveProgressiveStageSql()}=3
              AND generation.status='active' AND campaign.status IN ('active','attention','paused'))
            OR (r.status='done' AND r.current_result_attempt_id=attempt.id AND r.sim_job_id=producer.id
              AND unit.state='complete' AND generation.status IN ('active','complete')
              AND campaign.status IN ('active','attention','paused','completed')
              AND EXISTS (SELECT FROM progressive_cfd_evidence_reuses reuse WHERE reuse.successor_unit_id=unit.id
                AND reuse.source_attempt_token=original.token AND reuse.source_result_attempt_id=attempt.id
                AND reuse.source_evidence_signature=evidence.evidence_signature AND reuse.source_generation_id=generation.id
                AND reuse.source_execution_recipe_id=recipe.id))
          )
          AND NOT EXISTS (SELECT FROM result_attempts newer WHERE newer.result_id=r.id
            AND (newer."createdAt",newer.id)>(attempt."createdAt",attempt.id))
          AND NOT EXISTS (SELECT FROM progressive_cfd_attempts newer WHERE newer.unit_id=unit.id
            AND (newer.started_at,newer.token)>(original.started_at,original.token))
          AND NOT EXISTS (SELECT FROM progressive_cfd_units owned JOIN progressive_work owned_work ON owned_work.id=owned.work_id
            WHERE owned_work.target_id=work.target_id AND owned.aoa_deg=unit.aoa_deg
              AND (owned.lease_token IS NOT NULL OR owned.lease_owner IS NOT NULL OR owned.lease_until IS NOT NULL
                OR EXISTS (SELECT FROM progressive_cfd_attempts live WHERE live.unit_id=owned.id AND live.outcome='running')))
          AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans plan WHERE plan.unit_id=unit.id)
          AND NOT EXISTS (SELECT FROM sync_sweep_promise_points point JOIN sync_sweep_promises active ON active.id=point.promise_id
            WHERE point.airfoil_id=r.airfoil_id AND point.simulation_preset_revision_id=r.simulation_preset_revision_id
              AND point.aoa_deg=r.aoa_deg AND point.status='active' AND active.status='active' AND active."expiresAt">clock_timestamp())
          AND NOT EXISTS (SELECT FROM sim_precalc_obligations obligation WHERE obligation.airfoil_id=r.airfoil_id
            AND obligation.revision_id=r.simulation_preset_revision_id AND obligation.aoa_deg=r.aoa_deg AND obligation.state IN ('pending','running','blocked'))
          AND NOT EXISTS (SELECT FROM result_review_verdicts review WHERE review.result_id=r.id AND review."revokedAt" IS NULL AND review.verdict IN ('exclude','defer'))
          AND NOT EXISTS (SELECT FROM sync_remote_result_deliveries delivered WHERE delivered.result_id=r.id
            AND delivered.result_attempt_id=attempt.id AND delivered.state IN ('delivered','superseded'))
          AND NOT EXISTS (SELECT FROM result_media_repairs active JOIN results owned ON owned.id=active.result_id
            WHERE active.state='running' AND owned.airfoil_id=r.airfoil_id AND owned.simulation_preset_revision_id=r.simulation_preset_revision_id)
          AND NOT EXISTS (SELECT FROM solver_evidence_incomplete_quarantines quarantine WHERE quarantine.engine_job_id=attempt.engine_job_id AND quarantine.engine_case_slug=attempt.engine_case_slug)
          AND NOT EXISTS (SELECT FROM solver_evidence_orphan_quarantines quarantine WHERE quarantine.engine_job_id=attempt.engine_job_id AND quarantine.engine_case_slug=attempt.engine_case_slug)
      `);
      if (!source || analysisContentHash(source.physical) !== source.target_id ||
          analysisContentHash(source.execution_recipe) !== analysisContentHash(source.unit_recipe) ||
          analysisContentHash({ sourceRevisionId: source.source_revision_id, recipe: source.execution_recipe }) !== source.recipe_id ||
          !matchesOriginalAttemptDigest(source, source.payload_signature))
        throw new Error("Pinned reclaimed RANS scale repair source refused; no repairs changed");
      const proof = source.stop_proof as EngineExecutionStopProof;
      if (!proof || analysisContentHash(proof) !== source.stop_signature || proof.job_id !== source.job_id ||
          proof.ownership_basis === 'never_started_cancellation_fence')
        throw new Error("Pinned reclaimed RANS scale repair stop proof refused");
      validateProgressiveExecutionStopProof(proof);
      verifyProgressiveRemoteExecution(source.envelope, { executionId: String(source.job_id),
        solverId: String(source.solver_id), promiseId: String(source.promise_id), contentSignature: String(source.assignment_signature) });
      const snapshot = source.snapshot as Partial<SimulationSetupSnapshot> | null;
      const chord = snapshot?.referenceGeometry?.referenceLengthM, speed = snapshot?.flowState?.speedMps;
      if (snapshot?.referenceGeometry?.referenceLengthKind !== 'chord' || typeof chord !== 'number' || !Number.isFinite(chord) || chord<=0 ||
          typeof speed !== 'number' || !Number.isFinite(speed) || speed<=0 ||
          (source.chord != null && source.chord !== chord) || (source.speed != null && source.speed !== speed))
        throw new Error("Pinned reclaimed RANS scale repair physical context refused");

      const media = await tx.execute(sql`
        SELECT media.id AS "mediaId", media.color_scale_id AS "colorScaleId", active.id AS "activeColorScaleId",
          media.color_scale_version AS "colorScaleVersion",media.scale_vmin AS "scaleVmin",media.scale_vmax AS "scaleVmax",media.scale_policy AS "scalePolicy",
          active.version AS "activeColorScaleVersion",active.vmin AS "activeVmin",active.vmax AS "activeVmax",active.scale_policy AS "activePolicy",
          binding.blob_id AS "blobId", blob.generation, media.storage_key AS "storageKey", media.sha256,
          media.byte_size AS "byteSize", binding.reclaimed_at::text AS "reclaimedAt",
          binding.reclaimed_at>repair."updatedAt" AS changed
        FROM result_media_repairs repair JOIN result_media media ON media.result_id=repair.result_id
          AND media.result_attempt_id=repair.result_attempt_id AND media.render_profile_key='default:v1:zoom2'
          AND media.kind='image' AND media.role='instantaneous'
        JOIN result_field_extents extent ON extent.result_id=media.result_id AND extent.result_attempt_id=media.result_attempt_id
          AND extent.field=media.field AND extent.render_profile_key=media.render_profile_key AND extent.evidence_sha256=media.evidence_sha256
          AND extent.finite_count>0 AND extent.vmin>'-Infinity'::float8 AND extent.vmax<'Infinity'::float8 AND extent.vmin<=extent.vmax
        JOIN solver_evidence_artifacts manifest ON manifest.result_id=media.result_id AND manifest.result_attempt_id=media.result_attempt_id
          AND manifest.kind='manifest' AND manifest.sha256=media.evidence_sha256
        JOIN field_color_scales active ON active.airfoil_id=extent.airfoil_id AND active.simulation_preset_revision_id=extent.simulation_preset_revision_id
          AND active.field=extent.field AND active.render_profile_key=extent.render_profile_key AND active.active AND active.status='active'
        JOIN field_color_scales prior ON prior.id=media.color_scale_id AND prior.airfoil_id=active.airfoil_id
          AND prior.simulation_preset_revision_id=active.simulation_preset_revision_id AND prior.field=active.field
          AND prior.render_profile_key=active.render_profile_key AND prior.version=media.color_scale_version
          AND prior.vmin=media.scale_vmin AND prior.vmax=media.scale_vmax AND prior.scale_policy=media.scale_policy
        JOIN result_media_storage_bindings binding ON binding.result_media_id=media.id AND binding.local_storage_key=media.storage_key
          AND binding.state='reclaimed' AND binding.claim_token IS NULL AND binding.claim_expires_at IS NULL AND binding.error IS NULL
        JOIN result_media_blobs blob ON blob.id=binding.blob_id AND blob.sha256=media.sha256 AND blob.byte_size=media.byte_size
          AND blob.mime_type=media.mime_type AND blob."verifiedAt" IS NOT NULL AND blob.generation ~ '^[1-9][0-9]{0,19}$'
        JOIN result_media_storage_uploads upload ON upload.result_media_id=media.id AND upload.state='bound' AND upload.error IS NULL
        WHERE repair.id=${target.repairId}::uuid AND media.sha256 ~ '^[0-9a-f]{64}$' AND media.byte_size>0
          AND media.mime_type LIKE 'image/%' AND media.field IN (${sql.join(ALL_IMAGE_FIELDS.map(field => sql`${field}`), sql`,`)})
        ORDER BY media.id FOR SHARE OF media,binding,active,prior
      `);
      const stale = media.filter(row => row.colorScaleId !== row.activeColorScaleId);
      const normalize = (rows: readonly ReclaimedRansScaleMediaIdentity[]) => [...rows].sort((a,b) => a.mediaId.localeCompare(b.mediaId));
      const observed = stale.map(({ changed: _changed, ...identity }) => ({ ...identity, byteSize: Number(identity.byteSize) }) as unknown as ReclaimedRansScaleMediaIdentity);
      if (media.length !== ALL_IMAGE_FIELDS.length || !stale.length || stale.some(row => row.changed !== true) ||
          analysisContentHash(normalize(observed)) !== analysisContentHash(normalize(target.staleMedia)))
        throw new Error("Pinned reclaimed RANS scale repair media refused; no repairs changed");
    }
    if (opts.mode === 'apply') {
      const changed = await tx.execute(sql`UPDATE result_media_repairs SET state='pending',
        attempt_count=${MAX_RESULT_MEDIA_REPAIR_ATTEMPTS - 1}, last_error=NULL,
        next_attempt_at=clock_timestamp(), completed_at=NULL, downstream_finalized_at=NULL,"updatedAt"=clock_timestamp()
        WHERE result_id IN (${ids}) AND state='blocked' AND attempt_count=${MAX_RESULT_MEDIA_REPAIR_ATTEMPTS}
          AND max_attempts=${MAX_RESULT_MEDIA_REPAIR_ATTEMPTS} AND last_error=${RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR}
          AND selected_recovery_receipt_id IS NULL
          AND NOT EXISTS (SELECT FROM result_media_selected_recovery_grants prior_grant
            WHERE prior_grant.result_attempt_id=result_media_repairs.result_attempt_id)
          AND "updatedAt"<${RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF}::timestamptz
          AND clock_timestamp()>=${RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF}::timestamptz
        RETURNING id`);
      if (changed.length !== opts.expectedCount) throw new Error("Pinned reclaimed RANS scale repair changed during recovery");
    }
    return { mode: opts.mode, eligible: opts.targets.length, requeued: opts.mode === 'apply' ? opts.targets.length : 0,
      resultIds: opts.targets.map(target => target.resultId), scopeSignature: opts.expectedSignature };
  });
}
export const RESULT_MEDIA_LOCAL_BYTES_UNAVAILABLE_MARKER =
  "result-media-local-bytes-unavailable";
export const LEGACY_RESULT_MEDIA_RENDER_TIMEOUT_MARKER =
  "timed out after 120000 ms";

export type ResultMediaRepair = typeof resultMediaRepairs.$inferSelect;

const SELECTED_MEDIA_RECOVERY_KIND = "selected-result-media-only-v1";
const SELECTED_MEDIA_RECOVERY_UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
// These grants were already blocked when this repair was assigned. Never
// move the cutoff forward to admit new untyped renderer/error lookalikes.
const LEGACY_SELECTED_ADMISSION_CUTOFF = "2026-12-16T16:52:20Z";
const LEGACY_SELECTED_ADMISSION_ERROR = "Selected media recovery refused: solver admission is busy";
const LEGACY_SELECTED_ADMISSION_RESUME = "legacy_admission_resume";

interface LegacySelectedEmptyScalePin {
  kind: "claim-created-v1-retained-six" | "claim-created-unactivated-v1-empty-v2";
  extentOrigin: "signed-preflight" | "claim-created";
  claimedAt: string;
  blockedAt: string;
  cohort: Record<string, unknown>[];
  activeScales: Record<string, unknown>[];
  extents: Record<string, unknown>[];
}

function legacySelectedExtentPins(rows: readonly Record<string,unknown>[]) {
  return rows.map(({extent,...owner})=>{
    if (!extent || typeof extent!=='object' || Array.isArray(extent))
      throw new Error("Selected media recovery refused: legacy admission extent pin is invalid");
    // The existing renderer upserts unchanged extents and touches updatedAt.
    // Every content/ownership column, including id and createdAt, stays pinned;
    // the dry-run/apply CAS additionally includes the full observed rows.
    const {updatedAt:_updatedAt,...content}=extent as Record<string,unknown>;
    return {...owner,extent:content};
  });
}

export interface LegacySelectedMediaRow extends Record<string, unknown> {
  id: string;
  field: typeof ALL_IMAGE_FIELDS[number];
  kind: "image";
  role: "instantaneous";
  storage_key: string;
  engine_url: string;
  mime_type: string;
  sha256: string;
  byte_size: number;
  scale_vmin: number;
  scale_vmax: number;
}

export interface SelectedResultMediaRecoveryTarget {
  resultId: string;
  resultAttemptId: string;
  /** Literal observed failure, never an error class or a LIKE expression. */
  expectedError: string;
}

interface SelectedMediaContext {
  resultId: string;
  resultAttemptId: string;
  repairId: string;
  evidenceSignature: string;
  identity: Record<string, unknown>;
  snapshot: Partial<SimulationSetupSnapshot>;
  chord: number | null;
  speed: number | null;
  unsteady: boolean;
  repair: Record<string, unknown>;
}

/** Locks only the selected cells. No renderer/network I/O belongs in these
 * short transactions. This same proof is repeated at every media write. */
async function selectedMediaContext(db: DB, target: Pick<SelectedResultMediaRecoveryTarget, "resultId" | "resultAttemptId">): Promise<SelectedMediaContext> {
  await db.execute(sql`SET LOCAL lock_timeout='2s'`);
  await db.execute(sql`SET LOCAL statement_timeout='15s'`);
  await acquireResultEvidenceLock(db, target.resultId);
  await db.execute(sql`SELECT id FROM results WHERE id=${target.resultId}::uuid FOR UPDATE`);
  const [row] = await db.execute(sql`
    SELECT r.id AS "resultId", raw.id AS "resultAttemptId", repair.id AS "repairId",
      repair.evidence_signature AS "evidenceSignature", to_jsonb(repair) AS repair,
      revision.snapshot,r.chord,r.speed,raw.unsteady,
      jsonb_build_object(
        'result',encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex'),
        'attempt',encode(sha256(convert_to(to_jsonb(raw)::text,'UTF8')),'hex'),
        'classification',to_jsonb(quality),
        'geometry',encode(sha256(convert_to(foil.points::text,'UTF8')),'hex'),
        'reviews',(SELECT coalesce(jsonb_agg(to_jsonb(review) ORDER BY review.id),'[]'::jsonb)
          FROM result_review_verdicts review WHERE review.result_id=r.id AND review."revokedAt" IS NULL),
        'setup',encode(sha256(convert_to(to_jsonb(revision)::text,'UTF8')),'hex'),
        'archive',to_jsonb(archive),
        'blob',jsonb_build_object('id',blob.id,'backend',blob.backend,'bucket',blob.bucket,'objectKey',blob.object_key,
          'generation',blob.generation,'sha256',blob.sha256,'byteSize',blob.byte_size,'mimeType',blob.mime_type,
          'compression',blob.compression,'crc32c',blob.crc32c,'tarSha256',blob.uncompressed_tar_sha256,
          'tarByteSize',blob.uncompressed_tar_byte_size,'verifiedAt',blob."verifiedAt",
          'metadataSha256',encode(sha256(convert_to(blob.metadata::text,'UTF8')),'hex')),
        'bundle',encode(sha256(convert_to(to_jsonb(bundle)::text,'UTF8')),'hex'),'manifest',to_jsonb(manifest),
        'members',(SELECT encode(sha256(convert_to(coalesce(jsonb_agg(jsonb_build_object(
          'member',to_jsonb(member),'artifact',to_jsonb(artifact)) ORDER BY member.member_path),'[]'::jsonb)::text,'UTF8')),'hex')
          FROM solver_evidence_artifact_members member JOIN solver_evidence_artifacts artifact ON artifact.id=member.artifact_id
          WHERE member.archive_id=archive.id)
      ) AS identity
    FROM results r
    JOIN airfoils foil ON foil.id=r.airfoil_id
    JOIN result_media_repairs repair ON repair.result_id=r.id AND repair.result_attempt_id=${target.resultAttemptId}::uuid
    JOIN result_attempts raw ON raw.id=repair.result_attempt_id AND raw.result_id=r.id
      AND raw.airfoil_id=r.airfoil_id AND raw.bc_id=r.bc_id AND raw.aoa_deg=r.aoa_deg
      AND raw.simulation_preset_revision_id=r.simulation_preset_revision_id
    JOIN simulation_preset_revisions revision ON revision.id=r.simulation_preset_revision_id
    JOIN result_classifications quality ON quality.result_attempt_id=raw.id AND (quality.result_id IS NULL OR quality.result_id=r.id)
      AND quality.airfoil_id=r.airfoil_id AND quality.simulation_preset_revision_id=r.simulation_preset_revision_id
      AND quality.aoa_deg=r.aoa_deg AND quality.regime=raw.regime
    JOIN solver_evidence_archives archive ON archive.result_id=r.id AND archive.result_attempt_id=raw.id AND archive.state='current'
    JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id AND blob.backend='gcs' AND blob.compression='zstd'
      AND blob.mime_type='application/zstd' AND btrim(blob.bucket)<>'' AND btrim(blob.object_key)<>''
      AND blob."verifiedAt" IS NOT NULL AND blob.generation ~ '^[1-9][0-9]{0,19}$'
      AND blob.sha256 ~ '^[0-9a-f]{64}$' AND blob.byte_size>0 AND blob.uncompressed_tar_byte_size>0
      AND blob.uncompressed_tar_sha256 ~ '^[0-9a-f]{64}$'
    JOIN solver_evidence_artifacts bundle ON bundle.id=archive.source_artifact_id AND bundle.result_id=r.id
      AND bundle.result_attempt_id=raw.id AND bundle.kind IN ('engine_bundle','openfoam_bundle')
      AND bundle.airfoil_id=raw.airfoil_id AND bundle.aoa_deg=raw.aoa_deg
      AND bundle.engine_job_id=raw.engine_job_id AND bundle.engine_case_slug=raw.engine_case_slug
      AND bundle.sim_job_id IS NOT DISTINCT FROM raw.sim_job_id
    JOIN solver_evidence_artifact_members manifest_member ON manifest_member.archive_id=archive.id
      AND manifest_member.member_path='evidence_manifest.json'
    JOIN solver_evidence_artifacts manifest ON manifest.id=manifest_member.artifact_id AND manifest.result_id=r.id
      AND manifest.result_attempt_id=raw.id AND manifest.kind='manifest'
    LEFT JOIN sim_jobs job ON job.id=raw.sim_job_id
    WHERE r.id=${target.resultId}::uuid AND r.current_result_attempt_id=raw.id AND r.status='done' AND r.source='solved'
      AND r.regime=raw.regime AND r.unsteady=raw.unsteady AND (r.sim_job_id IS NULL OR r.sim_job_id=raw.sim_job_id)
      AND raw.status='done' AND raw.source='solved' AND raw.engine_job_id<>'' AND raw.engine_case_slug<>''
      AND raw.cl>'-Infinity'::float8 AND raw.cl<'Infinity'::float8 AND raw.cd>'-Infinity'::float8 AND raw.cd<'Infinity'::float8
      AND raw.cm>'-Infinity'::float8 AND raw.cm<'Infinity'::float8
      AND (quality.state='accepted' OR (quality.state='needs_urans' AND raw.regime='rans'))
      AND (job.id IS NULL OR (job.status IN ('done','failed','cancelled') AND job."ingestedAt" IS NOT NULL
        AND job.ingest_lease_token IS NULL AND job.ingest_lease_expires_at IS NULL AND job.ingest_lease_claimed_at IS NULL))
      AND repair.evidence_signature=concat_ws(':',raw.engine_job_id,raw.engine_case_slug,manifest.sha256)
      AND ${exactValidSolverManifestSql(sql`r.id`, sql`raw.id`)}
      AND (bundle.metadata->>'manifestSha256' IS NULL OR bundle.metadata->>'manifestSha256'=manifest.sha256)
      AND (bundle.metadata->>'manifestByteSize' IS NULL OR bundle.metadata->>'manifestByteSize'=manifest.byte_size::text)
      AND NOT EXISTS (SELECT FROM result_review_verdicts review WHERE review.result_id=r.id AND review."revokedAt" IS NULL AND review.verdict IN ('exclude','defer'))
      AND NOT EXISTS (SELECT FROM sim_jobs owned WHERE owned.airfoil_id=r.airfoil_id
        AND owned.simulation_preset_revision_id=r.simulation_preset_revision_id AND owned.status NOT IN ('done','failed','cancelled'))
      AND NOT EXISTS (SELECT FROM progressive_cfd_evidence evidence
        JOIN progressive_cfd_attempts source ON source.token=evidence.attempt_token
        JOIN progressive_cfd_units unit ON unit.id=source.unit_id
        WHERE evidence.result_attempt_id=raw.id AND (source.outcome='running' OR source.finished_at IS NULL
          OR unit.lease_token IS NOT NULL OR unit.lease_owner IS NOT NULL OR unit.lease_until IS NOT NULL))
      AND NOT EXISTS (SELECT FROM sync_sweep_promise_points point JOIN sync_sweep_promises promise ON promise.id=point.promise_id
        WHERE point.airfoil_id=r.airfoil_id AND point.simulation_preset_revision_id=r.simulation_preset_revision_id
          AND point.aoa_deg=r.aoa_deg AND point.status='active' AND promise.status='active' AND promise."expiresAt">clock_timestamp())
      AND NOT EXISTS (SELECT FROM sim_urans_verify_queue owned WHERE owned.airfoil_id=r.airfoil_id
        AND owned.revision_id=r.simulation_preset_revision_id AND owned.aoa_deg=r.aoa_deg AND owned.state IN ('pending','running'))
      AND NOT EXISTS (SELECT FROM sim_precalc_obligations owned WHERE owned.airfoil_id=r.airfoil_id
        AND owned.revision_id=r.simulation_preset_revision_id AND owned.aoa_deg=r.aoa_deg AND owned.state IN ('pending','running'))
      AND NOT EXISTS (SELECT FROM sync_remote_result_deliveries delivered WHERE delivered.result_id=r.id
        AND delivered.result_attempt_id=raw.id AND delivered.state IN ('delivered','superseded'))
      AND NOT EXISTS (SELECT FROM result_media_repairs active JOIN results owner ON owner.id=active.result_id
        WHERE active.state='running' AND active.id<>repair.id AND owner.airfoil_id=r.airfoil_id
          AND owner.simulation_preset_revision_id=r.simulation_preset_revision_id)
      AND NOT EXISTS (SELECT FROM solver_evidence_orphan_quarantines quarantine WHERE quarantine.engine_job_id=raw.engine_job_id AND quarantine.engine_case_slug=raw.engine_case_slug)
      AND NOT EXISTS (SELECT FROM solver_evidence_incomplete_quarantines quarantine WHERE quarantine.engine_job_id=raw.engine_job_id AND quarantine.engine_case_slug=raw.engine_case_slug)
    FOR UPDATE OF repair FOR SHARE OF raw,quality,revision,archive,blob,bundle,manifest,foil
  `) as unknown as SelectedMediaContext[];
  if (!row) throw new Error("Selected media recovery refused: selected point, verdict, archive or settled ownership changed");
  const chord = row.snapshot?.referenceGeometry?.referenceLengthM, speed = row.snapshot?.flowState?.speedMps;
  if (row.snapshot?.referenceGeometry?.referenceLengthKind !== 'chord' || typeof chord !== 'number' || !Number.isFinite(chord) || chord<=0 ||
      typeof speed !== 'number' || !Number.isFinite(speed) || speed<=0 ||
      (row.chord!==null && row.chord!==chord) || (row.speed!==null && row.speed!==speed))
    throw new Error("Selected media recovery refused: immutable physical context is invalid or conflicts with the projection");
  return row;
}

async function selectedMediaScales(db: DB, context: Pick<SelectedMediaContext, 'resultId'>) {
  const scales=await db.execute(sql`SELECT scale.id,scale.field,scale.version,scale.vmin,scale.vmax,scale.scale_policy,scale.evidence_signature,scale.status
    FROM field_color_scales scale JOIN results r ON r.airfoil_id=scale.airfoil_id
      AND r.simulation_preset_revision_id=scale.simulation_preset_revision_id
    WHERE r.id=${context.resultId}::uuid AND scale.render_profile_key='default:v1:zoom2' AND scale.active
      ORDER BY scale.field FOR SHARE OF scale`);
  if (scales.length>ALL_IMAGE_FIELDS.length || scales.some(scale=>scale.status!=='active' ||
      !Number.isFinite(scale.vmin) || !Number.isFinite(scale.vmax) || Number(scale.vmin)>Number(scale.vmax)))
    throw new Error("Selected media recovery refused: active scale proof is invalid");
  return scales;
}

/** Compatibility proof for two historical claims that had no scale to pin.
 * This never activates a scale or replaces an earlier pin. Source signatures
 * use the renderer's existing 24-hex extent digest and exact zero-based policy.
 * Keep timestamp comparisons in PostgreSQL: receipt JSON retains microseconds. */
async function legacySelectedEmptyScalePin(db: DB, context: Pick<SelectedMediaContext, 'resultId' | 'resultAttemptId' | 'evidenceSignature'>,
  lineage: Pick<LegacySelectedEmptyScalePin, 'kind' | 'extentOrigin' | 'claimedAt' | 'blockedAt'>): Promise<LegacySelectedEmptyScalePin> {
  const refuse=():never=>{throw new Error("Selected media recovery refused: legacy admission empty scale lineage changed");};
  if (!['claim-created-v1-retained-six','claim-created-unactivated-v1-empty-v2'].includes(lineage.kind) ||
      !['signed-preflight','claim-created'].includes(lineage.extentOrigin) ||
      ![lineage.claimedAt,lineage.blockedAt].every(value=>typeof value==='string' && Number.isFinite(Date.parse(value)))) refuse();
  const observedExtents=await db.execute(sql`SELECT to_jsonb(extent) AS extent,
      extent."createdAt">=${lineage.claimedAt}::timestamptz AND extent."createdAt"<=${lineage.blockedAt}::timestamptz AS created_in_claim,
      extent.airfoil_id=cell.airfoil_id AND extent.simulation_preset_revision_id=cell.simulation_preset_revision_id AS owns_setup
    FROM result_field_extents extent JOIN results cell ON cell.id=extent.result_id
    WHERE extent.result_attempt_id=${context.resultAttemptId}::uuid AND extent.render_profile_key='default:v1:zoom2'
    ORDER BY extent.field LIMIT ${ALL_IMAGE_FIELDS.length+1} FOR SHARE OF extent`);
  if (lineage.extentOrigin==='claim-created' && observedExtents.some(row=>row.created_in_claim!==true)) refuse();
  const extents=observedExtents.map(({created_in_claim:_createdInClaim,...row})=>row);
  if (extents.length!==ALL_IMAGE_FIELDS.length || !ALL_IMAGE_FIELDS.every(field=>extents.filter(row=>
      (row.extent as Record<string,unknown>).field===field).length===1) || extents.some(row=>{
    const extent=row.extent as Record<string,unknown>;
    return row.owns_setup!==true || extent.result_id!==context.resultId || extent.result_attempt_id!==context.resultAttemptId ||
      extent.evidence_sha256!==context.evidenceSignature.slice(-64) || !Number.isSafeInteger(extent.finite_count) || Number(extent.finite_count)<=0 ||
      !Number.isFinite(extent.vmin) || !Number.isFinite(extent.vmax) || Number(extent.vmin)>Number(extent.vmax);
  })) refuse();
  const rows=await db.execute(sql`SELECT to_jsonb(scale) AS scale,
      scale."createdAt">=${lineage.claimedAt}::timestamptz AND scale."createdAt"<=${lineage.blockedAt}::timestamptz AS created_in_claim,
      scale."activatedAt">=scale."createdAt" AND scale."activatedAt"<=${lineage.blockedAt}::timestamptz AS activated_in_claim,
      scale."createdAt">${lineage.blockedAt}::timestamptz AND scale."activatedAt">=scale."createdAt" AS activated_later,
      scale."createdAt">=(SELECT extent."createdAt" FROM result_field_extents extent
        WHERE extent.result_attempt_id=${context.resultAttemptId}::uuid AND extent.field=scale.field
          AND extent.render_profile_key='default:v1:zoom2') AS extent_precedes_scale
    FROM field_color_scales scale JOIN results cell ON cell.airfoil_id=scale.airfoil_id
      AND cell.simulation_preset_revision_id=scale.simulation_preset_revision_id
    WHERE cell.id=${context.resultId}::uuid AND scale.render_profile_key='default:v1:zoom2'
    ORDER BY scale.version,scale.field LIMIT ${ALL_IMAGE_FIELDS.length*2+1} FOR SHARE OF scale`);
  const retained=lineage.kind==='claim-created-v1-retained-six';
  const versions=retained?[1]:[1,2];
  if (rows.length!==ALL_IMAGE_FIELDS.length*versions.length || !versions.every(version=>ALL_IMAGE_FIELDS.every(field=>
      rows.filter(row=>{const scale=row.scale as Record<string,unknown>;return scale.field===field && scale.version===version;}).length===1))) refuse();
  if (!retained && new Set(rows.filter(row=>(row.scale as Record<string,unknown>).version===1)
      .map(row=>(row.scale as Record<string,unknown>).status)).size!==1) refuse();
  for (const row of rows) {
    const scale=row.scale as Record<string,unknown>;
    const extent=extents.find(item=>(item.extent as Record<string,unknown>).field===scale.field)!.extent as Record<string,unknown>;
    const sequential=['velocity_magnitude','turbulent_kinetic_energy','turbulent_viscosity'].includes(String(scale.field));
    const bound=sequential?Math.max(0,Number(extent.vmax)):Math.max(Math.abs(Number(extent.vmin)),Math.abs(Number(extent.vmax)));
    const vmax=bound>0?bound:1e-12;
    const signature=analysisContentHash([{resultId:context.resultId,field:scale.field,min:extent.vmin,max:extent.vmax,
      evidenceSha256:extent.evidence_sha256}]).slice(0,24);
    if (row.extent_precedes_scale!==true || scale.vmin!==(sequential?0:-vmax) || scale.vmax!==vmax ||
        scale.scale_policy!==(sequential?'sequential_zero':'diverging_zero') || scale.evidence_signature!==signature) refuse();
    if (scale.version===1) {
      if (row.created_in_claim!==true) refuse();
      if (retained) {
        if (row.activated_in_claim!==true || scale.active!==true || scale.status!=='active' ||
            scale.failure_reason!==null || scale.render_attempts!==0) refuse();
      } else if (scale.active!==false || scale.activatedAt!==null || !(
        scale.status==='rebalancing' && scale.failure_reason===null && scale.render_attempts===0 ||
        scale.status==='failed' && scale.failure_reason===LEGACY_SELECTED_ADMISSION_ERROR && scale.render_attempts===1)) refuse();
    } else if (row.activated_later!==true || scale.active!==true || scale.status!=='active' ||
        scale.failure_reason!==null || scale.render_attempts!==0) refuse();
  }
  const activeScales=await selectedMediaScales(db,context);
  if (activeScales.length!==ALL_IMAGE_FIELDS.length || !ALL_IMAGE_FIELDS.every(field=>activeScales.filter(scale=>
      scale.field===field && scale.version===(retained?1:2)).length===1)) refuse();
  return {...lineage,cohort:rows.map(row=>row.scale as Record<string,unknown>),activeScales,extents:legacySelectedExtentPins(extents)};
}

async function appendSelectedMediaReceipt(db: DB, context: Pick<SelectedMediaContext, "repairId" | "resultId" | "resultAttemptId">,
  event: "before" | "queued" | "started" | "completed" | "blocked" | "storage_wait", recoveryReceiptId: string | null, payload: Record<string, unknown>) {
  const document=JSON.parse(JSON.stringify(payload)) as Record<string,unknown>;
  const [receipt] = await db.insert(resultMediaRecoveryReceipts).values({ repairId:context.repairId,
    resultId:context.resultId,resultAttemptId:context.resultAttemptId,event,recoveryReceiptId,payload:document,
    signature: analysisContentHash(document) }).returning({ id: resultMediaRecoveryReceipts.id });
  if (!receipt) throw new Error("Selected media recovery receipt was not retained");
  return receipt.id;
}

/** Server-derived preview. Apply accepts only the same small stable-id/error
 * selection plus the preview hash, never client-authored archive/media proof.
 * Every requested member must still match or the entire batch rolls back. */
export async function requeueSelectedResultMediaRepairs(db: DB, opts: {
  mode: "dry-run" | "apply";
  targets: readonly SelectedResultMediaRecoveryTarget[];
  expectedSignature?: string;
}) {
  if (!opts || !['dry-run','apply'].includes(opts.mode) || !Array.isArray(opts.targets) || !opts.targets.length || opts.targets.length>8 ||
      new Set(opts.targets.map(target => target?.resultId)).size!==opts.targets.length || opts.targets.some(target => !target ||
      Object.keys(target).sort().join(',')!=='expectedError,resultAttemptId,resultId' ||
      ![target.resultId,target.resultAttemptId].every(id => typeof id==='string' && SELECTED_MEDIA_RECOVERY_UUID.test(id)) ||
        ![RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR,`media-repair result ${target.resultId} has no valid reference chord`].includes(target.expectedError)) ||
      (opts.mode==='apply' && (typeof opts.expectedSignature!=='string' || !/^[a-f0-9]{64}$/.test(opts.expectedSignature))))
    throw new Error("Invalid selected media recovery scope; require 1–8 distinct exact result/attempt/error targets");
  return db.transaction(async rawTx => {
    const tx=rawTx as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
    if (!(await tryProgressiveAdmissionLock(tx))) throw new Error("Selected media recovery refused: solver admission is busy");
    await acquireResultEvidenceLocks(tx,opts.targets.map(target=>target.resultId));
    const manifest=[];
    for (const target of [...opts.targets].sort((a,b)=>a.resultId.localeCompare(b.resultId))) {
      const context=await selectedMediaContext(tx,target);
      const repair=context.repair;
      if (repair.state!=='blocked' || repair.attempt_count!==3 || repair.max_attempts!==3 || repair.selected_recovery_receipt_id!==null ||
          repair.last_error!==target.expectedError || repair.claim_token!==null || repair.claimed_at!==null || repair.claim_expires_at!==null ||
          repair.completed_at!==null || repair.downstream_finalized_at!==null)
        throw new Error("Selected media recovery refused: exact exhausted repair changed");
      const [legacy]=await tx.execute(sql`SELECT id FROM result_media_repairs
        WHERE id=${context.repairId}::uuid AND "updatedAt"<${RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF}::timestamptz
          AND clock_timestamp()>=${RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF}::timestamptz
          AND NOT EXISTS (SELECT FROM result_media_recovery_receipts receipt
            WHERE receipt.result_attempt_id=${context.resultAttemptId}::uuid AND receipt.event='before')`);
      if (!legacy) throw new Error("Selected media recovery refused: legacy cutoff or previous grant prevents replay");
      const scales=await selectedMediaScales(tx,context);
      const media=await tx.execute(sql`SELECT to_jsonb(media) AS media,to_jsonb(prior) AS prior,
          to_jsonb(binding) AS binding,to_jsonb(blob) AS blob,active.id AS active_id,
          binding.reclaimed_at>repair."updatedAt" AS reclaimed_after_failure
        FROM result_media media JOIN result_media_repairs repair ON repair.result_id=media.result_id
        LEFT JOIN field_color_scales prior ON prior.id=media.color_scale_id
        LEFT JOIN field_color_scales active ON active.airfoil_id=prior.airfoil_id
          AND active.simulation_preset_revision_id=prior.simulation_preset_revision_id
          AND active.field=media.field AND active.render_profile_key=media.render_profile_key AND active.active AND active.status='active'
        LEFT JOIN result_media_storage_bindings binding ON binding.result_media_id=media.id
        LEFT JOIN result_media_blobs blob ON blob.id=binding.blob_id
        WHERE media.result_id=${target.resultId}::uuid AND media.result_attempt_id=${target.resultAttemptId}::uuid
          AND media.render_profile_key='default:v1:zoom2' ORDER BY media.id LIMIT ${ALL_IMAGE_FIELDS.length*3+1}`);
      const extents=await tx.execute(sql`SELECT to_jsonb(extent) AS extent,
          extent.airfoil_id=r.airfoil_id AND extent.simulation_preset_revision_id=r.simulation_preset_revision_id AS owns_setup
        FROM result_field_extents extent JOIN results r ON r.id=extent.result_id
        WHERE extent.result_id=${target.resultId}::uuid AND extent.result_attempt_id=${target.resultAttemptId}::uuid
          AND extent.render_profile_key='default:v1:zoom2' ORDER BY extent.field LIMIT ${ALL_IMAGE_FIELDS.length+1}`);
      if (media.length>ALL_IMAGE_FIELDS.length*3 || extents.length>ALL_IMAGE_FIELDS.length || extents.some(row=>row.owns_setup!==true))
        throw new Error("Selected media recovery refused: unexpected media/extent scope");
      if (target.expectedError===RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR) {
        const roles=context.unsteady ? ['image:instantaneous','image:mean','video:instantaneous'] : ['image:instantaneous'];
        const stale=media.filter(row=>row.active_id!==null && (row.media as Record<string,unknown>).color_scale_id!==row.active_id);
        if (!stale.length || media.length!==ALL_IMAGE_FIELDS.length*roles.length || extents.length!==ALL_IMAGE_FIELDS.length ||
            !ALL_IMAGE_FIELDS.every(field=>roles.every(role=>media.some(row=>{
              const item=row.media as Record<string,unknown>;
              return item.field===field && `${item.kind}:${item.role}`===role;
            }))) || media.some(row=>{
              const item=row.media as Record<string,unknown>,prior=row.prior as Record<string,unknown>|null;
              const binding=row.binding as Record<string,unknown>|null,blob=row.blob as Record<string,unknown>|null;
              return !prior || !binding || !blob || !row.active_id || prior.field!==item.field || item.color_scale_version!==prior.version ||
                item.scale_vmin!==prior.vmin || item.scale_vmax!==prior.vmax || item.scale_policy!==prior.scale_policy ||
                item.evidence_sha256!==context.evidenceSignature.slice(-64) ||
                !scales.some(scale=>scale.id===row.active_id && scale.field===item.field) ||
                !/^[a-f0-9]{64}$/.test(String(item.sha256)) || !Number.isSafeInteger(Number(item.byte_size)) || !(Number(item.byte_size)>0) ||
                blob.sha256!==item.sha256 || blob.byte_size!==item.byte_size || blob.mime_type!==item.mime_type ||
                !blob.verifiedAt || !/^[1-9][0-9]{0,19}$/.test(String(blob.generation)) || binding.local_storage_key!==item.storage_key ||
                binding.state!=='reclaimed' || binding.claim_token!==null || binding.claim_expires_at!==null || binding.error!==null ||
                (item.color_scale_id!==row.active_id && row.reclaimed_after_failure!==true);
            }) || extents.some(row=>{
              const extent=row.extent as Record<string,unknown>;
              return extent.evidence_sha256!==context.evidenceSignature.slice(-64) || !ALL_IMAGE_FIELDS.includes(extent.field as typeof ALL_IMAGE_FIELDS[number]) ||
                !(Number(extent.finite_count)>0) || !Number.isFinite(extent.vmin) || !Number.isFinite(extent.vmax) || Number(extent.vmin)>Number(extent.vmax);
            })) throw new Error("Selected media recovery refused: stale scale or post-failure storage proof is incomplete");
      }
      manifest.push({ ...target, repairId:context.repairId, evidenceSignature:context.evidenceSignature,
        identity:context.identity, scales, repair, media, extents });
    }
    const scopeSignature=analysisContentHash({kind:SELECTED_MEDIA_RECOVERY_KIND,manifest});
    if (opts.mode==='apply' && scopeSignature!==opts.expectedSignature)
      throw new Error("Selected media recovery refused: preview changed; no repairs changed");
    const recoveryReceiptIds:string[]=[];
    if (opts.mode==='apply') for (const member of manifest) {
      const context={...member};
      const receiptId=await appendSelectedMediaReceipt(tx,context,'before',null,{kind:SELECTED_MEDIA_RECOVERY_KIND,scopeSignature,manifest:member});
      await tx.insert(resultMediaSelectedRecoveryGrants).values({id:receiptId,repairId:member.repairId,
        resultId:member.resultId,resultAttemptId:member.resultAttemptId});
      const [after]=await tx.execute(sql`UPDATE result_media_repairs SET state='pending',
        selected_recovery_receipt_id=${receiptId}::uuid,last_error=NULL,next_attempt_at=clock_timestamp(),"updatedAt"=clock_timestamp()
        WHERE id=${member.repairId}::uuid AND state='blocked' AND attempt_count=3 AND max_attempts=3
          AND selected_recovery_receipt_id IS NULL RETURNING to_jsonb(result_media_repairs) AS repair`);
      if (!after) throw new Error("Selected media recovery refused: repair changed before apply");
      await appendSelectedMediaReceipt(tx,context,'queued',receiptId,{kind:SELECTED_MEDIA_RECOVERY_KIND,repair:after.repair});
      recoveryReceiptIds.push(receiptId);
    }
    return {mode:opts.mode,eligible:manifest.length,requeued:recoveryReceiptIds.length,scopeSignature,manifest,recoveryReceiptIds};
  });
}

/** Explicit, one-time continuation of an already granted legacy allowance.
 * Preview is database-only; the operator runner verifies retained bytes before
 * applying the same signature. No ordinary worker calls this compatibility path. */
export async function resumeLegacySelectedResultMediaRepair(db: DB, opts: {
  recoveryReceiptId: string; mode: "dry-run" | "apply"; expectedSignature?: string;
}) {
  if (!opts || !SELECTED_MEDIA_RECOVERY_UUID.test(opts.recoveryReceiptId) || !['dry-run','apply'].includes(opts.mode) ||
      (opts.mode==='apply' && !/^[a-f0-9]{64}$/.test(opts.expectedSignature ?? '')))
    throw new Error("Invalid legacy selected admission resume");
  const recoveryReceiptId=opts.recoveryReceiptId;
  return withResultMediaRepairTransaction(db,recoveryReceiptId,async tx=>{
    const refuse: (reason: string) => never = (reason) => {
      throw new Error(`Selected media recovery refused: legacy admission ${reason}`);
    };
    const [owner]=await tx.execute(sql`SELECT result_id AS "resultId",result_attempt_id AS "resultAttemptId"
      FROM result_media_repairs WHERE selected_recovery_receipt_id=${recoveryReceiptId}::uuid`);
    if (!owner) refuse('grant no longer owns its repair');
    const target={resultId:String(owner.resultId),resultAttemptId:String(owner.resultAttemptId),recoveryReceiptId};
    await assertSelectedResultMediaRepairFence(tx,target);
    const context=await selectedMediaContext(tx,target),repair=context.repair;
    if (context.unsteady || repair.state!=='blocked' || repair.last_error!==LEGACY_SELECTED_ADMISSION_ERROR ||
        repair.claim_token!==null || repair.claimed_at!==null || repair.claim_expires_at!==null ||
        repair.completed_at!==null || repair.downstream_finalized_at!==null)
      refuse('requires the exact settled prepatch failure');
    const [grant]=await tx.execute(sql`SELECT to_jsonb(grant_row) AS document FROM result_media_selected_recovery_grants grant_row
      WHERE id=${recoveryReceiptId}::uuid AND repair_id=${context.repairId}::uuid AND result_id=${target.resultId}::uuid
        AND result_attempt_id=${target.resultAttemptId}::uuid AND attempt_count=1
        AND created_at<${LEGACY_SELECTED_ADMISSION_CUTOFF}::timestamptz
        AND updated_at<${LEGACY_SELECTED_ADMISSION_CUTOFF}::timestamptz FOR UPDATE OF grant_row`);
    if (!grant) refuse('allowance is not the original spent 1/1 grant');
    const history=await tx.execute(sql`SELECT id,recovery_receipt_id,event,payload,signature,repair_id,result_id,result_attempt_id,
        created_at<${LEGACY_SELECTED_ADMISSION_CUTOFF}::timestamptz AS prepatch
      FROM result_media_recovery_receipts WHERE id=${recoveryReceiptId}::uuid OR recovery_receipt_id=${recoveryReceiptId}::uuid
      ORDER BY created_at,id LIMIT 5 FOR SHARE`);
    if (history.length!==4 || history.some(row=>row.prepatch!==true || row.repair_id!==context.repairId ||
        row.result_id!==target.resultId || row.result_attempt_id!==target.resultAttemptId ||
        analysisContentHash(row.payload)!==row.signature) ||
        ['before','queued','started','blocked'].some(event=>history.filter(row=>row.event===event).length!==1))
      refuse('requires four exact signed prepatch receipts');
    const receipt=(event:string)=>history.find(row=>row.event===event)!;
    const before=receipt('before').payload as Record<string,unknown>,queued=receipt('queued').payload as Record<string,unknown>;
    const started=receipt('started').payload as Record<string,unknown>,blocked=receipt('blocked').payload as Record<string,unknown>;
    const keys=(value:Record<string,unknown>,expected:string)=>Object.keys(value).sort().join(',')===expected;
    if (receipt('before').id!==recoveryReceiptId || receipt('before').recovery_receipt_id!==null ||
        history.some(row=>row.event!=='before' && row.recovery_receipt_id!==recoveryReceiptId) ||
        !keys(before,'kind,manifest,scopeSignature') || before.kind!==SELECTED_MEDIA_RECOVERY_KIND ||
        !/^[a-f0-9]{64}$/.test(String(before.scopeSignature)) ||
        !keys(queued,'kind,repair') || queued.kind!==SELECTED_MEDIA_RECOVERY_KIND ||
        !keys(started,'additionalAttemptsSpent,repair') || started.additionalAttemptsSpent!==1 ||
        !keys(blocked,'additionalAttemptsSpent,repair') || blocked.additionalAttemptsSpent!==1)
      refuse('receipt payload is not the original admission-failure format');
    const manifest=before.manifest as Record<string,unknown>;
    if (!manifest || manifest.resultId!==target.resultId || manifest.resultAttemptId!==target.resultAttemptId ||
        manifest.repairId!==context.repairId || manifest.evidenceSignature!==context.evidenceSignature ||
        ![RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR,`media-repair result ${target.resultId} has no valid reference chord`].includes(String(manifest.expectedError)))
      refuse('original grant identity changed');
    // The historical claim used Drizzle property names and ISO Dates. The
    // other three receipts used to_jsonb and SQL column names (microseconds).
    const columns=getTableColumns(resultMediaRepairs);
    const normalize=(value:unknown,camel=false)=>{
      if (!value || typeof value!=='object' || Array.isArray(value)) return refuse('repair snapshot is missing');
      const document=value as Record<string,unknown>;
      if (Object.keys(document).sort().join(',')!==Object.entries(columns).map(([key,column])=>camel?key:column.name).sort().join(','))
        return refuse('repair snapshot has unexpected columns');
      return Object.fromEntries(Object.entries(columns).map(([key,column])=>{
        const item=document[camel?key:column.name];
        if (column.dataType==='date' && item!==null) {
          if (typeof item!=='string' || !Number.isFinite(Date.parse(item))) refuse('repair timestamp is invalid');
          return [column.name,Date.parse(item as string)];
        }
        return [column.name,item];
      }));
    };
    const initial=normalize(manifest.repair),pending=normalize(queued.repair),running=normalize(started.repair,true);
    const terminal=normalize(blocked.repair),current=normalize(repair);
    const invariant=(row:Record<string,unknown>)=>Object.fromEntries(Object.entries(row).filter(([key])=>
      !['state','selected_recovery_receipt_id','claim_token','claimed_at','claim_expires_at','last_error','next_attempt_at','updatedAt'].includes(key)));
    if (analysisContentHash(blocked.repair)!==analysisContentHash(repair) ||
        [initial,pending,running].some(row=>analysisContentHash(invariant(row))!==analysisContentHash(invariant(current))) ||
        initial.state!=='blocked' || initial.last_error!==manifest.expectedError || initial.selected_recovery_receipt_id!==null ||
        initial.claim_token!==null || initial.claimed_at!==null || initial.claim_expires_at!==null ||
        pending.state!=='pending' || pending.last_error!==null || pending.selected_recovery_receipt_id!==recoveryReceiptId ||
        pending.claim_token!==null || pending.claimed_at!==null || pending.claim_expires_at!==null ||
        running.state!=='running' || running.last_error!==null || running.selected_recovery_receipt_id!==recoveryReceiptId ||
        typeof running.claim_token!=='string' || !SELECTED_MEDIA_RECOVERY_UUID.test(running.claim_token) ||
        typeof running.claimed_at!=='number' || typeof running.claim_expires_at!=='number' ||
        running.claim_expires_at-running.claimed_at<RESULT_MEDIA_REPAIR_LEASE_MS ||
        running.claim_expires_at-running.claimed_at>RESULT_MEDIA_REPAIR_LEASE_MS+1 ||
        Number(initial.updatedAt)>=Date.parse(RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF) ||
        Number(pending.updatedAt)>running.claimed_at || Number(terminal.updatedAt)<running.claimed_at ||
        Number(terminal.updatedAt)>=running.claim_expires_at || Number(terminal.updatedAt)>=Date.parse(LEGACY_SELECTED_ADMISSION_CUTOFF))
      refuse('signed repair/claim lineage changed or the renderer expired');
    const scales=await selectedMediaScales(tx,context);
    if (!Array.isArray(manifest.scales) || manifest.scales.length>0 && analysisContentHash(scales)!==analysisContentHash(manifest.scales))
      refuse('original scale pins are incomplete or changed');
    const media=await tx.execute(sql`SELECT to_jsonb(media) AS media FROM result_media media
      WHERE media.result_attempt_id=${target.resultAttemptId}::uuid AND media.render_profile_key='default:v1:zoom2'
      ORDER BY media.id LIMIT ${ALL_IMAGE_FIELDS.length+1} FOR SHARE OF media`);
    const retained=media.map(row=>row.media as LegacySelectedMediaRow);
    if (![0,6].includes(retained.length) || new Set(retained.map(row=>row.field)).size!==retained.length || retained.some(row=>{
      const scale=scales.find(scale=>scale.field===row.field);
      return row.result_id!==target.resultId || !ALL_IMAGE_FIELDS.includes(row.field) || row.kind!=='image' || row.role!=='instantaneous' ||
        !scale || row.color_scale_id!==scale.id || row.color_scale_version!==scale.version || row.scale_vmin!==scale.vmin ||
        row.scale_vmax!==scale.vmax || row.scale_policy!==scale.scale_policy || row.evidence_sha256!==context.evidenceSignature.slice(-64) ||
        typeof row.storage_key!=='string' || !row.storage_key || typeof row.engine_url!=='string' ||
        typeof row.mime_type!=='string' || !row.mime_type.startsWith('image/') || !/^[a-f0-9]{64}$/.test(row.sha256) ||
        !Number.isSafeInteger(row.byte_size) || row.byte_size<=0 ||
        row.width!==null || row.height!==null || row.frame_count!==null || row.duration_s!==null;
    })) refuse('retained 0/8 or 6/8 media lacks exact owner/profile/scale proof');
    const extents=await tx.execute(sql`SELECT to_jsonb(extent) AS extent,
        extent.airfoil_id=cell.airfoil_id AND extent.simulation_preset_revision_id=cell.simulation_preset_revision_id AS owns_setup
      FROM result_field_extents extent JOIN results cell ON cell.id=extent.result_id
      WHERE extent.result_attempt_id=${target.resultAttemptId}::uuid AND extent.render_profile_key='default:v1:zoom2'
      ORDER BY extent.field LIMIT ${ALL_IMAGE_FIELDS.length+1} FOR SHARE OF extent`);
    if (extents.length!==ALL_IMAGE_FIELDS.length || extents.some(row=>{
      const extent=row.extent as Record<string,unknown>;
      return row.owns_setup!==true || extent.result_id!==target.resultId ||
        extent.evidence_sha256!==context.evidenceSignature.slice(-64) || !ALL_IMAGE_FIELDS.includes(extent.field as typeof ALL_IMAGE_FIELDS[number]) ||
        !Number.isSafeInteger(extent.finite_count) || Number(extent.finite_count)<=0 ||
        !Number.isFinite(extent.vmin) || !Number.isFinite(extent.vmax) || Number(extent.vmin)>Number(extent.vmax);
    })) refuse('complete original field extents are unavailable');
    let emptyScalePin:LegacySelectedEmptyScalePin|undefined;
    if (manifest.scales.length===0) {
      if (!Array.isArray(manifest.media) || manifest.media.length!==0 || !Array.isArray(manifest.extents) ||
          manifest.extents.length!==0 && analysisContentHash(legacySelectedExtentPins(manifest.extents))!==analysisContentHash(legacySelectedExtentPins(extents)))
        refuse('empty preflight must retain exact signed or claim-created extents and no older media');
      emptyScalePin=await legacySelectedEmptyScalePin(tx,context,{
        kind:retained.length===6?'claim-created-v1-retained-six':'claim-created-unactivated-v1-empty-v2',
        extentOrigin:manifest.extents.length===0?'claim-created':'signed-preflight',
        claimedAt:(started.repair as Record<string,unknown>).claimedAt as string,
        blockedAt:(blocked.repair as Record<string,unknown>).updatedAt as string,
      });
      // Older media, another attempt's media, custom variants, and retained
      // rows outside the signed claim interval cannot be overwritten by this
      // compatibility path. Subsequent new rows still use the ordinary fence.
      const observed=await tx.execute(sql`SELECT media.id,
          media."createdAt">=${emptyScalePin.claimedAt}::timestamptz AND media."createdAt"<=${emptyScalePin.blockedAt}::timestamptz AS created_in_claim
        FROM result_media media WHERE media.result_attempt_id=${target.resultAttemptId}::uuid OR
          media.color_scale_id IN (${sql.join(emptyScalePin.cohort.map(scale=>sql`${scale.id}::uuid`),sql`,`)})
        ORDER BY media.id LIMIT ${ALL_IMAGE_FIELDS.length+1} FOR SHARE OF media`);
      if (observed.length!==retained.length || observed.some(row=>row.created_in_claim!==true || !retained.some(prior=>prior.id===row.id)))
        refuse('empty preflight media has unrelated or older scale ownership');
    }
    const scopeSignature=analysisContentHash({history,repair,grant:grant.document,scales,media,extents,
      ...(emptyScalePin?{emptyScalePin}:{})});
    if (opts.mode==='apply') {
      if (opts.expectedSignature!==scopeSignature) refuse('preview changed before byte-verified resume');
      const restored=await tx.update(resultMediaSelectedRecoveryGrants).set({attemptCount:0,updatedAt:sql`clock_timestamp()`})
        .where(sql`id=${recoveryReceiptId}::uuid AND attempt_count=1`).returning({id:resultMediaSelectedRecoveryGrants.id});
      const resumed=await tx.update(resultMediaRepairs).set({state:'retry_wait',lastError:null,nextAttemptAt:sql`clock_timestamp()`,updatedAt:sql`clock_timestamp()`})
        .where(sql`id=${context.repairId}::uuid AND state='blocked' AND selected_recovery_receipt_id=${recoveryReceiptId}::uuid`)
        .returning({id:resultMediaRepairs.id});
      if (restored.length!==1 || resumed.length!==1) refuse('lost its original allowance or repair');
      await appendSelectedMediaReceipt(tx,context,'started',recoveryReceiptId,{kind:SELECTED_MEDIA_RECOVERY_KIND,
        phase:LEGACY_SELECTED_ADMISSION_RESUME,scopeSignature,blockedReceiptId:receipt('blocked').id,
        blockedSignature:receipt('blocked').signature,retainedMedia:retained,additionalAttemptsSpent:0,
        ...(emptyScalePin?{emptyScalePin}:{})});
    }
    return {scopeSignature,retainedMedia:retained,...(emptyScalePin?{emptyScalePin}:{})};
  });
}

/** The immutable resume pin survives process restarts and typed admission
 * waits. Missing/changed media is a refusal, never authority to replace it. */
export async function legacySelectedResultMediaRepairMedia(db: DB, opts: {
  resultId:string; resultAttemptId:string; recoveryReceiptId:string;
}): Promise<LegacySelectedMediaRow[]> {
  const receipts=await db.execute(sql`SELECT resumed.payload,resumed.signature,
      original.payload AS original_payload,original.signature AS original_signature
    FROM result_media_recovery_receipts resumed JOIN result_media_recovery_receipts original
      ON original.id=resumed.recovery_receipt_id AND original.event='before' AND original.repair_id=resumed.repair_id
        AND original.result_id=resumed.result_id AND original.result_attempt_id=resumed.result_attempt_id
    WHERE resumed.recovery_receipt_id=${opts.recoveryReceiptId}::uuid AND resumed.result_id=${opts.resultId}::uuid
      AND resumed.result_attempt_id=${opts.resultAttemptId}::uuid AND resumed.event='started'
      AND resumed.payload->>'phase'=${LEGACY_SELECTED_ADMISSION_RESUME} LIMIT 2`);
  if (!receipts.length) return [];
  const [receipt]=receipts;
  const document=receipt.payload as {kind?:string;retainedMedia?:LegacySelectedMediaRow[];emptyScalePin?:LegacySelectedEmptyScalePin};
  const original=receipt.original_payload as {kind?:string;manifest?:{scales?:unknown[];media?:unknown[];extents?:Record<string,unknown>[]}};
  if (receipts.length!==1 || analysisContentHash(receipt.payload)!==receipt.signature || document.kind!==SELECTED_MEDIA_RECOVERY_KIND ||
      analysisContentHash(receipt.original_payload)!==receipt.original_signature || original.kind!==SELECTED_MEDIA_RECOVERY_KIND ||
      !Array.isArray(original.manifest?.scales) || !Array.isArray(document.retainedMedia) || ![0,6].includes(document.retainedMedia.length) ||
      (original.manifest.scales.length===0)!==(document.emptyScalePin!==undefined))
    throw new Error("Selected media recovery refused: legacy admission resume pin is invalid");
  if (document.emptyScalePin!==undefined) {
    const context=await selectedMediaContext(db,opts);
    const pin=document.emptyScalePin;
    if (!pin || !Array.isArray(original.manifest?.media) || original.manifest.media.length!==0 ||
        !Array.isArray(original.manifest.extents) || !(pin.extentOrigin==='claim-created' && original.manifest.extents.length===0 ||
          pin.extentOrigin==='signed-preflight' && analysisContentHash(legacySelectedExtentPins(original.manifest.extents))===analysisContentHash(pin.extents)) ||
        (pin.kind==='claim-created-v1-retained-six'?6:0)!==document.retainedMedia.length ||
        analysisContentHash(await legacySelectedEmptyScalePin(db,context,{
          kind:pin.kind,extentOrigin:pin.extentOrigin,claimedAt:pin.claimedAt,blockedAt:pin.blockedAt,
        }))!==analysisContentHash(pin))
      throw new Error("Selected media recovery refused: legacy admission empty scale pin changed");
  }
  for (const prior of document.retainedMedia) {
    const [row]=await db.execute(sql`SELECT to_jsonb(media) AS media FROM result_media media
      WHERE id=${prior.id}::uuid AND result_id=${opts.resultId}::uuid AND result_attempt_id=${opts.resultAttemptId}::uuid FOR SHARE OF media`);
    if (!row || analysisContentHash(row.media)!==analysisContentHash(prior))
      throw new Error("Selected media recovery refused: retained legacy media changed");
  }
  return document.retainedMedia;
}

/** Called under the result/repair transaction locks, including after upload
 * readback. A changed selected point is a refusal, never publication authority. */
export async function assertSelectedResultMediaRepairFence(db: DB, opts: {
  resultId:string; resultAttemptId:string; recoveryReceiptId:string;
}): Promise<void> {
  // Callers that already hold evidence/row locks must not wait here: unwind
  // the transaction and acquire admission first on a fresh attempt instead.
  if (!(await tryProgressiveAdmissionLock(db))) throw new SelectedResultMediaRepairContentionError(opts.recoveryReceiptId);
  const context=await selectedMediaContext(db,opts);
  const [receipt]=await db.execute(sql`SELECT receipt.payload,receipt.signature FROM result_media_recovery_receipts receipt
    JOIN result_media_selected_recovery_grants grant_row ON grant_row.id=receipt.id AND grant_row.repair_id=receipt.repair_id
      AND grant_row.result_id=receipt.result_id AND grant_row.result_attempt_id=receipt.result_attempt_id
    WHERE receipt.id=${opts.recoveryReceiptId}::uuid AND receipt.event='before' AND receipt.repair_id=${context.repairId}::uuid
      AND receipt.result_id=${opts.resultId}::uuid AND receipt.result_attempt_id=${opts.resultAttemptId}::uuid FOR SHARE OF receipt`);
  const payload=receipt?.payload as {kind?:string;manifest?:{identity?:Record<string,unknown>;scales?:Record<string,unknown>[]}}|undefined;
  if (!receipt || analysisContentHash(receipt.payload)!==receipt.signature || payload?.kind!==SELECTED_MEDIA_RECOVERY_KIND ||
      context.repair.selected_recovery_receipt_id!==opts.recoveryReceiptId || context.repair.max_attempts!==3 || context.repair.attempt_count!==3 ||
      analysisContentHash(context.identity)!==analysisContentHash(payload.manifest?.identity ?? null))
    throw new Error("Selected media recovery refused: selected identity or receipt changed");
  const scales=await selectedMediaScales(db,context);
  if (!payload.manifest?.scales?.every(prior=>scales.some(current=>analysisContentHash(current)===analysisContentHash(prior))))
    throw new Error("Selected media recovery refused: pinned color scale changed");
  // A grant can start with missing scales. Their first activation appends an
  // immutable pin; later writes/restarts must protect those scales as well.
  const addedPins = await db.execute(sql`SELECT payload,signature FROM result_media_recovery_receipts
    WHERE recovery_receipt_id=${opts.recoveryReceiptId}::uuid AND repair_id=${context.repairId}::uuid
      AND result_id=${opts.resultId}::uuid AND result_attempt_id=${opts.resultAttemptId}::uuid
      AND event='started' AND payload->>'phase'='scale_pinned' LIMIT ${ALL_IMAGE_FIELDS.length+1}`);
  if (addedPins.length>ALL_IMAGE_FIELDS.length || addedPins.some(pin=>{
    const document=pin.payload as {kind?:string;scale?:Record<string,unknown>};
    return analysisContentHash(pin.payload)!==pin.signature || document.kind!==SELECTED_MEDIA_RECOVERY_KIND ||
      !document.scale || !scales.some(current=>analysisContentHash(current)===analysisContentHash(document.scale));
  })) throw new Error("Selected media recovery refused: pinned color scale changed");
  await legacySelectedResultMediaRepairMedia(db,opts);
}

/** Called in the same fenced transaction that activates a previously absent
 * scale. The before receipt stays immutable; this pin extends its proof. */
export async function pinSelectedResultMediaRepairScale(db: DB, opts: {
  repairId:string; resultId:string; resultAttemptId:string; recoveryReceiptId:string; scaleId:string;
}): Promise<void> {
  await assertSelectedResultMediaRepairFence(db,opts);
  const scale=(await selectedMediaScales(db,opts)).find(row=>row.id===opts.scaleId);
  if (!scale) throw new Error("Selected media recovery refused: newly active scale is missing");
  const [owner]=await db.execute(sql`SELECT id FROM result_media_repairs
    WHERE id=${opts.repairId}::uuid AND result_id=${opts.resultId}::uuid AND result_attempt_id=${opts.resultAttemptId}::uuid
      AND selected_recovery_receipt_id=${opts.recoveryReceiptId}::uuid`);
  if (!owner) throw new Error("Selected media recovery refused: scale pin lost its repair owner");
  await appendSelectedMediaReceipt(db,opts,'started',opts.recoveryReceiptId,
    {kind:SELECTED_MEDIA_RECOVERY_KIND,phase:'scale_pinned',scale});
}

/** Claim exactly one reviewed grant. The normal queue retains its original
 * 3/3 count; only the separate 0/1 operator allowance is consumed. */
export async function claimSelectedResultMediaRepair(db:DB,recoveryReceiptId:string):Promise<ResultMediaRepair|null> {
  if (!SELECTED_MEDIA_RECOVERY_UUID.test(recoveryReceiptId)) throw new Error("Invalid selected media receipt id");
  return withResultMediaRepairTransaction(db,recoveryReceiptId,async tx=>{
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
    const [owner]=await tx.execute(sql`SELECT result_id AS "resultId",result_attempt_id AS "resultAttemptId"
      FROM result_media_repairs WHERE selected_recovery_receipt_id=${recoveryReceiptId}::uuid`);
    if (!owner) return null;
    await assertSelectedResultMediaRepairFence(tx,{resultId:String(owner.resultId),resultAttemptId:String(owner.resultAttemptId),recoveryReceiptId});
    const [repair]=await tx.update(resultMediaRepairs).set({state:'running',claimToken:sql`gen_random_uuid()`,
      claimedAt:sql`clock_timestamp()`,claimExpiresAt:sql`clock_timestamp()+${RESULT_MEDIA_REPAIR_LEASE_MS}*interval '1 millisecond'`,
      lastError:null,updatedAt:sql`clock_timestamp()`}).where(sql`selected_recovery_receipt_id=${recoveryReceiptId}::uuid
        AND state IN ('pending','retry_wait') AND next_attempt_at<=clock_timestamp() AND claim_token IS NULL
        AND claimed_at IS NULL AND claim_expires_at IS NULL AND attempt_count=3 AND max_attempts=3
        AND EXISTS (SELECT FROM result_media_selected_recovery_grants grant_row
          WHERE grant_row.id=${recoveryReceiptId}::uuid AND grant_row.attempt_count=0)`).returning();
    if (!repair) return null;
    const granted=await tx.update(resultMediaSelectedRecoveryGrants).set({attemptCount:1,updatedAt:sql`clock_timestamp()`})
      .where(sql`id=${recoveryReceiptId}::uuid AND attempt_count=0`).returning({id:resultMediaSelectedRecoveryGrants.id});
    if (granted.length!==1) throw new Error("Selected media recovery lost its single operator allowance");
    await appendSelectedMediaReceipt(tx,{repairId:repair.id,resultId:repair.resultId,resultAttemptId:repair.resultAttemptId},
      'started',recoveryReceiptId,{repair,additionalAttemptsSpent:1});
    return repair;
  });
}

/** Proven storage waits and typed admission collisions preserve this same
 * grant. Every real failure or expired renderer still exhausts it. */
export async function failSelectedResultMediaRepair(db:DB,claim:ResultMediaRepair,error:string|SelectedResultMediaRepairContentionError,
  opts:{storagePending?:boolean;expired?:boolean}={}):Promise<'retry_wait'|'blocked'|null> {
  if (!claim.selectedRecoveryReceiptId || !claim.claimToken) return null;
  return db.transaction(async rawTx=>{
    const tx=rawTx as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
    await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
    await acquireResultEvidenceLock(tx,claim.resultId);
    await tx.execute(sql`SELECT id FROM results WHERE id=${claim.resultId}::uuid FOR UPDATE`);
    const [owner]=await tx.execute(sql`SELECT repair.id AS "repairId",repair.result_id AS "resultId",repair.result_attempt_id AS "resultAttemptId"
      FROM result_media_repairs repair JOIN result_media_selected_recovery_grants grant_row
        ON grant_row.id=repair.selected_recovery_receipt_id AND grant_row.repair_id=repair.id AND grant_row.attempt_count=1
      WHERE repair.id=${claim.id}::uuid AND repair.result_id=${claim.resultId}::uuid AND repair.result_attempt_id=${claim.resultAttemptId}::uuid
        AND repair.evidence_signature=${claim.evidenceSignature} AND repair.selected_recovery_receipt_id=${claim.selectedRecoveryReceiptId}::uuid
        AND repair.state='running' AND repair.claim_token=${claim.claimToken}::uuid AND repair.attempt_count=3 AND repair.max_attempts=3
        AND ${opts.expired?sql`repair.claim_expires_at<=clock_timestamp()`:sql`repair.claim_expires_at>clock_timestamp()`}
      FOR UPDATE OF repair,grant_row`);
    if (!owner) return null;
    const waiting=opts.storagePending && !opts.expired ? await tx.execute(sql`SELECT binding.result_media_id
      FROM result_media_storage_bindings binding JOIN result_media media ON media.id=binding.result_media_id
      JOIN result_media_repairs repair ON repair.result_id=media.result_id AND repair.result_attempt_id=media.result_attempt_id
      WHERE repair.id=${claim.id}::uuid AND media.render_profile_key='default:v1:zoom2'
        AND (binding.state<>'reclaimed' OR binding.reclaimed_at>=repair.claimed_at) LIMIT 1 FOR SHARE OF binding`) : [];
    const storageWait=waiting.length>0;
    const admissionWait=error instanceof SelectedResultMediaRepairContentionError &&
      error.recoveryReceiptId===claim.selectedRecoveryReceiptId && !opts.expired;
    const retryWait=storageWait || admissionWait;
    const reason=storageWait?'result-media-storage-dependency-pending: waiting for prior media local reclaim'
      :(error instanceof Error?error.message:error).trim().slice(0,2000)||'selected media correction failed';
    if (retryWait) await tx.update(resultMediaSelectedRecoveryGrants).set({attemptCount:0,updatedAt:sql`clock_timestamp()`})
      .where(sql`id=${claim.selectedRecoveryReceiptId}::uuid AND attempt_count=1`);
    const [after]=await tx.execute(sql`UPDATE result_media_repairs repair SET state=${retryWait?'retry_wait':'blocked'},
      claim_token=NULL,claimed_at=NULL,claim_expires_at=NULL,last_error=${reason},
      next_attempt_at=clock_timestamp()+${storageWait?RESULT_MEDIA_REPAIR_STORAGE_RETRY_MS:admissionWait?RESULT_MEDIA_REPAIR_ADMISSION_RETRY_MS:0}*interval '1 millisecond',"updatedAt"=clock_timestamp()
      WHERE id=${claim.id}::uuid RETURNING to_jsonb(repair) AS repair`);
    // The historical blocked receipt is immutable and unique per grant. A
    // later real failure spends the restored allowance but retains that first
    // incident; it must not roll back into a live renderer on the unique key.
    const [priorBlocked]=!retryWait ? await tx.execute(sql`SELECT id,payload,signature FROM result_media_recovery_receipts
      WHERE recovery_receipt_id=${claim.selectedRecoveryReceiptId}::uuid AND event='blocked'`) : [];
    if (priorBlocked) {
      const [resume]=await tx.execute(sql`SELECT payload,signature FROM result_media_recovery_receipts
        WHERE recovery_receipt_id=${claim.selectedRecoveryReceiptId}::uuid AND event='started'
          AND payload->>'phase'=${LEGACY_SELECTED_ADMISSION_RESUME}`);
      const document=resume?.payload as Record<string,unknown>|undefined;
      if (!resume || analysisContentHash(resume.payload)!==resume.signature || document?.kind!==SELECTED_MEDIA_RECOVERY_KIND ||
          document.blockedReceiptId!==priorBlocked.id || document.blockedSignature!==priorBlocked.signature ||
          analysisContentHash(priorBlocked.payload)!==priorBlocked.signature)
        throw new Error("Selected media recovery refused: prior blocked receipt has no signed legacy resume");
    }
    await appendSelectedMediaReceipt(tx,{repairId:String(owner.repairId),resultId:String(owner.resultId),resultAttemptId:String(owner.resultAttemptId)},
      storageWait?'storage_wait':admissionWait||priorBlocked?'started':'blocked',claim.selectedRecoveryReceiptId,
      {repair:after.repair,additionalAttemptsSpent:retryWait?0:1,...(admissionWait?{kind:SELECTED_MEDIA_RECOVERY_KIND,phase:'admission_wait'}:
        priorBlocked?{kind:SELECTED_MEDIA_RECOVERY_KIND,phase:'blocked_after_legacy_admission_resume'}:{})});
    return retryWait?'retry_wait':'blocked';
  });
}

/** Media-only completion, including crash-after-media-commit recovery. The
 * sweeper must verify real bytes first. No classifier, polar or solver hook is
 * called; the original projection and every solver-work counter stay intact. */
export async function completeSelectedResultMediaRepair(db: DB, recoveryReceiptId:string, claimToken?:string):Promise<boolean> {
  return withResultMediaRepairTransaction(db,recoveryReceiptId,async tx=>{
    const [owner]=await tx.execute(sql`SELECT result_id AS "resultId",result_attempt_id AS "resultAttemptId"
      FROM result_media_repairs WHERE selected_recovery_receipt_id=${recoveryReceiptId}::uuid`);
    if (!owner) return false;
    await assertSelectedResultMediaRepairFence(tx,{resultId:String(owner.resultId),resultAttemptId:String(owner.resultAttemptId),recoveryReceiptId});
    const [after]=await tx.execute(sql`UPDATE result_media_repairs repair SET state='done',claim_token=NULL,claimed_at=NULL,
      claim_expires_at=NULL,last_error=NULL,completed_at=clock_timestamp(),downstream_finalized_at=clock_timestamp(),"updatedAt"=clock_timestamp()
      WHERE repair.selected_recovery_receipt_id=${recoveryReceiptId}::uuid AND repair.state<>'done'
        AND (${claimToken??null}::uuid IS NOT NULL AND repair.claim_token=${claimToken??null}::uuid AND repair.claim_expires_at>clock_timestamp()
          OR ${claimToken??null}::uuid IS NULL AND (repair.claim_token IS NULL OR repair.claim_expires_at<=clock_timestamp()))
        AND ${exactAttemptMediaComplete}
      RETURNING repair.id AS "repairId",repair.result_id AS "resultId",repair.result_attempt_id AS "resultAttemptId",to_jsonb(repair) AS repair`);
    if (!after) return false;
    const media=await tx.execute(sql`SELECT to_jsonb(media) AS media FROM result_media media WHERE media.result_id=${owner.resultId}::uuid
      AND media.result_attempt_id=${owner.resultAttemptId}::uuid AND media.render_profile_key='default:v1:zoom2' ORDER BY media.id`);
    const [allowance]=await tx.select({attemptCount:resultMediaSelectedRecoveryGrants.attemptCount}).from(resultMediaSelectedRecoveryGrants)
      .where(sql`id=${recoveryReceiptId}::uuid`);
    if (!allowance) throw new Error("Selected media completion lost its operator allowance");
    await appendSelectedMediaReceipt(tx,{repairId:String(after.repairId),resultId:String(after.resultId),resultAttemptId:String(after.resultAttemptId)},
      'completed',recoveryReceiptId,{repair:after.repair,media,additionalAttemptsSpent:allowance.attemptCount});
    return true;
  });
}

/** One-time policy supersession for repairs exhausted by the former two-minute
 * default-media deadline. The new renderer uses the authenticated 15-minute
 * evidence budget; every other blocked cause remains terminal and unchanged. */
export async function requeueLegacyResultMediaRenderTimeouts(
  db: DB,
  opts: { limit?: number; now?: Date } = {},
): Promise<number> {
  const limit = Math.max(1, Math.min(opts.limit ?? 100, 1_000));
  const nowIso = (opts.now ?? new Date()).toISOString();
  const rows = (await db.execute(sql`
    WITH candidate AS (
      SELECT repair.id
      FROM result_media_repairs repair
      WHERE repair.state = 'blocked'
        AND NOT retired_fast_v2_scratch_contains('results',repair.result_id::text)
        AND repair.selected_recovery_receipt_id IS NULL
        AND repair.last_error LIKE ${`%${LEGACY_RESULT_MEDIA_RENDER_TIMEOUT_MARKER}%`}
      ORDER BY repair."updatedAt", repair.id
      FOR UPDATE OF repair SKIP LOCKED
      LIMIT ${limit}
    )
    UPDATE result_media_repairs repair
    SET state = 'pending',
        attempt_count = 0,
        max_attempts = ${MAX_RESULT_MEDIA_REPAIR_ATTEMPTS},
        claim_token = NULL,
        claimed_at = NULL,
        claim_expires_at = NULL,
        next_attempt_at = ${nowIso}::timestamptz,
        last_error = NULL,
        completed_at = NULL,
        downstream_finalized_at = NULL,
        "updatedAt" = ${nowIso}::timestamptz
    FROM candidate
    WHERE repair.id = candidate.id
    RETURNING repair.id
  `)) as unknown as Array<{ id: string }>;
  return rows.length;
}

export interface LegacyResultMediaPhysicalRecoveryTarget {
  resultId: string;
  resultAttemptId: string;
  repairId: string;
  revisionId: string;
  archiveId: string;
  evidenceSignature: string;
}

export async function requeueLegacyResultMediaPhysicalContext(
  db: DB,
  opts: {
    mode: "dry-run" | "apply";
    targets: readonly LegacyResultMediaPhysicalRecoveryTarget[];
    expectedCount: number;
    expectedSignature: string;
  },
) {
  const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
  if (!opts || !["dry-run", "apply"].includes(opts.mode) || !Array.isArray(opts.targets)
    || opts.targets.length < 1 || opts.targets.length > 3 || opts.expectedCount !== opts.targets.length
    || new Set(opts.targets.map((target) => target?.resultId)).size !== opts.targets.length
    || opts.targets.some((target) => !target
      || ![target.resultId, target.resultAttemptId, target.repairId, target.revisionId, target.archiveId].every((id) => typeof id === "string" && uuid.test(id))
      || typeof target.evidenceSignature !== "string" || target.evidenceSignature.length < 1 || target.evidenceSignature.length > 2048)
    || !/^[a-f0-9]{64}$/.test(opts.expectedSignature)
    || analysisContentHash({ version: 1, kind: "legacy-media-physical-context", targets: opts.targets, expectedCount: opts.expectedCount }) !== opts.expectedSignature)
    throw new Error("Invalid pinned legacy media recovery scope");
  return db.transaction(async (rawTransaction) => {
    const transaction = rawTransaction as unknown as DB;
    await transaction.execute(sql`SET LOCAL lock_timeout='2s'`);
    await transaction.execute(sql`SET LOCAL statement_timeout='15s'`);
    await acquireResultEvidenceLocks(transaction, opts.targets.map((target) => target.resultId));
    await transaction.execute(sql`SELECT id FROM results WHERE id IN (
      ${sql.join(opts.targets.map((target) => sql`${target.resultId}::uuid`), sql`,`)}) ORDER BY id FOR UPDATE`);
    const rows = await transaction.execute(sql`
      WITH wanted AS (SELECT * FROM jsonb_to_recordset(${JSON.stringify(opts.targets)}::jsonb)
        AS target("resultId" uuid,"resultAttemptId" uuid,"repairId" uuid,"revisionId" uuid,"archiveId" uuid,"evidenceSignature" text))
      SELECT repair.id,repair.result_id,revision.snapshot,result.chord,result.speed
      FROM wanted JOIN result_media_repairs repair ON repair.id=wanted."repairId" AND repair.result_id=wanted."resultId"
        AND repair.result_attempt_id=wanted."resultAttemptId" AND repair.evidence_signature=wanted."evidenceSignature"
      JOIN results result ON result.id=repair.result_id AND result.simulation_preset_revision_id=wanted."revisionId"
      JOIN result_attempts attempt ON attempt.id=repair.result_attempt_id AND attempt.result_id=result.id
        AND attempt.airfoil_id=result.airfoil_id AND attempt.simulation_preset_revision_id=result.simulation_preset_revision_id
      JOIN simulation_preset_revisions revision ON revision.id=result.simulation_preset_revision_id
      JOIN result_classifications classification ON classification.result_attempt_id=attempt.id
        AND classification.airfoil_id=attempt.airfoil_id AND classification.simulation_preset_revision_id=attempt.simulation_preset_revision_id
        AND classification.aoa_deg IS NOT DISTINCT FROM attempt.aoa_deg
      JOIN solver_evidence_archives archive ON archive.id=wanted."archiveId" AND archive.result_id=result.id
        AND archive.result_attempt_id=attempt.id AND archive.state='current'
      JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id AND blob.backend='gcs' AND blob.compression='zstd'
        AND blob.mime_type='application/zstd' AND blob."verifiedAt" IS NOT NULL
      LEFT JOIN sim_jobs job ON job.id=attempt.sim_job_id
      WHERE repair.state='blocked' AND repair.attempt_count=repair.max_attempts
        AND repair.claim_token IS NULL AND repair.claim_expires_at IS NULL
        AND repair.last_error IN ('media-repair result '||result.id::text||' has no valid reference chord',
          'media-repair result '||result.id::text||' has no valid flow speed')
        AND (result.status IN ('done','failed') OR (result.status='pending'
          AND result.current_result_attempt_id IS NULL AND job.id IS NOT NULL))
        AND (result.sim_job_id IS NULL OR result.sim_job_id=attempt.sim_job_id)
        AND (result.current_result_attempt_id IS NULL OR result.current_result_attempt_id=attempt.id)
        AND attempt.status='done' AND attempt.source='solved' AND attempt.unsteady AND attempt.valid_for_polar AND attempt.converged
        AND classification.state='rejected' AND classification.reasons=ARRAY['missing-urans-video']::text[]
        AND (job.id IS NULL OR (job.status IN ('done','failed','cancelled')
          AND (job.ingest_lease_expires_at<=clock_timestamp() OR (job.ingest_lease_token IS NULL AND job.ingest_lease_expires_at IS NULL))))
        AND ${exactValidSolverManifestSql(sql`result.id`, sql`attempt.id`)}
        AND EXISTS (SELECT 1 FROM solver_evidence_artifacts manifest
          JOIN solver_evidence_artifact_members member ON member.artifact_id=manifest.id AND member.archive_id=archive.id AND member.member_path='evidence_manifest.json'
          WHERE manifest.result_id=result.id AND manifest.result_attempt_id=attempt.id AND manifest.kind='manifest'
            AND repair.evidence_signature=concat_ws(':',attempt.engine_job_id,attempt.engine_case_slug,manifest.sha256))
        AND NOT EXISTS (SELECT 1 FROM solver_evidence_orphan_quarantines quarantine
          WHERE quarantine.engine_job_id=attempt.engine_job_id AND quarantine.engine_case_slug=attempt.engine_case_slug)
        AND NOT EXISTS (SELECT 1 FROM solver_evidence_incomplete_quarantines quarantine
          WHERE quarantine.engine_job_id=attempt.engine_job_id AND quarantine.engine_case_slug=attempt.engine_case_slug)
        AND NOT EXISTS (SELECT 1 FROM sync_remote_result_deliveries delivered
          WHERE delivered.result_id=result.id AND delivered.result_attempt_id=attempt.id AND delivered.state IN ('delivered','superseded'))
        AND NOT EXISTS (SELECT 1 FROM result_media_repairs active JOIN results owner ON owner.id=active.result_id
          WHERE active.state='running' AND owner.airfoil_id=result.airfoil_id AND owner.simulation_preset_revision_id=result.simulation_preset_revision_id)
      ORDER BY result.id FOR UPDATE OF repair
    `);
    if (rows.length !== opts.expectedCount)
      throw new Error("Pinned legacy media repair scope refused; no repairs changed");
    for (const row of rows) {
      const snapshot = row.snapshot as Partial<SimulationSetupSnapshot> | null;
      const chord = snapshot?.referenceGeometry?.referenceLengthM;
      const speed = snapshot?.flowState?.speedMps;
      if (snapshot?.referenceGeometry?.referenceLengthKind !== "chord"
        || typeof chord !== "number" || !Number.isFinite(chord) || chord <= 0
        || typeof speed !== "number" || !Number.isFinite(speed) || speed <= 0
        || (row.chord != null && row.chord !== chord) || (row.speed != null && row.speed !== speed))
        throw new Error("Pinned legacy media repair immutable physical setup refused");
    }
    if (opts.mode === "apply") {
      const updated = await transaction.execute(sql`UPDATE result_media_repairs SET state='pending',attempt_count=0,
        claim_token=NULL,claimed_at=NULL,claim_expires_at=NULL,next_attempt_at=clock_timestamp(),last_error=NULL,
        completed_at=NULL,downstream_finalized_at=NULL,"updatedAt"=clock_timestamp()
        WHERE id IN (${sql.join(rows.map((row) => sql`${row.id}::uuid`), sql`,`)}) AND state='blocked'
        RETURNING id`);
      if (updated.length !== opts.expectedCount) throw new Error("Pinned legacy media repair changed during recovery");
    }
    return { mode: opts.mode, eligible: rows.length, requeued: opts.mode === "apply" ? rows.length : 0,
      resultIds: rows.map((row) => String(row.result_id)), scopeSignature: opts.expectedSignature };
  });
}

export interface SatisfiedResultMediaRepair extends ResultMediaRepair {
  airfoilId: string;
  revisionId: string;
  aoaDeg: number;
  status: string;
  regime: string | null;
  fidelity: string | null;
}

const FINAL_MEDIA_REPAIR_PENDING_OUTCOME = "media_repair_pending";
const FINAL_MEDIA_REPAIR_EXHAUSTED_OUTCOME = "final_recovery_exhausted";

/** A row whose migration worker proved the local source absent is metadata,
 * not available media. The retained evidence archive may rebuild it, but it
 * must not satisfy repair discovery while that reconstruction is pending. */
const mediaStorageSourceAvailable = sql`
  NOT EXISTS (
    SELECT 1
    FROM result_media_storage_uploads storage_upload
    WHERE storage_upload.result_media_id = media.id
      AND storage_upload.state = 'retry_wait'
      AND storage_upload.error LIKE ${RESULT_MEDIA_LOCAL_BYTES_UNAVAILABLE_MARKER + "%"}
  )
`;

/**
 * Atomically project an exhausted exact-attempt media repair into the final
 * verification ledger and its critical incident. Callers that transition the
 * repair row to blocked use this helper inside the same transaction, so a
 * process crash cannot leave an unclaimable repair beside a forever-pending
 * verification item.
 */
export async function blockFinalUransVerificationAfterMediaRepairInTransaction(
  tx: DB,
  resultAttemptId: string,
  error: string,
): Promise<number> {
  const [attempt] = (await tx.execute(sql`
    SELECT
      attempt.id,
      attempt.sim_job_id,
      COALESCE(
        attempt.solver_implementation_id,
        job.solver_implementation_id,
        revision.solver_implementation_id
      ) AS solver_implementation_id,
      classification.reasons AS classification_reasons
    FROM result_attempts attempt
    LEFT JOIN result_classifications classification
      ON classification.result_attempt_id = attempt.id
    LEFT JOIN sim_jobs job
      ON job.id = attempt.sim_job_id
    LEFT JOIN simulation_preset_revisions revision
      ON revision.id = attempt.simulation_preset_revision_id
    WHERE attempt.id = ${resultAttemptId}
    LIMIT 1
  `)) as unknown as Array<{
    id: string;
    sim_job_id: string | null;
    solver_implementation_id: string | null;
    classification_reasons: string[] | null;
  }>;
  if (!attempt) return 0;

  const reason =
    error.trim().slice(0, 2_000) ||
    "automatic media repair exhausted without an error message";
  const rows = (await tx.execute(sql`
    UPDATE sim_urans_verify_queue q
    SET state = 'blocked',
        last_outcome = ${FINAL_MEDIA_REPAIR_EXHAUSTED_OUTCOME},
        last_error = ${reason},
        next_submit_at = NULL,
        "updatedAt" = now()
    WHERE q.latest_result_attempt_id = ${resultAttemptId}
      AND q.state = 'pending'
      AND q.last_outcome = ${FINAL_MEDIA_REPAIR_PENDING_OUTCOME}
    RETURNING
      q.id,
      q.fresh_attempt_count,
      q.max_fresh_attempts,
      q.continuation_attempt_count
  `)) as unknown as Array<{
    id: string;
    fresh_attempt_count: number;
    max_fresh_attempts: number;
    continuation_attempt_count: number;
  }>;
  if (!rows.length) return 0;
  if (!attempt.solver_implementation_id) {
    throw new Error(
      `final media repair attempt ${resultAttemptId} has no solver implementation for incident attribution`,
    );
  }

  for (const row of rows) {
    await recordSolverIncidentInTransaction(tx, {
      stage: "final",
      reason: solverIncidentReason(
        attempt.classification_reasons,
        "media-repair-exhausted",
      ),
      severity: "critical",
      owner: { verifyQueueId: row.id },
      solverImplementationId: attempt.solver_implementation_id,
      occurrenceKey: `final:${row.id}:${attempt.id}:${FINAL_MEDIA_REPAIR_EXHAUSTED_OUTCOME}`,
      remediationVersion: URANS_RECOVERY_REMEDIATION_VERSION,
      simJobId: attempt.sim_job_id,
      resultAttemptId: attempt.id,
      metadata: {
        lastOutcome: FINAL_MEDIA_REPAIR_EXHAUSTED_OUTCOME,
        classificationReasons: attempt.classification_reasons ?? [],
        freshAttemptCount: row.fresh_attempt_count,
        maxFreshAttempts: row.max_fresh_attempts,
        continuationAttemptCount: row.continuation_attempt_count,
        mediaRepairError: reason,
      },
    });
    await refreshFullUransRequestsForVerifyQueueInTransaction(tx, row.id);
  }
  return rows.length;
}

/** Exhausted media repair is a final-stage reliability incident. The accepted
 * preliminary generation remains selected and visible. */
export async function blockFinalUransVerificationAfterMediaRepair(
  db: DB,
  resultAttemptId: string,
  error: string,
): Promise<number> {
  return db.transaction((rawTx) =>
    blockFinalUransVerificationAfterMediaRepairInTransaction(
      rawTx as unknown as DB,
      resultAttemptId,
      error,
    ),
  );
}

/** Exact-attempt completeness proof shared by crash recovery and settlement.
 * The surrounding query must alias result_media_repairs as `repair`. */
const exactAttemptMediaComplete = sql`
  EXISTS (
    SELECT 1
    FROM results r
    JOIN result_attempts attempt
      ON attempt.id = repair.result_attempt_id
     AND attempt.result_id = r.id
    JOIN LATERAL (
      SELECT min(artifact.sha256) AS sha256
      FROM solver_evidence_artifacts artifact
      WHERE artifact.result_id = r.id
        AND artifact.result_attempt_id = attempt.id
        AND artifact.kind = 'manifest'
      HAVING count(*) = 1
        AND bool_and(
          artifact.airfoil_id = attempt.airfoil_id
          AND artifact.sim_job_id IS NOT DISTINCT FROM attempt.sim_job_id
          AND artifact.engine_job_id IS NOT DISTINCT FROM attempt.engine_job_id
          AND artifact.engine_case_slug IS NOT DISTINCT FROM attempt.engine_case_slug
          AND artifact.aoa_deg IS NOT DISTINCT FROM attempt.aoa_deg
          AND artifact.sha256 ~ '^[0-9a-fA-F]{64}$'
          AND artifact.byte_size > 0
          AND length(trim(artifact.storage_key)) > 0
          AND length(trim(artifact.mime_type)) > 0
        )
    ) manifest ON true
    WHERE r.id = repair.result_id
      AND attempt.status = 'done'
      AND attempt.source = 'solved'
      AND r.simulation_preset_revision_id IS NOT NULL
      AND repair.evidence_signature = concat_ws(':',
        COALESCE(attempt.engine_job_id, ''),
        COALESCE(attempt.engine_case_slug, ''),
        COALESCE(manifest.sha256, '')
      )
      AND EXISTS (
        SELECT 1 FROM result_field_extents extent
        WHERE extent.result_id = r.id
          AND extent.result_attempt_id = attempt.id
          AND extent.render_profile_key = 'default:v1:zoom2'
          AND extent.evidence_sha256 = manifest.sha256
      )
      AND NOT EXISTS (
        SELECT 1
        FROM result_field_extents extent
        WHERE extent.result_id = r.id
          AND extent.result_attempt_id = attempt.id
          AND extent.render_profile_key = 'default:v1:zoom2'
          AND extent.evidence_sha256 = manifest.sha256
          AND (
            NOT EXISTS (
              SELECT 1 FROM result_media media
              WHERE media.result_id = r.id
                AND media.result_attempt_id = attempt.id
                AND media.field = extent.field
                AND media.kind = 'image'
                AND media.role = 'instantaneous'
                AND media.render_profile_key = 'default:v1:zoom2'
                AND media.evidence_sha256 = manifest.sha256
                AND media.sha256 ~ '^[0-9a-fA-F]{64}$'
                AND media.byte_size > 0
                AND media.color_scale_id = (
                  SELECT scale.id FROM field_color_scales scale
                  WHERE scale.airfoil_id = extent.airfoil_id
                    AND scale.simulation_preset_revision_id = extent.simulation_preset_revision_id
                    AND scale.field = extent.field
                    AND scale.render_profile_key = extent.render_profile_key
                    AND scale.active = true
                  LIMIT 1
                )
                AND media.storage_key <> ''
                AND media.mime_type LIKE 'image/%'
                AND ${mediaStorageSourceAvailable}
            )
            OR (
              attempt.unsteady = true
              AND (
                NOT EXISTS (
                  SELECT 1 FROM result_media media
                  WHERE media.result_id = r.id
                    AND media.result_attempt_id = attempt.id
                    AND media.field = extent.field
                    AND media.kind = 'image'
                    AND media.role = 'mean'
                    AND media.render_profile_key = 'default:v1:zoom2'
                    AND media.evidence_sha256 = manifest.sha256
                    AND media.sha256 ~ '^[0-9a-fA-F]{64}$'
                    AND media.byte_size > 0
                    AND media.color_scale_id = (
                      SELECT scale.id FROM field_color_scales scale
                      WHERE scale.airfoil_id = extent.airfoil_id
                        AND scale.simulation_preset_revision_id = extent.simulation_preset_revision_id
                        AND scale.field = extent.field
                        AND scale.render_profile_key = extent.render_profile_key
                        AND scale.active = true
                      LIMIT 1
                    )
                    AND media.storage_key <> ''
                    AND media.mime_type LIKE 'image/%'
                    AND ${mediaStorageSourceAvailable}
                )
                OR NOT EXISTS (
                  SELECT 1 FROM result_media media
                  WHERE media.result_id = r.id
                    AND media.result_attempt_id = attempt.id
                    AND media.field = extent.field
                    AND media.kind = 'video'
                    AND media.role = 'instantaneous'
                    AND media.render_profile_key = 'default:v1:zoom2'
                    AND media.evidence_sha256 = manifest.sha256
                    AND media.sha256 ~ '^[0-9a-fA-F]{64}$'
                    AND media.byte_size > 0
                    AND media.color_scale_id = (
                      SELECT scale.id FROM field_color_scales scale
                      WHERE scale.airfoil_id = extent.airfoil_id
                        AND scale.simulation_preset_revision_id = extent.simulation_preset_revision_id
                        AND scale.field = extent.field
                        AND scale.render_profile_key = extent.render_profile_key
                        AND scale.active = true
                      LIMIT 1
                    )
                    AND media.storage_key <> ''
                    AND media.mime_type LIKE 'video/%'
                    AND ${mediaStorageSourceAvailable}
                )
              )
            )
          )
      )
  )
`;

/** Scan position only; repair rows, evidence and their locks remain the
 * authority. A restart safely starts another bounded traversal. */
export interface ResultMediaRepairDiscoveryCursor {
  afterResultId?: string;
  throughResultId?: string;
}

/** Independent recent-job scan position; timestamps retain database precision. */
export interface RecentlyIngestedResultMediaRepairCursor {
  /** Without resultId, the entire job has been scanned. */
  after?: { ingestedAt: string; jobId: string; resultId?: string };
  checkHeadNext?: boolean;
}

const MAX_MEDIA_DISCOVERY_PAGE_RESULTS = 256;
const MAX_RECENT_MEDIA_DISCOVERY_JOBS = 32;
const RECENT_MEDIA_DISCOVERY_WINDOW_MS = 24 * 60 * 60 * 1_000;

async function readRecentlyIngestedResultMediaRepairPage(
  db: DB,
  cursor: RecentlyIngestedResultMediaRepairCursor,
  limit: number,
  now: Date,
  airfoilId?: string,
): Promise<{
  resultIds: string[];
  next: RecentlyIngestedResultMediaRepairCursor["after"];
  checkHeadNext: boolean;
}> {
  const pageLimit = Math.min(limit, MAX_MEDIA_DISCOVERY_PAGE_RESULTS);
  const since = new Date(now.getTime() - RECENT_MEDIA_DISCOVERY_WINDOW_MS);
  // Alternate a newest-job refresh with continuation through an ineligible
  // prefix. Even a slow refresh must be followed by a continuation pass.
  const refreshHead = Boolean(cursor.after && cursor.checkHeadNext);
  const after = refreshHead ? undefined : cursor.after;
  // The ingestion-time index bounds job selection before indexed attempt
  // lookups. Include remote campaigns; output eligibility is checked below.
  const jobs = (await db.execute(sql`
    SELECT id, "ingestedAt"::text AS ingested_at FROM sim_jobs
    WHERE "ingestedAt" >= ${since.toISOString()}::timestamptz
      AND "ingestedAt" <= ${now.toISOString()}::timestamptz
      AND status IN ('done', 'failed', 'cancelled')
      ${airfoilId ? sql`AND airfoil_id = ${airfoilId}::uuid` : sql``}
      ${after ? sql`AND ("ingestedAt", id) ${after.resultId ? sql`<=` : sql`<`} (
        ${after.ingestedAt}::timestamptz, ${after.jobId}::uuid
      )` : sql``}
    ORDER BY "ingestedAt" DESC, id DESC
    LIMIT ${MAX_RECENT_MEDIA_DISCOVERY_JOBS}
  `)) as unknown as Array<{ id: string; ingested_at: string }>;
  const jobKeys = sql.join(
    jobs.map((job) => sql`(${job.id}::uuid, ${job.ingested_at}::timestamptz)`),
    sql`, `,
  );
  const rows = jobs.length ? (await db.execute(sql`
    WITH recent_jobs(id, ingested_at) AS (VALUES ${jobKeys})
    SELECT r.id, job.id AS job_id, job.ingested_at::text AS ingested_at
    FROM recent_jobs job
    JOIN result_attempts attempt ON attempt.sim_job_id = job.id
    JOIN results r ON r.id = attempt.result_id
      AND r.current_result_attempt_id = attempt.id
    JOIN result_classifications classification ON classification.result_attempt_id = attempt.id
    WHERE attempt.status = 'done' AND attempt.source = 'solved'
      AND classification.state IN ('accepted', 'needs_urans')
      AND NOT EXISTS (SELECT 1 FROM result_media_repairs repair WHERE repair.result_id = r.id)
      ${after?.resultId ? sql`AND (job.ingested_at, job.id, r.id) < (
        ${after.ingestedAt}::timestamptz, ${after.jobId}::uuid, ${after.resultId}::uuid
      )` : sql``}
    ORDER BY job.ingested_at DESC, job.id DESC, r.id DESC
    LIMIT ${pageLimit}
  `)) as unknown as Array<{ id: string; job_id: string; ingested_at: string }> : [];
  const last = rows[rows.length - 1];
  const lastJob = jobs[jobs.length - 1];
  return {
    resultIds: rows.map((row) => row.id),
    next: refreshHead ? cursor.after
      : rows.length === pageLimit && last
        ? { ingestedAt: last.ingested_at, jobId: last.job_id, resultId: last.id }
        : jobs.length === MAX_RECENT_MEDIA_DISCOVERY_JOBS && lastJob
          ? { ingestedAt: lastJob.ingested_at, jobId: lastJob.id }
          : undefined,
    checkHeadNext: Boolean(after),
  };
}

interface ResultMediaRepairScanPage {
  resultIds: string[];
  throughResultId?: string;
}

async function readResultMediaRepairScanPage(
  db: DB,
  source: SQL,
  cursor: ResultMediaRepairDiscoveryCursor,
  limit: number,
): Promise<ResultMediaRepairScanPage> {
  let throughResultId = cursor.throughResultId;
  if (!throughResultId) {
    const boundary = (await db.execute(sql`
      SELECT id FROM (${source}) scan ORDER BY id DESC LIMIT 1
    `)) as unknown as Array<{ id: string }>;
    throughResultId = boundary[0]?.id;
  }
  const keys = throughResultId
    ? ((await db.execute(sql`
        SELECT id FROM (${source}) scan
        WHERE id <= ${throughResultId}::uuid
          ${cursor.afterResultId ? sql`AND id > ${cursor.afterResultId}::uuid` : sql``}
        ORDER BY id LIMIT ${Math.min(limit, MAX_MEDIA_DISCOVERY_PAGE_RESULTS)}
      `)) as unknown as Array<{ id: string }>)
    : [];
  return { resultIds: keys.map((row) => row.id), throughResultId };
}

function advanceResultMediaRepairScan(
  cursor: ResultMediaRepairDiscoveryCursor,
  page: ResultMediaRepairScanPage,
): void {
  const lastId = page.resultIds[page.resultIds.length - 1];
  if (!lastId || lastId === page.throughResultId) {
    delete cursor.afterResultId;
    delete cursor.throughResultId;
  } else {
    cursor.afterResultId = lastId;
    cursor.throughResultId = page.throughResultId;
  }
}

/**
 * Discover coefficient-complete preliminary/unsteady results whose default
 * media is not complete for every evidence-backed field. Existing extents are
 * the evidence-backed field inventory; no extents is itself incomplete and
 * forces a fresh extent computation.
 *
 * Repeated scans do nothing. A changed engine job/case/manifest signature
 * reopens the obligation with a fresh bounded attempt budget; a completed row
 * whose media was later removed also reopens. A blocked row with unchanged
 * evidence stays blocked instead of forming an infinite retry loop.
 */
export async function discoverMissingResultMediaRepairs(
  db: DB,
  opts: {
    limit?: number;
    now?: Date;
    resultId?: string;
    airfoilId?: string;
    cursor?: ResultMediaRepairDiscoveryCursor;
    /** Independent recent-job lane; explicit resultId keeps exact discovery. */
    recentCursor?: RecentlyIngestedResultMediaRepairCursor;
  } = {},
): Promise<number> {
  const limit = Math.max(1, Math.min(opts.limit ?? 100, 1_000));
  const now = opts.now ?? new Date();
  const nowIso = now.toISOString();
  // Select stable keys before any attempt, manifest or media predicates. The
  // repair_source CTE contains volatile lease checks and is materialized by
  // PostgreSQL: a LIMIT after it otherwise repeats the entire catalog scan.
  // Exact operator scopes retain their existing selection/limit semantics.
  const recentCursor = opts.resultId ? undefined : opts.recentCursor;
  const recentPage = recentCursor
    ? await readRecentlyIngestedResultMediaRepairPage(
        db, recentCursor, limit, now, opts.airfoilId,
      )
    : undefined;
  const cursor = opts.resultId || recentCursor ? undefined : opts.cursor;
  const page = cursor ? await readResultMediaRepairScanPage(db, sql`
    SELECT id FROM results
    WHERE true ${opts.airfoilId ? sql`AND airfoil_id = ${opts.airfoilId}::uuid` : sql``}
  `, cursor, limit) : undefined;
  const pageIds = recentPage?.resultIds ?? page?.resultIds;
  if (pageIds?.length === 0) {
    if (cursor && page) advanceResultMediaRepairScan(cursor, page);
    if (recentCursor && recentPage) {
      if (recentPage.next) {
        recentCursor.after = recentPage.next;
        recentCursor.checkHeadNext = recentPage.checkHeadNext;
      } else {
        delete recentCursor.after;
        delete recentCursor.checkHeadNext;
      }
    }
    return 0;
  }
  const pageKeys = sql.join((pageIds ?? []).map((id) => sql`${id}::uuid`), sql`, `);
  // Once an exact remote generation has been accepted by the authoritative
  // hub, output recovery belongs to that hub's generation-pinned GCS archive.
  // The remote node may already have reclaimed its local archive after the
  // signed acknowledgement, so retaining or retrying a local repair would be
  // both impossible and misleading. Running claims are left token-fenced; a
  // later pass retires them after they settle or their lease is healed.
  await db.execute(sql`
    DELETE FROM result_media_repairs repair
    USING sync_remote_result_deliveries delivery
    WHERE delivery.result_id = repair.result_id
      AND NOT retired_fast_v2_scratch_contains('results',repair.result_id::text)
      AND delivery.result_attempt_id = repair.result_attempt_id
      AND delivery.state IN ('delivered', 'superseded')
      AND repair.state <> 'running'
      AND repair.selected_recovery_receipt_id IS NULL
      ${pageIds ? sql`AND repair.result_id IN (${pageKeys})` : sql``}
      ${opts.resultId ? sql`AND repair.result_id = ${opts.resultId}::uuid` : sql``}
      ${opts.airfoilId ? sql`AND EXISTS (
        SELECT 1 FROM results r WHERE r.id = repair.result_id AND r.airfoil_id = ${opts.airfoilId}::uuid
      )` : sql``}
  `);
  const rows = (await db.execute(sql`
    WITH ${pageIds ? sql`discovery_page AS MATERIALIZED (
      SELECT unnest(ARRAY[${pageKeys}]::uuid[]) AS id
    ),` : sql``} repair_source AS (
      SELECT
        r.id AS result_id,
        candidate.id AS result_attempt_id,
        candidate.classification_state = 'accepted' AND r.current_result_attempt_id IS NULL AS unfinished_accepted,
        candidate.classification_state = 'accepted' AND candidate.regime = 'rans'
          AND r.current_result_attempt_id IS NULL AS initial_steady_recovery,
        COALESCE(candidate."solvedAt", candidate."createdAt") AS evidence_at,
        CASE
          WHEN producing_job.id IS NULL THEN true
          WHEN producing_job.campaign_id IS NOT NULL THEN false
          WHEN producing_job.request_payload ? 'verifyQueueItemId' THEN COALESCE((
            SELECT verify_item.background_owner
            FROM sim_urans_verify_queue verify_item
            WHERE verify_item.id::text = producing_job.request_payload ->> 'verifyQueueItemId'
          ), false)
          WHEN producing_job.request_payload ? 'uransRequestId' THEN COALESCE((
            SELECT request_item.background_owner
            FROM sim_urans_requests request_item
            WHERE request_item.id::text = producing_job.request_payload ->> 'uransRequestId'
          ), false)
          ELSE true
        END AS background_owner,
        concat_ws(':',
          COALESCE(candidate.engine_job_id, ''),
          COALESCE(candidate.engine_case_slug, ''),
          manifest.sha256
        ) AS evidence_signature
      FROM ${pageIds ? sql`discovery_page page JOIN results r ON r.id = page.id` : sql`results r`}
      JOIN LATERAL (
        SELECT
          attempt.*,
          classification.state AS classification_state,
          EXISTS (
            SELECT 1
            FROM sim_urans_verify_queue verify_item
            WHERE verify_item.latest_result_attempt_id = attempt.id
              AND verify_item.precalc_result_id = r.id
              AND verify_item.state = 'pending'
              AND verify_item.last_outcome = 'media_repair_pending'
          ) AS final_media_repair_owner
        FROM result_attempts attempt
        LEFT JOIN result_classifications classification
          ON classification.result_attempt_id = attempt.id
        WHERE attempt.result_id = r.id
          AND attempt.status = 'done'
          AND attempt.source = 'solved'
          ${recentCursor ? sql`AND attempt.id = r.current_result_attempt_id
            AND classification.state IN ('accepted', 'needs_urans')
            AND NOT EXISTS (SELECT 1 FROM result_media_repairs repair WHERE repair.result_id = r.id)
          ` : sql``}
          AND (
            attempt.id = r.current_result_attempt_id
            OR (
              classification.state = 'rejected'
              AND classification.reasons = ARRAY['missing-urans-video']::text[]
              AND (
                r.current_result_attempt_id IS NULL
                OR EXISTS (
                  SELECT 1
                  FROM sim_urans_verify_queue verify_item
                  WHERE verify_item.latest_result_attempt_id = attempt.id
                    AND verify_item.precalc_result_id = r.id
                    AND verify_item.state = 'pending'
                    AND verify_item.last_outcome = 'media_repair_pending'
                )
              )
            )
            OR (
              -- The first steady repair has no preceding failed video repair.
              -- It is output recovery for an exact, stopped current precise cell.
              classification.state = 'accepted' AND attempt.regime = 'rans'
              AND attempt.evidence_payload->>'fidelity' = 'rans'
              AND attempt.valid_for_polar AND attempt.converged
              AND attempt.unsteady IS NOT TRUE AND attempt.stalled IS NOT TRUE
              AND r.status = 'pending' AND r.current_result_attempt_id IS NULL AND r.sim_job_id IS NULL
              AND attempt.airfoil_id = r.airfoil_id AND attempt.aoa_deg = r.aoa_deg
              AND attempt.simulation_preset_revision_id = r.simulation_preset_revision_id
              AND NOT EXISTS (SELECT FROM result_attempts newer WHERE newer.result_id = r.id
                AND (newer."createdAt", newer.id) > (attempt."createdAt", attempt.id))
              AND NOT EXISTS (SELECT FROM result_review_verdicts review WHERE review.result_id = r.id
                AND review."revokedAt" IS NULL AND review.verdict IN ('exclude', 'defer'))
              AND ${exactValidSolverManifestSql(sql`r.id`, sql`attempt.id`)}
              AND EXISTS (
                SELECT FROM progressive_cfd_evidence evidence
                JOIN progressive_cfd_attempts original ON original.token = evidence.attempt_token
                  AND original.sim_job_id = attempt.sim_job_id AND original.outcome = 'failed'
                  AND original.finished_at IS NOT NULL
                JOIN progressive_cfd_units unit ON unit.id = original.unit_id
                JOIN progressive_work work ON work.id = unit.work_id
                JOIN progressive_generations generation ON generation.id = work.generation_id
                JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
                JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
                  AND campaign.current_plan_revision_id = generation.plan_revision_id
                JOIN progressive_generation_targets scope ON scope.generation_id = generation.id AND scope.target_id = work.target_id
                JOIN polar_analysis_targets target ON target.id = work.target_id AND target.airfoil_id = attempt.airfoil_id
                JOIN progressive_cfd_execution_recipes recipe ON recipe.id = original.execution_recipe_id
                  AND recipe.source_revision_id = scope.revision_id
                  AND recipe.execution_revision_id = attempt.simulation_preset_revision_id AND recipe.recipe = unit.recipe
                JOIN sim_jobs producer ON producer.id = original.sim_job_id AND producer.engine_job_id = attempt.engine_job_id
                  AND producer.campaign_id = campaign.id AND producer.airfoil_id = attempt.airfoil_id
                  AND producer.simulation_preset_revision_id = recipe.execution_revision_id
                JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = producer.id
                  AND stopped.engine_job_id = producer.engine_job_id AND stopped.epoch_id = epoch.id
                JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id = producer.id
                JOIN registered_remote_solvers sender ON sender.id = dispatch.solver_id AND sender.revoked_at IS NULL
                JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
                  AND promise.registered_solver_id = sender.id AND promise.status <> 'active'
                JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id = producer.id
                  AND receipt.result_attempt_id = attempt.id AND NOT receipt.storage_only
                JOIN solver_evidence_archives archive ON archive.result_id = r.id
                  AND archive.result_attempt_id = attempt.id AND archive.state = 'current'
                JOIN solver_evidence_blobs blob ON blob.id = archive.blob_id AND blob."verifiedAt" IS NOT NULL
                JOIN solver_evidence_artifacts bundle ON bundle.id = archive.source_artifact_id
                  AND bundle.result_id = r.id AND bundle.result_attempt_id = attempt.id
                  AND bundle.kind IN ('engine_bundle', 'openfoam_bundle')
                  AND bundle.airfoil_id = attempt.airfoil_id
                  AND bundle.sim_job_id IS NOT DISTINCT FROM attempt.sim_job_id
                  AND bundle.engine_job_id IS NOT DISTINCT FROM attempt.engine_job_id
                  AND bundle.engine_case_slug IS NOT DISTINCT FROM attempt.engine_case_slug
                  AND bundle.aoa_deg IS NOT DISTINCT FROM attempt.aoa_deg
                JOIN solver_evidence_artifacts manifest ON manifest.result_id = r.id
                  AND manifest.result_attempt_id = attempt.id AND manifest.kind = 'manifest'
                  AND bundle.metadata ->> 'manifestSha256' = manifest.sha256
                  AND bundle.metadata ->> 'manifestByteSize' = manifest.byte_size::text
                JOIN solver_evidence_artifact_members member ON member.archive_id = archive.id
                  AND member.artifact_id = manifest.id AND member.member_path = 'evidence_manifest.json'
                WHERE evidence.result_attempt_id = attempt.id AND work.stage = 3
                  AND work.state IN ('pending', 'gap') AND ${effectiveProgressiveStageSql()} = 3
                  AND generation.status = 'active' AND NOT generation.benchmark_only
                  AND campaign.status IN ('active', 'attention', 'paused')
                  AND unit.aoa_deg = attempt.aoa_deg AND attempt.aoa_deg = ANY(scope.angles)
                  AND (unit.state = 'gap' OR ${unclaimedPreciseCompletionRetrySql("original")})
                  AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
                  AND producer.status IN ('done', 'failed', 'cancelled') AND producer."ingestedAt" IS NOT NULL
                  AND (producer.ingest_lease_expires_at <= clock_timestamp()
                    OR (producer.ingest_lease_token IS NULL AND producer.ingest_lease_expires_at IS NULL))
                  AND producer.request_payload->'progressive' = dispatch.envelope->'scope'
                  AND producer.request_payload->'engineRequest' = dispatch.envelope->'request'
                  AND producer.request_payload#>>'{engineRequest,solver,flow_solver_family}' = recipe.recipe#>>'{selection,solver}'
                  AND coalesce(producer.request_payload#>'{engineRequest,solver,force_transient}', 'false'::jsonb) = 'false'::jsonb
                  AND NOT EXISTS (SELECT FROM progressive_cfd_attempts newer WHERE newer.unit_id = unit.id
                    AND (newer.started_at, newer.token) > (original.started_at, original.token))
                  AND NOT EXISTS (SELECT FROM progressive_cfd_units owned JOIN progressive_work owned_work ON owned_work.id = owned.work_id
                    WHERE owned_work.target_id = work.target_id AND owned.aoa_deg = unit.aoa_deg
                      AND (owned.lease_token IS NOT NULL OR owned.lease_owner IS NOT NULL OR owned.lease_until IS NOT NULL
                        OR EXISTS (SELECT FROM progressive_cfd_attempts live WHERE live.unit_id = owned.id AND live.outcome = 'running')))
                  AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans plan WHERE plan.unit_id = unit.id)
                  AND NOT EXISTS (SELECT FROM sync_sweep_promise_points point JOIN sync_sweep_promises promised ON promised.id = point.promise_id
                    WHERE point.airfoil_id = r.airfoil_id AND point.simulation_preset_revision_id = r.simulation_preset_revision_id
                      AND point.aoa_deg = r.aoa_deg AND point.status = 'active' AND promised.status = 'active'
                      AND promised."expiresAt" > clock_timestamp())
                  AND NOT EXISTS (SELECT FROM sim_precalc_obligations obligation WHERE obligation.airfoil_id = r.airfoil_id
                    AND obligation.revision_id = r.simulation_preset_revision_id AND obligation.aoa_deg = r.aoa_deg
                    AND obligation.state IN ('pending', 'running', 'blocked'))
              )
            )
            OR (
              classification.state = 'accepted'
              AND r.status = 'pending' AND r.current_result_attempt_id IS NULL AND r.sim_job_id IS NULL
              AND attempt.airfoil_id = r.airfoil_id
              AND attempt.simulation_preset_revision_id = r.simulation_preset_revision_id
              AND attempt.valid_for_polar AND attempt.converged AND attempt.unsteady
              AND attempt.regime = 'urans' AND attempt.evidence_payload ->> 'fidelity' = 'urans_full'
              AND NOT EXISTS (
                SELECT 1 FROM result_attempts newer WHERE newer.result_id = r.id
                  AND (newer."createdAt", newer.id) > (attempt."createdAt", attempt.id)
              )
              AND NOT EXISTS (
                SELECT 1 FROM result_review_verdicts review WHERE review.result_id = r.id
                  AND review."revokedAt" IS NULL AND review.verdict IN ('exclude', 'defer')
              )
              AND ${exactValidSolverManifestSql(sql`r.id`, sql`attempt.id`)}
              AND EXISTS (
                SELECT 1 FROM result_media_repairs unfinished
                JOIN sim_jobs producer ON producer.id = attempt.sim_job_id
                JOIN solver_evidence_artifacts manifest ON manifest.result_id = r.id
                  AND manifest.result_attempt_id = attempt.id AND manifest.kind = 'manifest'
                JOIN solver_evidence_archives archive ON archive.result_id = r.id
                  AND archive.result_attempt_id = attempt.id AND archive.state = 'current'
                JOIN solver_evidence_blobs blob ON blob.id = archive.blob_id AND blob."verifiedAt" IS NOT NULL
                JOIN solver_evidence_artifacts bundle ON bundle.id = archive.source_artifact_id
                  AND bundle.result_id = r.id AND bundle.result_attempt_id = attempt.id
                  AND bundle.kind IN ('engine_bundle', 'openfoam_bundle')
                  AND bundle.airfoil_id = attempt.airfoil_id
                  AND bundle.sim_job_id IS NOT DISTINCT FROM attempt.sim_job_id
                  AND bundle.engine_job_id IS NOT DISTINCT FROM attempt.engine_job_id
                  AND bundle.engine_case_slug IS NOT DISTINCT FROM attempt.engine_case_slug
                  AND bundle.aoa_deg IS NOT DISTINCT FROM attempt.aoa_deg
                  AND bundle.metadata ->> 'manifestSha256' = manifest.sha256
                  AND bundle.metadata ->> 'manifestByteSize' = manifest.byte_size::text
                JOIN solver_evidence_artifact_members member ON member.artifact_id = manifest.id
                  AND member.archive_id = archive.id AND member.member_path = 'evidence_manifest.json'
                WHERE unfinished.result_id = r.id AND unfinished.result_attempt_id = attempt.id
                  AND unfinished.state = 'done' AND unfinished.downstream_finalized_at IS NULL
                  AND unfinished.claim_token IS NULL AND unfinished.claim_expires_at IS NULL
                  AND unfinished.evidence_signature = concat_ws(':', attempt.engine_job_id, attempt.engine_case_slug, manifest.sha256)
                  AND producer.status IN ('done', 'failed', 'cancelled') AND producer."ingestedAt" IS NOT NULL
                  AND (producer.ingest_lease_expires_at <= clock_timestamp()
                    OR (producer.ingest_lease_token IS NULL AND producer.ingest_lease_expires_at IS NULL))
              )
              AND EXISTS (
                SELECT 1 FROM progressive_cfd_evidence evidence
                JOIN progressive_cfd_attempts original ON original.token = evidence.attempt_token
                  AND original.sim_job_id = attempt.sim_job_id
                JOIN progressive_cfd_units unit ON unit.id = original.unit_id
                JOIN progressive_work work ON work.id = unit.work_id
                JOIN progressive_generations generation ON generation.id = work.generation_id
                JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
                JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
                  AND campaign.current_plan_revision_id = generation.plan_revision_id
                WHERE evidence.result_attempt_id = attempt.id AND original.outcome = 'failed'
                  AND work.stage = 3 AND work.state IN ('pending', 'gap') AND ${effectiveProgressiveStageSql()} = 3
                  AND generation.status = 'active' AND NOT generation.benchmark_only
                  AND campaign.status IN ('active', 'attention', 'paused')
                  AND unit.aoa_deg = attempt.aoa_deg
                  AND (unit.state = 'gap' OR ${unclaimedPreciseCompletionRetrySql("original")}) AND unit.lease_token IS NULL
                  AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
                  AND NOT EXISTS (
                    SELECT 1 FROM progressive_cfd_attempts newer WHERE newer.unit_id = unit.id
                      AND (newer.started_at, newer.token) > (original.started_at, original.token)
                  )
                  AND NOT EXISTS (
                    SELECT 1 FROM progressive_cfd_attempts live
                    JOIN progressive_cfd_units live_unit ON live_unit.id = live.unit_id
                    JOIN progressive_work live_work ON live_work.id = live_unit.work_id
                    WHERE live_work.generation_id = work.generation_id AND live_work.target_id = work.target_id
                      AND live_unit.aoa_deg = unit.aoa_deg AND live.outcome = 'running'
                  )
              )
            )
          )
        ORDER BY
          (
            EXISTS (
              SELECT 1
              FROM sim_urans_verify_queue verify_item
              WHERE verify_item.latest_result_attempt_id = attempt.id
                AND verify_item.precalc_result_id = r.id
                AND verify_item.state = 'pending'
                AND verify_item.last_outcome = 'media_repair_pending'
            )
          ) DESC,
          (attempt.id = r.current_result_attempt_id) DESC,
          CASE attempt.evidence_payload ->> 'fidelity'
            WHEN 'urans_full' THEN 3
            WHEN 'urans_precalc' THEN 2
            WHEN 'rans' THEN 1
            ELSE 0
          END DESC,
          COALESCE(attempt."solvedAt", attempt."createdAt") DESC,
          attempt.id DESC
        LIMIT 1
      ) candidate ON true
      JOIN LATERAL (
        SELECT min(artifact.sha256) AS sha256
        FROM solver_evidence_artifacts artifact
        WHERE artifact.result_id = r.id
          AND artifact.result_attempt_id = candidate.id
          AND artifact.kind = 'manifest'
        HAVING count(*) = 1
          AND bool_and(
            artifact.airfoil_id = candidate.airfoil_id
            AND artifact.sim_job_id IS NOT DISTINCT FROM candidate.sim_job_id
            AND artifact.engine_job_id IS NOT DISTINCT FROM candidate.engine_job_id
            AND artifact.engine_case_slug IS NOT DISTINCT FROM candidate.engine_case_slug
            AND artifact.aoa_deg IS NOT DISTINCT FROM candidate.aoa_deg
            AND artifact.sha256 ~ '^[0-9a-fA-F]{64}$'
            AND artifact.byte_size > 0
            AND length(trim(artifact.storage_key)) > 0
            AND length(trim(artifact.mime_type)) > 0
          )
      ) manifest ON true
      LEFT JOIN sim_jobs producing_job ON producing_job.id = candidate.sim_job_id
      WHERE r.simulation_preset_revision_id IS NOT NULL
        ${recentCursor ? sql`AND producing_job."ingestedAt" IS NOT NULL
          AND (producing_job.ingest_lease_expires_at <= clock_timestamp()
            OR (producing_job.ingest_lease_token IS NULL AND producing_job.ingest_lease_expires_at IS NULL))
          AND ${exactValidSolverManifestSql(sql`r.id`, sql`candidate.id`)}
          AND EXISTS (
            SELECT 1 FROM solver_evidence_archives archive
            JOIN solver_evidence_blobs blob ON blob.id = archive.blob_id AND blob."verifiedAt" IS NOT NULL
            JOIN solver_evidence_artifacts bundle ON bundle.id = archive.source_artifact_id
              AND bundle.result_id = r.id AND bundle.result_attempt_id = candidate.id
              AND bundle.kind IN ('engine_bundle', 'openfoam_bundle')
              AND bundle.airfoil_id = candidate.airfoil_id
              AND bundle.sim_job_id IS NOT DISTINCT FROM candidate.sim_job_id
              AND bundle.engine_job_id IS NOT DISTINCT FROM candidate.engine_job_id
              AND bundle.engine_case_slug IS NOT DISTINCT FROM candidate.engine_case_slug
              AND bundle.aoa_deg IS NOT DISTINCT FROM candidate.aoa_deg
            JOIN solver_evidence_artifact_members member ON member.archive_id = archive.id
              AND member.member_path = 'evidence_manifest.json'
            JOIN solver_evidence_artifacts archived_manifest ON archived_manifest.id = member.artifact_id
              AND archived_manifest.result_id = r.id AND archived_manifest.result_attempt_id = candidate.id
              AND archived_manifest.kind = 'manifest' AND archived_manifest.sha256 = manifest.sha256
              AND bundle.metadata ->> 'manifestSha256' = archived_manifest.sha256
              AND bundle.metadata ->> 'manifestByteSize' = archived_manifest.byte_size::text
            WHERE archive.result_id = r.id AND archive.result_attempt_id = candidate.id AND archive.state = 'current'
          )
        ` : sql``}
        AND NOT EXISTS (
          SELECT 1
          FROM sync_remote_result_deliveries delivered_generation
          WHERE delivered_generation.result_id = r.id
            AND delivered_generation.result_attempt_id = candidate.id
            AND delivered_generation.state IN ('delivered', 'superseded')
        )
        -- Default-media rendering is output work, not part of the active
        -- solver march. Hold it until the producing job is terminal so one
        -- expensive render cannot stall partial-evidence scheduling.
        AND (
          producing_job.id IS NULL
          OR producing_job.status IN ('done', 'failed', 'cancelled')
        )
        AND (${opts.resultId ?? null}::uuid IS NULL OR r.id = ${opts.resultId ?? null}::uuid)
        AND (${opts.airfoilId ?? null}::uuid IS NULL OR r.airfoil_id = ${opts.airfoilId ?? null}::uuid)
        AND (
          candidate.final_media_repair_owner
          OR
          NOT EXISTS (
            SELECT 1 FROM result_field_extents extent
            WHERE extent.result_id = r.id
              AND extent.result_attempt_id = candidate.id
              AND extent.render_profile_key = 'default:v1:zoom2'
              AND extent.evidence_sha256 = manifest.sha256
          )
          OR EXISTS (
            SELECT 1
            FROM result_field_extents extent
            WHERE extent.result_id = r.id
              AND extent.result_attempt_id = candidate.id
              AND extent.render_profile_key = 'default:v1:zoom2'
              AND extent.evidence_sha256 = manifest.sha256
              AND (
                NOT EXISTS (
                  SELECT 1 FROM result_media media
                  WHERE media.result_id = r.id
                    AND media.result_attempt_id = candidate.id
                    AND media.field = extent.field
                    AND media.kind = 'image'
                    AND media.role = 'instantaneous'
                    AND media.render_profile_key = 'default:v1:zoom2'
                    AND media.evidence_sha256 = manifest.sha256
                    AND media.sha256 ~ '^[0-9a-fA-F]{64}$'
                    AND media.byte_size > 0
                    AND media.color_scale_id = (
                      SELECT scale.id FROM field_color_scales scale
                      WHERE scale.airfoil_id = extent.airfoil_id
                        AND scale.simulation_preset_revision_id = extent.simulation_preset_revision_id
                        AND scale.field = extent.field
                        AND scale.render_profile_key = extent.render_profile_key
                        AND scale.active = true
                      LIMIT 1
                    )
                    AND media.storage_key <> ''
                    AND media.mime_type LIKE 'image/%'
                    AND ${mediaStorageSourceAvailable}
                )
                OR (
                  candidate.unsteady = true
                  AND (
                    NOT EXISTS (
                      SELECT 1 FROM result_media media
                      WHERE media.result_id = r.id
                        AND media.result_attempt_id = candidate.id
                        AND media.field = extent.field
                        AND media.kind = 'image'
                        AND media.role = 'mean'
                        AND media.render_profile_key = 'default:v1:zoom2'
                        AND media.evidence_sha256 = manifest.sha256
                        AND media.sha256 ~ '^[0-9a-fA-F]{64}$'
                        AND media.byte_size > 0
                        AND media.color_scale_id = (
                          SELECT scale.id FROM field_color_scales scale
                          WHERE scale.airfoil_id = extent.airfoil_id
                            AND scale.simulation_preset_revision_id = extent.simulation_preset_revision_id
                            AND scale.field = extent.field
                            AND scale.render_profile_key = extent.render_profile_key
                            AND scale.active = true
                          LIMIT 1
                        )
                        AND media.storage_key <> ''
                        AND media.mime_type LIKE 'image/%'
                        AND ${mediaStorageSourceAvailable}
                    )
                    OR NOT EXISTS (
                      SELECT 1 FROM result_media media
                      WHERE media.result_id = r.id
                        AND media.result_attempt_id = candidate.id
                        AND media.field = extent.field
                        AND media.kind = 'video'
                        AND media.role = 'instantaneous'
                        AND media.render_profile_key = 'default:v1:zoom2'
                        AND media.evidence_sha256 = manifest.sha256
                        AND media.sha256 ~ '^[0-9a-fA-F]{64}$'
                        AND media.byte_size > 0
                        AND media.color_scale_id = (
                          SELECT scale.id FROM field_color_scales scale
                          WHERE scale.airfoil_id = extent.airfoil_id
                            AND scale.simulation_preset_revision_id = extent.simulation_preset_revision_id
                            AND scale.field = extent.field
                            AND scale.render_profile_key = extent.render_profile_key
                            AND scale.active = true
                          LIMIT 1
                        )
                        AND media.storage_key <> ''
                        AND media.mime_type LIKE 'video/%'
                        AND ${mediaStorageSourceAvailable}
                    )
                  )
                )
              )
          )
        )
    ), candidate AS (
      SELECT repair_source.*, locked_repair.id AS locked_repair_id
      FROM repair_source
      LEFT JOIN result_media_repairs existing
        ON existing.result_id = repair_source.result_id
      LEFT JOIN LATERAL (
        SELECT current_repair.id FROM results current_cell
        JOIN result_media_repairs current_repair ON current_repair.result_id = current_cell.id
        WHERE repair_source.unfinished_accepted AND current_cell.id = repair_source.result_id
          AND current_cell.status = 'pending' AND current_cell.current_result_attempt_id IS NULL
          AND current_cell.sim_job_id IS NULL AND current_repair.id = existing.id
          AND current_repair.result_attempt_id = repair_source.result_attempt_id
          AND current_repair.evidence_signature = repair_source.evidence_signature
          AND current_repair.state = 'done' AND current_repair.downstream_finalized_at IS NULL
          AND current_repair.claim_token IS NULL AND current_repair.claim_expires_at IS NULL
        FOR UPDATE OF current_cell, current_repair SKIP LOCKED
      ) locked_repair ON true
      LEFT JOIN LATERAL (
        SELECT current_cell.id FROM results current_cell
        WHERE repair_source.initial_steady_recovery AND existing.id IS NULL
          AND current_cell.id = repair_source.result_id AND current_cell.status = 'pending'
          AND current_cell.current_result_attempt_id IS NULL AND current_cell.sim_job_id IS NULL
        FOR UPDATE OF current_cell SKIP LOCKED
      ) locked_initial ON true
      WHERE NOT retired_fast_v2_scratch_contains('results',repair_source.result_id::text)
        AND (existing.id IS NULL
         OR existing.result_attempt_id IS DISTINCT FROM repair_source.result_attempt_id
         OR existing.evidence_signature IS DISTINCT FROM repair_source.evidence_signature
         OR existing.state = 'done'
         OR (existing.background_owner = false AND repair_source.background_owner))
        AND (repair_source.unfinished_accepted IS NOT TRUE OR locked_repair.id IS NOT NULL OR locked_initial.id IS NOT NULL)
      ORDER BY repair_source.evidence_at, repair_source.result_id
      LIMIT ${limit}
    )
    INSERT INTO result_media_repairs (
      result_id, result_attempt_id, state, evidence_signature, background_owner, attempt_count, max_attempts,
      next_attempt_at, last_error, claim_token, claimed_at, claim_expires_at, completed_at,
      downstream_finalized_at, "updatedAt"
    )
    SELECT candidate.result_id, candidate.result_attempt_id, 'pending', candidate.evidence_signature,
           candidate.background_owner, 0, ${MAX_RESULT_MEDIA_REPAIR_ATTEMPTS}, ${nowIso}::timestamptz, NULL, NULL, NULL, NULL,
           NULL, NULL, ${nowIso}::timestamptz
    FROM candidate
    ON CONFLICT (result_id) DO UPDATE SET
      selected_recovery_receipt_id = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
        THEN NULL ELSE result_media_repairs.selected_recovery_receipt_id END,
      result_attempt_id = EXCLUDED.result_attempt_id,
      state = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
                         OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
                         OR result_media_repairs.state = 'done'
                   THEN 'pending' ELSE result_media_repairs.state END,
      evidence_signature = EXCLUDED.evidence_signature,
      background_owner = result_media_repairs.background_owner OR EXCLUDED.background_owner,
      attempt_count = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
                                OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
                                OR result_media_repairs.state = 'done'
                           THEN 0 ELSE result_media_repairs.attempt_count END,
      max_attempts = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
                               OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
                               OR result_media_repairs.state = 'done'
                          THEN ${MAX_RESULT_MEDIA_REPAIR_ATTEMPTS} ELSE result_media_repairs.max_attempts END,
      claim_token = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
                              OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
                              OR result_media_repairs.state = 'done'
                         THEN NULL ELSE result_media_repairs.claim_token END,
      claimed_at = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
                             OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
                             OR result_media_repairs.state = 'done'
                        THEN NULL ELSE result_media_repairs.claimed_at END,
      claim_expires_at = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
                                   OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
                                   OR result_media_repairs.state = 'done'
                              THEN NULL ELSE result_media_repairs.claim_expires_at END,
      next_attempt_at = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
                                  OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
                                  OR result_media_repairs.state = 'done'
                             THEN ${nowIso}::timestamptz ELSE result_media_repairs.next_attempt_at END,
      last_error = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
                             OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
                             OR result_media_repairs.state = 'done'
                        THEN NULL ELSE result_media_repairs.last_error END,
      completed_at = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
                               OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
                               OR result_media_repairs.state = 'done'
                          THEN NULL ELSE result_media_repairs.completed_at END,
      downstream_finalized_at = CASE WHEN result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
                                          OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
                                          OR result_media_repairs.state = 'done'
                                     THEN NULL ELSE result_media_repairs.downstream_finalized_at END,
      "updatedAt" = ${nowIso}::timestamptz
    -- Fresh discovery never reopens an existing owner, including a concurrent
    -- insert after page selection. Catalog/exact discovery retains that duty.
    WHERE ${!recentCursor}
      AND (result_media_repairs.selected_recovery_receipt_id IS NULL OR (
      result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
      AND result_media_repairs.state<>'running' AND result_media_repairs.claim_token IS NULL
      AND result_media_repairs.claim_expires_at IS NULL))
      AND (result_media_repairs.result_attempt_id IS DISTINCT FROM EXCLUDED.result_attempt_id
       OR result_media_repairs.evidence_signature IS DISTINCT FROM EXCLUDED.evidence_signature
       OR result_media_repairs.state = 'done'
       OR (result_media_repairs.background_owner = false AND EXCLUDED.background_owner))
      AND EXISTS (
        SELECT 1 FROM candidate WHERE candidate.result_id = EXCLUDED.result_id
          AND (candidate.unfinished_accepted IS NOT TRUE OR (
            result_media_repairs.id = candidate.locked_repair_id
            AND result_media_repairs.result_attempt_id = candidate.result_attempt_id
            AND result_media_repairs.evidence_signature = candidate.evidence_signature
            AND result_media_repairs.state = 'done' AND result_media_repairs.downstream_finalized_at IS NULL
            AND result_media_repairs.claim_token IS NULL AND result_media_repairs.claim_expires_at IS NULL
          ))
      )
    RETURNING id
  `)) as unknown as Array<{ id: string }>;
  if (cursor && page) {
    // Advance on scanned keys, including empty/blocked prefixes, only after
    // successful discovery. At most one candidate exists per result and the
    // page is no larger than the output limit, so no page tail is discarded.
    advanceResultMediaRepairScan(cursor, page);
  }
  if (recentCursor && recentPage) {
    // Advance on scanned keys even if archive/media eligibility rejected the
    // whole page. Existing repair rows and ordinary scan positions are untouched.
    if (recentPage.next) {
      recentCursor.after = recentPage.next;
      recentCursor.checkHeadNext = recentPage.checkHeadNext;
    } else {
      delete recentCursor.after;
      delete recentCursor.checkHeadNext;
    }
  }
  return rows.length;
}

/** One atomic claim; safe across multiple sweeper instances. */
export async function claimNextResultMediaRepair(
  db: DB,
  opts: {
    now?: Date;
    leaseMs?: number;
    resultId?: string;
    resultIds?: string[];
    preferNewestLive?: boolean;
    preferUnavailable?: boolean;
  } = {},
): Promise<ResultMediaRepair | null> {
  if (opts.resultId && opts.resultIds) {
    throw new Error(
      "media repair claim accepts resultId or resultIds, not both",
    );
  }
  if (opts.resultIds?.length === 0) return null;
  const resultFilter = opts.resultIds
    ? sql`repair.result_id = ANY(${sql`ARRAY[${sql.join(
        opts.resultIds.map((id) => sql`${id}::uuid`),
        sql`, `,
      )}]`})`
    : sql`true`;
  const now = opts.now ?? new Date();
  const leaseMs = Math.max(
    30_000,
    opts.leaseMs ?? RESULT_MEDIA_REPAIR_LEASE_MS,
  );
  const expires = new Date(now.getTime() + leaseMs);
  const nowIso = now.toISOString();
  const expiresIso = expires.toISOString();
  const rows = (await db.execute(sql`
    WITH candidate AS (
      SELECT repair.id
      FROM result_media_repairs repair
      JOIN result_attempts attempt ON attempt.id = repair.result_attempt_id
      JOIN results repair_result ON repair_result.id = repair.result_id
      LEFT JOIN sim_jobs producing_job ON producing_job.id = attempt.sim_job_id
      LEFT JOIN LATERAL (
        SELECT max(campaign.priority)::int AS priority
        FROM sim_campaign_points point
        JOIN sim_campaigns campaign ON campaign.id = point.campaign_id
        WHERE point.result_id = repair.result_id
          AND campaign.status IN ('active', 'attention', 'paused')
      ) live_campaign ON true
      WHERE repair.state IN ('pending', 'retry_wait')
        AND NOT retired_fast_v2_scratch_contains('results',repair.result_id::text)
        AND repair.selected_recovery_receipt_id IS NULL
        AND (${opts.resultId ?? null}::uuid IS NULL OR repair.result_id = ${opts.resultId ?? null}::uuid)
        AND ${resultFilter}
        AND (
          producing_job.id IS NULL
          OR producing_job.status IN ('done', 'failed', 'cancelled')
        )
        AND repair.next_attempt_at <= ${nowIso}::timestamptz
        AND repair.attempt_count < repair.max_attempts
        AND NOT EXISTS (
          SELECT 1
          FROM sync_remote_result_deliveries delivered_generation
          WHERE delivered_generation.result_id = repair.result_id
            AND delivered_generation.result_attempt_id = repair.result_attempt_id
            AND delivered_generation.state IN ('delivered', 'superseded')
        )
        -- Shared color scales are owned by airfoil + immutable setup + field.
        -- Let different airfoils render in parallel, but never let two AoAs
        -- in the same scale scope create competing versions concurrently.
        AND NOT EXISTS (
          SELECT 1
          FROM result_media_repairs active_repair
          JOIN results active_result ON active_result.id = active_repair.result_id
          WHERE active_repair.state = 'running'
            AND active_repair.id <> repair.id
            AND active_result.airfoil_id = repair_result.airfoil_id
            AND active_result.simulation_preset_revision_id
              IS NOT DISTINCT FROM repair_result.simulation_preset_revision_id
        )
      ORDER BY
        (live_campaign.priority IS NOT NULL) DESC,
        live_campaign.priority DESC NULLS LAST,
        CASE
          WHEN ${Boolean(opts.preferUnavailable)} THEN EXISTS (
            SELECT 1
            FROM result_media media
            LEFT JOIN result_media_storage_bindings binding
              ON binding.result_media_id = media.id
            LEFT JOIN result_media_storage_uploads storage_upload
              ON storage_upload.result_media_id = media.id
            WHERE media.result_id = repair.result_id
              AND media.result_attempt_id = repair.result_attempt_id
              AND (
                binding.result_media_id IS NOT NULL
                OR storage_upload.result_media_id IS NULL
                OR storage_upload.state <> 'retry_wait'
                OR storage_upload.error NOT LIKE ${RESULT_MEDIA_LOCAL_BYTES_UNAVAILABLE_MARKER + "%"}
              )
          )
          ELSE false
        END ASC,
        CASE
          WHEN ${Boolean(opts.preferNewestLive)} AND live_campaign.priority IS NOT NULL
            THEN COALESCE(attempt."solvedAt", attempt."createdAt")
          ELSE NULL
        END DESC NULLS LAST,
        repair.next_attempt_at,
        repair."createdAt",
        repair.id
      FOR UPDATE OF repair SKIP LOCKED
      LIMIT 1
    )
    UPDATE result_media_repairs repair
    SET state = 'running',
        attempt_count = repair.attempt_count + 1,
        claim_token = gen_random_uuid(),
        claimed_at = ${nowIso}::timestamptz,
        claim_expires_at = ${expiresIso}::timestamptz,
        last_error = NULL,
        "updatedAt" = ${nowIso}::timestamptz
    FROM candidate
    WHERE repair.id = candidate.id
    RETURNING
      repair.id,
      repair.result_id AS "resultId",
      repair.result_attempt_id AS "resultAttemptId",
      repair.state,
      repair.evidence_signature AS "evidenceSignature",
      repair.background_owner AS "backgroundOwner",
      repair.attempt_count AS "attemptCount",
      repair.max_attempts AS "maxAttempts",
      repair.claim_token AS "claimToken",
      repair.claimed_at AS "claimedAt",
      repair.claim_expires_at AS "claimExpiresAt",
      repair.next_attempt_at AS "nextAttemptAt",
      repair.last_error AS "lastError",
      repair.completed_at AS "completedAt",
      repair."createdAt",
      repair."updatedAt"
  `)) as unknown as ResultMediaRepair[];
  return rows[0] ?? null;
}

/**
 * Return expired renderer leases to retry_wait, or block them when the crash
 * consumed the final bounded attempt. A completed-media scan must run before
 * this healer: media can commit immediately before a process dies.
 */
export async function healExpiredResultMediaRepairClaims(
  db: DB,
  opts: { now?: Date } = {},
): Promise<{ retrying: number; blocked: number }> {
  const now = opts.now ?? new Date();
  const nowIso = now.toISOString();
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const rows = (await tx.execute(sql`
      UPDATE result_media_repairs repair
      SET state = CASE
            WHEN repair.attempt_count >= repair.max_attempts THEN 'blocked'
            ELSE 'retry_wait'
          END,
          claim_token = NULL,
          claimed_at = NULL,
          claim_expires_at = NULL,
          next_attempt_at = ${nowIso}::timestamptz,
          last_error = CASE
            WHEN repair.attempt_count >= repair.max_attempts
              THEN 'automatic media repair exhausted after renderer claim expired'
            ELSE 'renderer claim expired before completion; retry scheduled'
          END,
          "updatedAt" = ${nowIso}::timestamptz
      WHERE repair.state = 'running'
        AND NOT retired_fast_v2_scratch_contains('results',repair.result_id::text)
        AND repair.selected_recovery_receipt_id IS NULL
        AND repair.claim_expires_at IS NOT NULL
        AND repair.claim_expires_at <= ${nowIso}::timestamptz
      RETURNING state, result_attempt_id, last_error
    `)) as unknown as Array<{
      state: "retry_wait" | "blocked";
      result_attempt_id: string;
      last_error: string;
    }>;
    for (const row of rows) {
      if (row.state !== "blocked") continue;
      await blockFinalUransVerificationAfterMediaRepairInTransaction(
        tx,
        row.result_attempt_id,
        row.last_error,
      );
    }
    return {
      retrying: rows.filter((row) => row.state === "retry_wait").length,
      blocked: rows.filter((row) => row.state === "blocked").length,
    };
  });
}

/** Token-fenced lease renewal for long multi-field render passes. */
export async function renewResultMediaRepairClaim(
  db: DB,
  repair: Pick<ResultMediaRepair, "id" | "claimToken">,
  opts: { now?: Date; leaseMs?: number } = {},
): Promise<boolean> {
  if (!repair.claimToken) return false;
  const now = opts.now ?? new Date();
  const leaseMs = Math.max(
    30_000,
    opts.leaseMs ?? RESULT_MEDIA_REPAIR_LEASE_MS,
  );
  const expires = new Date(now.getTime() + leaseMs);
  const nowIso = now.toISOString();
  const expiresIso = expires.toISOString();
  const rows = (await db.execute(sql`
    UPDATE result_media_repairs
    SET claim_expires_at = ${expiresIso}::timestamptz, "updatedAt" = ${nowIso}::timestamptz
    WHERE id = ${repair.id}
      AND state = 'running'
      AND claim_token = ${repair.claimToken}::uuid
      AND claim_expires_at > ${nowIso}::timestamptz
    RETURNING id
  `)) as unknown as Array<{ id: string }>;
  return rows.length > 0;
}

function backoffForAttempt(attemptCount: number): number {
  return (
    RESULT_MEDIA_REPAIR_BACKOFF_MS[
      Math.min(
        Math.max(attemptCount - 1, 0),
        RESULT_MEDIA_REPAIR_BACKOFF_MS.length - 1,
      )
    ] ?? 2 * 60_000
  );
}

/** Refund only this live claim's admission, then yield its scope to unrelated
 * work. Reclaim is an independent storage dependency, not a render failure. */
export async function deferClaimedResultMediaRepairForStorage(
  db: DB,
  repair: Pick<ResultMediaRepair, "id" | "resultAttemptId" | "evidenceSignature" | "attemptCount" | "claimToken">,
): Promise<"retry_wait" | null> {
  if (!repair.claimToken) return null;
  const rows = await db.execute(sql`
    UPDATE result_media_repairs repair SET state = 'retry_wait', attempt_count = attempt_count - 1,
      claim_token = NULL, claimed_at = NULL, claim_expires_at = NULL,
      next_attempt_at = clock_timestamp() + ${RESULT_MEDIA_REPAIR_STORAGE_RETRY_MS} * interval '1 millisecond',
      last_error = 'result-media-storage-dependency-pending: waiting for prior media local reclaim',
      "updatedAt" = clock_timestamp()
    WHERE id = ${repair.id}::uuid AND state = 'running' AND claim_token = ${repair.claimToken}::uuid
      AND claim_expires_at > clock_timestamp() AND result_attempt_id = ${repair.resultAttemptId}::uuid
      AND evidence_signature = ${repair.evidenceSignature}
      AND selected_recovery_receipt_id IS NULL
      AND attempt_count = ${repair.attemptCount} AND attempt_count > 0
      AND EXISTS (SELECT FROM result_media media
        JOIN result_media_storage_bindings binding ON binding.result_media_id=media.id
        WHERE media.result_id=repair.result_id AND media.result_attempt_id=repair.result_attempt_id
          AND media.render_profile_key='default:v1:zoom2'
          AND (binding.state<>'reclaimed' OR binding.reclaimed_at>=repair.claimed_at))
    RETURNING id
  `);
  return rows.length === 1 ? "retry_wait" : null;
}

export async function failClaimedResultMediaRepair(
  db: DB,
  repair: Pick<
    ResultMediaRepair,
    "id" | "attemptCount" | "maxAttempts" | "claimToken"
  >,
  error: string,
  opts: { now?: Date; backoffMs?: number } = {},
): Promise<"retry_wait" | "blocked" | null> {
  if (!repair.claimToken) return null;
  const now = opts.now ?? new Date();
  const exhausted = repair.attemptCount >= repair.maxAttempts;
  const next = new Date(
    now.getTime() + (opts.backoffMs ?? backoffForAttempt(repair.attemptCount)),
  );
  const nowIso = now.toISOString();
  const nextIso = next.toISOString();
  const reason =
    error.trim().slice(0, 2_000) ||
    "automatic media repair failed without an error message";
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const rows = (await tx.execute(sql`
      UPDATE result_media_repairs
      SET state = ${exhausted ? "blocked" : "retry_wait"},
          claim_token = NULL,
          claimed_at = NULL,
          claim_expires_at = NULL,
          next_attempt_at = ${exhausted ? nowIso : nextIso}::timestamptz,
          last_error = ${reason},
          "updatedAt" = ${nowIso}::timestamptz
      WHERE id = ${repair.id}
        AND state = 'running'
        AND selected_recovery_receipt_id IS NULL
        AND claim_token = ${repair.claimToken}::uuid
      RETURNING state, result_attempt_id
    `)) as unknown as Array<{
      state: "retry_wait" | "blocked";
      result_attempt_id: string;
    }>;
    const state = rows[0]?.state ?? null;
    if (state === "blocked") {
      await blockFinalUransVerificationAfterMediaRepairInTransaction(
        tx,
        rows[0]!.result_attempt_id,
        reason,
      );
    }
    return state;
  });
}

/**
 * Close the historical crash window from releases where the repair row could
 * become blocked before the final verification queue and incident were
 * updated. This never retries CFD or media work; it only projects an already
 * durable blocked state to the exact waiting owner.
 */
export async function reconcileBlockedFinalMediaRepairVerifications(
  db: DB,
  opts: { limit?: number; resultId?: string } = {},
): Promise<number> {
  const limit = Math.max(1, Math.min(opts.limit ?? 100, 1_000));
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const rows = (await tx.execute(sql`
      SELECT
        repair.result_attempt_id,
        repair.last_error
      FROM result_media_repairs repair
      JOIN sim_urans_verify_queue queue
        ON queue.latest_result_attempt_id = repair.result_attempt_id
       AND queue.state = 'pending'
       AND queue.last_outcome = ${FINAL_MEDIA_REPAIR_PENDING_OUTCOME}
      WHERE repair.state = 'blocked'
        AND NOT retired_fast_v2_scratch_contains('results',repair.result_id::text)
        AND repair.selected_recovery_receipt_id IS NULL
        AND (
          ${opts.resultId ?? null}::uuid IS NULL
          OR repair.result_id = ${opts.resultId ?? null}::uuid
        )
      ORDER BY repair."updatedAt", repair.id
      LIMIT ${limit}
      FOR UPDATE OF repair, queue SKIP LOCKED
    `)) as unknown as Array<{
      result_attempt_id: string;
      last_error: string | null;
    }>;
    let reconciled = 0;
    for (const row of rows) {
      reconciled +=
        await blockFinalUransVerificationAfterMediaRepairInTransaction(
          tx,
          row.result_attempt_id,
          row.last_error ??
            "automatic media repair was already exhausted before final verification settlement",
        );
    }
    return reconciled;
  });
}

/**
 * Media-complete obligations, including running/blocked rows. This is the
 * crash-after-commit recovery scan and also lets a later trusted media import
 * heal a previously exhausted obligation without another renderer attempt.
 */
export async function satisfiedResultMediaRepairs(
  db: DB,
  opts: {
    limit?: number;
    resultId?: string;
    resultIds?: readonly string[];
    cursor?: ResultMediaRepairDiscoveryCursor;
  } = {},
): Promise<SatisfiedResultMediaRepair[]> {
  const limit = Math.max(1, Math.min(opts.limit ?? 100, 1_000));
  if (opts.resultIds?.length === 0) return [];
  const resultScope = opts.resultIds
    ? sql`AND repair.result_id IN (${sql.join(opts.resultIds.map((id) => sql`${id}::uuid`), sql`, `)})`
    : sql``;
  const cursor = opts.resultId ? undefined : opts.cursor;
  const page = cursor ? await readResultMediaRepairScanPage(db, sql`
    SELECT repair.result_id AS id FROM result_media_repairs repair
    WHERE (repair.state <> 'done' OR repair.downstream_finalized_at IS NULL) ${resultScope}
      AND NOT retired_fast_v2_scratch_contains('results',repair.result_id::text)
  `, cursor, limit) : undefined;
  if (cursor && page && !page.resultIds.length) {
    advanceResultMediaRepairScan(cursor, page);
    return [];
  }
  const pageKeys = sql.join((page?.resultIds ?? []).map((id) => sql`${id}::uuid`), sql`, `);
  const rows = (await db.execute(sql`
    ${page ? sql`WITH media_repair_page AS MATERIALIZED (
      SELECT unnest(ARRAY[${pageKeys}]::uuid[]) AS result_id
    )` : sql``}
    SELECT repair.id,
           repair.result_id AS "resultId",
           repair.result_attempt_id AS "resultAttemptId",
           repair.state,
           repair.evidence_signature AS "evidenceSignature",
           repair.background_owner AS "backgroundOwner",
           repair.attempt_count AS "attemptCount",
           repair.max_attempts AS "maxAttempts",
           repair.claim_token AS "claimToken",
           repair.claimed_at AS "claimedAt",
           repair.claim_expires_at AS "claimExpiresAt",
           repair.next_attempt_at AS "nextAttemptAt",
           repair.last_error AS "lastError",
           repair.completed_at AS "completedAt",
           repair.downstream_finalized_at AS "downstreamFinalizedAt",
           repair."createdAt",
           repair."updatedAt",
           r.airfoil_id AS "airfoilId",
           r.simulation_preset_revision_id AS "revisionId",
           r.aoa_deg AS "aoaDeg",
           attempt.status::text AS status,
           attempt.regime::text AS regime,
           attempt.evidence_payload ->> 'fidelity' AS fidelity
    FROM ${page ? sql`media_repair_page page JOIN result_media_repairs repair ON repair.result_id = page.result_id` : sql`result_media_repairs repair`}
    JOIN results r ON r.id = repair.result_id
    JOIN result_attempts attempt
      ON attempt.id = repair.result_attempt_id
     AND attempt.result_id = r.id
    WHERE (repair.state <> 'done' OR repair.downstream_finalized_at IS NULL)
      AND NOT retired_fast_v2_scratch_contains('results',repair.result_id::text)
      AND repair.selected_recovery_receipt_id IS NULL
      AND (${opts.resultId ?? null}::uuid IS NULL OR repair.result_id = ${opts.resultId ?? null}::uuid)
      ${resultScope}
      AND ${exactAttemptMediaComplete}
    ORDER BY repair."updatedAt", repair.id
    LIMIT ${limit}
  `)) as unknown as SatisfiedResultMediaRepair[];
  if (cursor && page) advanceResultMediaRepairScan(cursor, page);
  return rows;
}

/** Fenced completion for an active renderer claim. */
export async function completeClaimedResultMediaRepair(
  db: DB,
  repair: Pick<ResultMediaRepair, "id" | "claimToken">,
  opts: { now?: Date } = {},
): Promise<boolean> {
  if (!repair.claimToken) return false;
  const now = opts.now ?? new Date();
  const nowIso = now.toISOString();
  const rows = (await db.execute(sql`
    UPDATE result_media_repairs
    SET state = 'done', claim_token = NULL, claimed_at = NULL, claim_expires_at = NULL,
        next_attempt_at = ${nowIso}::timestamptz, last_error = NULL, completed_at = ${nowIso}::timestamptz,
        "updatedAt" = ${nowIso}::timestamptz
    WHERE id = ${repair.id}
      AND state = 'running'
      AND selected_recovery_receipt_id IS NULL
      AND claim_token = ${repair.claimToken}::uuid
    RETURNING id
  `)) as unknown as Array<{ id: string }>;
  return rows.length > 0;
}

/**
 * Evidence-derived completion used only after `satisfiedResultMediaRepairs`
 * proved all required media rows exist. It intentionally does not rely on a
 * renderer lease, so a process crash after media commit can self-heal. It can
 * never record an error or overwrite a newer renderer's output.
 */
export async function completeSatisfiedResultMediaRepair(
  db: DB,
  repairId: string,
  resultAttemptId: string,
  evidenceSignature: string,
  opts: { now?: Date } = {},
): Promise<boolean> {
  const now = opts.now ?? new Date();
  const nowIso = now.toISOString();
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const [repair] = await tx
      .select({ resultId: resultMediaRepairs.resultId })
      .from(resultMediaRepairs)
      .where(sql`${resultMediaRepairs.id} = ${repairId}`)
      .limit(1);
    if (!repair) return false;
    // Manifest producers use this same transaction lock. The completeness
    // proof and state transition therefore observe one immutable current
    // evidence identity, rather than racing a newly attached manifest.
    await acquireResultEvidenceLock(tx, repair.resultId);
    const rows = (await tx.execute(sql`
      UPDATE result_media_repairs repair
      SET state = 'done', claim_token = NULL, claimed_at = NULL,
          claim_expires_at = NULL,
          next_attempt_at = ${nowIso}::timestamptz,
          last_error = NULL,
          completed_at = COALESCE(repair.completed_at, ${nowIso}::timestamptz),
          "updatedAt" = ${nowIso}::timestamptz
      WHERE repair.id = ${repairId}
        AND repair.selected_recovery_receipt_id IS NULL
        AND repair.result_attempt_id = ${resultAttemptId}
        AND repair.evidence_signature = ${evidenceSignature}
        AND ${exactAttemptMediaComplete}
      RETURNING repair.id
    `)) as unknown as Array<{ id: string }>;
    return rows.length > 0;
  });
}

/** Final idempotency marker after every downstream evidence-derived hook has
 * completed. A process crash before this write leaves a resumable done row. */
export async function completeResultMediaRepairFinalization(
  db: DB,
  repairId: string,
  resultAttemptId: string,
  evidenceSignature: string,
  opts: { now?: Date } = {},
): Promise<boolean> {
  const now = opts.now ?? new Date();
  const nowIso = now.toISOString();
  const rows = (await db.execute(sql`
    UPDATE result_media_repairs
    SET downstream_finalized_at = ${nowIso}::timestamptz,
        "updatedAt" = ${nowIso}::timestamptz
    WHERE id = ${repairId}
      AND result_attempt_id = ${resultAttemptId}
      AND state = 'done'
      AND selected_recovery_receipt_id IS NULL
      AND evidence_signature = ${evidenceSignature}
      AND downstream_finalized_at IS NULL
    RETURNING id
  `)) as unknown as Array<{ id: string }>;
  return rows.length > 0;
}

/** A DB-complete row whose shared-volume bytes are missing/corrupt is not
 * complete evidence. Reopen it under the existing bounded attempt budget;
 * the verifier removes the bad presentation row before calling this helper. */
export async function invalidateSatisfiedResultMediaRepair(
  db: DB,
  repairId: string,
  resultAttemptId: string,
  evidenceSignature: string,
  error: string,
  opts: { now?: Date } = {},
): Promise<"retry_wait" | "blocked" | null> {
  const now = opts.now ?? new Date();
  const nowIso = now.toISOString();
  const reason =
    error.trim().slice(0, 2_000) || "stored media byte verification failed";
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const rows = (await tx.execute(sql`
      UPDATE result_media_repairs
      SET state = CASE WHEN attempt_count >= max_attempts THEN 'blocked' ELSE 'retry_wait' END,
          claim_token = NULL,
          claimed_at = NULL,
          claim_expires_at = NULL,
          next_attempt_at = ${nowIso}::timestamptz,
          last_error = ${reason},
          completed_at = NULL,
          downstream_finalized_at = NULL,
          "updatedAt" = ${nowIso}::timestamptz
      WHERE id = ${repairId}
        AND result_attempt_id = ${resultAttemptId}
        AND evidence_signature = ${evidenceSignature}
        AND selected_recovery_receipt_id IS NULL
        AND downstream_finalized_at IS NULL
      RETURNING state
    `)) as unknown as Array<{ state: "retry_wait" | "blocked" }>;
    const state = rows[0]?.state ?? null;
    if (state === "blocked") {
      await blockFinalUransVerificationAfterMediaRepairInTransaction(
        tx,
        resultAttemptId,
        reason,
      );
    }
    return state;
  });
}
