import { acquireResultEvidenceLock, analysisContentHash, exactValidSolverManifestSql, publicSimAttemptVisibleSql, resultMedia } from "@aerodb/db";
import type { DB } from "@aerodb/db/client";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "@aerodb/db/attempt-evidence-digest";
import { validateProgressiveExecutionStopProof } from "@aerodb/db/progressive-cfd-settlement";
import { progressiveBenchmarkAttemptSql } from "@aerodb/db/progressive-recipe-policy";
import { pinExactGcsGeneration } from "@aerodb/core/gcs-exact-generation";
import { ALL_IMAGE_FIELDS, ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS, type EngineClient, type RemoteEvidencePointerPayload } from "@aerodb/engine-client";
import { Storage } from "@google-cloud/storage";
import { and, eq, sql } from "drizzle-orm";
import { createHash } from "node:crypto";
import { isAbsolute, resolve } from "node:path";

import { manifestMemberSetSha256, parseEvidenceManifest, type EvidenceManifestEntry } from "./evidence-manifest";
import { exactAttemptMediaArchivePointer, exactAttemptMediaManifest } from "./ingest";
import { bindResultMediaObject, configuredResultMediaObjectStore, loadResultMediaObjectBinding, type StoredResultMediaObject } from "./media-object-store";
import { readRecordedDiagnosticProof } from "./recorded-diagnostic-proof";

const KIND = "recorded-diagnostic-registration-v1";
const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const SHA256 = /^[0-9a-f]{64}$/;
const GENERATION = /^[1-9][0-9]{0,19}$/;
const SOURCE_TIME = /^[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/;
const PARTIAL_CLASSIFIER_VERSION = "fidelity-ladder-v9";
// Preserve the existing recovery path's limits; this route grants no larger window.
const MAX_MANIFEST_BYTES = 64 * 1024 * 1024;
const MAX_FRAMES = 220;

type MediaRow = typeof resultMedia.$inferSelect;
type ProofInput = Parameters<typeof readRecordedDiagnosticProof>[0];
type Proof = Awaited<ReturnType<typeof readRecordedDiagnosticProof>>;
type ProofFile = Proof["files"][number];
type Binding = NonNullable<Awaited<ReturnType<typeof loadResultMediaObjectBinding>>>;

export interface RecordedDiagnosticRegistrationOptions {
  db: DB;
  /** The configured private verifier authenticates the original GCS generation,
   * complete tar stream and every manifest member. It does not render or solve. */
  engine: Pick<EngineClient, "verifyRemoteEvidenceManifest">;
  mode: "dry-run" | "apply";
  resultId: string;
  attemptId: string;
  archiveGeneration: string;
  expectedSetupSha256: string;
  /** Pins from independently checked native conversion output. The only local
   * directory read is this explicit directory; no engine/media-root fallback. */
  proof: Omit<ProofInput, "expectedAttemptId">;
  /** Exact original manifest bytes, authenticated against the database and GCS. */
  sourceManifestBytes: Buffer;
  /** Required for apply, obtained from the exact dry-run plan. */
  expectedSignature?: string;
}

export interface RecordedDiagnosticRegistrationPlan {
  kind: typeof KIND;
  resultId: string;
  attemptId: string;
  archiveGeneration: string;
  archiveId: string;
  setupSha256: string;
  provenanceSignature: string;
  contextSha256: string;
  sourceManifestSha256: string;
  checkedMediaSha256: string;
  renderProfileKey: string;
  directory: string;
  conversionPins: Omit<ProofInput, "directory" | "expectedAttemptId">;
  frameCount: number;
  files: ReadonlyArray<ProofFile & { storageKey: string }>;
  signature: string;
}

interface Context {
  attemptSource: string;
  partialQueued: boolean;
  classification: unknown;
  archiveId: string;
  manifestSha256: string;
  manifestByteSize: number;
  bundledFileCount: number;
  setupSha256: string;
  provenanceSignature: string;
  identity: Record<string, unknown>;
  remote: RemoteEvidencePointerPayload;
  members: EvidenceManifestEntry[];
}

function refused(message: string): never {
  throw new Error(`Recorded diagnostic registration refused: ${message}`);
}

function validateOptions(opts: RecordedDiagnosticRegistrationOptions): void {
  if (!opts || ![opts.resultId, opts.attemptId].every(value => typeof value === "string" && UUID.test(value)) ||
      !["dry-run", "apply"].includes(opts.mode) || typeof opts.expectedSetupSha256 !== "string" || !SHA256.test(opts.expectedSetupSha256) ||
      typeof opts.archiveGeneration !== "string" || !GENERATION.test(opts.archiveGeneration) ||
      BigInt(opts.archiveGeneration) > 18_446_744_073_709_551_615n ||
      !Buffer.isBuffer(opts.sourceManifestBytes) || opts.sourceManifestBytes.length < 1 ||
      opts.sourceManifestBytes.length > MAX_MANIFEST_BYTES ||
      (opts.mode === "apply" && (typeof opts.expectedSignature !== "string" || !SHA256.test(opts.expectedSignature))))
    refused("require exact result/attempt, generation, setup, original manifest and dry-run signature for apply");
  const proof = opts.proof;
  if (!proof || typeof proof.directory !== "string" || !isAbsolute(proof.directory) ||
      resolve(proof.directory) !== proof.directory || proof.directory.includes("\0") ||
      ![proof.expectedManifestSha256, proof.expectedProvenanceSignature, proof.expectedArchiveSha256,
        proof.expectedSourceManifestSha256, proof.expectedReferenceSha256, proof.expectedConversionMetadataSha256,
        proof.expectedNativeExecutableSha256].every(value => typeof value === "string" && SHA256.test(value)))
    refused("require an explicit canonical local directory and all independently verified conversion/media pins");
  const times = proof.expectedSourceTimes;
  if (!Array.isArray(times) || times.length < 1 || times.length > MAX_FRAMES ||
      times.some((time, index) => typeof time !== "string" || !SOURCE_TIME.test(time) ||
        !Number.isFinite(Number(time)) || Number(time) <= 0 || (index > 0 && Number(time) <= Number(times[index - 1]))))
    refused("require the exact increasing positive recorded times within the existing frame limit");
}

/** A failed ingestion retains its queued origin. That label alone grants no
 * authority: authenticate the exact finished progressive owner and stop proof,
 * and retain every locked owner row in the preview/apply structural digest. */
async function loadQueuedOwner(tx: DB, opts: RecordedDiagnosticRegistrationOptions, partialQueued: boolean): Promise<Record<string, unknown>> {
  const owners = await tx.execute(sql`
    SELECT a.aoa_deg,a.engine_case_slug,j.id AS sim_job_id,${attemptDigestColumns(sql`a`, true)}, evidence.evidence_signature,
      stopped.proof,stopped.proof_signature,j.engine_job_id,
      jsonb_build_object('evidence',to_jsonb(evidence),'execution',to_jsonb(execution),
        'unit',to_jsonb(unit),'work',to_jsonb(work),'generation',to_jsonb(generation),
        'epoch',to_jsonb(epoch),'campaign',to_jsonb(campaign),'stop',to_jsonb(stopped)) AS identity
    FROM result_attempts a
    JOIN sim_jobs j ON j.id=a.sim_job_id AND j.engine_job_id=a.engine_job_id
    JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=a.id
    JOIN progressive_cfd_attempts execution ON execution.token=evidence.attempt_token AND execution.sim_job_id=j.id
    JOIN progressive_cfd_units unit ON unit.id=execution.unit_id AND unit.aoa_deg=a.aoa_deg
    JOIN progressive_work work ON work.id=unit.work_id AND work.stage=3
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
    JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id AND campaign.id=j.campaign_id
    JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=j.id AND stopped.engine_job_id=j.engine_job_id
      AND stopped.epoch_id=epoch.id
    WHERE a.id=${opts.attemptId}::uuid AND a.result_id=${opts.resultId}::uuid AND a.source='queued'
      AND execution.outcome='failed' AND execution.finished_at IS NOT NULL
      AND execution.active_seconds>0 AND execution.active_seconds<'Infinity'::float8
      AND unit.state='gap' AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
      ${partialQueued ? sql`AND j.status='done' AND j.engine_state='completed' AND j."ingestedAt" IS NOT NULL
        AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
        AND j.engine_job_id=a.engine_job_id` : sql``}
      AND j.request_payload#>>'{progressive,executionId}'=j.id::text
      AND j.request_payload#>>'{progressive,epochId}'=epoch.id::text
      AND j.request_payload#>>'{progressive,generationId}'=generation.id::text
      AND j.request_payload#>>'{progressive,targetId}'=work.target_id
      AND j.request_payload#>>'{progressive,stage}'='3'
      AND j.request_payload#>>'{progressive,recipeId}'=execution.execution_recipe_id
      AND j.request_payload#>'{progressive,tokens}' @> jsonb_build_array(execution.token::text)
    FOR SHARE OF a,j,evidence,execution,unit,work,generation,epoch,campaign,stopped
  `);
  if (owners.length !== 1) refused("queued origin requires one exact finished failed progressive owner and execution stop");
  const owner = owners[0];
  if (!matchesOriginalAttemptDigest(owner, owner.evidence_signature))
    refused("queued origin progressive evidence signature differs from the original attempt");
  const proof = owner.proof as Parameters<typeof validateProgressiveExecutionStopProof>[0];
  try { validateProgressiveExecutionStopProof(proof); }
  catch { refused("queued origin requires a verified execution-stop proof"); }
  if (proof.job_id !== owner.engine_job_id || proof.ownership_basis === "never_started_cancellation_fence" ||
      (partialQueued && proof.ownership_basis !== "recorded_execution_namespace") ||
      analysisContentHash(proof) !== owner.proof_signature)
    refused("queued origin execution-stop identity or signature changed");
  if (!partialQueued) return owner.identity as Record<string, unknown>;
  const receipts = await tx.execute(sql`
    SELECT jsonb_build_object('receipt',to_jsonb(receipt),'report',to_jsonb(report),'source',to_jsonb(source)) AS identity
    FROM progressive_remote_evidence_receipts receipt
    JOIN progressive_remote_reports report ON report.sim_job_id=receipt.sim_job_id AND report.sequence=receipt.sequence
    JOIN progressive_remote_report_sources source ON source.sim_job_id=receipt.sim_job_id
      AND source.sequence=receipt.sequence AND source.point_content_signature=receipt.point_content_signature
      AND source.aoa_deg=${owner.aoa_deg}
      AND source.case_slug IS NOT DISTINCT FROM ${owner.engine_case_slug}
    WHERE receipt.sim_job_id=${owner.sim_job_id}::uuid AND receipt.result_attempt_id=${opts.attemptId}::uuid
      AND receipt.storage_only IS FALSE
    FOR SHARE OF receipt,report,source
  `);
  if (receipts.length !== 1) refused("partial completed URANS requires one exact non-storage progressive receipt for the failed angle");
  return { ...(owner.identity as Record<string, unknown>), progressiveReceipt: receipts[0].identity };
}

/** Database only. Never fetch, read files, render, or upload while holding these
 * short locks. The established failed-job path requires no quality row; the
 * partial completed-job path locks one exact rejected attempt verdict. */
async function loadContext(tx: DB, opts: RecordedDiagnosticRegistrationOptions): Promise<Context> {
  await tx.execute(sql`SET LOCAL lock_timeout='2s'`);
  await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
  await acquireResultEvidenceLock(tx, opts.resultId);
  const rows = await tx.execute(sql`
    SELECT a.source AS "attemptSource", archive.id AS "archiveId", manifest.sha256 AS "manifestSha256", manifest.byte_size::float8 AS "manifestByteSize",
      b.bundled_file_count AS "bundledFileCount",
      (quality.id IS NOT NULL) AS "partialQueued",
      to_jsonb(quality) AS classification,
      encode(sha256(convert_to(to_jsonb(revision)::text,'UTF8')),'hex') AS "setupSha256",
      encode(sha256(convert_to(jsonb_build_array(a.id,r.id,a.engine_job_id,a.engine_case_slug,a.method_key,
        a.simulation_preset_revision_id,a.aoa_deg,a.cl,a.cd,a.cm,b.generation,b.stored_sha256,b.manifest_sha256,
        revision.snapshot,foil.points)::text,'UTF8')),'hex') AS "provenanceSignature",
      jsonb_build_object(
        'result',encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex'),
        'attempt',encode(sha256(convert_to(to_jsonb(a)::text,'UTF8')),'hex'),
        'setup',encode(sha256(convert_to(to_jsonb(revision)::text,'UTF8')),'hex'),
        'geometry',encode(sha256(convert_to(to_jsonb(foil)::text,'UTF8')),'hex'),
        'job',encode(sha256(convert_to(to_jsonb(j)::text,'UTF8')),'hex'),
        'broker',encode(sha256(convert_to(to_jsonb(b)::text,'UTF8')),'hex'),
        'archive',to_jsonb(archive),'blob',to_jsonb(blob),'source',to_jsonb(bundle),'manifest',to_jsonb(manifest),
        'members',(SELECT encode(sha256(convert_to(coalesce(jsonb_agg(jsonb_build_object(
          'member',to_jsonb(member),'artifact',to_jsonb(artifact)) ORDER BY member.member_path COLLATE "C"),'[]'::jsonb)::text,'UTF8')),'hex')
          FROM solver_evidence_artifact_members member JOIN solver_evidence_artifacts artifact ON artifact.id=member.artifact_id
          WHERE member.archive_id=archive.id),
        'reviews',(SELECT coalesce(jsonb_agg(to_jsonb(review) ORDER BY review.id),'[]'::jsonb)
          FROM result_review_verdicts review WHERE review.result_id=r.id AND review."revokedAt" IS NULL)
      ) AS identity
    FROM results r
    JOIN result_attempts a ON a.id=${opts.attemptId}::uuid AND a.result_id=r.id AND a.airfoil_id=r.airfoil_id
      AND a.bc_id IS NOT DISTINCT FROM r.bc_id AND a.aoa_deg=r.aoa_deg
      AND a.simulation_preset_revision_id=r.simulation_preset_revision_id
    LEFT JOIN result_classifications quality ON quality.result_attempt_id=a.id
    JOIN simulation_preset_revisions revision ON revision.id=a.simulation_preset_revision_id
    JOIN airfoils foil ON foil.id=a.airfoil_id AND foil."archivedAt" IS NULL AND foil."deletedAt" IS NULL
    JOIN sim_jobs j ON j.id=a.sim_job_id AND j.request_payload->'setupSnapshot'=revision.snapshot
    JOIN sync_brokered_evidence_uploads b ON b.canonical_result_attempt_id=a.id AND b.canonical_result_id=r.id
      AND b.engine_job_id=a.engine_job_id AND b.engine_case_slug=a.engine_case_slug AND b.aoa_deg=a.aoa_deg
      AND b.state='bound' AND b.revoked_at IS NULL AND b.verified_at IS NOT NULL AND b.bound_at IS NOT NULL
      AND b.generation=${opts.archiveGeneration} AND b.stored_sha256=${opts.proof.expectedArchiveSha256}
      AND b.manifest_sha256=${opts.proof.expectedSourceManifestSha256}
    JOIN solver_evidence_archives archive ON archive.result_id=r.id AND archive.result_attempt_id=a.id
      AND archive.source_artifact_id=b.canonical_artifact_id AND archive.state='current'
    JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id AND blob.backend='gcs'
      AND blob.compression='zstd' AND blob.mime_type='application/zstd' AND blob."verifiedAt" IS NOT NULL
      AND blob.bucket=b.bucket AND blob.object_key=b.object_key AND blob.generation=b.generation
      AND blob.sha256=b.stored_sha256 AND blob.byte_size=b.stored_byte_size AND blob.crc32c=b.crc32c
      AND blob.uncompressed_tar_sha256=b.tar_sha256 AND blob.uncompressed_tar_byte_size=b.tar_byte_size
    JOIN solver_evidence_artifacts bundle ON bundle.id=archive.source_artifact_id
      AND bundle.result_id=r.id AND bundle.result_attempt_id=a.id AND bundle.kind='engine_bundle'
      AND bundle.storage_key=b.object_key AND bundle.sha256=b.stored_sha256 AND bundle.byte_size=b.stored_byte_size
      AND bundle.mime_type='application/zstd' AND bundle.airfoil_id=a.airfoil_id AND bundle.aoa_deg=a.aoa_deg
      AND bundle.engine_job_id=a.engine_job_id AND bundle.engine_case_slug=a.engine_case_slug
      AND bundle.sim_job_id IS NOT DISTINCT FROM a.sim_job_id AND bundle.method_key IS NOT DISTINCT FROM a.method_key
      AND bundle.solver_implementation_id IS NOT DISTINCT FROM a.solver_implementation_id
      AND bundle.solver_runtime_build_id IS NOT DISTINCT FROM a.solver_runtime_build_id
    JOIN solver_evidence_artifact_members manifest_member ON manifest_member.archive_id=archive.id
      AND manifest_member.member_path='evidence_manifest.json'
    JOIN solver_evidence_artifacts manifest ON manifest.id=manifest_member.artifact_id
      AND manifest.result_id=r.id AND manifest.result_attempt_id=a.id AND manifest.kind='manifest'
      AND manifest.sha256=b.manifest_sha256 AND manifest.byte_size=b.manifest_byte_size
      AND manifest.airfoil_id=a.airfoil_id AND manifest.aoa_deg=a.aoa_deg
      AND manifest.sim_job_id IS NOT DISTINCT FROM a.sim_job_id AND manifest.engine_job_id=a.engine_job_id
      AND manifest.engine_case_slug=a.engine_case_slug AND manifest.method_key IS NOT DISTINCT FROM a.method_key
      AND manifest.solver_implementation_id IS NOT DISTINCT FROM a.solver_implementation_id
      AND manifest.solver_runtime_build_id IS NOT DISTINCT FROM a.solver_runtime_build_id
    WHERE r.id=${opts.resultId}::uuid AND r.current_result_attempt_id IS DISTINCT FROM a.id
      AND a.status='failed' AND NOT a.valid_for_polar AND a.unsteady
      AND (
        (quality.id IS NULL AND (a.source='solved' OR (a.source='queued' AND r.status='pending' AND r.current_result_attempt_id IS NULL
          AND a.cl>'-Infinity'::float8 AND a.cl<'Infinity'::float8
          AND a.cd>'-Infinity'::float8 AND a.cd<'Infinity'::float8
          AND a.cm>'-Infinity'::float8 AND a.cm<'Infinity'::float8
          AND j.status='failed' AND j.engine_state='failed' AND j."ingestedAt" IS NOT NULL
          AND j.engine_job_id=a.engine_job_id)))
        OR
        (quality.id IS NOT NULL AND a.source='queued' AND r.source='queued' AND r.status='pending' AND r.current_result_attempt_id IS NULL
          AND a.cl>'-Infinity'::float8 AND a.cl<'Infinity'::float8
          AND a.cd>'-Infinity'::float8 AND a.cd<'Infinity'::float8
          AND a.cm>'-Infinity'::float8 AND a.cm<'Infinity'::float8
          AND j.status='done' AND j.engine_state='completed' AND j."ingestedAt" IS NOT NULL
          AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
          AND j.engine_job_id=a.engine_job_id
          AND r.current_result_interpretation_id IS NULL AND r.current_canonical_selection_id IS NULL
          AND quality.result_id IS NULL AND quality.airfoil_id=a.airfoil_id
          AND quality.simulation_preset_revision_id=a.simulation_preset_revision_id
          AND quality.aoa_deg=a.aoa_deg AND quality.regime='urans'
          AND quality.regime IS NOT DISTINCT FROM a.regime
          AND quality.classifier_version=${PARTIAL_CLASSIFIER_VERSION}
          AND quality.state='rejected' AND quality.superseded_by_result_id IS NULL
          AND r.cl IS NULL AND r.cd IS NULL AND r.cm IS NULL AND r.converged IS NOT TRUE
          AND r.sim_job_id IS NULL AND r.engine_job_id IS NULL
          AND EXISTS (SELECT FROM progressive_remote_evidence_receipts receipt
            JOIN progressive_remote_report_sources source ON source.sim_job_id=receipt.sim_job_id
              AND source.sequence=receipt.sequence AND source.point_content_signature=receipt.point_content_signature
              AND source.aoa_deg=a.aoa_deg AND source.case_slug IS NOT DISTINCT FROM a.engine_case_slug
            WHERE receipt.sim_job_id=j.id AND receipt.result_attempt_id=a.id AND receipt.storage_only IS FALSE)
          AND EXISTS (SELECT FROM result_attempts sibling
            JOIN result_classifications sibling_quality ON sibling_quality.result_attempt_id=sibling.id
            WHERE sibling.id<>a.id AND sibling.sim_job_id=a.sim_job_id
              AND sibling.airfoil_id=a.airfoil_id
              AND sibling.simulation_preset_revision_id=a.simulation_preset_revision_id
              AND sibling.aoa_deg IS DISTINCT FROM a.aoa_deg
              AND sibling.regime='urans' AND sibling.status='done' AND sibling.valid_for_polar
              AND sibling_quality.airfoil_id=sibling.airfoil_id
              AND sibling_quality.simulation_preset_revision_id=sibling.simulation_preset_revision_id
              AND sibling_quality.aoa_deg=sibling.aoa_deg
              AND sibling_quality.regime IS NOT DISTINCT FROM sibling.regime
              AND sibling_quality.state='accepted' AND sibling_quality.superseded_by_result_id IS NULL))
      )
      AND a.regime='urans' AND a.method_key='openfoam.urans'
      AND btrim(a.engine_job_id)<>'' AND btrim(a.engine_case_slug)<>''
      AND ${exactValidSolverManifestSql(sql`r.id`, sql`a.id`)}
      AND NOT ${progressiveBenchmarkAttemptSql(sql`a.id`)}
      AND ${publicSimAttemptVisibleSql(opts.resultId, opts.attemptId, sql`a.sim_job_id`)}
      AND NOT EXISTS (SELECT FROM result_interpretations selected
        WHERE selected.id=r.current_result_interpretation_id AND selected.result_attempt_id=a.id)
      AND NOT EXISTS (SELECT FROM result_canonical_selections selected
        WHERE selected.id=r.current_canonical_selection_id AND selected.result_attempt_id=a.id)
      AND NOT EXISTS (SELECT FROM result_media_repairs repair WHERE repair.result_id=r.id)
      AND NOT EXISTS (SELECT FROM solver_evidence_orphan_quarantines quarantine
        WHERE quarantine.engine_job_id=a.engine_job_id AND quarantine.engine_case_slug=a.engine_case_slug)
      AND NOT EXISTS (SELECT FROM solver_evidence_incomplete_quarantines quarantine
        WHERE quarantine.engine_job_id=a.engine_job_id AND quarantine.engine_case_slug=a.engine_case_slug)
    FOR UPDATE OF r FOR SHARE OF a,revision,foil,j,b,archive,blob,bundle,manifest,manifest_member
  `) as unknown as Array<Omit<Context, "remote" | "members">>;
  if (rows.length !== 1) refused("one already-public, unselected, failed URANS attempt with an exact bound original archive, compatible classification and no repair is required");
  const context = rows[0];
  if (context.partialQueued) {
    const classifications = await tx.execute(sql`
      SELECT to_jsonb(quality) AS classification FROM result_classifications quality
      WHERE quality.result_attempt_id=${opts.attemptId}::uuid
      FOR SHARE OF quality
    `);
    if (classifications.length !== 1 || analysisContentHash(classifications[0].classification) !==
        analysisContentHash(context.classification))
      refused("partial completed URANS classification changed or became ambiguous while locking its scope");
    // The pending, empty result may have its own not-solved verdict. This
    // belongs to the result, independently of the failed attempt verdict.
    // Lock both, and bind their exact identities into the operator proof.
    const parents = await tx.execute(sql`
      SELECT to_jsonb(q) AS classification,
        (q.result_attempt_id IS NULL AND q.airfoil_id=r.airfoil_id
          AND q.simulation_preset_revision_id=r.simulation_preset_revision_id
          AND q.aoa_deg=r.aoa_deg AND q.regime IS NULL
          AND q.classifier_version=${PARTIAL_CLASSIFIER_VERSION}
          AND q.state='rejected' AND q.superseded_by_result_id IS NULL
          AND q.reasons=ARRAY['not-solved','missing-coefficients','not-converged']::text[]) AS unresolved
      FROM result_classifications q JOIN results r ON r.id=q.result_id
      WHERE r.id=${opts.resultId}::uuid FOR SHARE OF q
    `);
    if (parents.length > 1 || (parents.length === 1 && parents[0].unresolved !== true))
      refused("partial completed URANS requires an unselected result without a conflicting verdict");
    context.identity = { ...context.identity, classification: classifications[0].classification,
      parentClassification: parents[0]?.classification ?? null };
  }
  if (context.attemptSource === "queued")
    context.identity = { ...context.identity, queuedOwner: await loadQueuedOwner(tx, opts, context.partialQueued) };
  if (context.setupSha256 !== opts.expectedSetupSha256 || context.provenanceSignature !== opts.proof.expectedProvenanceSignature ||
      context.manifestSha256 !== opts.proof.expectedSourceManifestSha256 || !Number.isSafeInteger(context.manifestByteSize) ||
      context.manifestByteSize < 1 || context.manifestByteSize > MAX_MANIFEST_BYTES)
    refused("setup, original manifest or independently checked provenance changed");
  const manifest = await exactAttemptMediaManifest(tx, opts.resultId, opts.attemptId);
  const remote = await exactAttemptMediaArchivePointer(tx, opts.resultId, opts.attemptId);
  if (!manifest || manifest.sha256 !== context.manifestSha256 || !remote || remote.generation !== opts.archiveGeneration ||
      remote.storedSha256 !== opts.proof.expectedArchiveSha256)
    refused("the existing archive/manifest helpers did not resolve the exact original generation");
  const members = await tx.execute(sql`
    SELECT member.member_path AS path,artifact.sha256,artifact.byte_size::float8 AS "byteSize"
    FROM solver_evidence_artifact_members member JOIN solver_evidence_artifacts artifact ON artifact.id=member.artifact_id
    JOIN result_attempts a ON a.id=${opts.attemptId}::uuid
    WHERE member.archive_id=${context.archiveId}::uuid AND artifact.result_id=${opts.resultId}::uuid AND artifact.result_attempt_id=a.id
      AND artifact.airfoil_id=a.airfoil_id AND artifact.aoa_deg=a.aoa_deg
      AND artifact.sim_job_id IS NOT DISTINCT FROM a.sim_job_id AND artifact.engine_job_id=a.engine_job_id
      AND artifact.engine_case_slug=a.engine_case_slug AND artifact.method_key IS NOT DISTINCT FROM a.method_key
      AND artifact.solver_implementation_id IS NOT DISTINCT FROM a.solver_implementation_id
      AND artifact.solver_runtime_build_id IS NOT DISTINCT FROM a.solver_runtime_build_id
    ORDER BY member.member_path COLLATE "C" FOR SHARE OF member,artifact
  `) as unknown as EvidenceManifestEntry[];
  const [count] = await tx.execute(sql`SELECT count(*)::int AS count FROM solver_evidence_artifact_members WHERE archive_id=${context.archiveId}::uuid`);
  if (!members.length || Number(count?.count) !== members.length || members.length !== context.bundledFileCount + 1)
    refused("the archive has incomplete or foreign member associations");
  return { ...context, remote, members, identity: { ...context.identity, membersSha256: manifestMemberSetSha256(members) } };
}

function authenticateManifest(opts: RecordedDiagnosticRegistrationOptions, context: Context): ReturnType<typeof parseEvidenceManifest> {
  const bytes = opts.sourceManifestBytes;
  if (bytes.length !== context.manifestByteSize || createHash("sha256").update(bytes).digest("hex") !== context.manifestSha256)
    refused("original manifest bytes changed");
  const parsed = parseEvidenceManifest(bytes);
  if (parsed.memberSet.length !== context.members.length || parsed.bundled.length !== context.bundledFileCount ||
      manifestMemberSetSha256(parsed.memberSet) !== manifestMemberSetSha256(context.members))
    refused("the entire original manifest differs from the stored archive members");
  const rawTimes = [...new Set(parsed.bundled.flatMap(member => {
    const match = /^time_directories\/([^/]+)\/[^/]+$/.exec(member.path);
    if (!match) return [];
    if (!SOURCE_TIME.test(match[1]) || !Number.isFinite(Number(match[1]))) refused("archive contains an invalid recorded time");
    return Number(match[1]) > 0 ? [match[1]] : [];
  }))].sort((a, b) => Number(a) - Number(b));
  if (analysisContentHash(rawTimes) !== analysisContentHash(opts.proof.expectedSourceTimes) ||
      rawTimes.some(time => !parsed.bundled.some(member => member.byteSize > 0 &&
        ["U", "p", "k", "nut", "vorticity"].some(field => member.path === `time_directories/${time}/${field}`))))
    refused("the conversion times are not the complete exact original recorded states");
  return parsed;
}

async function verifyOriginalArchive(opts: RecordedDiagnosticRegistrationOptions, context: Context): Promise<void> {
  const parsed = authenticateManifest(opts, context);
  const request = { remote: context.remote, manifestBase64: opts.sourceManifestBytes.toString("base64"),
    manifestSha256: context.manifestSha256, manifestByteSize: context.manifestByteSize,
    manifestMemberSetSha256: manifestMemberSetSha256(parsed.memberSet), manifestMemberCount: parsed.memberSet.length };
  const verified = await opts.engine.verifyRemoteEvidenceManifest(request, { timeoutMs: ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS });
  if (!verified || verified.state !== "verified" || analysisContentHash(verified.remote) !== analysisContentHash(context.remote) ||
      verified.manifestSha256 !== request.manifestSha256 || verified.manifestByteSize !== request.manifestByteSize ||
      verified.manifestMemberSetSha256 !== request.manifestMemberSetSha256 || verified.manifestMemberCount !== request.manifestMemberCount)
    refused("fresh GCS verification did not authenticate the complete original archive");
}

/** Metadata alone is insufficient: stream the exact generation to EOF again,
 * after all uploads, before acknowledging any registry rows. */
async function verifyMediaObject(object: StoredResultMediaObject): Promise<void> {
  if (object.backend !== "gcs" || !SHA256.test(object.sha256) || !GENERATION.test(object.generation) ||
      !Number.isSafeInteger(object.byteSize) || object.byteSize <= 0 || !/^[A-Za-z0-9+/]{6}==$/.test(object.crc32c))
    refused("media lacks an immutable GCS identity");
  const file = pinExactGcsGeneration(new Storage().bucket(object.bucket).file(object.objectKey, { generation: object.generation }), object.generation);
  file.interceptors.push({ request(options) {
    if (!("uri" in options) || typeof options.uri !== "string") refused("media readback URI is missing");
    return { ...options, uri: options.uri, timeout: 30_000 };
  } });
  const [metadata] = await file.getMetadata();
  if (String(metadata.generation) !== object.generation || String(metadata.size) !== String(object.byteSize) ||
      metadata.contentType !== object.mimeType || metadata.contentEncoding || metadata.crc32c !== object.crc32c)
    refused("media generation metadata changed");
  const stream = file.createReadStream({ validation: "crc32c", decompress: false });
  const timer = setTimeout(() => stream.destroy(new Error("Recorded diagnostic media verification timed out")), ENGINE_EVIDENCE_VERIFY_TIMEOUT_MS);
  const hash = createHash("sha256");
  let size = 0;
  try {
    for await (const raw of stream) {
      const bytes = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
      size += bytes.length;
      if (size > object.byteSize) refused("media generation exceeds its pinned size");
      hash.update(bytes);
    }
  } finally { clearTimeout(timer); stream.destroy(); }
  if (size !== object.byteSize || hash.digest("hex") !== object.sha256) refused("media generation bytes changed");
}

function checkProof(proof: Proof, opts: RecordedDiagnosticRegistrationOptions): void {
  if (proof.manifestSha256 !== opts.proof.expectedManifestSha256 || proof.frameCount !== opts.proof.expectedSourceTimes.length ||
      !proof.files.length || proof.files.length > ALL_IMAGE_FIELDS.length * 2)
    refused("media proof does not match the independently checked manifest/times");
  const identities = new Set<string>();
  for (const file of proof.files) {
    const identity = `${file.field}:${file.kind}`;
    if (!(ALL_IMAGE_FIELDS as readonly string[]).includes(file.field) || identities.has(identity) ||
        !["image", "video"].includes(file.kind) || file.mimeType !== (file.kind === "image" ? "image/png" : "video/mp4") ||
        !SHA256.test(file.sha256) || !Number.isSafeInteger(file.byteSize) || file.byteSize < 1 ||
        !Number.isSafeInteger(file.width) || file.width < 1 || !Number.isSafeInteger(file.height) || file.height < 1 ||
        file.absolutePath !== resolve(opts.proof.directory, `${file.field}.${file.kind === "image" ? "png" : "mp4"}`) ||
        (file.kind === "image" ? file.frameCount !== 1 || file.durationS !== null :
          !Number.isSafeInteger(file.frameCount) || file.frameCount > proof.frameCount || file.frameCount < 2 ||
          !Number.isFinite(file.durationS) || !(file.durationS! > 0)))
      refused("media proof contains duplicate, unavailable, escaped or malformed artifacts");
    identities.add(identity);
  }
  for (const file of proof.files) {
    if (!identities.has(`${file.field}:image`)) refused("every available field requires its real still");
  }
}

/** Independently cross-check rendered availability against the authenticated
 * original raw members, never just the conversion's declarations. */
function checkRecordedFields(proof: Proof, opts: RecordedDiagnosticRegistrationOptions, context: Context): void {
  const members = new Set(authenticateManifest(opts, context).bundled.filter(member => member.byteSize > 0).map(member => member.path));
  const sources: Record<string, string> = {
    velocity_magnitude: "U", velocity_x: "U", velocity_y: "U", pressure: "p", pressure_coefficient: "p",
    vorticity: "U", turbulent_kinetic_energy: "k", turbulent_viscosity: "nut",
  };
  const available: string[] = [];
  for (const field of ALL_IMAGE_FIELDS) {
    const present = opts.proof.expectedSourceTimes.map(time => {
      const source = field === "vorticity" && members.has(`time_directories/${time}/vorticity`) ? "vorticity" : sources[field];
      return members.has(`time_directories/${time}/${source}`);
    });
    const count = present.filter(Boolean).length;
    if (count > 0) available.push(field);
    const image = proof.files.find(file => file.field === field && file.kind === "image");
    const video = proof.files.find(file => file.field === field && file.kind === "video");
    if ((count > 0) !== Boolean(image) || (count >= 2 ? video?.frameCount !== count : Boolean(video)))
      refused("diagnostic playback omits or invents the exact original available field frames");
  }
  const rendered = [...new Set(proof.files.map(file => file.field))].sort();
  if (analysisContentHash(available.sort()) !== analysisContentHash(rendered))
    refused("diagnostic contours omit or invent availability from the exact original raw fields");
}

async function profileRows(tx: DB, plan: RecordedDiagnosticRegistrationPlan): Promise<MediaRow[]> {
  return tx.select().from(resultMedia).where(and(eq(resultMedia.resultAttemptId, plan.attemptId),
    eq(resultMedia.renderProfileKey, plan.renderProfileKey))).orderBy(resultMedia.id).for("share");
}

function assertExactProfile(rows: MediaRow[], plan: RecordedDiagnosticRegistrationPlan): void {
  if (rows.length !== plan.files.length) refused("existing diagnostic profile is incomplete; no rows were replaced");
  for (const file of plan.files) {
    const matches = rows.filter(row => row.field === file.field && row.kind === file.kind);
    const row = matches[0];
    if (matches.length !== 1 || row.resultId !== plan.resultId || row.resultAttemptId !== plan.attemptId ||
        row.renderProfileKey !== plan.renderProfileKey || row.role !== "instantaneous" || row.evidenceSha256 !== plan.sourceManifestSha256 ||
        row.storageKey !== file.storageKey || row.mimeType !== file.mimeType || row.sha256 !== file.sha256 || row.byteSize !== file.byteSize ||
        row.width !== file.width || row.height !== file.height || row.frameCount !== file.frameCount || row.durationS !== file.durationS ||
        row.colorScaleId !== null || row.colorScaleVersion !== null || row.scaleVmin !== null || row.scaleVmax !== null ||
        row.scalePolicy !== null || row.engineUrl !== null)
      refused("existing diagnostic media differs from the checked exact profile; no rows were replaced");
  }
}

function objectIdentity(object: StoredResultMediaObject): string {
  const { verifiedAt: _verifiedAt, ...identity } = object;
  return analysisContentHash(identity);
}

async function profileBindings(tx: DB, rows: MediaRow[]): Promise<Map<string, Binding>> {
  const bindings = new Map<string, Binding>();
  for (const row of rows) {
    await tx.execute(sql`SELECT binding.result_media_id FROM result_media_storage_bindings binding
      JOIN result_media_blobs blob ON blob.id=binding.blob_id WHERE binding.result_media_id=${row.id}::uuid
      FOR SHARE OF binding,blob`);
    const binding = await loadResultMediaObjectBinding(tx, row.id);
    if (!binding || binding.localStorageKey !== row.storageKey || binding.blob.mimeType !== row.mimeType ||
        binding.blob.sha256 !== row.sha256 || binding.blob.byteSize !== row.byteSize)
      refused("existing diagnostic media has no exact immutable storage binding");
    bindings.set(row.id, binding);
  }
  return bindings;
}

/** Explicit operator action only; no route, queue, render, classification or
 * canonical-selection integration. Both modes authenticate real stored source
 * evidence. Apply is create-only and commits one complete separately named group. */
export async function registerRecordedDiagnosticMedia(input: RecordedDiagnosticRegistrationOptions): Promise<{
  mode: "dry-run" | "apply"; plan: RecordedDiagnosticRegistrationPlan; idempotent: boolean; media: MediaRow[];
}> {
  validateOptions(input);
  const opts: RecordedDiagnosticRegistrationOptions = { ...input, sourceManifestBytes: Buffer.from(input.sourceManifestBytes),
    proof: { ...input.proof, expectedSourceTimes: [...input.proof.expectedSourceTimes] } };
  const locked = <T>(operation: (tx: DB, context: Context) => Promise<T>) => opts.db.transaction(async rawTx => {
    const tx = rawTx as unknown as DB;
    return operation(tx, await loadContext(tx, opts));
  }, { isolationLevel: "serializable" });
  const context = await locked(async (_tx, context) => context);
  await verifyOriginalArchive(opts, context);
  const proofInput: ProofInput = { ...opts.proof, expectedAttemptId: opts.attemptId };
  const proof = await readRecordedDiagnosticProof(proofInput);
  checkProof(proof, opts);
  checkRecordedFields(proof, opts, context);
  const contextSha256 = analysisContentHash(context.identity);
  const renderProfileKey = `diagnostic:v1:${opts.attemptId}:${proof.manifestSha256}`;
  const { directory, ...conversionPins } = opts.proof;
  const unsigned: Omit<RecordedDiagnosticRegistrationPlan, "signature"> = {
    kind: KIND, resultId: opts.resultId, attemptId: opts.attemptId, archiveGeneration: opts.archiveGeneration,
    archiveId: context.archiveId, setupSha256: context.setupSha256, provenanceSignature: context.provenanceSignature,
    contextSha256, sourceManifestSha256: context.manifestSha256, checkedMediaSha256: proof.manifestSha256,
    renderProfileKey, directory, conversionPins, frameCount: proof.frameCount,
    files: [...proof.files].sort((a, b) => `${a.field}:${a.kind}`.localeCompare(`${b.field}:${b.kind}`)).map(file => ({ ...file,
      storageKey: `recorded_diagnostic/v1/${opts.attemptId}/${proof.manifestSha256}/${file.field}.${file.kind === "image" ? "png" : "mp4"}` })),
  };
  const plan: RecordedDiagnosticRegistrationPlan = { ...unsigned, signature: analysisContentHash(unsigned) };
  const recheck = (current: Context) => {
    if (analysisContentHash(current.identity) !== contextSha256) refused("owner, selection, setup, provenance or original evidence changed since preview");
  };
  const existing = await locked(async (tx, current) => {
    recheck(current);
    const rows = await profileRows(tx, plan);
    if (!rows.length) return null;
    assertExactProfile(rows, plan);
    return { rows, bindings: await profileBindings(tx, rows) };
  });
  if (opts.mode === "apply" && opts.expectedSignature !== plan.signature) refused("dry-run signature changed; obtain a new preview before any upload");
  if (existing) {
    for (const binding of existing.bindings.values()) await verifyMediaObject(binding.blob);
    await locked(async (tx, current) => {
      recheck(current);
      const rows = await profileRows(tx, plan);
      assertExactProfile(rows, plan);
      if (analysisContentHash(JSON.parse(JSON.stringify(rows))) !== analysisContentHash(JSON.parse(JSON.stringify(existing.rows))))
        refused("existing diagnostic registry changed during readback");
      const bindings = await profileBindings(tx, rows);
      for (const row of rows) {
        if (analysisContentHash(JSON.parse(JSON.stringify(bindings.get(row.id)))) !==
            analysisContentHash(JSON.parse(JSON.stringify(existing.bindings.get(row.id)))))
          refused("existing diagnostic storage binding changed during readback");
      }
    });
    return { mode: opts.mode, plan, idempotent: true, media: existing.rows };
  }
  if (opts.mode === "dry-run") return { mode: opts.mode, plan, idempotent: false, media: [] };
  const store = configuredResultMediaObjectStore();
  if (!store) refused("configured immutable GCS media storage is required");
  // Repeat the bounded local preflight immediately before the first PUT. A
  // successful GCS readback must still match each preflight digest afterwards.
  const freshProof = await readRecordedDiagnosticProof(proofInput);
  checkProof(freshProof, opts);
  if (analysisContentHash(freshProof) !== analysisContentHash(proof)) refused("local diagnostic media changed since preview");
  await locked(async (_tx, current) => { recheck(current); });
  const prepared: Array<{ file: RecordedDiagnosticRegistrationPlan["files"][number]; object: StoredResultMediaObject }> = [];
  for (const file of plan.files) {
    const object = await store.putFile({ localPath: file.absolutePath, mimeType: file.mimeType, sha256: file.sha256, byteSize: file.byteSize });
    if (object.mimeType !== file.mimeType || object.sha256 !== file.sha256 || object.byteSize !== file.byteSize)
      refused("uploaded object differs from the checked diagnostic artifact");
    prepared.push({ file, object });
  }
  for (const item of prepared) await verifyMediaObject(item.object);
  const committed = await locked(async (tx, current) => {
    recheck(current);
    const prior = await profileRows(tx, plan);
    if (prior.length) {
      assertExactProfile(prior, plan);
      const bindings = await profileBindings(tx, prior);
      for (const row of prior) {
        const object = prepared.find(item => item.file.field === row.field && item.file.kind === row.kind)!.object;
        if (objectIdentity(bindings.get(row.id)!.blob) !== objectIdentity(object))
          refused("a competing diagnostic registration used a different immutable object");
      }
      return { idempotent: true, media: prior };
    }
    const media: MediaRow[] = [];
    for (const { file, object } of prepared) {
      const [row] = await tx.insert(resultMedia).values({ resultId: plan.resultId, resultAttemptId: plan.attemptId,
        kind: file.kind, field: file.field, role: "instantaneous", storageKey: file.storageKey, mimeType: file.mimeType,
        width: file.width, height: file.height, frameCount: file.frameCount, durationS: file.durationS,
        renderProfileKey, evidenceSha256: context.manifestSha256, sha256: file.sha256, byteSize: file.byteSize,
        colorScaleId: null, colorScaleVersion: null, scaleVmin: null, scaleVmax: null, scalePolicy: null, engineUrl: null,
      }).returning();
      await bindResultMediaObject(tx, { resultMediaId: row.id, localStorageKey: file.storageKey,
        localPath: file.absolutePath, mimeType: file.mimeType, sha256: file.sha256, byteSize: file.byteSize }, object);
      media.push(row);
    }
    return { idempotent: false, media };
  });
  return { mode: opts.mode, plan, ...committed };
}
