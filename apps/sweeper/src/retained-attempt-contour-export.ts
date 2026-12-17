/** Explicit HZ source export for ONE existing retained hub receipt.
 *
 * security-assumptions.md: the registered worker owns remote origin, the hub
 * owns canonical identity, credentials stay server-side, and a closed promise
 * stays closed. This path reads genuine stored media; it never creates media,
 * rewrites an original manifest, changes eligibility, or grants public access.
 * A supplied hub scope is a selector. Its receipt/custody must equal HZ's stored
 * originals; the hub independently verifies campaign and canonical membership.
 *
 * Deployment privilege review: docker-compose.deploy.yml supplies the existing
 * DATABASE_URL to the sweeper; no exporter-specific role/grant is declared.
 * Check the actual role's narrow read/row-lock privileges before reading source
 * data. Never grant privileges or fall back to another connection/credential.
 */
import { sql } from "drizzle-orm";
import type { DB } from "@aerodb/db/client";
import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import { analysisContentHash, canonicalAnalysisJson } from "@aerodb/db/analysis-target";
import { parseEvidenceManifest, manifestMemberSetSha256 } from "@aerodb/db/evidence-archive-manifest";
import { verifyProgressiveEvidenceCustodyReceipt } from "@aerodb/db/progressive-evidence-custody";
import { verifyProgressiveRemoteExecution } from "@aerodb/db/progressive-remote-execution";
import { resolveValidatedProgressivePoint, validateStoredProgressiveReport } from "@aerodb/db/progressive-remote-report";
import { assertProgressiveRemotePhysicalCase, projectSignedProgressivePoint } from "@aerodb/db/progressive-remote-point-projection";
import { acquireResultEvidenceLock } from "@aerodb/db/result-evidence-lock";
import { ALL_IMAGE_FIELDS } from "@aerodb/db/schema";
import type { RetainedAttemptContourImportInput, RetainedAttemptContourImageInput,
  RetainedAttemptContourScopeInput } from "@aerodb/db/retained-attempt-contours";
import { decodeRetainedContourPng, MAX_RETAINED_CONTOUR_PNG_BYTES } from "./retained-attempt-contour-png";
import { fetchProgressiveRemote } from "./progressive-remote-http";
import {
  MAX_RETAINED_CONTOUR_EXPORT_JSON_BYTES, parseRetainedContourExportJson, readRetainedContourExportFile,
  readRetainedContourExportOriginal, requireRetainedContourExport as requireExport, retainedContourExportSourceRoot,
} from "./retained-attempt-contour-export-io";

const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const HASH = /^[a-f0-9]{64}$/;
const CONTRACT = "retained-attempt-contour-export-v1";
const MAX_MANIFEST_BYTES = 32 * 1024 * 1024;
const MAX_REPORT_BYTES = 32 * 1024 * 1024;

/** Pinned identifiers are mandatory; there is deliberately no candidate scan. */
export interface RetainedAttemptContourExportRequest {
  executionId: string;
  remoteResultAttemptId: string;
  hubScope: RetainedAttemptContourScopeInput;
  provenance: RetainedAttemptContourImportInput["provenance"];
}

export interface RetainedAttemptContourExportOptions {
  /** Existing mounted engine data root, containing the original jobs/... tree. */
  sourceRoot: string;
  /** Optional offline full original report, only for an archived worker row.
   * Its complete signed content must match the exact stored report signature. */
  workerReportFile?: string;
  signal?: AbortSignal;
}

/** Exactly the sync POST body; contains metadata, never image bytes or secrets.
 * The parent operator transports the unchanged existing files separately. */
export interface RetainedAttemptContourExportInventory {
  version: 1;
  input: RetainedAttemptContourImportInput;
}

export interface RetainedAttemptContourExportDryRun {
  version: 1;
  kind: "retained-attempt-contour-export-dry-run";
  signature: string;
  requestSha256: string;
  executionId: string;
  remoteResultAttemptId: string;
  imageCount: 8;
  images: readonly {
    remoteMediaId: string;
    sha256: string;
    byteSize: number;
    width: 990;
    height: 660;
    pixelSha256: string;
    decoder: ReturnType<typeof decodeRetainedContourPng>["decoder"];
  }[];
}

export interface RetainedAttemptContourExportPreview {
  inventory: RetainedAttemptContourExportInventory;
  receipt: RetainedAttemptContourExportDryRun;
}

export interface RetainedAttemptContourSourceResponse { version: 1; sourceSha256: string }
export interface RetainedAttemptContourExportApplied {
  version: 1;
  kind: "retained-attempt-contour-export-applied";
  dryRunSignature: string;
  requestSha256: string;
  sourceSha256: string;
  executionId: string;
  remoteResultAttemptId: string;
  imageCount: 8;
}

function exactKeys(value: unknown, keys: readonly string[]): asserts value is Record<string, unknown> {
  requireExport(value !== null && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key)), "unexpected selector shape");
}

function normalizedRequest(request: RetainedAttemptContourExportRequest): RetainedAttemptContourExportRequest {
  const copy = parseRetainedContourExportJson(Buffer.from(canonicalAnalysisJson(request))) as RetainedAttemptContourExportRequest;
  exactKeys(copy, ["executionId", "remoteResultAttemptId", "hubScope", "provenance"]);
  const s = copy.hubScope, d = s?.delivery;
  exactKeys(s, ["campaignId", "resultId", "resultAttemptId", "sourceInstanceId", "executionToken", "delivery", "receipt", "custody", "sourceManifest"]);
  exactKeys(d, ["solverId", "promiseId", "engineJobId", "aoaDeg", "engineCaseSlug", "progressiveEvidence", "remoteResultId", "remoteResultAttemptId"]);
  exactKeys(d.progressiveEvidence, ["sequence", "reportContentSignature", "pointContentSignature"]);
  exactKeys(s.sourceManifest, ["artifactId", "originalPath", "sha256", "byteSize"]);
  requireExport([copy.executionId, copy.remoteResultAttemptId, s.campaignId, s.resultId, s.resultAttemptId,
    s.executionToken, d.engineJobId, d.solverId, d.promiseId, d.remoteResultId, d.remoteResultAttemptId,
    s.sourceManifest.artifactId].every(value => typeof value === "string" && UUID.test(value)) &&
    copy.executionId === d.engineJobId && copy.remoteResultAttemptId === d.remoteResultAttemptId,
  "execution and remote attempt must match the exact supplied hub scope");
  requireExport(Number.isFinite(d.aoaDeg) && d.aoaDeg >= -180 && d.aoaDeg <= 180 &&
    typeof d.engineCaseSlug === "string" && /^[A-Za-z0-9_.-]{1,200}$/.test(d.engineCaseSlug) &&
    ![".", ".."].includes(d.engineCaseSlug) && typeof s.sourceInstanceId === "string" &&
    /^[A-Za-z0-9._:-]{1,200}$/.test(s.sourceInstanceId) &&
    Number.isSafeInteger(d.progressiveEvidence.sequence) && d.progressiveEvidence.sequence > 0 &&
    HASH.test(d.progressiveEvidence.reportContentSignature) && HASH.test(d.progressiveEvidence.pointContentSignature) &&
    HASH.test(s.sourceManifest.sha256) && Number.isSafeInteger(s.sourceManifest.byteSize) &&
    s.sourceManifest.byteSize > 0 && s.sourceManifest.byteSize <= MAX_MANIFEST_BYTES,
  "requires the exact signed point, case and original manifest identity");
  const prefix = `jobs/${d.engineJobId}/cases/${d.engineCaseSlug}/`;
  requireExport(typeof s.sourceManifest.originalPath === "string" && s.sourceManifest.originalPath.startsWith(prefix) &&
    /^[A-Za-z0-9_.-]+\/evidence\/evidence_manifest\.json$/.test(s.sourceManifest.originalPath.slice(prefix.length)) &&
    s.sourceManifest.originalPath.split("/").every(part => part !== "." && part !== ".."), "manifest must belong to this exact execution and case");
  exactKeys(copy.provenance, ["operationId", "actor", "reason"]);
  requireExport(UUID.test(copy.provenance.operationId) && [copy.provenance.actor, copy.provenance.reason].every(value =>
    typeof value === "string" && value.length > 0 && value.trim() === value) && copy.provenance.actor.length <= 200 &&
    copy.provenance.reason.length <= 2000, "requires explicit operation, actor and reason");
  requireExport(Buffer.byteLength(canonicalAnalysisJson(copy)) <= MAX_RETAINED_CONTOUR_EXPORT_JSON_BYTES, "selector exceeds its bound");
  return copy;
}

/** This preflight observes grants; it never creates a role or requests grants.
 * PostgreSQL FOR SHARE also requires UPDATE on at least one column. */
export async function reviewRetainedAttemptContourExportPrivileges(db: DB): Promise<void> {
  const locking = ["sync_api_settings", "registered_remote_solvers", "sync_sweep_promises", "sim_jobs", "results",
    "result_attempts", "progressive_worker_submission_intents", "progressive_worker_evidence_attempts", "progressive_worker_reports",
    "progressive_worker_hub_receipts", "progressive_worker_archive_receipts", "solver_evidence_artifacts", "result_media"];
  const reading = [...locking, "simulation_preset_revisions", "progressive_worker_report_conflicts", "progressive_worker_delivery_failures"];
  const [access] = await db.execute(sql`SELECT has_schema_privilege('public','USAGE') AND
    NOT EXISTS (SELECT FROM (VALUES ${sql.join(reading.map(name => sql`(${`public.${name}`},${locking.includes(name)})`), sql`,`)})
      AS required(name,locking) WHERE NOT has_table_privilege(required.name,'SELECT')
        OR (required.locking AND NOT has_any_column_privilege(required.name,'UPDATE'))) AND
    has_function_privilege('public.resolve_progressive_report(jsonb)','EXECUTE') AS permitted`);
  requireExport(access?.permitted === true, "existing scoped database role lacks source read or row-lock privileges; no grants were changed");
}

/** The auth token is intentionally confined to this private in-memory snapshot. */
interface ExportSource { owner: Record<string, unknown>; media: Record<string, unknown>[]; manifest: Record<string, unknown> }

async function loadSource(db: DB, request: RetainedAttemptContourExportRequest): Promise<ExportSource> {
  const s = request.hubScope, d = s.delivery;
  const rows = await db.execute(sql`SELECT settings.instance_id::text AS instance_id, settings.upstream_base_url,
    settings.remote_solver_auth_token AS auth_token, settings.remote_solver_registered_id AS solver_id,
    job.request_payload::text AS request_text, intent.assignment_signature,
    report.sequence,report.content_signature,report.archived_at,
    CASE WHEN report.archived_at IS NULL THEN resolve_progressive_report(to_jsonb(report.*))::text END AS report_text,
    retained.receipt::text AS receipt_text,custody.receipt::text AS custody_text,custody.brokered_upload_id,
    attempt.evidence_payload::text AS evidence_text,attempt.evidence_archive_id,attempt.evidence_storage_event_id,
    (to_jsonb(attempt)-'evidence_payload')::text AS attempt_text,
    attempt.result_id,attempt.aoa_deg,attempt.engine_case_slug,result.reynolds,result.speed,result.chord,result.mach,
    revision.snapshot AS setup
    FROM sim_jobs job
    JOIN sync_api_settings settings ON settings.id=1
    JOIN registered_remote_solvers solver ON solver.id=settings.remote_solver_registered_id
      AND solver.instance_id=settings.instance_id::text AND solver.revoked_at IS NULL
      AND solver.auth_token_hash IS NULL AND solver.credential_version=0
      AND solver.metadata->>'source'='local-remote-solver-owner-mirror'
      AND solver.metadata->>'upstreamBaseUrl'=settings.upstream_base_url
    JOIN sync_sweep_promises promise ON promise.id::text=job.request_payload->>'syncPromiseId'
      AND promise.registered_solver_id=solver.id AND promise.source_base_url=settings.upstream_base_url
    JOIN progressive_worker_submission_intents intent ON intent.sim_job_id=job.id
      AND intent.authorization->>'kind'='authorized' AND intent.authorization->>'executionId'=job.id::text
      AND intent.authorization->>'contentSignature'=intent.assignment_signature
    JOIN result_attempts attempt ON attempt.sim_job_id=job.id AND attempt.engine_job_id=job.id::text
    JOIN results result ON result.id=attempt.result_id AND result.current_result_attempt_id=attempt.id
      AND result.airfoil_id=attempt.airfoil_id AND result.bc_id=attempt.bc_id AND result.aoa_deg=attempt.aoa_deg
      AND result.simulation_preset_revision_id=attempt.simulation_preset_revision_id
    JOIN simulation_preset_revisions revision ON revision.id=result.simulation_preset_revision_id
      AND revision.id=job.simulation_preset_revision_id AND result.airfoil_id=job.airfoil_id
    JOIN progressive_worker_evidence_attempts association ON association.sim_job_id=job.id AND association.result_attempt_id=attempt.id
      AND association.sequence=${d.progressiveEvidence.sequence} AND association.point_content_signature=${d.progressiveEvidence.pointContentSignature}
    JOIN progressive_worker_reports report ON report.sim_job_id=association.sim_job_id AND report.sequence=association.sequence
      AND report.content_signature=${d.progressiveEvidence.reportContentSignature} AND report.acknowledged_at IS NOT NULL
      AND report.assignment_signature=intent.assignment_signature
    JOIN progressive_worker_hub_receipts retained ON retained.sim_job_id=association.sim_job_id
      AND retained.sequence=association.sequence AND retained.result_attempt_id=association.result_attempt_id
      AND retained.point_content_signature=association.point_content_signature
    JOIN progressive_worker_archive_receipts custody ON custody.sim_job_id=retained.sim_job_id
      AND custody.point_content_signature=retained.point_content_signature
    WHERE job.id=${request.executionId}::uuid AND job.engine_job_id=job.id::text
      AND attempt.id=${request.remoteResultAttemptId}::uuid AND attempt.result_id=${d.remoteResultId}::uuid
      AND promise.id=${d.promiseId}::uuid AND solver.id=${d.solverId}::uuid AND solver.instance_id=${s.sourceInstanceId}
      AND job.request_payload->>'remoteSolver'='true' AND job.request_payload->>'upstreamBaseUrl'=settings.upstream_base_url
      AND job.status IN ('done','failed','cancelled') AND promise.status IN ('cancelled','expired','fulfilled')
      AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at<=clock_timestamp())
      AND attempt.status='done' AND attempt.source='solved' AND attempt.converged AND NOT attempt.stalled
      AND attempt.regime='urans' AND NOT attempt.unsteady AND attempt.aoa_deg=${d.aoaDeg} AND attempt.engine_case_slug=${d.engineCaseSlug}
      AND NOT EXISTS (SELECT FROM progressive_worker_report_conflicts conflict WHERE conflict.sim_job_id=job.id AND conflict.sequence=report.sequence)
      AND NOT EXISTS (SELECT FROM progressive_worker_delivery_failures conflict WHERE conflict.sim_job_id=job.id
        AND conflict.point_content_signature=association.point_content_signature AND conflict.state='conflict')
    LIMIT 2 FOR SHARE OF settings,solver,promise,job,intent,attempt,result,association,report,retained,custody`);
  requireExport(rows.length === 1, "no exact closed, currently selected attempt with an acknowledged original receipt and registered owner");
  const owner = rows[0]!;
  requireExport(typeof owner.auth_token === "string" && owner.auth_token.length > 0 && owner.instance_id === s.sourceInstanceId &&
    owner.solver_id === d.solverId, "registered worker credential or origin is unavailable");
  const manifests = await db.execute(sql`SELECT artifact.id,artifact.storage_key AS path,artifact.sha256,artifact.byte_size::text AS byte_size
    FROM solver_evidence_artifacts artifact WHERE artifact.result_id=${d.remoteResultId}::uuid
      AND artifact.result_attempt_id=${request.remoteResultAttemptId}::uuid AND artifact.sim_job_id=${request.executionId}::uuid
      AND artifact.engine_job_id=${request.executionId} AND artifact.engine_case_slug=${d.engineCaseSlug}
      AND artifact.aoa_deg=${d.aoaDeg} AND artifact.kind='manifest' ORDER BY artifact.id LIMIT 2 FOR SHARE OF artifact`);
  requireExport(manifests.length === 1, "requires one exact stored original manifest");
  const media = await db.execute(sql`SELECT (to_jsonb(media)-'engine_url')::text AS media_text
    FROM result_media media WHERE media.result_id=${d.remoteResultId}::uuid AND media.result_attempt_id=${request.remoteResultAttemptId}::uuid
    ORDER BY media.field,media.id LIMIT 9 FOR SHARE OF media`);
  requireExport(media.length === 8, "the attempt must own exactly eight existing media rows");
  return { owner, manifest: manifests[0]!, media: media.map(row => {
    const parsed = parseRetainedContourExportJson(Buffer.from(String(row.media_text)));
    requireExport(parsed && typeof parsed === "object" && !Array.isArray(parsed), "stored media metadata is not exact JSON");
    return parsed as Record<string, unknown>;
  }) };
}

function metadataFor(row: Record<string, unknown>) {
  // Preserve every stored nontransport presentation value, including original
  // nullable dimensions and creation time. No operator metadata override exists.
  const excluded = new Set(["id", "result_id", "result_attempt_id", "storage_key", "field", "role", "mime_type", "sha256", "byte_size"]);
  return Object.fromEntries(Object.entries(row).filter(([key]) => !excluded.has(key)));
}

async function prepareSource(request: RetainedAttemptContourExportRequest, options: RetainedAttemptContourExportOptions, source: ExportSource) {
  const s = request.hubScope, d = s.delivery, owner = source.owner;
  const baseUrl = canonicalRemoteHubBaseUrl(String(owner.upstream_base_url));
  const payload = parseRetainedContourExportJson(Buffer.from(String(owner.request_text))) as Record<string, unknown>;
  requireExport(payload.upstreamBaseUrl === baseUrl && payload.remoteSolver === true, "assignment belongs to another upstream");
  const envelope = verifyProgressiveRemoteExecution(payload.remoteProgressiveExecution, { executionId: request.executionId,
    solverId: d.solverId, promiseId: d.promiseId, contentSignature: String(owner.assignment_signature) });
  requireExport(analysisContentHash(payload.engineRequest) === analysisContentHash(envelope.request) &&
    envelope.scope.units.filter(unit => unit.token === s.executionToken && unit.alpha === d.aoaDeg).length === 1,
  "execution token or engine request differs from the original assignment");
  const storedReceipt = parseRetainedContourExportJson(Buffer.from(String(owner.receipt_text)));
  requireExport(analysisContentHash(storedReceipt) === analysisContentHash(s.receipt) && s.receipt.version === 1 &&
    s.receipt.kind === "retained-progressive-attempt" && s.receipt.storageOnly === true &&
    s.receipt.executionId === request.executionId && s.receipt.sequence === d.progressiveEvidence.sequence &&
    s.receipt.pointContentSignature === d.progressiveEvidence.pointContentSignature && s.receipt.resultId === s.resultId &&
    s.receipt.resultAttemptId === s.resultAttemptId && s.receipt.remoteResultId === d.remoteResultId &&
    s.receipt.remoteResultAttemptId === request.remoteResultAttemptId && typeof s.receipt.receivedAt === "string" &&
    new Date(s.receipt.receivedAt).toISOString() === s.receipt.receivedAt, "supplied hub receipt differs from HZ's exact stored storage-only acknowledgement");
  const custody = verifyProgressiveEvidenceCustodyReceipt(parseRetainedContourExportJson(Buffer.from(String(owner.custody_text))),
    String(owner.auth_token), { source: d, brokeredUploadId: s.custody.brokeredUploadId, remote: s.custody.remote });
  requireExport(analysisContentHash(custody) === analysisContentHash(s.custody) && owner.brokered_upload_id === custody.brokeredUploadId &&
    custody.canonical.resultId === s.resultId && custody.canonical.resultAttemptId === s.resultAttemptId &&
    custody.remote.manifestSha256 === s.sourceManifest.sha256 && custody.remote.manifestByteSize === s.sourceManifest.byteSize &&
    /^[1-9][0-9]{0,19}$/.test(custody.remote.generation) && HASH.test(custody.remote.storedSha256) &&
    HASH.test(custody.remote.tarSha256) && Number.isSafeInteger(custody.remote.storedByteSize) && custody.remote.storedByteSize > 0 &&
    Number.isSafeInteger(custody.remote.tarByteSize) && custody.remote.tarByteSize > 0,
  "archive custody differs from the original bound generation or hub identities");

  // Never invoke an archive reader that might perform an implicit network read.
  // An offline full report is accepted only against the database's exact digest.
  const reportBytes = owner.archived_at !== null ? (requireExport(options.workerReportFile, "archived worker report requires its exact offline original"),
    await readRetainedContourExportFile(options.workerReportFile, MAX_REPORT_BYTES, undefined, options.signal)) :
    Buffer.from(String(owner.report_text));
  requireExport(owner.archived_at !== null || options.workerReportFile === undefined,
    "offline report selector is only valid for an archived source row");
  requireExport(reportBytes.length > 0 && reportBytes.length <= MAX_REPORT_BYTES, "original report exceeds its bound");
  const checked = await validateStoredProgressiveReport(parseRetainedContourExportJson(reportBytes), envelope);
  requireExport(checked.contentSignature === owner.content_signature && checked.contentSignature === d.progressiveEvidence.reportContentSignature &&
    checked.report.sequence === d.progressiveEvidence.sequence && checked.report.result !== null,
  "original worker report differs from the acknowledged signed content");
  const pointSource = await resolveValidatedProgressivePoint(checked.report.result, { alpha: d.aoaDeg,
    speed: envelope.request.speeds![0], chord: envelope.request.chord_lengths![0], caseSlug: d.engineCaseSlug });
  // The signed report can omit Mach and give fractional Re. Check it against
  // the immutable setup with the same physical projection used at ingestion,
  // then independently check the stored worker result against that setup.
  const setup = owner.setup as Parameters<typeof assertProgressiveRemotePhysicalCase>[1];
  assertProgressiveRemotePhysicalCase({ ...pointSource, envelope, report: checked.report }, setup);
  requireExport(pointSource.contentSignature === d.progressiveEvidence.pointContentSignature &&
    owner.speed === pointSource.polar.speed && owner.chord === pointSource.polar.chord &&
    Number(owner.reynolds) === Math.round(setup.derived!.reynolds!) &&
    owner.mach === (setup.derived?.mach ?? setup.flowState?.mach),
  "selected remote result differs from the exact signed physical point");
  const attempt = parseRetainedContourExportJson(Buffer.from(String(owner.attempt_text))) as Record<string, unknown>;
  const projected = projectSignedProgressivePoint(pointSource.point, pointSource.polar, envelope,
    checked.report.result.engine, checked.report.result.mesh_recovery_version);
  const numerical = {
    status: projected.status, source: projected.source, regime: projected.regime,
    cl: projected.cl, cd: projected.cd, cm: projected.cm, cl_cd: projected.clCd,
    cl_std: projected.clStd, cd_std: projected.cdStd, cm_std: projected.cmStd,
    stalled: projected.stalled, unsteady: projected.unsteady, converged: projected.converged,
    final_residual: projected.finalResidual, iterations: projected.iterations, y_plus_avg: projected.yPlusAvg,
    y_plus_max: projected.yPlusMax, n_cells: projected.nCells, first_order_fallback: projected.firstOrderFallback,
    strouhal: projected.strouhal, error: projected.error,
  };
  requireExport(Object.entries(numerical).every(([key, value]) => Object.hasOwn(attempt, key) &&
    analysisContentHash(attempt[key]) === analysisContentHash(value)), "selected attempt's numerical evidence differs from the signed point");
  if (owner.evidence_archive_id === null) requireExport(owner.evidence_text !== null &&
    analysisContentHash(parseRetainedContourExportJson(Buffer.from(String(owner.evidence_text)))) === analysisContentHash(projected.evidencePayload),
  "selected attempt payload differs from the original point evidence");
  const reportedManifests = pointSource.point.evidence_artifacts?.filter(artifact => artifact.kind === "manifest") ?? [];
  requireExport(reportedManifests.length === 1 && reportedManifests[0]!.path === s.sourceManifest.originalPath &&
    reportedManifests[0]!.sha256 === s.sourceManifest.sha256 && reportedManifests[0]!.byte_size === s.sourceManifest.byteSize &&
    source.manifest.path === s.sourceManifest.originalPath && source.manifest.sha256 === s.sourceManifest.sha256 &&
    Number(source.manifest.byte_size) === s.sourceManifest.byteSize,
  "original manifest does not match the stored artifact and signed point");
  const manifestBytes = await readRetainedContourExportOriginal(options.sourceRoot, s.sourceManifest.originalPath,
    MAX_MANIFEST_BYTES, s.sourceManifest, options.signal);
  const manifest = parseRetainedContourExportJson(manifestBytes) as Record<string, unknown>;
  const parsedManifest = parseEvidenceManifest(manifestBytes);
  requireExport(parsedManifest.bundled.length === custody.remote.bundledFileCount && manifest.aoaDeg === d.aoaDeg &&
    manifest.speedMps === pointSource.polar.speed && manifest.chordM === pointSource.polar.chord && manifest.unsteady === false,
  "original manifest differs from its bound member count or physical cell");
  const mediaManifest = manifest.media as { instantaneous?: unknown } | undefined;
  const originalImages = mediaManifest?.instantaneous;
  requireExport(originalImages && typeof originalImages === "object" && !Array.isArray(originalImages) &&
    Object.keys(originalImages).length === 8 && ALL_IMAGE_FIELDS.every(field => Object.hasOwn(originalImages, field)),
  "original manifest must name exactly eight instantaneous image paths");
  const root = s.sourceManifest.originalPath.slice(0, -"evidence/evidence_manifest.json".length);
  const casePrefix = `jobs/${d.engineJobId}/cases/${d.engineCaseSlug}/`;
  const angleDirectory = root.slice(casePrefix.length);
  const fields = new Set<string>(), ids = new Set<string>(), paths = new Set<string>();
  const decoded: RetainedAttemptContourExportDryRun["images"][number][] = [];
  const images: RetainedAttemptContourImageInput[] = [];
  for (const row of source.media) {
    const field = row.field as RetainedAttemptContourImageInput["field"];
    const path = String(row.storage_key);
    requireExport(typeof row.id === "string" && UUID.test(row.id) && row.result_id === d.remoteResultId &&
      row.result_attempt_id === request.remoteResultAttemptId && ALL_IMAGE_FIELDS.includes(field) &&
      row.kind === "image" && row.role === "instantaneous" && row.mime_type === "image/png" &&
      row.render_profile_key === "default:v1:zoom2" && row.evidence_sha256 === s.sourceManifest.sha256 &&
      typeof row.sha256 === "string" && HASH.test(row.sha256) && typeof row.byte_size === "number" &&
      Number.isSafeInteger(row.byte_size) && row.byte_size > 0 && row.byte_size <= MAX_RETAINED_CONTOUR_PNG_BYTES &&
      (row.width === null || row.width === 990) && (row.height === null || row.height === 660) &&
      !ids.has(row.id) && !fields.has(field) && !paths.has(path), "media identities, original evidence SHA, dimensions or metadata differ");
    const original = (originalImages as Record<string, unknown>)[field];
    // Engine manifests keep media paths relative to their physical case, e.g.
    // a0/images/pressure.png. Resolve only that exact existing angle directory.
    requireExport(original === `${angleDirectory}images/${field}.png` &&
      (path === `${casePrefix}${original}` || path === `${root}evidence/scaled_media/default_v1_zoom2/v16/${field}.png`),
    "stored contour is not the original physical case or its exact retained scaled output");
    if (path !== `${casePrefix}${original}`) requireExport(row.color_scale_version === 2, "scaled contour requires its original version-2 color scale");
    const image: RetainedAttemptContourImageInput = { remoteMediaId: row.id, field, role: "instantaneous", originalPath: path,
      mimeType: "image/png", sha256: row.sha256, byteSize: row.byte_size, width: 990, height: 660, metadata: metadataFor(row) };
    const bytes = await readRetainedContourExportOriginal(options.sourceRoot, path, MAX_RETAINED_CONTOUR_PNG_BYTES, image, options.signal);
    const pixels = decodeRetainedContourPng(bytes);
    images.push(image);
    decoded.push({ remoteMediaId: image.remoteMediaId, sha256: image.sha256, byteSize: image.byteSize,
      width: 990, height: 660, pixelSha256: pixels.pixelSha256, decoder: pixels.decoder });
    ids.add(row.id); fields.add(field); paths.add(path);
  }
  requireExport(fields.size === 8 && ALL_IMAGE_FIELDS.every(field => fields.has(field)), "requires every one of the eight original fields");
  images.sort((a, b) => a.field.localeCompare(b.field, "en"));
  decoded.sort((a, b) => a.remoteMediaId.localeCompare(b.remoteMediaId, "en"));
  const inventory: RetainedAttemptContourExportInventory = { version: 1, input: { scope: s, images, provenance: request.provenance } };
  requireExport(Buffer.byteLength(canonicalAnalysisJson(inventory)) <= 131072, "metadata-only sync payload exceeds its bound");
  const requestSha256 = analysisContentHash(inventory);
  const signature = analysisContentHash({ contract: CONTRACT, inventory, sourceRootSha256: analysisContentHash(options.sourceRoot),
    state: source, memberSetSha256: manifestMemberSetSha256(parsedManifest.memberSet), decoded });
  const receipt: RetainedAttemptContourExportDryRun = { version: 1, kind: "retained-attempt-contour-export-dry-run",
    signature, requestSha256, executionId: request.executionId, remoteResultAttemptId: request.remoteResultAttemptId, imageCount: 8, images: decoded };
  return { inventory, receipt, baseUrl };
}

async function withVerifiedExport<T>(db: DB, raw: RetainedAttemptContourExportRequest, options: RetainedAttemptContourExportOptions,
  action: (prepared: Awaited<ReturnType<typeof prepareSource>>, owner: ExportSource["owner"]) => Promise<T>) {
  const request = normalizedRequest(raw);
  requireExport(process.env.AIRFOILFOAM_DEPLOYMENT_ROLE === "remote-solver", "requires the existing remote-solver deployment role");
  const sourceRoot = await retainedContourExportSourceRoot(options.sourceRoot);
  await reviewRetainedAttemptContourExportPrivileges(db);
  options.signal?.throwIfAborted();
  return db.transaction(async transaction => {
    const connection = transaction as unknown as DB;
    await connection.execute(sql`SET LOCAL lock_timeout='2s'`);
    await connection.execute(sql`SET LOCAL statement_timeout='20s'`);
    await acquireResultEvidenceLock(connection, request.hubScope.delivery.remoteResultId);
    const source = await loadSource(connection, request);
    const prepared = await prepareSource(request, { ...options, sourceRoot }, source);
    // Re-read the exact owner, current selection, receipt, custody and all eight
    // original media records after file I/O, under their existing row locks.
    requireExport(analysisContentHash(await loadSource(connection, request)) === analysisContentHash(source),
      "source changed during verification; preview again");
    // Complete second byte pass after the DB recheck. The first pass decoded
    // every PNG; equal complete hashes preserve that decode proof without
    // re-encoding or substituting files. No bytes escape this verification.
    const input = prepared.inventory.input;
    await readRetainedContourExportOriginal(sourceRoot, input.scope.sourceManifest.originalPath,
      MAX_MANIFEST_BYTES, input.scope.sourceManifest, options.signal);
    for (const image of input.images) await readRetainedContourExportOriginal(sourceRoot, image.originalPath,
      MAX_RETAINED_CONTOUR_PNG_BYTES, image, options.signal);
    options.signal?.throwIfAborted();
    return action(prepared, source.owner);
  });
}

/** No HTTP, archive-reader installation, mutation, rendering or file write. */
export function dryRunRetainedAttemptContourExport(db: DB, request: RetainedAttemptContourExportRequest,
  options: RetainedAttemptContourExportOptions): Promise<RetainedAttemptContourExportPreview> {
  return withVerifiedExport(db, request, options, async prepared => ({ inventory: prepared.inventory, receipt: prepared.receipt }));
}

async function boundedResponse(response: Response, signal: AbortSignal) {
  if (!response.ok || !response.body || !/^application\/json(?:\s*;|$)/i.test(response.headers.get("content-type") ?? "")) {
    await response.body?.cancel().catch(() => {});
    requireExport(false, "hub refused the exact retained source request; no success receipt was issued");
  }
  const body = response.body;
  requireExport(body, "hub returned no source receipt body");
  const reader = body.getReader(), chunks: Buffer[] = [];
  let size = 0;
  const abort = () => { void reader.cancel().catch(() => {}); };
  signal.addEventListener("abort", abort, { once: true });
  try {
    while (true) {
      signal.throwIfAborted();
      const { value, done } = await reader.read();
      if (done) break;
      size += value.byteLength;
      requireExport(size <= 4096, "hub source receipt exceeds its bound");
      chunks.push(Buffer.from(value));
    }
    signal.throwIfAborted();
    const receipt = parseRetainedContourExportJson(Buffer.concat(chunks)) as RetainedAttemptContourSourceResponse;
    exactKeys(receipt, ["version", "sourceSha256"]);
    requireExport(receipt.version === 1 && typeof receipt.sourceSha256 === "string" && HASH.test(receipt.sourceSha256),
      "hub did not return the exact typed source receipt");
    return receipt;
  } finally { signal.removeEventListener("abort", abort); await reader.cancel().catch(() => {}); reader.releaseLock(); }
}

/** Fresh source proof plus exact preview CAS; one bounded authenticated sync
 * operation to the configured upstream. The hub revalidates the CURRENT owner,
 * receipt and bound archive under lock. A local mirror cannot override refusal. */
export function applyRetainedAttemptContourExport(db: DB, request: RetainedAttemptContourExportRequest,
  inventory: RetainedAttemptContourExportInventory, expectedSignature: string, options: RetainedAttemptContourExportOptions,
  fetcher: typeof fetch = fetch): Promise<RetainedAttemptContourExportApplied> {
  requireExport(typeof expectedSignature === "string" && HASH.test(expectedSignature), "apply requires the exact preview signature");
  const expected = parseRetainedContourExportJson(Buffer.from(canonicalAnalysisJson(inventory))) as RetainedAttemptContourExportInventory;
  exactKeys(expected, ["version", "input"]);
  requireExport(expected.version === 1, "apply requires the exact versioned preview inventory");
  return withVerifiedExport(db, request, options, async (prepared, owner) => {
    requireExport(prepared.receipt.signature === expectedSignature && analysisContentHash(expected) === prepared.receipt.requestSha256,
      "preview no longer matches the original sources or exact inventory; preview again");
    const signal = options.signal ? AbortSignal.any([options.signal, AbortSignal.timeout(20_000)]) : AbortSignal.timeout(20_000);
    const boundedFetcher: typeof fetch = async (target, init) => {
      const response = await fetcher(target, init);
      if (![502, 503, 504].includes(response.status)) return response;
      // The standard retry helper drains retry bodies. Discard these streams
      // first so an upstream failure cannot buffer an unbounded private body.
      await response.body?.cancel().catch(() => {});
      return new Response(null, { status: response.status, headers: response.headers });
    };
    // Node's RequestInit omits the standard cache option in some type versions.
    // Keep the runtime option and explicit proxy directives on every retry.
    const transferInit: RequestInit & { cache: "no-store" } = {
      method: "POST", redirect: "error", cache: "no-store", signal,
      headers: { "content-type": "application/json", "cache-control": "no-store, no-cache", pragma: "no-cache",
        "x-xfoilfoam-solver-token": String(owner.auth_token) },
      body: canonicalAnalysisJson(prepared.inventory),
    };
    const response = await fetchProgressiveRemote(boundedFetcher,
      `${prepared.baseUrl}/progressive-executions/${prepared.receipt.executionId}/retained-contour-source`, transferInit);
    const stored = await boundedResponse(response, signal);
    return { version: 1, kind: "retained-attempt-contour-export-applied", dryRunSignature: expectedSignature,
      requestSha256: prepared.receipt.requestSha256, sourceSha256: stored.sourceSha256, executionId: prepared.receipt.executionId,
      remoteResultAttemptId: prepared.receipt.remoteResultAttemptId, imageCount: 8 };
  });
}
