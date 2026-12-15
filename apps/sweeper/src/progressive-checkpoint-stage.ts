import { createHash, randomUUID } from "node:crypto";
import { constants, type BigIntStats } from "node:fs";
import { link, mkdir, open, realpath, statfs, unlink, type FileHandle } from "node:fs/promises";
import { isAbsolute, join, resolve } from "node:path";
import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import {
  analysisContentHash,
  canonicalAnalysisJson,
  progressiveReportedPointSources,
  verifyProgressiveEvidenceCustodyReceipt,
  verifyProgressiveRemoteExecution,
  type DB,
  type ProgressiveEvidenceCustodyReceipt,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db";
import { readProgressiveReport } from "@aerodb/db/progressive-report-reader";
import { sql } from "drizzle-orm";
import { openProgressiveArchive } from "./progressive-archive-reclaim";

const MAX_BYTES = 1024 ** 3;
const TRANSFER_MS = 60_000;
const RETRY_MS = 30_000;
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA256 = /^[a-f0-9]{64}$/;
const ARCHIVE_NAME = "engine_evidence.tar.zst";

export interface CheckpointHub {
  baseUrl: string;
  authToken: string;
}
interface CheckpointProof {
  binding: string;
  path: string;
  file: BigIntStats;
}
export type CheckpointStageOutcome =
  | { kind: "ready"; proof: CheckpointProof | null }
  | { kind: "waiting" | "stop_required"; reason: string };

class CheckpointDrift extends Error {}
class CheckpointDeferred extends Error {}

function requireMatch(value: unknown, message: string): asserts value {
  if (!value) throw new CheckpointDrift(message);
}

function relativeParts(value: string) {
  requireMatch(typeof value === "string" && value.length > 0 && !value.includes("\\") &&
    !value.includes("\0") && !isAbsolute(value) &&
    value.split("/").every(part => part && part !== "." && part !== ".."),
  "Checkpoint archive has an unsafe relative path");
  return value.split("/");
}

// Small, indexed reads only. This snapshot can also be rechecked inside the
// existing intent transaction; report, network and filesystem I/O stay outside it.
async function sourceBinding(db: DB, envelope: ProgressiveRemoteExecutionEnvelope) {
  const checkpoint = envelope.scope.continuation!;
  const rows = await db.execute(sql`
    SELECT job.id,job.engine_job_id,job.status,job."ingestedAt",job.request_payload,
      (job.ingest_lease_expires_at > clock_timestamp()) AS ingesting,
      attempt.id AS attempt_id,attempt.result_id,attempt.aoa_deg,attempt.engine_case_slug,attempt.regime,
      cell.reynolds::text,cell.speed,cell.chord,cell.mach,
      attempt.simulation_preset_revision_id=job.simulation_preset_revision_id AS revision_matches,
      retained.sequence,retained.point_content_signature,retained.receipt AS hub_receipt,
      custody.brokered_upload_id,custody.receipt AS archive_receipt,
      report.content_signature AS report_signature,report.assignment_signature,report.acknowledged_at,
      last.sequence AS last_sequence,last.stopped_engine_job_id,last.acknowledged_at AS stopped_ack,
      last.assignment_signature AS stopped_assignment,
      promise.id AS promise_id,promise.registered_solver_id,promise.source_base_url,
      settings.upstream_base_url,settings.remote_solver_registered_id,
      encode(sha256(convert_to(settings.remote_solver_auth_token,'UTF8')),'hex') AS token_hash
    FROM progressive_worker_hub_receipts retained
    JOIN sim_jobs job ON job.id=retained.sim_job_id
    JOIN result_attempts attempt ON attempt.id=retained.result_attempt_id
      AND attempt.sim_job_id=job.id AND attempt.engine_job_id=job.engine_job_id
    JOIN results cell ON cell.id=attempt.result_id
    JOIN sync_sweep_promises promise ON promise.id::text=job.request_payload->>'syncPromiseId'
    JOIN sync_api_settings settings ON settings.id=1
    LEFT JOIN progressive_worker_archive_receipts custody ON custody.sim_job_id=retained.sim_job_id
      AND custody.point_content_signature=retained.point_content_signature
    JOIN progressive_worker_reports report ON report.sim_job_id=job.id AND report.sequence=retained.sequence
    JOIN LATERAL (SELECT r.sequence,r.stopped_engine_job_id,r.acknowledged_at,r.assignment_signature
      FROM progressive_worker_reports r WHERE r.sim_job_id=job.id ORDER BY r.sequence DESC LIMIT 1) last ON true
    WHERE retained.sim_job_id=${checkpoint.engineJobId}::uuid
      AND retained.receipt->>'resultAttemptId'=${checkpoint.sourceResultAttemptId}
    LIMIT 2
  `);
  requireMatch(rows.length === 1, "Checkpoint has no unique original worker and canonical hub attempt binding");
  const source = rows[0]!;
  const artifacts = await db.execute(sql`
    SELECT id,result_id,result_attempt_id,engine_job_id,engine_case_slug,kind,storage_key,mime_type,sha256,byte_size,metadata
    FROM solver_evidence_artifacts WHERE result_attempt_id=${String(source.attempt_id)}::uuid
      AND kind IN ('engine_bundle','manifest') ORDER BY kind,id LIMIT 3
  `);
  return { source, artifacts };
}

function sameFile(a: BigIntStats, b: BigIntStats) {
  return a.dev === b.dev && a.ino === b.ino && a.size === b.size &&
    a.ctimeNs === b.ctimeNs && a.mtimeNs === b.mtimeNs && b.nlink === 1n;
}

const directoryFlags = constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW;
// Linux descriptor-relative traversal prevents a changed ancestor from turning
// O_NOFOLLOW on the final component into a symlink traversal elsewhere.
async function openDirectory(path: string) {
  requireMatch(isAbsolute(path) && resolve(path) === path, "Checkpoint media root must be an absolute canonical path");
  let directory = await open("/", directoryFlags);
  try {
    for (const part of path.split("/").filter(Boolean)) {
      const child = await open(`/proc/self/fd/${directory.fd}/${part}`, directoryFlags);
      await directory.close();
      directory = child;
    }
    return directory;
  } catch (error) {
    await directory.close();
    throw error;
  }
}

async function ownedDirectory(parent: FileHandle, name: string) {
  const path = `/proc/self/fd/${parent.fd}/${name}`;
  await mkdir(path, { mode: 0o700 }).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== "EEXIST") throw error;
  });
  const directory = await open(path, directoryFlags);
  try {
    const info = await directory.stat();
    requireMatch(info.uid === process.geteuid?.() && (info.mode & 0o022) === 0,
      "Checkpoint input directory is not privately owned");
    return directory;
  } catch (error) {
    await directory.close();
    throw error;
  }
}

async function* fileChunks(file: FileHandle, signal: AbortSignal) {
  const buffer = Buffer.allocUnsafe(1024 ** 2);
  let position = 0;
  for (;;) {
    signal.throwIfAborted();
    const { bytesRead } = await file.read(buffer, 0, buffer.length, position);
    signal.throwIfAborted();
    if (!bytesRead) return;
    yield buffer.subarray(0, bytesRead);
    position += bytesRead;
  }
}

async function verifiedFile(directory: FileHandle, name: string, identity: { sha256: string; byteSize: number }, signal: AbortSignal) {
  let file;
  try { file = await open(`/proc/self/fd/${directory.fd}/${name}`, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return null; throw error; }
  try {
    const before = await file.stat({ bigint: true });
    requireMatch(before.isFile() && before.nlink === 1n && before.size === BigInt(identity.byteSize),
      "Checkpoint cache is not one complete regular archive");
    const hash = createHash("sha256");
    let size = 0;
    for await (const chunk of fileChunks(file, signal)) {
      signal.throwIfAborted();
      size += chunk.length;
      requireMatch(size <= identity.byteSize, "Checkpoint archive exceeds its signed size");
      hash.update(chunk);
    }
    const after = await file.stat({ bigint: true });
    requireMatch(size === identity.byteSize && hash.digest("hex") === identity.sha256 && sameFile(before, after),
      "Checkpoint archive failed its complete signed byte proof");
    return after;
  } finally { await file.close(); }
}

async function localSource(root: string, relative: string) {
  const parts = relativeParts(relative);
  const directory = await openDirectory(join(root, ...parts.slice(0, -1)));
  try {
    const file = await open(`/proc/self/fd/${directory.fd}/${parts.at(-1)!}`,
      constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      const info = await file.stat();
      requireMatch(info.isFile() && info.nlink === 1, "Original checkpoint archive is not a finalized regular file");
      return file;
    } catch (error) {
      await file.close();
      throw error;
    }
  } finally { await directory.close(); }
}

function verifiedEnvelope(value: unknown, expected: Parameters<typeof verifyProgressiveRemoteExecution>[1]) {
  try { return verifyProgressiveRemoteExecution(value, expected); }
  catch { throw new CheckpointDrift("Checkpoint has a changed immutable execution envelope"); }
}

/** Prepare one exact archive, without changing its producer, retention state,
 * evidence rows or source files. The poller below keeps this I/O off dispatch. */
export async function stageProgressiveCheckpoint(
  db: DB, envelope: ProgressiveRemoteExecutionEnvelope, hub: CheckpointHub,
  signal: AbortSignal = AbortSignal.timeout(TRANSFER_MS),
): Promise<CheckpointStageOutcome> {
  if (!envelope.scope.continuation) return { kind: "ready", proof: null };
  const handles: FileHandle[] = [];
  let pending: string | undefined, published: string | undefined;
  let body: ReadableStream<Uint8Array> | undefined;
  let original: FileHandle | undefined;
  try {
    envelope = verifiedEnvelope(envelope, { executionId: envelope.scope.executionId, solverId: envelope.solverId,
      promiseId: envelope.promiseId, contentSignature: envelope.contentSignature });
    const checkpoint = envelope.scope.continuation, unit = envelope.scope.units[0]!;
    requireMatch(checkpoint, "Checkpoint continuation is missing from its verified assignment");
    requireMatch(UUID.test(envelope.scope.executionId) && UUID.test(checkpoint.engineJobId) &&
      UUID.test(checkpoint.sourceResultAttemptId) && checkpoint.extensionId === unit.unitId,
    "Checkpoint execution identity is invalid");
    relativeParts(checkpoint.engineCaseSlug);
    const baseUrl = canonicalRemoteHubBaseUrl(hub.baseUrl);
    const binding = await sourceBinding(db, envelope), source = binding.source;
    const payload = source.request_payload as Record<string, unknown>;
    const raw = payload.remoteProgressiveExecution as Record<string, unknown> | undefined;
    const producer = verifiedEnvelope(raw, {
      solverId: envelope.solverId, promiseId: String(source.promise_id),
      executionId: checkpoint.engineJobId, contentSignature: String(raw?.contentSignature ?? ""),
    });
    requireMatch(payload.remoteSolver === true && source.id === checkpoint.engineJobId &&
      source.engine_job_id === checkpoint.engineJobId && source.engine_case_slug === checkpoint.engineCaseSlug &&
      Number(source.aoa_deg) === unit.alpha && source.regime === "urans" && source.revision_matches === true &&
      source.registered_solver_id === envelope.solverId && source.remote_solver_registered_id === envelope.solverId &&
      source.upstream_base_url === baseUrl && source.source_base_url === baseUrl && payload.upstreamBaseUrl === baseUrl &&
      hub.authToken && source.token_hash === createHash("sha256").update(hub.authToken).digest("hex") &&
      source.assignment_signature === producer.contentSignature && source.acknowledged_at &&
      producer.scope.epochId === envelope.scope.epochId && producer.scope.generationId === envelope.scope.generationId &&
      producer.scope.targetId === envelope.scope.targetId && producer.scope.stage === envelope.scope.stage &&
      producer.request.solver?.force_transient === true &&
      ["pimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"].includes(producer.request.solver.flow_solver_family ?? "") &&
      producer.scope.units.some(candidate => candidate.unitId === unit.unitId && candidate.alpha === unit.alpha),
    "Checkpoint changed its original owner, physical cell or generation");
    requireMatch(payload.engineRequest == null || canonicalAnalysisJson(payload.engineRequest) === canonicalAnalysisJson(producer.request),
      "Checkpoint producer request differs from its original assignment");
    for (const key of ["expected_engine", "airfoil", "fluid", "flow_state", "roughness", "mesh", "urans_mesh",
      "urans_precalc_mesh", "solver", "speeds", "chord_lengths"] as const)
      requireMatch(canonicalAnalysisJson(producer.request[key] ?? null) === canonicalAnalysisJson(envelope.request[key] ?? null),
        "Checkpoint continuation differs from its original physical or numerical request");
    // A terminal, acknowledged physical stop is sufficient even while the old
    // scheduling lease is still active. Waiting for expiry would break warm
    // continuations; a lease alone never proves that its producer has stopped.
    if (source.ingesting || !source.ingestedAt ||
      !["done", "failed", "cancelled"].includes(String(source.status)) || !source.stopped_ack ||
      source.stopped_engine_job_id !== checkpoint.engineJobId || source.stopped_assignment !== producer.contentSignature)
      throw new CheckpointDeferred("Checkpoint producer or original promise has not finished");

    const signed = source.archive_receipt as { receipt?: ProgressiveEvidenceCustodyReceipt } | null;
    let receipt: ProgressiveEvidenceCustodyReceipt | undefined;
    if (signed !== null) {
      requireMatch(signed?.receipt?.source && signed.receipt.remote, "Checkpoint custody receipt is missing its exact source");
      receipt = verifyProgressiveEvidenceCustodyReceipt(signed, hub.authToken, signed.receipt);
      const s = receipt.source, retained = source.hub_receipt as { resultId?: string; resultAttemptId?: string };
      requireMatch(s.progressiveEvidence && receipt.brokeredUploadId === source.brokered_upload_id && UUID.test(receipt.brokeredUploadId) &&
        receipt.canonical.resultAttemptId === checkpoint.sourceResultAttemptId &&
        receipt.canonical.resultAttemptId === retained.resultAttemptId && receipt.canonical.resultId === retained.resultId &&
        s.solverId === envelope.solverId && s.promiseId === producer.promiseId && s.engineJobId === checkpoint.engineJobId &&
        s.engineCaseSlug === checkpoint.engineCaseSlug && s.aoaDeg === unit.alpha &&
        s.remoteResultId === source.result_id && s.remoteResultAttemptId === source.attempt_id &&
        s.progressiveEvidence.sequence === Number(source.sequence) &&
        s.progressiveEvidence.reportContentSignature === source.report_signature &&
        s.progressiveEvidence.pointContentSignature === source.point_content_signature,
      "Checkpoint custody receipt changed the original attempt binding");
    }
    signal.throwIfAborted();
    const report = await readProgressiveReport(db, { sourceKind: "worker", executionId: checkpoint.engineJobId,
      sequence: Number(source.sequence), contentSignature: String(source.report_signature) },
    { solverId: producer.solverId, promiseId: producer.promiseId, assignmentSignature: producer.contentSignature });
    signal.throwIfAborted();
    requireMatch(report.assignmentSignature === producer.contentSignature && report.solverId === producer.solverId &&
      report.promiseId === producer.promiseId && report.result?.job_id === checkpoint.engineJobId,
    "Checkpoint report changed its signed assignment");
    const points = progressiveReportedPointSources(report.result).filter(point => point.contentSignature === source.point_content_signature);
    requireMatch(points.length === 1, "Checkpoint source point is not in its original signed report");
    const { point, polar } = points[0]!;
    requireMatch(point.case_slug === checkpoint.engineCaseSlug && point.aoa_deg === unit.alpha &&
      polar.chord === envelope.request.chord_lengths?.[0] && polar.speed === envelope.request.speeds?.[0],
    "Checkpoint signed report changed its physical condition");
    // Ingestion stores Reynolds as Math.round(input.reynolds) in results.
    // Only that stored integer projection is rounded; full source/child
    // requests and the signed chord/speed comparisons above remain exact.
    for (const key of ["reynolds", "speed", "chord", "mach"] as const)
      if (source[key] != null && polar[key] != null) {
        const reported = key === "reynolds" ? Math.round(polar.reynolds) : polar[key];
        requireMatch(Number(source[key]) === reported, "Checkpoint result cell changed its signed physical condition");
      }
    requireMatch(Array.isArray(point.evidence_artifacts), "Checkpoint signed point has no archive inventory");
    const archives = point.evidence_artifacts.filter(artifact => artifact.kind === "engine_bundle");
    const manifests = point.evidence_artifacts.filter(artifact => artifact.kind === "manifest");
    requireMatch(archives.length === 1 && manifests.length === 1 && binding.artifacts.length === 2,
      "Checkpoint requires one original signed archive and manifest");
    const archive = archives[0]!, manifest = manifests[0]!;
    const evidenceBase = archive.metadata?.evidenceBase;
    requireMatch(typeof evidenceBase === "string", "Checkpoint archive has no exact evidence directory");
    relativeParts(evidenceBase);
    requireMatch(archive.path === `${evidenceBase}/${ARCHIVE_NAME}` && manifest.path === `${evidenceBase}/evidence_manifest.json` &&
      archive.mime_type === "application/zstd" && SHA256.test(archive.sha256) &&
      Number.isSafeInteger(archive.byte_size) && archive.byte_size > 0 && archive.byte_size <= MAX_BYTES &&
      manifest.mime_type === "application/json" && SHA256.test(manifest.sha256) &&
      Number.isSafeInteger(manifest.byte_size) && manifest.byte_size > 0,
    "Checkpoint signed archive identity or size is invalid");
    const prefix = `jobs/${checkpoint.engineJobId}/cases/${checkpoint.engineCaseSlug}/`;
    for (const artifact of [archive, manifest]) {
      const stored = binding.artifacts.find(row => row.kind === artifact.kind);
      requireMatch(stored && stored.result_id === source.result_id && stored.result_attempt_id === source.attempt_id &&
        stored.engine_job_id === checkpoint.engineJobId && stored.engine_case_slug === checkpoint.engineCaseSlug &&
        stored.storage_key === prefix + artifact.path && stored.mime_type === artifact.mime_type &&
        stored.sha256 === artifact.sha256 && Number(stored.byte_size) === artifact.byte_size,
      "Checkpoint local archive or manifest differs from its signed source");
      if (artifact.kind === "engine_bundle") {
        const metadata = stored.metadata as Record<string, unknown>;
        for (const key of ["evidenceBase", "uncompressedTarSha256", "uncompressedTarByteSize", "zstdLevel", "bundledFileCount"])
          requireMatch(metadata?.[key] === artifact.metadata?.[key], "Checkpoint local archive metadata changed");
      }
    }
    if (receipt) {
      const remote = receipt.remote, metadata = archive.metadata!;
      requireMatch(remote.storedSha256 === archive.sha256 && remote.storedByteSize === archive.byte_size &&
        remote.manifestSha256 === manifest.sha256 && remote.manifestByteSize === manifest.byte_size &&
        metadata.uncompressedTarSha256 === remote.tarSha256 && Number(metadata.uncompressedTarByteSize) === remote.tarByteSize &&
        Number(metadata.zstdLevel) === remote.zstdLevel && Number(metadata.bundledFileCount) === remote.bundledFileCount &&
        /^[1-9][0-9]{0,19}$/.test(remote.generation), "Checkpoint custody differs from its exact evidence archive");
    }
    const root = process.env.MEDIA_DIR ?? "/data/airfoilfoam";
    requireMatch(isAbsolute(root) && resolve(root) === root, "Checkpoint media root must be an absolute canonical path");
    // Without custody, a cached copy alone cannot grant the warm-path exception.
    if (!receipt) {
      original = await localSource(root, prefix + archive.path);
      const hash = createHash("sha256"); let size = 0;
      const before = await original.stat({ bigint: true });
      for await (const chunk of fileChunks(original, signal)) {
        signal.throwIfAborted(); size += chunk.length;
        requireMatch(size <= archive.byte_size, "Original checkpoint exceeds its signed size");
        hash.update(chunk);
      }
      requireMatch(size === archive.byte_size && hash.digest("hex") === archive.sha256 &&
        sameFile(before, await original.stat({ bigint: true })), "Original checkpoint differs from its signed archive");
    }
    const media = await openDirectory(root); handles.push(media);
    const inputs = await ownedDirectory(media, ".continuation-inputs"); handles.push(inputs);
    const directory = await ownedDirectory(inputs, envelope.scope.executionId); handles.push(directory);
    const path = join(root, ".continuation-inputs", envelope.scope.executionId, ARCHIVE_NAME);
    const identity = { sha256: archive.sha256, byteSize: archive.byte_size };
    let verified = await verifiedFile(directory, ARCHIVE_NAME, identity, signal);
    if (!verified) {
      const space = await statfs(`/proc/self/fd/${directory.fd}`, { bigint: true });
      if (space.bavail * space.bsize < BigInt(archive.byte_size + MAX_BYTES))
        throw new CheckpointDeferred("Checkpoint staging is waiting for disk headroom");
      if (receipt) body = await openProgressiveArchive(`${baseUrl}/evidence-uploads/${receipt.brokeredUploadId}/download`,
        hub.authToken, receipt.remote, signal);
      const chunks = body ? body as unknown as AsyncIterable<Uint8Array> : fileChunks(original!, signal);
      pending = `/proc/self/fd/${directory.fd}/.pending-${randomUUID()}`;
      const file = await open(pending, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600);
      try {
        const hash = createHash("sha256"); let size = 0;
        for await (const chunk of chunks) {
          signal.throwIfAborted(); size += chunk.length;
          requireMatch(size <= archive.byte_size, "Checkpoint download exceeded its signed size");
          hash.update(chunk); await file.writeFile(chunk);
        }
        requireMatch(size === archive.byte_size && hash.digest("hex") === archive.sha256,
          "Checkpoint download failed its complete signed byte proof");
        await file.sync();
      } finally { await file.close(); }
      const target = `/proc/self/fd/${directory.fd}/${ARCHIVE_NAME}`;
      try { await link(pending, target); published = target; }
      catch (error) { if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error; }
      // The native reader requires st_nlink=1. Finalize and sync BEFORE the
      // proof becomes visible to the submission/intent path.
      await unlink(pending); pending = undefined;
      await directory.sync();
      verified = await verifiedFile(directory, ARCHIVE_NAME, identity, signal);
    }
    requireMatch(verified && await realpath(path) === path, "Checkpoint published path changed");
    requireMatch(analysisContentHash(await sourceBinding(db, envelope)) === analysisContentHash(binding),
      "Checkpoint source changed during archive staging");
    signal.throwIfAborted();
    published = undefined;
    return { kind: "ready", proof: { path, file: verified, binding: analysisContentHash(binding) } };
  } catch (error) {
    const message = error instanceof Error ? error.message : "";
    const code = (error as NodeJS.ErrnoException).code;
    const drift = error instanceof CheckpointDrift || /custody receipt|immutable headers|complete byte proof|signature|signed report|signed content|another dispatch|full report differs|exact stored identity/i.test(message) ||
      // The current hub maps storage outages and generation conflicts alike
      // to 409. Defer that ambiguous response without granting an intent.
      /HTTP (400|401|403|404|410)\b/.test(message) || ["ELOOP", "ENOTDIR"].includes(code ?? "");
    return { kind: drift ? "stop_required" : "waiting", reason: error instanceof CheckpointDrift || error instanceof CheckpointDeferred
      ? error.message : drift ? "Checkpoint authentication or immutable archive verification failed" : "Checkpoint retrieval is deferred; no submission intent was created" };
  } finally {
    if (pending) await unlink(pending).catch(() => undefined);
    if (published) await unlink(published).catch(() => undefined);
    await body?.cancel().catch(() => undefined);
    await original?.close();
    for (const handle of handles.reverse()) await handle.close();
  }
}

/** DB-only check for the existing serialized submission reservation. */
export async function checkpointBindingUnchanged(db: DB, envelope: ProgressiveRemoteExecutionEnvelope, proof: CheckpointProof | null) {
  if (!proof) return true;
  try { return analysisContentHash(await sourceBinding(db, envelope)) === proof.binding; }
  catch (error) { if (error instanceof CheckpointDrift) return false; throw error; }
}

/** Cheap final filesystem check outside admission locks. Full hashes were
 * already checked on both a cache hit and a newly published file. */
export async function checkpointFileUnchanged(proof: CheckpointProof | null) {
  if (!proof) return true;
  try {
    const directory = await openDirectory(resolve(proof.path, ".."));
    try {
      const file = await open(`/proc/self/fd/${directory.fd}/${ARCHIVE_NAME}`, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
      try { return sameFile(proof.file, await file.stat({ bigint: true })); }
      finally { await file.close(); }
    } finally { await directory.close(); }
  } catch (error) {
    if (["ENOENT", "ELOOP", "ENOTDIR"].includes((error as NodeJS.ErrnoException).code ?? "")) return false;
    throw error;
  }
}

type Stage = { key: string; result?: CheckpointStageOutcome; retryAt: number; work?: Promise<void>; controller: AbortController };
const stages = new Map<string, Stage>();
let active: Stage | undefined;

/** No queue and at most one bounded transfer. Every dispatch pass can keep
 * submitting unrelated work while this execution waits for its checkpoint. */
export async function pollProgressiveCheckpointStage(db: DB, envelope: ProgressiveRemoteExecutionEnvelope, hub: CheckpointHub): Promise<CheckpointStageOutcome> {
  if (!envelope.scope.continuation) return { kind: "ready", proof: null };
  const id = envelope.scope.executionId;
  const key = analysisContentHash({ assignment: envelope.contentSignature, baseUrl: hub.baseUrl,
    tokenHash: createHash("sha256").update(hub.authToken).digest("hex"), root: process.env.MEDIA_DIR ?? "/data/airfoilfoam" });
  const previous = stages.get(id);
  if (previous && previous.key !== key) {
    previous.controller.abort();
    return { kind: "stop_required", reason: "Checkpoint execution assignment changed during staging" };
  }
  if (previous?.key === key) {
    if (!previous.result) return { kind: "waiting", reason: "The exact checkpoint is being retrieved" };
    if (previous.result.kind === "ready") {
      try {
        if (await checkpointBindingUnchanged(db, envelope, previous.result.proof) && await checkpointFileUnchanged(previous.result.proof)) {
          // Consume a completed proof once. A later submission attempt starts
          // another bounded operation, including a full hash of a cache hit.
          stages.delete(id);
          return previous.result;
        }
      } catch {
        return { kind: "waiting", reason: "Checkpoint binding recheck is temporarily unavailable" };
      }
      stages.delete(id);
      return { kind: "stop_required", reason: "Checkpoint inputs changed after verified staging" };
    }
    if (Date.now() < previous.retryAt) return previous.result;
  }
  if (active) return { kind: "waiting", reason: "Checkpoint transfer capacity is in use; ordinary dispatch can continue" };
  for (const [execution, stage] of stages)
    if (stage.result && Date.now() >= stage.retryAt) stages.delete(execution);
  const stage: Stage = { key, retryAt: Infinity, controller: new AbortController() };
  stages.set(id, stage); active = stage;
  stage.work = stageProgressiveCheckpoint(db, envelope, hub,
    AbortSignal.any([stage.controller.signal, AbortSignal.timeout(TRANSFER_MS)])).then(result => { stage.result = result; }, () => {
    stage.result = { kind: "waiting", reason: "Checkpoint preparation is deferred" };
  }).finally(() => { stage.retryAt = Date.now() + RETRY_MS; active = undefined; });
  return { kind: "waiting", reason: "Checkpoint retrieval started before submission intent" };
}
