import { createHash } from "node:crypto";
import type { DB } from "@aerodb/db";
import { sql, type SQL } from "drizzle-orm";
import {
  canonicalProcessorRegistrationPins, processorRegistrationEntries,
  readProcessorRegistrationAuthority, validateProcessorRegistrationProof,
  type ProcessorProbePins, type ProcessorProbeResult, type ProcessorRegistrationEntry,
} from "@aerodb/db/processor-working-file-registration";
import type { ClosedProgressiveBackend } from "./closed-progressive-retention";
import {
  parseProcessorProbeArguments, probeProcessorWorkingFiles, PROCESSOR_PROBE_DEADLINE_MS,
  type ProcessorRecoveryResult,
} from "./processor-working-file-probe";

const SHA = /^[a-f0-9]{64}$/;
const refused = () => Error("Processor working-file release refused or did not complete");
export type ProcessorReleaseMode = "preview" | "apply" | "readback";
export type ProcessorReleaseCommand = {
  mode: ProcessorReleaseMode; pins: ProcessorProbePins; expectedIntentSha256: string | null;
};

/** Observations from the LOCAL DEPLOYED readers, not from this sweeper's
 * in-process verifier or a source checkout. A verifier must freshly revalidate
 * the deployment and the original evidence and return the same immutable
 * receipt on replay. A passing fixture is not a deployed reader receipt. */
export type ProcessorDeployedReaderReceipt = {
  version: 1; purpose: "closed-hz-processor-deployed-readers";
  pins: ProcessorProbePins; authoritySha256: string; proof: ProcessorProbeResult;
  deployment: { buildId: string; sourceRevision: string; sourceSha256: string };
  DOWNLOAD: {
    route: "/jobs/{job_id}/files/{path:path}";
    path: string; byteSize: number; sha256: string; status: 200;
    contentSha256: string; gcsGeneration: string; workingFilePlan: string;
  };
  MAINTENANCE: { operation: "restore-dry-run"; proof: ProcessorProbeResult; result: ProcessorRecoveryResult };
};

export interface ProcessorDeployedReaderVerifier {
  verify(pins: ProcessorProbePins, registration: ProcessorRegistrationEntry,
    signal: AbortSignal): Promise<ProcessorDeployedReaderReceipt>;
}

/** There is currently no deployed maintenance-reader attestation protocol.
 * Keep the installed command closed until that independent integration exists.
 * In particular, never infer deployment from an import, health, env flag,
 * registration, caller-provided digest, or a successful native restore here. */
export const unavailableProcessorDeployedReaders: ProcessorDeployedReaderVerifier = {
  async verify() { throw refused(); },
};

function exact(value: unknown, keys: string[]): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}
function sorted(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sorted);
  if (value !== null && typeof value === "object") return Object.fromEntries(
    Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([key, item]) => [key, sorted(item)]));
  return value;
}
/** Match the native custody canonical encoding, including its final newline. */
export function processorReleaseCanonical(value: unknown): string { return JSON.stringify(sorted(value)) + "\n"; }
function equal(left: unknown, right: unknown) { return processorReleaseCanonical(left) === processorReleaseCanonical(right); }

export function validateProcessorDeployedReaderReceipt(value: unknown, pins: ProcessorProbePins,
  saved: ProcessorRegistrationEntry): asserts value is ProcessorDeployedReaderReceipt {
  if (!exact(value, ["version", "purpose", "pins", "authoritySha256", "proof", "deployment", "DOWNLOAD", "MAINTENANCE"]) ||
      value.version !== 1 || value.purpose !== "closed-hz-processor-deployed-readers" ||
      !equal(canonicalProcessorRegistrationPins(value.pins), pins) || value.authoritySha256 !== saved.authoritySha256 ||
      !equal(value.proof, saved.proof) || !exact(value.deployment, ["buildId", "sourceRevision", "sourceSha256"]) ||
      typeof value.deployment.buildId !== "string" || !/^[A-Za-z0-9._-]{1,128}$/.test(value.deployment.buildId) ||
      typeof value.deployment.sourceRevision !== "string" || !/^[a-f0-9]{40}$/.test(value.deployment.sourceRevision) ||
      typeof value.deployment.sourceSha256 !== "string" || !SHA.test(value.deployment.sourceSha256)) throw refused();
  validateProcessorRegistrationProof(value.proof, pins);
  const d = value.DOWNLOAD;
  if (!exact(d, ["route", "path", "byteSize", "sha256", "status", "contentSha256", "gcsGeneration", "workingFilePlan"]) ||
      d.route !== "/jobs/{job_id}/files/{path:path}" || typeof d.path !== "string" ||
      !d.path.startsWith(pins.source.casePath + "/processor") || d.path.length > 4096 ||
      d.path.split("/").some(part => !part || part === "." || part === ".." || part.includes("\\")) ||
      typeof d.byteSize !== "number" || !Number.isSafeInteger(d.byteSize) || d.byteSize < 0 || d.byteSize > 12 * 1024 ** 3 ||
      typeof d.sha256 !== "string" || !SHA.test(d.sha256) || d.status !== 200 || d.contentSha256 !== d.sha256 ||
      d.gcsGeneration !== pins.generation || d.workingFilePlan !== pins.source.planSha256) throw refused();
  const m = value.MAINTENANCE;
  if (!exact(m, ["operation", "proof", "result"]) || m.operation !== "restore-dry-run" || !equal(m.proof, saved.proof) ||
      !exact(m.result, ["version", "verified", "applied", "casePath", "scopeSha256", "receiptSha256", "fileCount", "byteSize",
        "missingCount", "missingBytes", "restoredCount", "restoredBytes", "latestTime", "rankCount", "authorizesCleanup"])) throw refused();
  validateProcessorRegistrationProof(m.proof, pins);
  const r = m.result;
  if (r.version !== 1 || r.verified !== true || r.applied !== false || r.authorizesCleanup !== false ||
      r.casePath !== pins.source.casePath || r.scopeSha256 !== pins.scopeSha256 || r.receiptSha256 !== pins.receiptSha256 ||
      r.restoredCount !== 0 || r.restoredBytes !== 0 ||
      ![r.fileCount, r.byteSize, r.missingCount, r.missingBytes, r.rankCount].every(n =>
        typeof n === "number" && Number.isSafeInteger(n) && n >= 0) ||
      (r.fileCount as number) < 1 || (r.fileCount as number) > 50_000 || (r.byteSize as number) > 12 * 1024 ** 3 ||
      (r.missingCount as number) > (r.fileCount as number) || (r.missingBytes as number) > (r.byteSize as number) ||
      (r.rankCount as number) < 2 || (r.rankCount as number) > 16 || typeof r.latestTime !== "string" ||
      !/^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/.test(r.latestTime) || r.latestTime.length > 64) throw refused();
}

export function parseProcessorReleaseArguments(args: string[]): ProcessorReleaseCommand {
  const mode = args[0]?.slice(2);
  if (!args[0]?.startsWith("--") || !["preview", "apply", "readback"].includes(mode!) ||
      args.length !== (mode === "preview" ? 2 : 3)) throw refused();
  const pins = canonicalProcessorRegistrationPins(parseProcessorProbeArguments(["--preview", args[1]!]));
  const expectedIntentSha256 = mode === "preview" ? null : args[2]!;
  if (expectedIntentSha256 !== null && !SHA.test(expectedIntentSha256)) throw refused();
  return { mode: mode as ProcessorReleaseMode, pins, expectedIntentSha256 };
}

export type ProcessorReleaseResult = {
  version: 1; verified: true; applied: boolean; mode: ProcessorReleaseMode;
  intentSha256: string; readerSha256: string; casePath: string; scopeSha256: string; receiptSha256: string;
  fileCount: number; byteSize: number; eligibleAllocatedBytes: number; missingCount: number;
  missingBytes: number; missingAllocatedBytes: number;
  removedCount: number; removedBytes: number; removedAllocatedBytes: number;
  latestTime: string; rankCount: number; complete: boolean; replayed: boolean;
  metadata: { logicalBytes: number; allocatedBytes: number; intentBytes: number; grantBytes: number; maximumJournalBytes: number };
  authorizesCleanup: false;
};
export type ProcessorReleaseDispatch = {
  mode: ProcessorReleaseMode; expectedIntentSha256: string | null;
  authoritySha256: string; stateSha256: string; reader: ProcessorDeployedReaderReceipt;
  fence(proof: ProcessorProbeResult, phase: "before" | "after", paths: readonly string[]): Promise<void>;
};
export interface ProcessorReleaseNative {
  available(): boolean;
  release(pins: ProcessorProbePins, response: Response, signal: AbortSignal,
    dispatch: ProcessorReleaseDispatch): Promise<ProcessorReleaseResult>;
}

/** Additional wire validation; native manifest authentication remains mandatory. */
export function validateProcessorReleasePaths(paths: unknown, pins: ProcessorProbePins, expectedCount: number): asserts paths is string[] {
  if (!Array.isArray(paths) || paths.length !== expectedCount || paths.length < 1 || paths.length > 50_000) throw refused();
  let previous = "";
  for (const path of paths) {
    if (typeof path !== "string" || path <= previous || path.length > 4096 || !path.startsWith(pins.source.casePath + "/") ||
        path.split("/").some(part => !part || part === "." || part === ".." || part.includes("\\"))) throw refused();
    const tail = path.slice(pins.source.casePath.length + 1);
    const match = /^processor(0|[1-9][0-9]?)\/([^/]+)\/(rho|p|alphat|omega|T|U|k|phi|nut|uniform\/time|uniform\/cumulativeContErr|uniform\/functionObjects\/functionObjectProperties)$/.exec(tail);
    if (!match || Number(match[1]) >= 16 || match[2]!.length > 64 ||
        !/^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/.test(match[2]!) ||
        !/[1-9]/.test(match[2]!.split(/[eE]/)[0]!)) throw refused();
    previous = path;
  }
}

/** Hold the existing rows read by the full scientific/ordinary snapshot. The
 * path vector is sent once by the authenticated native peer and reused for
 * both fences; it is not copied into another durable metadata document. */
async function lockCustody(db: DB, pins: ProcessorProbePins, paths: readonly string[]) {
  const job = pins.source.engineJobId;
  const attempts = sql`SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job}`;
  const inAttempts = sql`r.result_attempt_id IN (${attempts})`;
  const jobRows = sql`r.sim_job_id=${job}::uuid`;
  const path = (key: SQL) => sql`starts_with(${key},${"jobs/" + job + "/"})`;
  const media = sql`SELECT id FROM result_media WHERE result_attempt_id IN (${attempts}) OR ${path(sql`storage_key`)}`;
  const held: [string, SQL][] = [
    ["result_media", sql`${inAttempts} OR ${path(sql`r.storage_key`)}`],
    ["sync_api_permissions", sql`r.data_type IN ('evidence_artifacts','sweeps')`],
    ["progressive_worker_reports", jobRows],
    ["progressive_worker_evidence_attempts", jobRows],
    ["progressive_worker_hub_receipts", jobRows],
    ["progressive_worker_archive_receipts", jobRows],
    ["progressive_worker_archive_reclaims", jobRows],
    ["progressive_cfd_attempts", jobRows],
    ["progressive_worker_evidence_delivery_claims", jobRows],
    ["solver_evidence_artifacts", sql`${inAttempts} OR ${jobRows} OR r.engine_job_id=${job} OR ${path(sql`r.storage_key`)}`],
    ["remote_asset_references", sql`${inAttempts} OR ${path(sql`r.local_storage_key`)} OR ${path(sql`r.cached_storage_key`)}`],
    ["field_render_cache", path(sql`r.storage_key`)],
    ["attempt_evidence_archives", inAttempts],
    ["attempt_evidence_read_events", inAttempts],
    ["attempt_evidence_read_projections", inAttempts],
    ["result_media_storage_bindings", sql`r.result_media_id IN (${media})`],
    ["result_media_blobs", sql`r.id IN (SELECT blob_id FROM result_media_storage_bindings WHERE result_media_id IN (${media}))`],
    ["result_classifications", inAttempts],
    ["progressive_cfd_evidence", inAttempts],
    ["sim_jobs", sql`r.parent_job_id=${job}::uuid OR r.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=${job}`],
    ["sim_urans_requests", sql`r.continue_from_result_id IN (SELECT result_id FROM result_attempts WHERE id IN (${attempts}))`],
    ["sim_precalc_obligation_attempts", inAttempts],
    ["sim_precalc_obligations", sql`r.id IN (SELECT obligation_id FROM sim_precalc_obligation_attempts WHERE result_attempt_id IN (${attempts}))`],
    ["sim_urans_verify_queue", sql`r.latest_result_attempt_id IN (${attempts})`],
    ["progressive_cfd_budget_extensions", sql`r.source_engine_job_id=${job} OR r.source_result_attempt_id IN (${attempts})`],
    ["progressive_historical_raw_archives", jobRows],
    ["solver_evidence_incomplete_quarantines", sql`r.engine_job_id=${job}`],
    ["solver_evidence_orphan_quarantines", sql`r.engine_job_id=${job}`],
  ];
  await db.execute(sql`WITH ${sql.join(held.map(([table, where], i) => sql`${sql.identifier("held_" + i)} AS MATERIALIZED
    (SELECT 1 FROM ${sql.identifier(table)} r WHERE ${where} FOR SHARE OF r)`), sql`, `)}
    SELECT ${sql.join(held.map((_, i) => sql`(SELECT count(*) FROM ${sql.identifier("held_" + i)}) AS ${sql.identifier("count_" + i)}`), sql`, `)}`);
  // Exact membership, including references with broken/null row ownership.
  // Preserve referenced leaves rather than silently deleting canonical bytes.
  const [unreferenced] = await db.execute(sql`WITH planned AS MATERIALIZED (
      SELECT ${"jobs/" + job + "/"}::text || value AS key FROM jsonb_array_elements_text(${JSON.stringify(paths)}::jsonb)
    ) SELECT NOT (
      EXISTS(SELECT FROM result_media WHERE storage_key IN (SELECT key FROM planned)) OR
      EXISTS(SELECT FROM solver_evidence_artifacts WHERE storage_key IN (SELECT key FROM planned)) OR
      EXISTS(SELECT FROM field_render_cache WHERE storage_key IN (SELECT key FROM planned)) OR
      EXISTS(SELECT FROM remote_asset_references WHERE local_storage_key IN (SELECT key FROM planned)
        OR cached_storage_key IN (SELECT key FROM planned))
    ) AS clear,
    NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims
      WHERE sim_job_id=${job}::uuid AND claim_expires_at>clock_timestamp()) AS leases_clear`);
  if (unreferenced?.clear !== true || unreferenced.leases_clear !== true) throw refused();
}

/** Short DB-only fences. All remote ownership checks, original-reader checks,
 * hashing and native work occur outside the transaction. Existing scientific
 * rows are held while the complete PG authority snapshot is rechecked. This
 * is not a new job lease and performs no database writes. */
async function fence(db: DB, pins: ProcessorProbePins, saved: ProcessorRegistrationEntry,
  stateSha256: string, signal: AbortSignal, proof: ProcessorProbeResult, paths: readonly string[]) {
  validateProcessorRegistrationProof(proof, pins);
  if (!equal(proof, saved.proof)) throw refused();
  await db.transaction(async raw => {
    const tx = raw as unknown as DB;
    signal.throwIfAborted();
    await tx.execute(sql`SELECT set_config('statement_timeout','4500ms',true),set_config('lock_timeout','500ms',true),
      set_config('idle_in_transaction_session_timeout','5000ms',true),set_config('jit','off',true)`);
    const locked = await tx.execute(sql`SELECT j.id FROM sim_jobs j JOIN sync_api_settings cfg ON cfg.id=1
      JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
      JOIN registered_remote_solvers r ON r.id=cfg.remote_solver_registered_id
      WHERE j.id=${pins.source.engineJobId}::uuid AND current_setting('transaction_read_only')='off'
        AND r.revoked_at IS NULL FOR SHARE OF j,cfg,p,r`);
    if (locked.length !== 1) throw refused();
    // Lock complete existing scientific ownership, not a row per processor leaf.
    const job = pins.source.engineJobId;
    await tx.execute(sql`WITH held AS (SELECT id FROM results WHERE id IN
      (SELECT result_id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job})
      ORDER BY id FOR SHARE) SELECT count(*) FROM held`);
    await tx.execute(sql`WITH held AS (SELECT id FROM result_attempts
      WHERE sim_job_id=${job}::uuid OR engine_job_id=${job} ORDER BY id FOR SHARE) SELECT count(*) FROM held`);
    await lockCustody(tx, pins, paths);
    const fresh = { ...saved, proof };
    const state = await readProcessorRegistrationAuthority(tx, pins, "off", signal, saved, fresh);
    if (state.authority_sha256 !== saved.authoritySha256 || state.state_sha256 !== stateSha256 ||
        state.entry_matches !== true) throw refused();
    signal.throwIfAborted();
  }, { isolationLevel: "serializable", accessMode: "read write" });
}

/** Internal operator operation only. No route, loop, scheduling hook or caller
 * receipt input is registered. Both deployed readers are independent mandatory
 * prerequisites, including on preview, readback and replay. */
export async function releaseRegisteredProcessorWorkingFiles(
  readDb: DB, fenceDb: DB, files: ClosedProgressiveBackend, command: ProcessorReleaseCommand,
  native: ProcessorReleaseNative, readers: ProcessorDeployedReaderVerifier,
  signal: AbortSignal, fetcher: typeof fetch = fetch,
): Promise<ProcessorReleaseResult> {
  try {
    const { mode, expectedIntentSha256 } = command;
    const pins = canonicalProcessorRegistrationPins(command.pins);
    if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver" ||
        !["preview", "apply", "readback"].includes(mode) ||
        (mode === "preview" ? expectedIntentSha256 !== null : typeof expectedIntentSha256 !== "string" || !SHA.test(expectedIntentSha256))) throw refused();
    const deadline = AbortSignal.any([signal, AbortSignal.timeout(PROCESSOR_PROBE_DEADLINE_MS)]);
    const before = await readProcessorRegistrationAuthority(readDb, pins, "on", deadline);
    const saved = processorRegistrationEntries(before, pins).get(pins.source.casePath);
    if (!saved || !equal(canonicalProcessorRegistrationPins(saved.pins), pins)) throw refused();
    const reader = await readers.verify(pins, saved, deadline);
    validateProcessorDeployedReaderReceipt(reader, pins, saved);
    // Detach from the verifier and bind the actual complete evidence, never
    // accepting a raw success flag or substituting an opaque digest for it.
    const receipt = JSON.parse(processorReleaseCanonical(reader)) as ProcessorDeployedReaderReceipt;
    const readerSha256 = createHash("sha256").update(processorReleaseCanonical(receipt)).digest("hex");
    let released: ProcessorReleaseResult | undefined;
    let authorizedProof: ProcessorProbeResult | undefined;
    const flow: { phase: "before" | "after" | "done"; paths?: readonly string[] } = { phase: "before" };
    await probeProcessorWorkingFiles(readDb, files, pins, {
      available: () => native.available(),
      verify: async (current, response, transferSignal) => {
        released = await native.release(current, response, transferSignal, {
          mode, expectedIntentSha256, authoritySha256: saved.authoritySha256,
          stateSha256: before.state_sha256, reader: receipt,
          fence: async (proof, requestedPhase, paths) => {
            if (flow.phase !== requestedPhase) throw refused();
            validateProcessorReleasePaths(paths, pins, receipt.MAINTENANCE.result.fileCount);
            if (flow.paths && !equal(flow.paths, paths)) throw refused();
            flow.paths ??= Object.freeze([...paths]);
            const checked = await readers.verify(pins, saved, deadline);
            validateProcessorDeployedReaderReceipt(checked, pins, saved);
            if (!equal(checked, receipt)) throw refused();
            await fence(fenceDb, pins, saved, before.state_sha256, deadline, proof, flow.paths);
            authorizedProof = proof;
            flow.phase = requestedPhase === "before" ? "after" : "done";
          },
        });
        if (flow.phase !== "done" || !authorizedProof || released.readerSha256 !== readerSha256) throw refused();
        return authorizedProof;
      },
    }, deadline, fetcher);
    if (!released || !authorizedProof || flow.phase !== "done") throw refused();
    const after = await readProcessorRegistrationAuthority(readDb, pins, "on", deadline, saved, { ...saved, proof: authorizedProof });
    if (after.authority_sha256 !== saved.authoritySha256 || after.state_sha256 !== before.state_sha256 || after.entry_matches !== true) throw refused();
    deadline.throwIfAborted();
    return released;
  } catch { throw refused(); }
}
