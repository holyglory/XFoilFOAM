import { createHash } from "node:crypto";
import type { DB } from "@aerodb/db";
import { progressiveCheckpointRetentionHoldSql } from "@aerodb/db/progressive-checkpoint-authority";
import { sql, type SQL } from "drizzle-orm";
import type { ClosedProgressiveBackend } from "./closed-progressive-retention";
import {
  parseProcessorProbeArguments, probeProcessorWorkingFiles, PROCESSOR_PROBE_DEADLINE_MS,
  validateProcessorProbePins, type NativeProcessorProbe, type ProcessorProbePins, type ProcessorProbeResult,
} from "./processor-working-file-probe";

const SHA = /^[a-f0-9]{64}$/;
const KEY = sql`'closedProcessorFileRead'`;
const refused = () => Error("Processor working-file registration refused or did not complete");

export type ProcessorRegistrationEntry = {
  version: 1;
  pins: ProcessorProbePins;
  authoritySha256: string;
  proof: ProcessorProbeResult;
};
export type ProcessorRegistrationResult = {
  version: 1; registered: true; verified: true; casePath: string;
  scopeSha256: string; receiptSha256: string; authorizesCleanup: false;
};
export type ProcessorRegistrationMode = "register" | "verify-registered";

function exactKeys(value: unknown, keys: string[]): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}

/** Registration always probes this serialization, including after a JSONB read.
 * Preview retains its existing operator-supplied serialization and response. */
export function canonicalProcessorRegistrationPins(value: unknown): ProcessorProbePins {
  const { source: s, scopeSha256, receiptSha256, generation, proofGeneration } = validateProcessorProbePins(value);
  return {
    source: { instanceId: s.instanceId, solverId: s.solverId, engineJobId: s.engineJobId,
      planSha256: s.planSha256, readbackSha256: s.readbackSha256,
      scientificSha256: s.scientificSha256, casePath: s.casePath },
    scopeSha256, receiptSha256, generation, proofGeneration,
  };
}

export function parseProcessorRegistrationArguments(args: string[]): {
  mode: ProcessorRegistrationMode; pins: ProcessorProbePins;
} {
  if (args.length !== 2 || (args[0] !== "--register" && args[0] !== "--verify-registered")) throw refused();
  // Reuse every preview input bound, including duplicate-key and compact-JSON checks.
  const pins = canonicalProcessorRegistrationPins(parseProcessorProbeArguments(["--preview", args[1]!]));
  return { mode: args[0] === "--register" ? "register" : "verify-registered", pins };
}

function hash(value: string) { return createHash("sha256").update(value).digest("hex"); }

function validateProof(value: unknown, pins: ProcessorProbePins): asserts value is ProcessorProbeResult {
  const digests = ["requestSha256", "sourceSha256", "scopeSha256", "receiptSha256", "manifestSha256",
    "archiveSha256", "memberSetSha256"];
  // The native source digest uses sorted JSON keys and a trailing newline.
  const source: Record<string, string> = pins.source;
  const sortedSource = Object.fromEntries(Object.keys(source).sort().map(key => [key, source[key]]));
  if (!exactKeys(value, ["version", "preview", "verified", ...digests, "authorizesRegistration", "authorizesCleanup"]) ||
      value.version !== 1 || value.preview !== true || value.verified !== true ||
      value.authorizesRegistration !== false || value.authorizesCleanup !== false ||
      !digests.every(key => typeof value[key] === "string" && SHA.test(value[key] as string)) ||
      value.requestSha256 !== hash(JSON.stringify(pins)) || value.sourceSha256 !== hash(JSON.stringify(sortedSource) + "\n") ||
      value.scopeSha256 !== pins.scopeSha256 || value.receiptSha256 !== pins.receiptSha256) throw refused();
}

type Authority = {
  authority_sha256: string;
  state_sha256: string;
  has_registrations: boolean;
  registrations: unknown;
  entry_matches: boolean | null;
};

/** Hash each complete database row inside PG; no large payloads, credentials or
 * lossy JS numbers leave the database as part of the authority snapshot. */
function rowSet(table: string, where: SQL, value: SQL = sql`to_jsonb(r)`): SQL {
  return sql`(SELECT encode(sha256(convert_to(coalesce(string_agg(stamp,'' ORDER BY stamp),''),'UTF8')),'hex')
    FROM (SELECT encode(sha256(convert_to((${value})::text,'UTF8')),'hex') AS stamp
      FROM ${sql.identifier(table)} r WHERE ${where}) stamps)`;
}

/** A database-only closure snapshot brackets the full service-level probe.
 * These hashes bind all ordinary/scientific readback dependencies, rather than
 * substituting a cached preview for the native and registered-owner checks.
 * The registration map is excluded so independently registered cases coexist. */
function authorityQuery(pins: ProcessorProbePins, mode: "on" | "off", entry?: ProcessorRegistrationEntry,
  freshEntry?: ProcessorRegistrationEntry): SQL {
  const s = pins.source;
  const attempts = sql`SELECT a.id FROM result_attempts a WHERE a.sim_job_id=j.id OR a.engine_job_id=j.engine_job_id`;
  const results = sql`SELECT a.result_id FROM result_attempts a WHERE a.sim_job_id=j.id OR a.engine_job_id=j.engine_job_id`;
  const prefix = sql`('jobs/'||j.id::text||'/%')`;
  const media = sql`r.result_attempt_id IN (${attempts}) OR r.storage_key LIKE ('jobs/'||j.id::text||'/%')`;
  const mediaIds = sql`SELECT m.id FROM result_media m WHERE m.result_attempt_id IN (${attempts})
    OR m.storage_key LIKE ('jobs/'||j.id::text||'/%')`;
  const jobRows = sql`r.sim_job_id=j.id`;
  const attemptRows = sql`r.result_attempt_id IN (${attempts})`;
  // Only immutable source/owner identities enter the durable stamp. Current
  // settings and evidence representations are also pinned across this invocation
  // below, but token rotation or a later valid packed representation is not new
  // provenance for the same immutable remote bundle.
  const identity = sql`jsonb_build_object('job',j.id,'createdAt',j."createdAt",'engine',j.engine_job_id,
    'request',j.request_payload,'status',j.status,'files',j.strip_report->'closedProgressiveFiles',
    'read',j.strip_report->'closedWorkingFileRead','instance',cfg.instance_id,
    'solver',cfg.remote_solver_registered_id,'upstream',cfg.upstream_base_url,
    'promise',jsonb_build_array(p.id,p.registered_solver_id,p.source_base_url))`;
  const state = sql`jsonb_build_object(
    'job',jsonb_build_object('id',j.id,'createdAt',j."createdAt",'engine',j.engine_job_id,
      'request',j.request_payload,'status',j.status,'parent',j.parent_job_id,
      'finished',j."finishedAt",'ingested',j."ingestedAt",'stripped',j.stripped_at,
      'files',j.strip_report->'closedProgressiveFiles','read',j.strip_report->'closedWorkingFileRead'),
    'settings',jsonb_build_object('instance',cfg.instance_id,'solver',cfg.remote_solver_registered_id,
      'upstream',cfg.upstream_base_url,'enabled',cfg.enabled,'mode',cfg.sync_mode,
      'solverEnabled',cfg.remote_solver_enabled,'paused',cfg.remote_solver_transfer_paused,
      'cpu',cfg.remote_solver_cpu_budget,'claims',cfg.remote_solver_claim_size,
      'heartbeat',cfg.remote_solver_heartbeat_interval_seconds,'token',cfg.remote_solver_auth_token),
    'promise',to_jsonb(p),
    'permissions',${rowSet("sync_api_permissions", sql`r.data_type IN ('evidence_artifacts','sweeps')`)},
    'reports',${rowSet("progressive_worker_reports", jobRows, sql`jsonb_build_array(r.sequence,r.content_signature,
      r.assignment_signature,r.stopped_engine_job_id,r.acknowledged_at)`)},
    'attempts',${rowSet("result_attempts", sql`r.id IN (${attempts})`)},
    'results',${rowSet("results", sql`r.id IN (${results})`)},
    'staged',${rowSet("progressive_worker_evidence_attempts", jobRows)},
    'hub',${rowSet("progressive_worker_hub_receipts", jobRows)},
    'archives',${rowSet("progressive_worker_archive_receipts", jobRows)},
    'reclaims',${rowSet("progressive_worker_archive_reclaims", jobRows)},
    'artifacts',${rowSet("solver_evidence_artifacts", sql`${attemptRows} OR r.sim_job_id=j.id
      OR r.engine_job_id=j.engine_job_id OR r.storage_key LIKE ${prefix}`)},
    'references',${rowSet("remote_asset_references", sql`${attemptRows} OR r.local_storage_key LIKE ${prefix}
      OR r.cached_storage_key LIKE ${prefix}`)},
    'fieldRenders',${rowSet("field_render_cache", sql`r.storage_key LIKE ${prefix}`)},
    'packedArchives',${rowSet("attempt_evidence_archives", attemptRows)},
    'packedEvents',${rowSet("attempt_evidence_read_events", attemptRows)},
    'packedProjections',${rowSet("attempt_evidence_read_projections", attemptRows)},
    'media',${rowSet("result_media", media)},
    'mediaBindings',${rowSet("result_media_storage_bindings", sql`r.result_media_id IN (${mediaIds})`)},
    'mediaBlobs',${rowSet("result_media_blobs", sql`r.id IN (SELECT b.blob_id FROM result_media_storage_bindings b
      WHERE b.result_media_id IN (${mediaIds}))`)},
    'classifications',${rowSet("result_classifications", attemptRows)},
    'cfdEvidence',${rowSet("progressive_cfd_evidence", attemptRows)}
  )`;
  return sql`SELECT encode(sha256(convert_to((${identity})::text,'UTF8')),'hex') AS authority_sha256,
      encode(sha256(convert_to((${state})::text,'UTF8')),'hex') AS state_sha256,
      j.strip_report ? ${KEY} AS has_registrations,j.strip_report->${KEY} AS registrations,
      ${entry ? sql`(j.strip_report->${KEY}->${s.casePath})=${JSON.stringify(entry)}::jsonb
        ${freshEntry ? sql`AND (j.strip_report->${KEY}->${s.casePath})=${JSON.stringify(freshEntry)}::jsonb` : sql``}`
        : sql`NULL::boolean`} AS entry_matches
    FROM sim_jobs j JOIN sync_api_settings cfg ON cfg.id=1
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    WHERE current_setting('transaction_read_only')=${mode}
      AND j.id=${s.engineJobId}::uuid AND j.engine_job_id=j.id::text
      AND j.status IN ('done','failed','cancelled') AND j.stripped_at IS NULL
      AND jsonb_typeof(j.strip_report)='object'
      AND cfg.instance_id=${s.instanceId}::uuid AND cfg.remote_solver_registered_id=${s.solverId}::uuid
      AND p.registered_solver_id=cfg.remote_solver_registered_id AND p.source_base_url=cfg.upstream_base_url
      AND j.request_payload->>'upstreamBaseUrl'=cfg.upstream_base_url
      AND cfg.remote_solver_auth_token<>'' AND j.request_payload->>'remoteSolver'='true'
      AND j.request_payload#>>'{remoteProgressiveExecution,solverId}'=${s.solverId}
      AND j.strip_report#>>'{closedProgressiveFiles,outcome}'='duplicate-files'
      AND j.strip_report#>'{closedProgressiveFiles,complete}'='true'::jsonb
      AND j.strip_report#>>'{closedProgressiveFiles,planSha256}'=${s.planSha256}
      AND j.strip_report#>>'{closedProgressiveFiles,scientificSha256}'=${s.scientificSha256}
      AND j.strip_report#>>'{closedWorkingFileRead,plan}'=${s.planSha256}
      AND j.strip_report#>>'{closedWorkingFileRead,workerInstance}'=${s.instanceId}
      AND j.strip_report#>>'{closedWorkingFileRead,assignment}'=j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'
      AND encode(sha256(convert_to((j.strip_report->'closedWorkingFileRead')::text,'UTF8')),'hex')=${s.readbackSha256}
      AND coalesce((j.strip_report#>>'{closedProgressiveFiles,retryAfter}')::timestamptz,'-infinity')<=clock_timestamp()
      AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
      AND coalesce(j."finishedAt",j."ingestedAt",j."updatedAt",j."createdAt")<=clock_timestamp()
      AND NOT EXISTS(SELECT FROM sim_jobs child WHERE child.status IN ('pending','submitted','running','ingesting')
        AND (child.parent_job_id=j.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=j.engine_job_id))
      AND NOT ${progressiveCheckpointRetentionHoldSql(sql`j.id`, sql`j.engine_job_id`)}
      AND NOT EXISTS(SELECT FROM progressive_cfd_attempts ca WHERE ca.sim_job_id=j.id AND ca.outcome='running')
      AND NOT EXISTS(SELECT FROM progressive_worker_reports wr WHERE wr.sim_job_id=j.id AND wr.acknowledged_at IS NULL)
      AND EXISTS(SELECT FROM progressive_worker_reports wr WHERE wr.sim_job_id=j.id
        AND wr.stopped_engine_job_id=j.engine_job_id AND wr.acknowledged_at IS NOT NULL
        AND wr.assignment_signature=j.request_payload#>>'{remoteProgressiveExecution,contentSignature}')
      AND NOT EXISTS(SELECT FROM sim_urans_requests u JOIN results r ON r.id=u.continue_from_result_id
        WHERE u.state IN ('pending','submitted','running','ingesting') AND r.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM sim_precalc_obligation_attempts o JOIN sim_precalc_obligations ob ON ob.id=o.obligation_id
        JOIN result_attempts a ON a.id=o.result_attempt_id WHERE a.sim_job_id=j.id AND ob.state IN ('pending','running'))
      AND NOT EXISTS(SELECT FROM sim_urans_verify_queue v JOIN result_attempts a ON a.id=v.latest_result_attempt_id
        WHERE a.sim_job_id=j.id AND v.state IN ('pending','running') AND v.last_outcome IN ('continuation_pending','continuation_retry_wait'))
      AND EXISTS(SELECT FROM progressive_worker_archive_receipts ar WHERE ar.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM progressive_worker_archive_receipts ar
        LEFT JOIN progressive_worker_hub_receipts h USING(sim_job_id,point_content_signature)
        LEFT JOIN progressive_worker_archive_reclaims r USING(sim_job_id,point_content_signature)
        WHERE ar.sim_job_id=j.id AND (h.sim_job_id IS NULL OR r.completed_at IS NULL))
      AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM solver_evidence_incomplete_quarantines q WHERE q.engine_job_id=j.engine_job_id)
      AND NOT EXISTS(SELECT FROM solver_evidence_orphan_quarantines q WHERE q.engine_job_id=j.engine_job_id)`;
}

function registrations(state: Authority, requested: ProcessorProbePins): Map<string, ProcessorRegistrationEntry> {
  if (typeof state.authority_sha256 !== "string" || !SHA.test(state.authority_sha256) ||
      typeof state.state_sha256 !== "string" || !SHA.test(state.state_sha256) ||
      typeof state.has_registrations !== "boolean") throw refused();
  const entries = new Map<string, ProcessorRegistrationEntry>();
  if (!state.has_registrations) {
    if (state.registrations !== null) throw refused();
    return entries;
  }
  if (state.registrations === null || typeof state.registrations !== "object" || Array.isArray(state.registrations)) throw refused();
  for (const [casePath, entry] of Object.entries(state.registrations)) {
    if (!exactKeys(entry, ["version", "pins", "authoritySha256", "proof"]) || entry.version !== 1 ||
        entry.authoritySha256 !== state.authority_sha256) throw refused();
    const pins = canonicalProcessorRegistrationPins(entry.pins);
    if (casePath !== pins.source.casePath ||
        ["instanceId", "solverId", "engineJobId", "planSha256", "readbackSha256", "scientificSha256"].some(key =>
          pins.source[key as keyof ProcessorProbePins["source"]] !== requested.source[key as keyof ProcessorProbePins["source"]])) throw refused();
    validateProof(entry.proof, pins);
    entries.set(casePath, entry as unknown as ProcessorRegistrationEntry);
  }
  return entries;
}

async function readAuthority(db: DB, pins: ProcessorProbePins, mode: "on" | "off", signal: AbortSignal,
  entry?: ProcessorRegistrationEntry, freshEntry?: ProcessorRegistrationEntry): Promise<Authority> {
  signal.throwIfAborted();
  const rows = await db.execute<Authority>(authorityQuery(pins, mode, entry, freshEntry));
  signal.throwIfAborted();
  if (rows.length !== 1) throw refused();
  const state = rows[0]!;
  registrations(state, pins);
  return state;
}

function result(pins: ProcessorProbePins): ProcessorRegistrationResult {
  return { version: 1, registered: true, verified: true, casePath: pins.source.casePath,
    scopeSha256: pins.scopeSha256, receiptSha256: pins.receiptSha256, authorizesCleanup: false };
}

/** No transfer or native/HTTP call is permitted inside this short transaction. */
async function compareAndSwap(db: DB, pins: ProcessorProbePins, entry: ProcessorRegistrationEntry,
  stateSha256: string, signal: AbortSignal) {
  const stored = await db.transaction(async raw => {
    const tx = raw as unknown as DB;
    signal.throwIfAborted();
    await tx.execute(sql`SELECT set_config('statement_timeout','4500ms',true),set_config('lock_timeout','500ms',true),
      set_config('idle_in_transaction_session_timeout','5000ms',true)`);
    // Keep the worker, upstream and job identities fixed only for these DB reads/writes.
    const locked = await tx.execute(sql`SELECT j.id FROM sim_jobs j JOIN sync_api_settings cfg ON cfg.id=1
      JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
      WHERE j.id=${pins.source.engineJobId}::uuid AND current_setting('transaction_read_only')='off'
      FOR SHARE OF j,cfg,p`);
    if (locked.length !== 1) throw refused();
    const before = await readAuthority(tx, pins, "off", signal, entry);
    if (before.authority_sha256 !== entry.authoritySha256 || before.state_sha256 !== stateSha256) throw refused();
    if (registrations(before, pins).has(pins.source.casePath)) {
      // Exact JSONB equality, including every proof hash. An identical replay never writes.
      if (before.entry_matches !== true) throw refused();
    } else {
      signal.throwIfAborted();
      const changed = await tx.execute(sql`UPDATE sim_jobs AS target SET strip_report=jsonb_set(target.strip_report,
          ARRAY[${KEY}]::text[],coalesce(target.strip_report->${KEY},'{}'::jsonb)
            || jsonb_build_object(${pins.source.casePath}::text,${JSON.stringify(entry)}::jsonb),true)
        FROM (${authorityQuery(pins, "off")}) observed
        WHERE target.id=${pins.source.engineJobId}::uuid AND observed.authority_sha256=${entry.authoritySha256}
          AND observed.state_sha256=${stateSha256}
          AND target.strip_report->${KEY} IS NOT DISTINCT FROM
            ${before.has_registrations ? sql`${JSON.stringify(before.registrations)}::jsonb` : sql`NULL::jsonb`}
          AND NOT coalesce((target.strip_report->${KEY}) ? ${pins.source.casePath},false)
        RETURNING target.id`);
      // A missed CAS performs no write. End its short transaction before
      // reporting the conflict; never try to repair or replace the other owner.
      if (changed.length !== 1) return false;
    }
    const after = await readAuthority(tx, pins, "off", signal, entry);
    if (after.authority_sha256 !== entry.authoritySha256 || after.state_sha256 !== stateSha256 || after.entry_matches !== true) throw refused();
    signal.throwIfAborted();
    return true;
  }, { isolationLevel: "serializable", accessMode: "read write" });
  if (!stored) throw refused();
}

/** The result is produced here by the complete live probe, never supplied by a caller.
 * readDb must be strictly read-only; writeDb is used only after all I/O finishes. */
export async function registerProcessorWorkingFiles(
  readDb: DB, writeDb: DB, files: ClosedProgressiveBackend, request: ProcessorProbePins,
  native: Pick<NativeProcessorProbe, "available" | "verify">, signal: AbortSignal, fetcher: typeof fetch = fetch,
): Promise<ProcessorRegistrationResult> {
  try {
    const pins = canonicalProcessorRegistrationPins(request);
    if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver") throw refused();
    const deadline = AbortSignal.any([signal, AbortSignal.timeout(PROCESSOR_PROBE_DEADLINE_MS)]);
    const before = await readAuthority(readDb, pins, "on", deadline);
    const saved = registrations(before, pins).get(pins.source.casePath);
    if (saved && JSON.stringify(canonicalProcessorRegistrationPins(saved.pins)) !== JSON.stringify(pins)) throw refused();
    const proof = await probeProcessorWorkingFiles(readDb, files, pins, native, deadline, fetcher);
    validateProof(proof, pins);
    const entry: ProcessorRegistrationEntry = { version: 1, pins, authoritySha256: before.authority_sha256, proof };
    const after = await readAuthority(readDb, pins, "on", deadline, saved);
    if (after.authority_sha256 !== entry.authoritySha256 || after.state_sha256 !== before.state_sha256 ||
        (saved && after.entry_matches !== true)) throw refused();
    await compareAndSwap(writeDb, pins, entry, before.state_sha256, deadline);
    const confirmed = await readAuthority(readDb, pins, "on", deadline, entry);
    if (confirmed.authority_sha256 !== entry.authoritySha256 || confirmed.state_sha256 !== before.state_sha256 ||
        confirmed.entry_matches !== true) throw refused();
    deadline.throwIfAborted();
    return result(pins);
  } catch { throw refused(); }
}

/** Read the immutable registration before I/O, force a new remote proof, then
 * compare that exact full entry in PostgreSQL again. There is no write handle. */
export async function verifyRegisteredProcessorWorkingFiles(
  readDb: DB, files: ClosedProgressiveBackend, request: ProcessorProbePins,
  native: Pick<NativeProcessorProbe, "available" | "verify">, signal: AbortSignal, fetcher: typeof fetch = fetch,
): Promise<ProcessorRegistrationResult> {
  try {
    const pins = canonicalProcessorRegistrationPins(request);
    if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver") throw refused();
    const deadline = AbortSignal.any([signal, AbortSignal.timeout(PROCESSOR_PROBE_DEADLINE_MS)]);
    const before = await readAuthority(readDb, pins, "on", deadline);
    const saved = registrations(before, pins).get(pins.source.casePath);
    if (!saved || JSON.stringify(canonicalProcessorRegistrationPins(saved.pins)) !== JSON.stringify(pins)) throw refused();
    const proof = await probeProcessorWorkingFiles(readDb, files, pins, native, deadline, fetcher);
    validateProof(proof, pins);
    const fresh: ProcessorRegistrationEntry = { version: 1, pins, authoritySha256: before.authority_sha256, proof };
    const after = await readAuthority(readDb, pins, "on", deadline, saved, fresh);
    if (after.authority_sha256 !== fresh.authoritySha256 || after.state_sha256 !== before.state_sha256 ||
        after.entry_matches !== true) throw refused();
    deadline.throwIfAborted();
    return result(pins);
  } catch { throw refused(); }
}
