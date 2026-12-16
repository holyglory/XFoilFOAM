import { createHash } from "node:crypto";
import { sql, type SQL } from "drizzle-orm";
import type { DB } from "./client";
import { progressiveCheckpointRetentionHoldSql } from "./progressive-checkpoint-authority";

const SHA = /^[a-f0-9]{64}$/;
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const UINT64 = (1n << 64n) - 1n;
export const PROCESSOR_REGISTRATION_KEY = sql`'closedProcessorFileRead'`;
const refused = () => Error("Processor working-file registration refused or did not complete");

export type ProcessorProbePins = {
  source: {
    instanceId: string; solverId: string; engineJobId: string;
    planSha256: string; readbackSha256: string; scientificSha256: string; casePath: string;
  };
  scopeSha256: string; receiptSha256: string; generation: string; proofGeneration: string;
};
export type ProcessorProbeResult = {
  version: 1; preview: true; verified: true;
  requestSha256: string; sourceSha256: string; scopeSha256: string; receiptSha256: string;
  manifestSha256: string; archiveSha256: string; memberSetSha256: string;
  authorizesRegistration: false; authorizesCleanup: false;
};

function exactKeys(value: unknown, keys: string[]): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}
function generation(value: unknown): value is string {
  return typeof value === "string" && /^[1-9][0-9]{0,19}$/.test(value) && BigInt(value) <= UINT64;
}
export function validateProcessorProbePins(value: unknown): ProcessorProbePins {
  if (!exactKeys(value, ["source", "scopeSha256", "receiptSha256", "generation", "proofGeneration"]) ||
      !exactKeys(value.source, ["instanceId", "solverId", "engineJobId", "planSha256", "readbackSha256", "scientificSha256", "casePath"]))
    throw Error("Processor probe requires exact request pins");
  const source = value.source;
  if (!["instanceId", "solverId", "engineJobId"].every(key => typeof source[key] === "string" && UUID.test(source[key] as string)) ||
      ![source.planSha256, source.readbackSha256, source.scientificSha256, value.scopeSha256, value.receiptSha256]
        .every(pin => typeof pin === "string" && SHA.test(pin)) ||
      !generation(value.generation) || !generation(value.proofGeneration) || typeof source.casePath !== "string")
    throw Error("Processor probe pins are not canonical");
  const match = /^cases\/([A-Za-z0-9._-]{1,255})\/transient_a(0|[1-9][0-9]*)$/.exec(source.casePath);
  if (!match || match[1] === "." || match[1] === ".." || source.casePath.length > 512)
    throw Error("Processor probe requires one exact case");
  return value as unknown as ProcessorProbePins;
}

export type ProcessorRegistrationEntry = {
  version: 1;
  pins: ProcessorProbePins;
  authoritySha256: string;
  proof: ProcessorProbeResult;
};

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

function hash(value: string) { return createHash("sha256").update(value).digest("hex"); }

export function validateProcessorRegistrationProof(value: unknown, pins: ProcessorProbePins): asserts value is ProcessorProbeResult {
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

/** Normalize only JSON key order; every pin and proof value remains exact. */
export function canonicalProcessorRegistrationEntry(value: unknown): ProcessorRegistrationEntry {
  if (!exactKeys(value, ["version", "pins", "authoritySha256", "proof"]) || value.version !== 1 ||
      typeof value.authoritySha256 !== "string" || !SHA.test(value.authoritySha256)) throw refused();
  const pins = canonicalProcessorRegistrationPins(value.pins);
  validateProcessorRegistrationProof(value.proof, pins);
  return { version: 1, pins, authoritySha256: value.authoritySha256, proof: value.proof };
}

type ProcessorRegistrationIdentity = {
  authority_sha256: string;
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

export type ProcessorRegistrationAuthority = ProcessorRegistrationIdentity & { state_sha256: string };

/** A database-only closure snapshot brackets the full service-level probe.
 * These hashes bind all ordinary/scientific readback dependencies, rather than
 * substituting a cached preview for the native and registered-owner checks.
 * The registration map is excluded so independently registered cases coexist. */
export function processorRegistrationAuthorityQuery(pins: ProcessorProbePins, mode: "on" | "off", entry?: ProcessorRegistrationEntry,
  freshEntry?: ProcessorRegistrationEntry): SQL {
  return registrationQuery(pins, mode, entry, freshEntry, true);
}

function registrationQuery(pins: ProcessorProbePins, mode: "on" | "off" | null, entry: ProcessorRegistrationEntry | undefined,
  freshEntry: ProcessorRegistrationEntry | undefined, includeState: boolean): SQL {
  const s = pins.source;
  // The final authority predicates require this exact UUID and engine=id::text.
  // Use those same constants in independent key lookups so PG can plan each
  // owner/path index separately instead of scanning whole tables under an OR.
  const jobId = sql`${s.engineJobId}::uuid`;
  const engineId = sql`(${jobId})::text`;
  const attempts = sql`SELECT id FROM processor_registration_attempts`;
  const results = sql`SELECT result_id FROM processor_registration_attempts`;
  const pathRows = (key: SQL) => sql`starts_with(${key},'jobs/') AND split_part(${key},'/',2)=${engineId}
    AND ${key} LIKE ('jobs/'||${engineId}||'/%')`;
  const mediaIds = sql`SELECT id FROM processor_registration_media`;
  const jobRows = sql`r.sim_job_id=j.id`;
  const attemptRows = sql`r.result_attempt_id IN (${attempts})`;
  // UNION deduplicates row identities, never paths or payloads. A collision or
  // orphan still contributes its complete row, while overlapping owners do not
  // change the original one-stamp-per-row digest. The artifact path index only
  // holds disagreeing/NULL engine owners; matching owners enter the engine arm.
  const artifactIds = sql`SELECT r.id FROM solver_evidence_artifacts r WHERE ${attemptRows}
    UNION SELECT r.id FROM solver_evidence_artifacts r WHERE r.sim_job_id=${jobId}
    UNION SELECT r.id FROM solver_evidence_artifacts r WHERE r.engine_job_id=${engineId}
    UNION SELECT r.id FROM solver_evidence_artifacts r WHERE ${pathRows(sql`r.storage_key`)}
      AND r.engine_job_id IS DISTINCT FROM split_part(r.storage_key,'/',2)`;
  const referenceIds = sql`SELECT r.id FROM remote_asset_references r WHERE ${attemptRows}
    UNION SELECT r.id FROM remote_asset_references r WHERE ${pathRows(sql`r.local_storage_key`)}
    UNION SELECT r.id FROM remote_asset_references r WHERE ${pathRows(sql`r.cached_storage_key`)}`;
  // Both key sets are reused by several row hashes. Materialize only IDs and
  // result IDs once within this statement; all row hashing remains in PG.
  const scopes = includeState ? sql`WITH processor_registration_attempts AS MATERIALIZED (
      SELECT a.id,a.result_id FROM result_attempts a WHERE a.sim_job_id=${jobId}
      UNION SELECT a.id,a.result_id FROM result_attempts a WHERE a.engine_job_id=${engineId}
    ), processor_registration_media AS MATERIALIZED (
      SELECT r.id FROM result_media r WHERE ${attemptRows}
      UNION SELECT r.id FROM result_media r WHERE ${pathRows(sql`r.storage_key`)}
    ) ` : sql``;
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
    'artifacts',${rowSet("solver_evidence_artifacts", sql`r.id IN (${artifactIds})`)},
    'references',${rowSet("remote_asset_references", sql`r.id IN (${referenceIds})`)},
    'fieldRenders',${rowSet("field_render_cache", pathRows(sql`r.storage_key`))},
    'packedArchives',${rowSet("attempt_evidence_archives", attemptRows)},
    'packedEvents',${rowSet("attempt_evidence_read_events", attemptRows)},
    'packedProjections',${rowSet("attempt_evidence_read_projections", attemptRows)},
    'media',${rowSet("result_media", sql`r.id IN (${mediaIds})`)},
    'mediaBindings',${rowSet("result_media_storage_bindings", sql`r.result_media_id IN (${mediaIds})`)},
    'mediaBlobs',${rowSet("result_media_blobs", sql`r.id IN (SELECT b.blob_id FROM result_media_storage_bindings b
      WHERE b.result_media_id IN (${mediaIds}))`)},
    'classifications',${rowSet("result_classifications", attemptRows)},
    'cfdEvidence',${rowSet("progressive_cfd_evidence", attemptRows)}
  )`;
  return sql`${scopes}SELECT encode(sha256(convert_to((${identity})::text,'UTF8')),'hex') AS authority_sha256,
      ${includeState ? sql`encode(sha256(convert_to((${state})::text,'UTF8')),'hex') AS state_sha256,` : sql``}
      j.strip_report ? ${PROCESSOR_REGISTRATION_KEY} AS has_registrations,j.strip_report->${PROCESSOR_REGISTRATION_KEY} AS registrations,
      ${entry ? sql`(j.strip_report->${PROCESSOR_REGISTRATION_KEY}->${s.casePath})=${JSON.stringify(entry)}::jsonb
        ${freshEntry ? sql`AND (j.strip_report->${PROCESSOR_REGISTRATION_KEY}->${s.casePath})=${JSON.stringify(freshEntry)}::jsonb` : sql``}`
        : sql`NULL::boolean`} AS entry_matches
    FROM sim_jobs j JOIN sync_api_settings cfg ON cfg.id=1
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    WHERE ${mode === null ? sql`true` : sql`current_setting('transaction_read_only')=${mode}`}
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

export function processorRegistrationEntries(state: ProcessorRegistrationIdentity, requested: ProcessorProbePins): Map<string, ProcessorRegistrationEntry> {
  if (typeof state.authority_sha256 !== "string" || !SHA.test(state.authority_sha256) ||
      typeof state.has_registrations !== "boolean") throw refused();
  const entries = new Map<string, ProcessorRegistrationEntry>();
  if (!state.has_registrations) {
    if (state.registrations !== null) throw refused();
    return entries;
  }
  if (state.registrations === null || typeof state.registrations !== "object" || Array.isArray(state.registrations)) throw refused();
  for (const [casePath, entry] of Object.entries(state.registrations)) {
    const validated = canonicalProcessorRegistrationEntry(entry);
    if (validated.authoritySha256 !== state.authority_sha256) throw refused();
    const pins = validated.pins;
    if (casePath !== pins.source.casePath ||
        ["instanceId", "solverId", "engineJobId", "planSha256", "readbackSha256", "scientificSha256"].some(key =>
          pins.source[key as keyof ProcessorProbePins["source"]] !== requested.source[key as keyof ProcessorProbePins["source"]])) throw refused();
    entries.set(casePath, entry as unknown as ProcessorRegistrationEntry);
  }
  return entries;
}

export async function readProcessorRegistrationAuthority(db: DB, pins: ProcessorProbePins, mode: "on" | "off", signal: AbortSignal,
  entry?: ProcessorRegistrationEntry, freshEntry?: ProcessorRegistrationEntry): Promise<ProcessorRegistrationAuthority> {
  signal.throwIfAborted();
  const rows = await db.execute<ProcessorRegistrationAuthority>(processorRegistrationAuthorityQuery(pins, mode, entry, freshEntry));
  signal.throwIfAborted();
  if (rows.length !== 1) throw refused();
  const state = rows[0]!;
  if (typeof state.state_sha256 !== "string" || !SHA.test(state.state_sha256)) throw refused();
  processorRegistrationEntries(state, pins);
  return state;
}

/** Pure SELECTs on the authenticated application connection. No pool mode is
 * changed, no registration is written, and no bulky transient evidence snapshot
 * is computed. The final statement checks the exact stored entry and every
 * ordinary closure predicate against the same immutable authority as the CLI. */
export async function readRegisteredProcessorWorkingFiles(
  db: DB, engineJobId: string, casePath: string, signal: AbortSignal,
): Promise<ProcessorRegistrationEntry | null> {
  if (!UUID.test(engineJobId) || !/^cases\/([A-Za-z0-9._-]{1,255})\/transient_a(0|[1-9][0-9]*)$/.test(casePath) ||
      [".", ".."].includes(casePath.split("/")[1]!) || casePath.length > 512) throw refused();
  signal.throwIfAborted();
  const rows = await db.execute(sql`SELECT jsonb_typeof(j.strip_report) AS report_type,
      j.strip_report ? ${PROCESSOR_REGISTRATION_KEY} AS has_registrations,
      jsonb_typeof(j.strip_report->${PROCESSOR_REGISTRATION_KEY}) AS registrations_type,
      (j.strip_report->${PROCESSOR_REGISTRATION_KEY}) ? ${casePath} AS has_entry,
      j.strip_report->${PROCESSOR_REGISTRATION_KEY}->${casePath} AS entry
    FROM sim_jobs j WHERE j.id=${engineJobId}::uuid LIMIT 2`);
  signal.throwIfAborted();
  if (rows.length === 0) return null;
  if (rows.length !== 1) throw refused();
  const row = rows[0]!;
  if (row.report_type === null) return null;
  if (row.report_type !== "object") throw refused();
  if (row.has_registrations === false) {
    if (row.registrations_type !== null || row.entry !== null) throw refused();
    return null;
  }
  if (row.has_registrations !== true || row.registrations_type !== "object") throw refused();
  if (row.has_entry === false) return null;
  if (row.has_entry !== true) throw refused();
  const entry = canonicalProcessorRegistrationEntry(row.entry);
  if (entry.pins.source.engineJobId !== engineJobId || entry.pins.source.casePath !== casePath) throw refused();
  await recheckRegisteredProcessorWorkingFiles(db, entry, signal);
  return entry;
}

/** The final read follows the caller's live owner checks; equality is JSONB,
 * including every proof hash, never a partial comparison or a JS key order. */
export async function recheckRegisteredProcessorWorkingFiles(
  db: DB, saved: ProcessorRegistrationEntry, signal: AbortSignal,
): Promise<void> {
  const entry = canonicalProcessorRegistrationEntry(saved);
  signal.throwIfAborted();
  const current = await db.execute<ProcessorRegistrationIdentity>(
    registrationQuery(entry.pins, null, entry, undefined, false),
  );
  signal.throwIfAborted();
  if (current.length !== 1) throw refused();
  const state = current[0]!;
  if (state.authority_sha256 !== entry.authoritySha256 || state.entry_matches !== true ||
      !processorRegistrationEntries(state, entry.pins).has(entry.pins.source.casePath)) throw refused();
}
