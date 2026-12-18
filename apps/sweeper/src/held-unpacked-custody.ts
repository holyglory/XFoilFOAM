import { createHash, randomUUID } from "node:crypto";
import { sql, type SQL } from "drizzle-orm";
import {
  registeredWorkerArchiveOwner,
  verifyProgressiveEvidenceCustodyReceipt,
  type DB,
  type ProgressiveEvidenceCustodyReceipt,
} from "@aerodb/db";
import {
  isFinalProgressiveRemoteReport,
  validateStoredProgressiveReport,
} from "@aerodb/db/progressive-remote-report";
import { progressiveCheckpointRetentionHoldSql } from "@aerodb/db/progressive-checkpoint-authority";
import { assertRegisteredCheckpointReleased } from "./registered-retention-owner";

const SHA = /^[a-f0-9]{64}$/;
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const INSTANCE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const PATH = /^cases\/c[A-Za-z0-9.-]+_u[A-Za-z0-9.-]+\/a[0-9]+\/evidence$/;
const MAX_ARCHIVE_BYTES = 256 * 1024 ** 3;
const MAX_MANIFEST_BYTES = 64 * 1024 ** 2;
const MAX_REPORT_BYTES = 512 * 1024 ** 2;
const MAX_RESTORE_AGE_MS = 10 * 60 * 1000;
const KEY = "heldUnpackedCopies";

export interface HeldUnpackedReportPin {
  simJobId: string;
  assignmentSignature: string;
  sequence: number;
  contentSignature: string;
}
export interface HeldUnpackedScope {
  schemaVersion: 1;
  purpose: "held-hz-complete-pair-forensic-copy";
  source: {
    instanceId: string; solverId: string; engineJobId: string;
    unitId: string; token: string; evidencePath: string; alpha: number;
  };
  archive: { sha256: string; byteSize: number; tarSha256: string; tarByteSize: number };
  manifest: { sha256: string; byteSize: number; closedMemberCount: number; closedMemberSetSha256: string };
  report: HeldUnpackedReportPin;
  stop: HeldUnpackedReportPin & { stoppedEngineJobId: string };
}
/** An authenticated, generation-pinned restoration supplied by the operator.
 * An upload receipt alone is not this proof and never authorizes removal. */
export interface HeldUnpackedRestorationReceipt {
  scopeSha256: string; archiveSha256: string; archiveBytes: number;
  manifestSha256: string; manifestBytes: number;
  generation: string; proofGeneration: string; receiptSha256: string; restoredAt: string;
}
export interface HeldUnpackedPlan {
  state: "planned"; scopeSha256: string; planSha256: string;
  duplicateBytes: number; duplicateCount: number; removedBytes: 0;
}
export interface HeldUnpackedRemoved {
  state: "removed"; scopeSha256: string; planSha256: string;
  duplicateBytes: number; duplicateCount: number; removedBytes: number;
}
export interface HeldUnpackedAcknowledgement {
  schemaVersion: 1;
  ownerSha256: string;
  databaseOwnerSha256: string;
  checkpointOwnerSha256: string;
  scopeSha256: string;
  scope: HeldUnpackedScope;
  receipt: HeldUnpackedRestorationReceipt;
  plan: HeldUnpackedPlan;
  complete: boolean;
  state: "intent" | "applying" | "complete";
  applyToken: string | null;
  result: HeldUnpackedRemoved | null;
}
export interface HeldUnpackedCustodyInput {
  mode: "proof" | "intent" | "apply" | "verify";
  scope: HeldUnpackedScope;
  scopeSha256: string;
  receipt: HeldUnpackedRestorationReceipt;
  plan: HeldUnpackedPlan;
  expectedOwnerSha256?: string;
}
export interface HeldUnpackedCustodyResult {
  ownerSha256: string;
  complete: boolean;
  acknowledgement: HeldUnpackedAcknowledgement | null;
}
export type HeldUnpackedPerform = (
  acknowledgement: Readonly<HeldUnpackedAcknowledgement>,
) => Promise<HeldUnpackedRemoved>;

function requireProof(ok: unknown, message: string): asserts ok {
  if (!ok) throw Error(`Held unpacked custody refused: ${message}`);
}
function exact(value: unknown, keys: string): value is Record<string, unknown> {
  const wanted = keys.split(" ");
  return value !== null && typeof value === "object" && !Array.isArray(value)
    && [Object.prototype, null].includes(Object.getPrototypeOf(value))
    && Reflect.ownKeys(value).length === wanted.length && wanted.every(key => {
      const property = Object.getOwnPropertyDescriptor(value, key);
      return property?.enumerable === true && Object.hasOwn(property, "value");
    });
}
function sha(value: unknown): value is string { return typeof value === "string" && SHA.test(value); }
function uuid(value: unknown): value is string { return typeof value === "string" && UUID.test(value); }
function positive(value: unknown): value is number { return Number.isSafeInteger(value) && Number(value) > 0; }
function generation(value: unknown): value is string {
  return typeof value === "string" && /^[1-9][0-9]{0,19}$/.test(value) && BigInt(value) <= 18446744073709551615n;
}
function hash(value: string) { return createHash("sha256").update(value, "utf8").digest("hex"); }

/** Python sort_keys=True, compact separators, ensure_ascii=True and trailing LF.
 * Integer-valued alpha must be supplied as an actual JSON integer, not 1.0.
 * Unlike canonicalAnalysisJson, key order here is ordinal, not locale order. */
function pythonJson(value: unknown): string {
  if (typeof value === "string")
    return JSON.stringify(value).replace(/[\u007f-\uffff]/g, c => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`);
  if (value === null || typeof value === "boolean") return JSON.stringify(value);
  if (typeof value === "number") {
    requireProof(Number.isFinite(value) && !Object.is(value, -0), "noncanonical JSON number");
    if (Number.isInteger(value)) {
      requireProof(Number.isSafeInteger(value), "integer exceeds the exact JSON range");
      return String(value);
    }
    const text = Math.abs(value) < 1e-4 ? value.toExponential() : JSON.stringify(value);
    return text.replace(/e([+-]?)([0-9]+)$/, (_, sign: string, digits: string) =>
      `e${sign || "+"}${digits.padStart(2, "0")}`);
  }
  if (Array.isArray(value)) return `[${value.map(pythonJson).join(",")}]`;
  requireProof(value !== null && typeof value === "object", "non-JSON value");
  return `{${Object.keys(value).sort().map(key => `${pythonJson(key)}:${pythonJson((value as Record<string, unknown>)[key])}`).join(",")}}`;
}
function identity(value: unknown) { return hash(pythonJson(value) + "\n"); }

/** Native polar_slug uses Python's six-significant-digit :g formatting.
 * Round the exact IEEE-754 value, including ties to even. Parsing a rounded
 * directory name back into a number would reject genuine physical inputs. */
function engineNumberSlug(value: number) {
  const buffer = Buffer.allocUnsafe(8);
  buffer.writeDoubleBE(value);
  const bits = buffer.readBigUInt64BE();
  const exponent = Number((bits >> 52n) & 2047n);
  let numerator = (bits & ((1n << 52n) - 1n)) + (exponent ? 1n << 52n : 0n);
  let denominator = 1n;
  const binaryExponent = exponent ? exponent - 1075 : -1074;
  if (binaryExponent >= 0) numerator <<= BigInt(binaryExponent);
  else denominator <<= BigInt(-binaryExponent);
  let decimalExponent = Number(value.toExponential().split("e")[1]);
  const scale = 5 - decimalExponent;
  if (scale >= 0) numerator *= 10n ** BigInt(scale);
  else denominator *= 10n ** BigInt(-scale);
  let rounded = numerator / denominator;
  const remainder = numerator % denominator;
  if (remainder * 2n > denominator || (remainder * 2n === denominator && rounded % 2n === 1n)) rounded++;
  if (rounded >= 1000000n) { rounded /= 10n; decimalExponent++; }
  const digits = rounded.toString();
  let text: string;
  if (decimalExponent < -4 || decimalExponent >= 6) {
    const mantissa = (digits[0] + "." + digits.slice(1)).replace(/0+$/, "").replace(/\.$/, "");
    text = `${mantissa}e${decimalExponent < 0 ? "-" : "+"}${String(Math.abs(decimalExponent)).padStart(2, "0")}`;
  } else if (decimalExponent < 0) {
    text = "0." + "0".repeat(-decimalExponent - 1) + digits;
  } else {
    const cut = decimalExponent + 1;
    text = digits.slice(0, cut) + (cut < digits.length ? "." + digits.slice(cut) : "0".repeat(cut - digits.length));
  }
  return text.replace(/(\.\d*?)0+$/, "$1").replace(/\.$/, "").replaceAll(".", "p").replaceAll("-", "m");
}

function restoredTime(value: unknown): number {
  requireProof(typeof value === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/.test(value),
    "restoration requires an ISO timestamp");
  const date = Date.parse(value);
  const [year, month, day, hour, minute, second] = value.slice(0, 19).split(/[-T:]/).map(Number);
  const calendar = new Date(Date.UTC(year!, month! - 1, day!));
  requireProof(Number.isFinite(date) && calendar.getUTCFullYear() === year && calendar.getUTCMonth() === month! - 1
    && calendar.getUTCDate() === day && hour! < 24 && minute! < 60 && second! < 60, "invalid restoration timestamp");
  return date;
}
function fresh(receipt: HeldUnpackedRestorationReceipt) {
  const age = Date.now() - restoredTime(receipt.restoredAt);
  requireProof(age >= 0 && age <= MAX_RESTORE_AGE_MS, "restoration is stale or in the future");
}

function validateInput(input: HeldUnpackedCustodyInput, perform?: HeldUnpackedPerform) {
  const hasExpected = input !== null && typeof input === "object" && Object.hasOwn(input, "expectedOwnerSha256");
  requireProof(exact(input, "mode scope scopeSha256 receipt plan" + (hasExpected ? " expectedOwnerSha256" : "")), "input fields differ");
  requireProof(["proof", "intent", "apply", "verify"].includes(input.mode), "unknown mode");
  requireProof(perform === undefined || (input.mode === "apply" && typeof perform === "function"), "callback outside apply");
  requireProof(input.mode === "proof" || sha(input.expectedOwnerSha256), "expected owner is required");
  requireProof(!hasExpected || sha(input.expectedOwnerSha256), "invalid expected owner");
  const s = input.scope;
  requireProof(exact(s, "schemaVersion purpose source archive manifest report stop") && s.schemaVersion === 1
    && s.purpose === "held-hz-complete-pair-forensic-copy", "scope fields differ");
  requireProof(exact(s.source, "instanceId solverId engineJobId unitId token evidencePath alpha"), "source fields differ");
  const source = s.source;
  requireProof(typeof source.instanceId === "string" && INSTANCE.test(source.instanceId)
    && [source.solverId, source.engineJobId, source.unitId, source.token].every(uuid)
    && typeof source.evidencePath === "string" && source.evidencePath.length <= 300 && PATH.test(source.evidencePath)
    && typeof source.alpha === "number" && Number.isFinite(source.alpha), "invalid exact source");
  requireProof(exact(s.archive, "sha256 byteSize tarSha256 tarByteSize")
    && exact(s.manifest, "sha256 byteSize closedMemberCount closedMemberSetSha256"), "pair fields differ");
  requireProof([s.archive.sha256, s.archive.tarSha256, s.manifest.sha256, s.manifest.closedMemberSetSha256].every(sha)
    && [s.archive.byteSize, s.archive.tarByteSize, s.manifest.byteSize, s.manifest.closedMemberCount].every(positive)
    && s.archive.byteSize <= MAX_ARCHIVE_BYTES && s.archive.tarByteSize <= MAX_ARCHIVE_BYTES
    && s.manifest.byteSize <= MAX_MANIFEST_BYTES, "invalid pair pins or native byte caps");
  for (const [name, pin] of [["report", s.report], ["stop", s.stop]] as const) {
    requireProof(exact(pin, "simJobId assignmentSignature sequence contentSignature" + (name === "stop" ? " stoppedEngineJobId" : ""))
      && uuid(pin.simJobId) && sha(pin.assignmentSignature) && sha(pin.contentSignature) && positive(pin.sequence), "invalid report pins");
  }
  requireProof(s.report.simJobId === source.engineJobId && s.stop.simJobId === source.engineJobId
    && s.stop.stoppedEngineJobId === source.engineJobId && s.report.sequence === s.stop.sequence
    && s.report.assignmentSignature === s.stop.assignmentSignature && s.report.contentSignature === s.stop.contentSignature,
    "report and stop must be the identical source job terminal report");
  const canonical = pythonJson(s) + "\n";
  requireProof(Buffer.byteLength(canonical) <= 64 * 1024 && sha(input.scopeSha256) && hash(canonical) === input.scopeSha256,
    "canonical scope SHA-256 differs");
  const r = input.receipt;
  requireProof(exact(r, "scopeSha256 archiveSha256 archiveBytes manifestSha256 manifestBytes generation proofGeneration receiptSha256 restoredAt")
    && [r.scopeSha256, r.archiveSha256, r.manifestSha256, r.receiptSha256].every(sha)
    && [r.archiveBytes, r.manifestBytes].every(positive) && generation(r.generation) && generation(r.proofGeneration)
    && r.scopeSha256 === input.scopeSha256 && r.archiveSha256 === s.archive.sha256 && r.archiveBytes === s.archive.byteSize
    && r.manifestSha256 === s.manifest.sha256 && r.manifestBytes === s.manifest.byteSize, "restoration pins differ");
  restoredTime(r.restoredAt);
  const p = input.plan;
  requireProof(exact(p, "state scopeSha256 planSha256 duplicateBytes duplicateCount removedBytes") && p.state === "planned"
    && p.scopeSha256 === input.scopeSha256 && sha(p.planSha256) && positive(p.duplicateBytes) && positive(p.duplicateCount)
    && p.duplicateCount === s.manifest.closedMemberCount - 1 && p.duplicateBytes <= s.archive.tarByteSize
    && p.duplicateBytes <= MAX_ARCHIVE_BYTES && p.removedBytes === 0, "native duplicate plan differs");
  if (input.mode === "intent" || input.mode === "apply") fresh(r);
}

function rowSet(table: string, where: SQL, value: SQL = sql`to_jsonb(x)`): SQL {
  return sql`(SELECT encode(sha256(convert_to(coalesce(string_agg(stamp,'' ORDER BY stamp),''),'UTF8')),'hex')
    FROM (SELECT encode(sha256(convert_to((${value})::text,'UTF8')),'hex') stamp FROM ${sql.identifier(table)} x WHERE ${where}) stamps)`;
}
function pathOwned(key: SQL, scope: HeldUnpackedScope): SQL {
  const path = scope.source.evidencePath, prefix = `jobs/${scope.source.engineJobId}/${path}`;
  return sql`(${key}=${prefix} OR starts_with(${key},${prefix + "/"}) OR ${key}=${path} OR starts_with(${key},${path + "/"})
    OR strpos(${key},${"/" + prefix + "/"})>0
    OR strpos(${key},${`/jobs/${scope.source.engineJobId}/files/${path}/`})>0)`;
}

/** This is deliberately separate from regular point/result retention. Every
 * absent-owner predicate is rechecked under the source/report row locks. */
async function databaseOwner(db: DB, scope: HeldUnpackedScope, lock = false) {
  const id = scope.source.engineJobId, pin = scope.report;
  const attempts = sql`SELECT id FROM result_attempts WHERE sim_job_id=${id}::uuid OR engine_job_id=${id}`;
  const jobRows = sql`x.sim_job_id=${id}::uuid`;
  const ownedRows = sql`x.sim_job_id=${id}::uuid OR x.engine_job_id=${id}`;
  const paths = sql`SELECT storage_key AS key FROM solver_evidence_artifacts
    UNION ALL SELECT storage_key FROM result_media UNION ALL SELECT engine_url FROM result_media
    UNION ALL SELECT storage_key FROM field_render_cache
    UNION ALL SELECT local_storage_key FROM result_media_storage_bindings
    UNION ALL SELECT local_storage_key FROM remote_asset_references
    UNION ALL SELECT cached_storage_key FROM remote_asset_references
    UNION ALL SELECT remote_download_url FROM remote_asset_references`;
  const [row] = await db.execute(sql`WITH RECURSIVE descendants AS (
      SELECT child.id,child.engine_job_id,child.status FROM sim_jobs child WHERE child.parent_job_id=${id}::uuid
        OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=${id}
      UNION SELECT child.id,child.engine_job_id,child.status FROM sim_jobs child JOIN descendants d
        ON child.parent_job_id=d.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=d.engine_job_id
    ) SELECT j.strip_report->${KEY} AS saved,
      encode(sha256(convert_to(jsonb_build_object(
        'job',to_jsonb(j)-'strip_report','otherStripReport',j.strip_report-${KEY},'settings',to_jsonb(cfg),'promise',to_jsonb(p),
        'resolvedTerminalReport',encode(sha256(convert_to(public.resolve_progressive_report(to_jsonb(r))::text,'UTF8')),'hex'),
        'reports',${rowSet("progressive_worker_reports", jobRows)},
        'attempts',${rowSet("result_attempts", ownedRows)},
        'packedAttempts',${rowSet("attempt_evidence_archives", sql`x.result_attempt_id IN (${attempts})`)},
        'artifacts',${rowSet("solver_evidence_artifacts", sql`x.engine_job_id=${id} OR x.result_attempt_id IN (${attempts})`)},
        'media',${rowSet("result_media", sql`x.result_attempt_id IN (${attempts})`)},
        'references',${rowSet("remote_asset_references", sql`x.result_attempt_id IN (${attempts})`)},
        'staged',${rowSet("progressive_worker_evidence_attempts", jobRows)},
        'hub',${rowSet("progressive_worker_hub_receipts", jobRows)},
        'archives',${rowSet("progressive_worker_archive_receipts", jobRows)},
        'reclaims',${rowSet("progressive_worker_archive_reclaims", jobRows)},
        'descendants',(SELECT coalesce(jsonb_agg(to_jsonb(d) ORDER BY d.id),'[]'::jsonb) FROM descendants d)
      )::text,'UTF8')),'hex') AS database_sha,
      encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') AS report_row_sha,
      ${lock ? sql`NULL::jsonb` : sql`public.resolve_progressive_report(to_jsonb(r))`} AS full_report
    FROM sim_jobs j JOIN sync_api_settings cfg ON cfg.id=1
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    JOIN progressive_worker_reports r ON r.sim_job_id=j.id AND r.sequence=${pin.sequence}
      AND r.content_signature=${pin.contentSignature} AND r.assignment_signature=${pin.assignmentSignature}
    JOIN progressive_worker_reports stopped ON stopped.sim_job_id=j.id AND stopped.sequence=${scope.stop.sequence}
      AND stopped.content_signature=${scope.stop.contentSignature} AND stopped.assignment_signature=${scope.stop.assignmentSignature}
    WHERE j.id=${id}::uuid AND j.engine_job_id=j.id::text AND j.status='cancelled' AND j.engine_state='cancelled'
      AND j.stripped_at IS NULL AND j.ingest_lease_token IS NULL AND j.ingest_lease_expires_at IS NULL
      AND jsonb_typeof(j.strip_report)='object'
      AND NOT j.strip_report ?| ARRAY['closedProgressiveFiles','closedProgressiveSiblingFiles','historicalRawFiles','closedWorkingFileRead','closedProcessorFileRead']
      AND cfg.instance_id::text=${scope.source.instanceId} AND cfg.remote_solver_registered_id=${scope.source.solverId}::uuid
      AND cfg.remote_solver_auth_token<>'' AND cfg.remote_solver_transfer_paused=false
      AND p.registered_solver_id=cfg.remote_solver_registered_id AND p.source_base_url=cfg.upstream_base_url AND p.status='cancelled'
      AND j.request_payload->>'remoteSolver'='true' AND j.request_payload->>'upstreamBaseUrl'=cfg.upstream_base_url
      AND j.request_payload#>>'{remoteProgressiveExecution,solverId}'=${scope.source.solverId}
      AND j.request_payload#>>'{remoteProgressiveExecution,promiseId}'=p.id::text
      AND j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'=${pin.assignmentSignature}
      AND r.acknowledged_at IS NOT NULL AND stopped.acknowledged_at IS NOT NULL
      AND r.stopped_engine_job_id=j.engine_job_id AND stopped.stopped_engine_job_id=j.engine_job_id
      AND r.report#>>'{status,state}'='cancelled' AND stopped.report#>>'{status,state}'='cancelled'
      AND r.report#>>'{stopProof,execution_stopped}'='true' AND stopped.report#>>'{stopProof,execution_stopped}'='true'
      AND r.archived_at IS NULL AND r.archive_bundle_id IS NULL AND stopped.archived_at IS NULL AND stopped.archive_bundle_id IS NULL
      AND octet_length(public.resolve_progressive_report(to_jsonb(r))::text) BETWEEN 1 AND ${MAX_REPORT_BYTES}
      AND octet_length(public.resolve_progressive_report(to_jsonb(stopped))::text) BETWEEN 1 AND ${MAX_REPORT_BYTES}
      AND NOT EXISTS(SELECT FROM progressive_worker_reports later WHERE later.sim_job_id=j.id
        AND (later.sequence>r.sequence OR later.acknowledged_at IS NULL))
      AND NOT EXISTS(SELECT FROM progressive_worker_report_conflicts c WHERE c.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM descendants d WHERE d.status IN ('pending','submitted','running','ingesting'))
      AND NOT ${progressiveCheckpointRetentionHoldSql(sql`j.id`, sql`j.engine_job_id`)}
      AND NOT EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=j.id AND a.outcome='running')
      AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM progressive_worker_archive_deliveries c WHERE c.sim_job_id=j.id AND c.claim_token IS NOT NULL)
      AND NOT EXISTS(SELECT FROM progressive_worker_archive_reclaims c WHERE c.sim_job_id=j.id AND (c.claim_token IS NOT NULL OR c.completed_at IS NULL))
      AND NOT EXISTS(SELECT FROM result_attempts a WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.engine_job_id) AND a.aoa_deg=${scope.source.alpha})
      AND NOT EXISTS(SELECT FROM (${paths}) referenced WHERE ${pathOwned(sql`referenced.key`, scope)})
      AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM solver_evidence_incomplete_quarantines q WHERE q.engine_job_id=j.engine_job_id)
      AND NOT EXISTS(SELECT FROM solver_evidence_orphan_quarantines q WHERE q.engine_job_id=j.engine_job_id)
      AND NOT EXISTS(SELECT FROM sim_urans_requests u JOIN results result ON result.id=u.continue_from_result_id
        WHERE result.sim_job_id=j.id AND u.state IN ('pending','submitted','running','ingesting'))
      AND NOT EXISTS(SELECT FROM sim_precalc_obligation_attempts o JOIN sim_precalc_obligations ob ON ob.id=o.obligation_id
        JOIN result_attempts a ON a.id=o.result_attempt_id WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.engine_job_id) AND ob.state IN ('pending','running'))
      AND NOT EXISTS(SELECT FROM sim_urans_verify_queue v JOIN result_attempts a ON a.id=v.latest_result_attempt_id
        WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.engine_job_id) AND v.state IN ('pending','running')
          AND v.last_outcome IN ('continuation_pending','continuation_retry_wait'))
      AND NOT EXISTS(SELECT FROM result_media_repairs repair WHERE repair.result_attempt_id IN (${attempts})
        AND (repair.state IN ('pending','running','retry_wait') OR repair.claim_token IS NOT NULL))
      AND NOT EXISTS(SELECT FROM result_media_storage_uploads upload JOIN result_media media ON media.id=upload.result_media_id
        WHERE media.result_attempt_id IN (${attempts}))
      AND NOT EXISTS(SELECT FROM progressive_worker_archive_receipts ar
        LEFT JOIN progressive_worker_hub_receipts h USING(sim_job_id,point_content_signature)
        LEFT JOIN progressive_worker_archive_reclaims reclaim USING(sim_job_id,point_content_signature)
        WHERE ar.sim_job_id=j.id AND (h.sim_job_id IS NULL OR reclaim.completed_at IS NULL))
      ${lock ? sql`FOR UPDATE OF j,cfg,p,r,stopped NOWAIT` : sql``}`);
  requireProof(row && sha(row.database_sha) && sha(row.report_row_sha), "source ownership, terminal reports, references or competing work changed");
  return { databaseSha256: row.database_sha, reportRowSha256: row.report_row_sha, report: row.full_report, saved: row.saved };
}

async function signedSiblings(db: DB, scope: HeldUnpackedScope, authToken: string, promiseId: string) {
  const id = scope.source.engineJobId;
  const rows = await db.execute(sql`WITH staged AS (SELECT DISTINCT result_attempt_id,point_content_signature
      FROM progressive_worker_evidence_attempts WHERE sim_job_id=${id}::uuid), pairs AS (
      SELECT * FROM staged UNION SELECT result_attempt_id,point_content_signature FROM progressive_worker_hub_receipts WHERE sim_job_id=${id}::uuid)
    SELECT a.id,a.result_id,a.sim_job_id,a.engine_job_id,a.engine_case_slug,a.aoa_deg,staged.point_content_signature,
      ar.receipt,ar.brokered_upload_id,h.receipt AS hub,reclaim.completed_at
    FROM result_attempts a FULL JOIN pairs ON pairs.result_attempt_id=a.id
    LEFT JOIN staged ON staged.result_attempt_id=pairs.result_attempt_id AND staged.point_content_signature=pairs.point_content_signature
    LEFT JOIN progressive_worker_archive_receipts ar ON ar.sim_job_id=${id}::uuid AND ar.point_content_signature=pairs.point_content_signature
    LEFT JOIN progressive_worker_hub_receipts h ON h.sim_job_id=ar.sim_job_id AND h.point_content_signature=ar.point_content_signature AND h.result_attempt_id=a.id
    LEFT JOIN progressive_worker_archive_reclaims reclaim ON reclaim.sim_job_id=ar.sim_job_id AND reclaim.point_content_signature=ar.point_content_signature
    WHERE a.sim_job_id=${id}::uuid OR a.engine_job_id=${id} OR pairs.result_attempt_id IS NOT NULL
    ORDER BY a.id,staged.point_content_signature LIMIT 257`);
  requireProof(rows.length <= 256 && new Set(rows.map(row => row.id)).size === rows.length, "ambiguous or oversized signed sibling set");
  for (const row of rows) {
    const signed = row.receipt as { receipt?: ProgressiveEvidenceCustodyReceipt } | null;
    requireProof(signed?.receipt && row.completed_at && uuid(row.id), "an earlier retained attempt lacks acknowledged archive custody");
    const receipt = verifyProgressiveEvidenceCustodyReceipt(signed, authToken, signed.receipt);
    const hub = row.hub as { resultId?: string; resultAttemptId?: string } | null;
    requireProof(receipt.source.engineJobId === id && receipt.source.solverId === scope.source.solverId
      && row.sim_job_id === id && row.engine_job_id === id
      && receipt.source.promiseId === promiseId && receipt.source.remoteResultAttemptId === row.id
      && receipt.source.remoteResultId === row.result_id && receipt.source.engineCaseSlug === row.engine_case_slug
      && row.engine_case_slug === scope.source.evidencePath.split("/")[1]
      && receipt.source.aoaDeg === Number(row.aoa_deg) && receipt.source.aoaDeg !== scope.source.alpha
      && receipt.source.progressiveEvidence.pointContentSignature === row.point_content_signature
      && receipt.brokeredUploadId === row.brokered_upload_id && receipt.canonical.resultId === hub?.resultId
      && receipt.canonical.resultAttemptId === hub?.resultAttemptId,
      "signed earlier attempt owner differs");
    const source = receipt.source.progressiveEvidence;
    requireProof(positive(source.sequence) && source.sequence <= scope.report.sequence && sha(source.reportContentSignature),
      "signed earlier attempt report pin differs");
    const [acknowledged] = await db.execute(sql`SELECT 1 FROM progressive_worker_evidence_attempts a
      JOIN progressive_worker_reports r ON r.sim_job_id=a.sim_job_id AND r.sequence=a.sequence
      WHERE a.sim_job_id=${id}::uuid AND a.result_attempt_id=${row.id}::uuid
        AND a.point_content_signature=${row.point_content_signature} AND a.sequence=${source.sequence}
        AND r.content_signature=${source.reportContentSignature} AND r.assignment_signature=${scope.report.assignmentSignature}
        AND r.acknowledged_at IS NOT NULL`);
    requireProof(acknowledged, "signed earlier attempt has no exact acknowledged source report");
  }
}

function freeze<T>(value: T): T {
  if (value && typeof value === "object") {
    for (const item of Object.values(value)) freeze(item);
    Object.freeze(value);
  }
  return value;
}
function matchesRemoved(value: unknown, input: HeldUnpackedCustodyInput): value is HeldUnpackedRemoved {
  return exact(value, "state scopeSha256 planSha256 duplicateBytes duplicateCount removedBytes") && value.state === "removed"
    && value.scopeSha256 === input.scopeSha256 && value.planSha256 === input.plan.planSha256
    && value.duplicateBytes === input.plan.duplicateBytes && value.duplicateCount === input.plan.duplicateCount
    && value.removedBytes === input.plan.duplicateBytes;
}
function savedAcknowledgement(value: unknown, expected: HeldUnpackedAcknowledgement, input: HeldUnpackedCustodyInput) {
  if (value === null) return null;
  requireProof(exact(value, "schemaVersion ownerSha256 databaseOwnerSha256 checkpointOwnerSha256 scopeSha256 scope receipt plan complete state applyToken result"),
    "stored acknowledgement is corrupt");
  const saved = value as unknown as HeldUnpackedAcknowledgement;
  requireProof(identity({ ...saved, state: "intent", complete: false, applyToken: null, result: null }) === identity(expected),
    "stored immutable intent differs");
  requireProof((saved.state === "intent" && saved.complete === false && saved.applyToken === null && saved.result === null)
    || (saved.state === "applying" && saved.complete === false && uuid(saved.applyToken) && saved.result === null)
    || (saved.state === "complete" && saved.complete === true && uuid(saved.applyToken) && matchesRemoved(saved.result, input)),
    "stored completion is corrupt");
  return saved;
}
async function compareAndSet(db: DB, id: string, before: HeldUnpackedAcknowledgement | null, after: HeldUnpackedAcknowledgement) {
  const rows = await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,ARRAY[${KEY}],${JSON.stringify(after)}::jsonb)
    WHERE id=${id}::uuid AND stripped_at IS NULL
      AND ${before === null ? sql`NOT strip_report ? ${KEY}` : sql`strip_report->${KEY}=${JSON.stringify(before)}::jsonb`}
    RETURNING id`);
  requireProof(rows.length === 1, "durable intent compare-and-set failed");
}

/** Four-stage operator protocol. Proof/verify never write. The caller retains
 * both the cloud copy and local archive and supplies real locked native proof.
 * No routes, shell, cloud adapter, result mutation or ordinary retention calls.
 *
 * Apply commits a one-use invocation fence before its guarded callback. A
 * callback/connection/commit failure leaves state=applying, complete=false;
 * retries refuse rather than execute twice. PostgreSQL cannot roll back native
 * unlinks. Such an interrupted operation needs explicit operator reconciliation,
 * never an automatic retry or a fabricated completion in read-only verify.
 * The supplied DB must be the top-level connection: wrapping this protocol in
 * an outer transaction would make its explicit intent/fence non-durable.
 */
export async function heldUnpackedCustody(
  db: DB, input: HeldUnpackedCustodyInput, perform?: HeldUnpackedPerform,
): Promise<HeldUnpackedCustodyResult> {
  validateInput(input, perform);
  if (input.mode === "intent" || input.mode === "apply")
    requireProof(!("rollback" in db), "a top-level database connection is required for durable intent");
  // Detach all operator inputs before the first await; callbacks cannot repin them.
  input = freeze(JSON.parse(JSON.stringify(input)) as HeldUnpackedCustodyInput);
  const scope = input.scope, id = scope.source.engineJobId;
  const { envelope, workerInstance, authToken } = await registeredWorkerArchiveOwner(db, id);
  requireProof(workerInstance === scope.source.instanceId && envelope.solverId === scope.source.solverId
    && envelope.contentSignature === scope.report.assignmentSignature
    && envelope.scope.units.filter(unit => unit.unitId === scope.source.unitId && unit.token === scope.source.token && unit.alpha === scope.source.alpha).length === 1,
    "signed assignment does not own this exact source unit");
  const path = /^cases\/([^/]+)\/a([0-9]+)\/evidence$/.exec(scope.source.evidencePath)!;
  const caseSlug = `c${engineNumberSlug(envelope.request.chord_lengths![0]!)}_u${engineNumberSlug(envelope.request.speeds![0]!)}`;
  const angles = [...envelope.request.aoa.angles!].sort((a, b) => a - b);
  requireProof(path[1] === caseSlug && String(Number(path[2])) === path[2] && angles[Number(path[2])] === scope.source.alpha,
    "held evidence path belongs to different physical conditions or angle");
  const before = await databaseOwner(db, scope);
  const validated = await validateStoredProgressiveReport(before.report, envelope);
  const report = validated.report;
  requireProof(validated.contentSignature === scope.report.contentSignature && report.sequence === scope.report.sequence
    && report.status.state === "cancelled" && isFinalProgressiveRemoteReport(report) && report.stopProof?.job_id === id
    && report.stopProof.execution_stopped === true && report.stopProof.producer_stopped === true
    && report.stopProof.namespace_verified === true && report.stopProof.ownership_basis !== "never_started_cancellation_fence"
    && !report.result?.polars.some(polar => [...polar.points, ...(polar.attempts ?? [])].some(point => point.aoa_deg === scope.source.alpha)),
    "signed terminal report or physical stop proof differs, or the held angle was reported");
  await signedSiblings(db, scope, authToken, envelope.promiseId);
  const checkpoint = async (connection = db) => {
    const signature = await assertRegisteredCheckpointReleased(connection, id, AbortSignal.timeout(10_000));
    requireProof(signature === scope.report.assignmentSignature, "fresh registered checkpoint owner differs");
    return hash(signature);
  };
  const checkpointOwnerSha256 = await checkpoint();
  const ownerSha256 = identity({ scope, scopeSha256: input.scopeSha256, receipt: input.receipt, plan: input.plan,
    databaseOwnerSha256: before.databaseSha256, checkpointOwnerSha256 });
  requireProof(input.expectedOwnerSha256 === undefined || input.expectedOwnerSha256 === ownerSha256, "expected owner SHA-256 differs");
  const expected: HeldUnpackedAcknowledgement = {
    schemaVersion: 1, ownerSha256, databaseOwnerSha256: before.databaseSha256, checkpointOwnerSha256,
    scopeSha256: input.scopeSha256, scope, receipt: input.receipt, plan: input.plan,
    state: "intent", complete: false, applyToken: null, result: null,
  };
  const checked = async (connection: DB, lock: boolean) => {
    const current = await databaseOwner(connection, scope, lock);
    requireProof(current.databaseSha256 === before.databaseSha256 && current.reportRowSha256 === before.reportRowSha256,
      "database owner changed after proof");
    return savedAcknowledgement(current.saved, expected, input);
  };
  const result = (acknowledgement: HeldUnpackedAcknowledgement | null): HeldUnpackedCustodyResult =>
    ({ ownerSha256, complete: acknowledgement?.complete ?? false, acknowledgement });
  if (input.mode === "proof" || input.mode === "verify") {
    const saved = await checked(db, false);
    if (input.mode === "verify") requireProof(saved?.complete === true, "removal is pending or absent");
    return result(saved);
  }
  requireProof(await checkpoint() === checkpointOwnerSha256, "registered checkpoint owner changed after proof");
  // This transaction must commit before any native removal can be invoked.
  const reserved = await db.transaction(async tx => {
    const connection = tx as unknown as DB;
    const saved = await checked(connection, true);
    fresh(input.receipt);
    if (input.mode === "intent") {
      if (saved) return saved;
      await compareAndSet(connection, id, null, expected);
      return expected;
    }
    requireProof(saved, "separate durable intent is required before apply");
    if (saved.complete) return saved;
    requireProof(saved.state === "intent", "an apply invocation is already pending; explicit reconciliation required");
    requireProof(typeof perform === "function", "apply requires the guarded native callback");
    const reservation: HeldUnpackedAcknowledgement = { ...saved, state: "applying", applyToken: randomUUID() };
    await compareAndSet(connection, id, saved, reservation);
    return reservation;
  });
  if (input.mode === "intent" || reserved.complete) return result(reserved);
  requireProof(await checkpoint() === checkpointOwnerSha256, "registered checkpoint owner changed before removal");
  return db.transaction(async tx => {
    const connection = tx as unknown as DB;
    const saved = await checked(connection, true);
    requireProof(saved?.state === "applying" && identity(saved) === identity(reserved), "one-use native invocation fence changed");
    requireProof(await checkpoint(connection) === checkpointOwnerSha256, "registered checkpoint owner changed under lock");
    fresh(input.receipt);
    const response = await perform!(freeze(JSON.parse(JSON.stringify(saved)) as HeldUnpackedAcknowledgement));
    requireProof(matchesRemoved(response, input), "native removal returned a partial or different result");
    const removed = freeze(JSON.parse(JSON.stringify(response)) as HeldUnpackedRemoved);
    requireProof(await checkpoint(connection) === checkpointOwnerSha256, "registered checkpoint owner changed during native removal");
    const unchanged = await checked(connection, true);
    requireProof(identity(unchanged) === identity(saved), "intent changed during native removal");
    fresh(input.receipt);
    const complete: HeldUnpackedAcknowledgement = { ...saved, state: "complete", complete: true, result: removed };
    await compareAndSet(connection, id, saved, complete);
    return result(complete);
  });
}
