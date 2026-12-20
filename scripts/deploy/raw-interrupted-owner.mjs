// Private read-only owner proof. Dependencies are the hash-checked INSTALLED
// verifiers supplied by the SSH bootstrap, never functions from a request.
import { createHash } from "node:crypto";
export const OWNER_FAILURE_REASONS = Object.freeze([
  "owner-check-failed", "owner-input", "owner-row", "owner-assignment", "owner-promise", "owner-job-identity",
  "owner-job-state", "owner-job-finish", "owner-job-lease", "owner-job-counts", "owner-authorization",
  "owner-envelope", "owner-scope", "owner-registration", "owner-hub-identity", "owner-campaign", "owner-terminal",
  "owner-stop", "owner-request", "owner-selection", "owner-report-history", "owner-report-ack", "owner-report-obligation",
  "owner-science-query", "owner-stored-attempts", "owner-stored-results", "owner-stored-artifacts",
  "owner-running-attempt", "owner-active-child", "owner-claims-query", "owner-delivery-claim", "owner-archive-claim",
  "owner-reclaim-claim", "owner-report-conflict", "owner-upload-claim", "owner-points", "owner-point-coverage",
  "owner-point-signatures", "owner-unpaired", "owner-pair", "owner-cloud-binding", "owner-lock-row", "owner-changed",
]);
export class OwnerRefusal extends Error {
  constructor(reason) {
    super("Raw interrupted owner refused");
    this.reason = OWNER_FAILURE_REASONS.includes(reason) ? reason : "owner-check-failed";
  }
}
const requireProof = (condition, reason = "owner-check-failed") => { if (!condition) throw new OwnerRefusal(reason); };
const verifierFailure = (error, reason) => ["55P03", "40001", "57014", "25P03"].includes(error?.code ?? error?.cause?.code)
  ? error : new OwnerRefusal(reason);
const verified = (reason, perform) => { try { return perform(); } catch (error) { throw verifierFailure(error, reason); } };
const ordered = value => Array.isArray(value) ? value.map(ordered)
  : value !== null && typeof value === "object" ? Object.fromEntries(Object.keys(value).sort().map(key => [key, ordered(value[key])])) : value;
const hash = value => createHash("sha256").update(JSON.stringify(ordered(value))).digest("hex");
const same = (left, right) => JSON.stringify(ordered(left)) === JSON.stringify(ordered(right));

// Same IEEE-754 ties-to-even six-significant-digit formatter as the existing
// held-unpacked owner. Native verification independently checks polar_slug.
function engineNumberSlug(value) {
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
  let text;
  if (decimalExponent < -4 || decimalExponent >= 6) {
    const mantissa = (digits[0] + "." + digits.slice(1)).replace(/0+$/, "").replace(/\.$/, "");
    text = `${mantissa}e${decimalExponent < 0 ? "-" : "+"}${String(Math.abs(decimalExponent)).padStart(2, "0")}`;
  } else if (decimalExponent < 0) text = "0." + "0".repeat(-decimalExponent - 1) + digits;
  else {
    const cut = decimalExponent + 1;
    text = digits.slice(0, cut) + (cut < digits.length ? "." + digits.slice(cut) : "0".repeat(cut - digits.length));
  }
  return text.replace(/(\.\d*?)0+$/, "$1").replace(/\.$/, "").replaceAll(".", "p").replaceAll("-", "m");
}

export async function inspectOwner(db, input, deps) {
  const { sql, verifyProgressiveRemoteExecution, validateProgressiveRemoteReport,
    isFinalProgressiveRemoteReport, progressiveReportedPointSources, registeredWorkerArchiveOwner } = deps;
  input = JSON.parse(JSON.stringify(input));
  const { scope, role, hubInstanceId, terminalReport } = input;
  requireProof(role === "hz" || role === "hub", "owner-input");
  const b = scope.binding, id = b.engineJobId;
  const [row] = role === "hz" ? await db.execute(sql`
    SELECT to_jsonb(j) AS job,p.id::text AS promise_id,p.status AS promise_status,
      cfg.instance_id::text AS instance_id,cfg.remote_solver_registered_id::text AS solver_id,
      cfg.upstream_base_url AS upstream,p.source_base_url AS promise_upstream,
      i.assignment_signature,i."authorization",j.request_payload->'remoteProgressiveExecution' AS envelope
    FROM sim_jobs j JOIN sync_api_settings cfg ON cfg.id=1 AND cfg.remote_solver_enabled
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id
    WHERE j.id=${id}::uuid AND j.request_payload->>'remoteSolver'='true'
      AND p.registered_solver_id=cfg.remote_solver_registered_id
  `) : await db.execute(sql`
    SELECT to_jsonb(j) AS job,p.id::text AS promise_id,p.status AS promise_status,
      cfg.instance_id::text AS instance_id,d.solver_id::text AS solver_id,
      solver.instance_id AS worker_instance,d.content_signature AS assignment_signature,d.envelope,
      j.request_payload->'remoteStartAuthorization' AS "authorization"
    FROM sim_jobs j JOIN sync_api_settings cfg ON cfg.id=1 AND NOT cfg.remote_solver_enabled
    JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
    JOIN sync_sweep_promises p ON p.id=d.promise_id AND p.registered_solver_id=d.solver_id
    JOIN registered_remote_solvers solver ON solver.id=d.solver_id AND solver.revoked_at IS NULL
      AND solver.instance_id=p.source_instance_id
    WHERE j.id=${id}::uuid
  `);
  requireProof(row, "owner-row");
  requireProof(row.solver_id === b.registeredSolverId && row.promise_id === b.promiseId
    && row.assignment_signature === b.assignmentSignature, "owner-assignment");
  requireProof(["cancelled", "expired"].includes(row.promise_status), "owner-promise");
  const job = row.job;
  requireProof(job.id === id && job.engine_job_id === id, "owner-job-identity");
  requireProof(["cancelled", "failed", "done"].includes(job.status)
    && ["cancelled", "failed", "completed"].includes(job.engine_state), "owner-job-state");
  requireProof(job.finishedAt && job.ingestedAt, "owner-job-finish");
  requireProof(job.ingest_lease_token === null && job.ingest_lease_expires_at === null, "owner-job-lease");
  requireProof(job.completed_cases === b.completedCases && job.total_cases === b.units.length, "owner-job-counts");
  const authorization = row.authorization;
  requireProof(authorization?.kind === "authorized" && authorization.executionId === id
    && authorization.contentSignature === b.assignmentSignature
    && same(Object.keys(authorization).sort(), ["authorizedAt", "contentSignature", "executionId", "expiresAt", "kind"])
    && typeof authorization.authorizedAt === "string" && typeof authorization.expiresAt === "string"
    && Number.isFinite(Date.parse(authorization.authorizedAt))
    && Date.parse(authorization.expiresAt) > Date.parse(authorization.authorizedAt), "owner-authorization");
  const envelope = verified("owner-envelope", () => verifyProgressiveRemoteExecution(row.envelope, {
    executionId: id, solverId: b.registeredSolverId, promiseId: b.promiseId, contentSignature: b.assignmentSignature,
  }));
  requireProof(envelope.scope.epochId === b.epochId && envelope.scope.generationId === b.generationId
    && same(envelope.scope.units.map(({ unitId, token, alpha }) => ({ unitId, token, alpha })), b.units), "owner-scope");
  if (role === "hz") {
    const owner = await registeredWorkerArchiveOwner(db, id).catch(error => { throw verifierFailure(error, "owner-registration"); });
    requireProof(owner.workerInstance === b.sourceInstanceId && row.instance_id === b.sourceInstanceId
      && row.upstream === row.promise_upstream && row.upstream === job.request_payload.upstreamBaseUrl
      && owner.baseUrl === row.upstream && same(owner.envelope, envelope), "owner-registration");
  } else requireProof(row.instance_id === hubInstanceId && row.instance_id !== b.sourceInstanceId
    && row.worker_instance === b.sourceInstanceId && same(job.request_payload.engineRequest, envelope.request), "owner-hub-identity");
  // Campaign/epoch rows belong to the hub. A registered worker normally has
  // no mirrored campaign_id, generation or epoch; its authority is the exact
  // authenticated upstream and immutable signed assignment verified above.
  // The controller must pair BOTH independent proofs before reading files.
  let campaignOwner = null;
  if (role === "hub") {
    [campaignOwner] = await db.execute(sql`SELECT c.id::text AS "campaignId",
        g.id::text AS "generationId",e.id::text AS "epochId",g.plan_revision_id::text AS "planRevisionId",
        c.status AS "campaignStatus",g.status AS "generationStatus"
      FROM progressive_generations g JOIN calculation_epochs e ON e.id=g.epoch_id AND e.current
      JOIN sim_campaigns c ON c.id=g.campaign_id AND c.id=${job.campaign_id}::uuid
        AND c.current_plan_revision_id=g.plan_revision_id AND c.status IN ('active','attention','paused')
      WHERE g.id=${b.generationId}::uuid AND e.id=${b.epochId}::uuid AND g.status IN ('active','attention')`);
    requireProof(campaignOwner, "owner-campaign");
  }
  const assignmentOwner = { executionId: id, solverId: b.registeredSolverId, promiseId: b.promiseId,
    epochId: envelope.scope.epochId, generationId: envelope.scope.generationId };
  // The full terminal bytes are independently supplied; archived/normalized
  // row headers alone cannot manufacture a stop proof or unreported history.
  const validated = verified("owner-terminal", () => validateProgressiveRemoteReport(terminalReport, envelope));
  const report = validated.report, stop = report.stopProof;
  requireProof(validated.contentSignature === b.stop.contentSignature && report.sequence === b.stop.sequence
    && report.status.completed_cases === b.completedCases && report.status.state === job.engine_state
    && isFinalProgressiveRemoteReport(report), "owner-terminal");
  requireProof(stop?.job_id === id && stop.execution_stopped === true
    && stop.producer_stopped === true && stop.namespace_verified === true && stop.remaining?.length === 0
    && stop.error === null && stop.ownership_basis === "recorded_execution_namespace", "owner-stop");
  const reported = (report.result?.polars ?? []).flatMap(polar => [...polar.points, ...(polar.attempts ?? [])]);
  const angles = [...envelope.request.aoa.angles].sort((a, z) => a - z);
  requireProof(envelope.request.chord_lengths?.length === 1 && envelope.request.speeds?.length === 1
    && angles.length === b.units.length && angles.every((angle, index) => angle === b.units[index].alpha), "owner-request");
  const caseSlug = `c${engineNumberSlug(envelope.request.chord_lengths[0])}_u${engineNumberSlug(envelope.request.speeds[0])}`;
  const selectedAlpha = scope.selection.kind === "next-unreported-angle" ? b.units[b.completedCases].alpha : null;
  requireProof(selectedAlpha === null
    ? b.completedCases === 0 && reported.length === 0
    : scope.selection.unitId === b.units[b.completedCases].unitId
      && scope.selection.roots[0] === `cases/${caseSlug}/transient_a${b.completedCases}`
      && reported.every(point => angles.slice(0, b.completedCases).includes(point.aoa_deg))
      && new Set(reported.map(point => point.aoa_deg)).size === b.completedCases, "owner-selection");
  const signedPoints = report.result ? progressiveReportedPointSources(report.result) : [];
  const reportTable = role === "hz" ? sql`progressive_worker_reports` : sql`progressive_remote_reports`;
  const reports = await db.execute(sql`SELECT report.sequence::text AS sequence,report.content_signature
    FROM ${reportTable} AS report WHERE report.sim_job_id=${id}::uuid ORDER BY report.sequence LIMIT 100001`);
  requireProof(reports.length > 0 && reports.length <= 100000
    && reports.every((entry, index) => Number(entry.sequence) === index + 1)
    && Number(reports.at(-1).sequence) === b.stop.sequence
    && reports.at(-1).content_signature === b.stop.contentSignature, "owner-report-history");
  if (role === "hz") {
    const [bad] = await db.execute(sql`SELECT 1 FROM progressive_worker_reports
      WHERE sim_job_id=${id}::uuid AND (acknowledged_at IS NULL OR assignment_signature<>${b.assignmentSignature}) LIMIT 1`);
    requireProof(!bad, "owner-report-ack");
  } else {
    const [bad] = await db.execute(sql`SELECT 1 FROM progressive_remote_report_obligations WHERE sim_job_id=${id}::uuid LIMIT 1`);
    requireProof(!bad, "owner-report-obligation");
  }
  const selected = alias => selectedAlpha === null ? sql`true` : sql`${sql.raw(alias)}.aoa_deg=${selectedAlpha}`;
  const [scientific] = await db.execute(sql`SELECT
    EXISTS(SELECT FROM result_attempts a WHERE (a.sim_job_id=${id}::uuid OR a.engine_job_id=${id}) AND ${selected("a")}) AS attempts,
    EXISTS(SELECT FROM results r WHERE (r.sim_job_id=${id}::uuid OR r.engine_job_id=${id}) AND ${selected("r")}) AS results,
    EXISTS(SELECT FROM solver_evidence_artifacts a WHERE (a.sim_job_id=${id}::uuid OR a.engine_job_id=${id}) AND ${selected("a")}) AS artifacts,
    EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=${id}::uuid AND a.outcome='running') AS running,
    EXISTS(SELECT FROM sim_jobs child WHERE child.id<>${id}::uuid AND child.status IN ('pending','submitted','running','ingesting')
      AND (child.parent_job_id=${id}::uuid OR child.engine_job_id=${id}
        OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=${id})) AS child`);
  requireProof(scientific, "owner-science-query");
  for (const [field, reason] of [["attempts", "owner-stored-attempts"], ["results", "owner-stored-results"],
    ["artifacts", "owner-stored-artifacts"], ["running", "owner-running-attempt"], ["child", "owner-active-child"]])
    requireProof(scientific[field] === false, reason);
  requireProof(Object.values(scientific).every(value => value === false), "owner-science-query");
  const [claims] = role === "hz" ? await db.execute(sql`SELECT
    EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims WHERE sim_job_id=${id}::uuid) AS delivery,
    EXISTS(SELECT FROM progressive_worker_archive_deliveries WHERE sim_job_id=${id}::uuid AND claim_token IS NOT NULL) AS archive,
    EXISTS(SELECT FROM progressive_worker_archive_reclaims WHERE sim_job_id=${id}::uuid AND (claim_token IS NOT NULL OR completed_at IS NULL)) AS reclaim,
    EXISTS(SELECT FROM progressive_worker_report_conflicts WHERE sim_job_id=${id}::uuid) AS conflict`)
    : await db.execute(sql`SELECT
      EXISTS(SELECT FROM sync_brokered_evidence_uploads WHERE engine_job_id=${id}
        AND (claim_expires_at>clock_timestamp() OR state<>'bound' OR revoked_at IS NOT NULL)) AS upload`);
  requireProof(claims, "owner-claims-query");
  for (const [field, reason] of role === "hz" ? [["delivery", "owner-delivery-claim"], ["archive", "owner-archive-claim"],
    ["reclaim", "owner-reclaim-claim"], ["conflict", "owner-report-conflict"]] : [["upload", "owner-upload-claim"]])
    requireProof(claims[field] === false, reason);
  requireProof(Object.values(claims).every(value => value === false), "owner-claims-query");
  const points = role === "hz" ? await db.execute(sql`SELECT DISTINCT a.aoa_deg AS alpha,a.engine_case_slug AS slug,
      staged.point_content_signature AS signature,a.id::text AS worker_attempt,
      h.receipt->>'resultAttemptId' AS hub_attempt
    FROM progressive_worker_evidence_attempts staged JOIN result_attempts a ON a.id=staged.result_attempt_id
    JOIN progressive_worker_hub_receipts h ON h.sim_job_id=staged.sim_job_id
      AND h.point_content_signature=staged.point_content_signature AND h.result_attempt_id=a.id
    WHERE staged.sim_job_id=${id}::uuid ORDER BY signature,worker_attempt`)
    : await db.execute(sql`SELECT DISTINCT a.aoa_deg AS alpha,a.engine_case_slug AS slug,
      receipt.point_content_signature AS signature,receipt.remote_result_attempt_id::text AS worker_attempt,
      receipt.result_attempt_id::text AS hub_attempt
    FROM progressive_remote_evidence_receipts receipt JOIN result_attempts a ON a.id=receipt.result_attempt_id
    WHERE receipt.sim_job_id=${id}::uuid ORDER BY signature,worker_attempt`);
  requireProof(points.length <= 4096 && points.every(point => point.slug === caseSlug
    && angles.slice(0, b.completedCases).includes(point.alpha) && /^[a-f0-9]{64}$/.test(point.signature)
    && typeof point.worker_attempt === "string" && typeof point.hub_attempt === "string"), "owner-points");
  requireProof(new Set(points.map(point => point.alpha)).size === b.completedCases, "owner-point-coverage");
  requireProof(signedPoints.every(source => points.some(point => point.signature === source.contentSignature
      && point.alpha === source.point.aoa_deg && point.slug === source.point.case_slug)), "owner-point-signatures");
  // Reject unpaired staged/source points, including a selected point hidden by
  // an incomplete JOIN above. Original rows are never repaired or classified.
  const [unpaired] = role === "hz" ? await db.execute(sql`SELECT 1 FROM progressive_worker_evidence_attempts a
    LEFT JOIN progressive_worker_hub_receipts h ON h.sim_job_id=a.sim_job_id AND h.result_attempt_id=a.result_attempt_id
      AND h.point_content_signature=a.point_content_signature
    WHERE a.sim_job_id=${id}::uuid AND h.sim_job_id IS NULL LIMIT 1`)
    : await db.execute(sql`SELECT 1 FROM progressive_remote_report_sources source
      LEFT JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id=source.sim_job_id
        AND receipt.point_content_signature=source.point_content_signature
      WHERE source.sim_job_id=${id}::uuid AND receipt.sim_job_id IS NULL LIMIT 1`);
  requireProof(!unpaired, "owner-unpaired");
  const { polledAt, updatedAt, ...identityJob } = job;
  return { role, scopeSha256: input.scopeSha256, workerInstanceId: b.sourceInstanceId, hubInstanceId,
    nodeRuntimeSha256: input.nodeRuntimeSha256,
    authorizationSha256: hash(authorization),
    localCampaignId: job.campaign_id, campaignOwner, assignmentOwner,
    engineRequest: envelope.request, stopProof: stop,
    // postgres-js Result extends Array and carries driver metadata. Keep its
    // exact tuple values, but never send that driver-specific container through
    // the private protocol's intentionally strict plain-array validator.
    envelopeSha256: hash(envelope), reportsSha256: hash(reports), points: Array.from(points),
    ownerSha256: hash({ job: identityJob, campaignOwner, assignmentOwner, authorization, nodeRuntimeSha256: input.nodeRuntimeSha256, promise: [row.promise_id,row.promise_status],
      instance: row.instance_id, envelope, reports, points }) };
}

export function compareOwners(hz, hub) {
  requireProof(hz.role === "hz" && hub.role === "hub", "owner-pair");
  for (const key of ["scopeSha256", "workerInstanceId", "hubInstanceId", "authorizationSha256", "assignmentOwner",
    "envelopeSha256", "reportsSha256", "points", "engineRequest", "stopProof"]) requireProof(same(hz[key], hub[key]), "owner-pair");
  requireProof(hz.campaignOwner === null && hub.campaignOwner
    && hub.localCampaignId === hub.campaignOwner.campaignId
    && (hz.localCampaignId === null || hz.localCampaignId === hub.localCampaignId)
    && hub.campaignOwner.generationId === hz.assignmentOwner.generationId
    && hub.campaignOwner.epochId === hz.assignmentOwner.epochId, "owner-pair");
}

export async function cloudBinding(db, input, deps) {
  const b = input.scope.binding;
  const [row] = await db.execute(deps.sql`SELECT cfg.instance_id::text AS hub,
      solver.id::text AS solver,solver.instance_id AS source,d.content_signature AS signature
    FROM sync_api_settings cfg JOIN registered_remote_solvers solver ON solver.id=${b.registeredSolverId}::uuid
      AND solver.instance_id=${b.sourceInstanceId} AND solver.revoked_at IS NULL
    JOIN progressive_remote_dispatches d ON d.solver_id=solver.id AND d.sim_job_id=${b.engineJobId}::uuid
      AND d.promise_id=${b.promiseId}::uuid AND d.content_signature=${b.assignmentSignature}
    WHERE cfg.id=1 AND NOT cfg.remote_solver_enabled AND cfg.instance_id::text=${input.hubInstanceId}`);
  requireProof(row && row.hub === input.hubInstanceId && row.source === b.sourceInstanceId
    && row.solver === b.registeredSolverId && row.signature === b.assignmentSignature, "owner-cloud-binding");
  return { ...row, nodeRuntimeSha256: input.nodeRuntimeSha256 };
}

export async function lockedOwner(db, input, expected, perform, deps) {
  // Only this one job is locked, only for the final small identity handshake.
  // No global settings/table lock, file read, upload or restore runs here.
  return db.transaction(async transaction => {
    await transaction.execute(deps.sql`SET LOCAL statement_timeout='5s'`);
    await transaction.execute(deps.sql`SET LOCAL lock_timeout='50ms'`);
    await transaction.execute(deps.sql`SET LOCAL idle_in_transaction_session_timeout='5s'`);
    const rows = await transaction.execute(deps.sql`SELECT id FROM sim_jobs WHERE id=${input.scope.binding.engineJobId}::uuid FOR UPDATE NOWAIT`);
    requireProof(rows.length === 1, "owner-lock-row");
    const current = await inspectOwner(transaction, input, deps);
    requireProof(current.ownerSha256 === expected.ownerSha256 && same(current, expected), "owner-changed");
    return perform(current);
  }, { isolationLevel: "repeatable read" });
}
