import { AsyncLocalStorage } from "node:async_hooks";
import { sql } from "drizzle-orm";
import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { FIRST_WAKE_LIMIT, FIRST_WAKE_POLICY } from "./progressive-first-wake";
import { FirstWakeRefused, requireFirstWake } from "./progressive-first-wake-policy";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { progressiveRemoteReportInventory } from "./progressive-remote-inventory";
import { assertProgressiveRemotePhysicalCase } from "./progressive-remote-point-projection";
import {
  isFinalProgressiveRemoteReport, progressiveReportedPointSources, validateProgressiveRemoteReport,
  validateProgressiveRemoteReportOrder, type ProgressiveRemoteReport,
} from "./progressive-remote-report";
import { progressiveReportedDiagnosticFailureKind } from "./progressive-remote-retention";
import { PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS } from "./progressive-remote-start";
import {
  assertProgressiveReportArchiveIdentity, parseReportJson, reportTextIdentity, reportValidationValue,
  type ProgressiveReportArchiveReadIdentity,
} from "./progressive-report-archive";
import { visitInstalledRemoteJsonl } from "./progressive-report-reader";
import type { DiagnosticRow as Row } from "./progressive-targeted-diagnostic-state";

type Execution = ReturnType<typeof verifyProgressiveRemoteExecution>;
type Member = ProgressiveReportArchiveReadIdentity & Record<string, unknown> & {
  bundleId: string; inventory: string; header: unknown; receivedAt: string; appliedAt: string;
  archivedAt: string; verifiedAt: string;
};
type Restored = { catalogSha256: string; terminal: ProgressiveRemoteReport };
const prepared = new AsyncLocalStorage<ReadonlyMap<string, Restored>>();

// One small, complete remote JSONL bundle per failed single-case execution.
// A missing join, a prefix or an additional bundle cannot prove closure.
async function catalog(db: DB, execution: Execution) {
  const members = await db.execute<Member>(sql`SELECT
    b.id AS "bundleId",b.source_kind AS "sourceKind",m.member_kind AS "memberKind",b.sim_job_id AS "executionId",
    m.sequence::float8 AS sequence,m.content_signature AS signature,m.report_sha256 AS "reportSha256",
    m.report_byte_size::float8 AS "reportByteSize",b.bucket,b.object_key AS "objectKey",b.generation,
    b.mime_type AS "mimeType",b.compression,b.archive_format AS "archiveFormat",b.stored_sha256 AS "storedSha256",
    b.stored_byte_size::float8 AS "storedByteSize",b.crc32c,b.member_count::int AS "memberCount",
    b.first_sequence::float8 AS "firstSequence",b.last_sequence::float8 AS "lastSequence",
    extract(epoch FROM b.verified_at)::text AS "verifiedAt",extract(epoch FROM r.archived_at)::text AS "archivedAt",
    r.report AS header,extract(epoch FROM r.received_at)::text AS "receivedAt",
    extract(epoch FROM ap.applied_at)::text AS "appliedAt",i.inventory_signature AS inventory
    FROM progressive_remote_reports r
    JOIN progressive_report_archive_bundles b ON b.id=r.archive_bundle_id AND b.sim_job_id=r.sim_job_id
      AND b.source_kind='remote' AND b.verified_at IS NOT NULL AND b.verified_at<=clock_timestamp()
    JOIN progressive_report_archive_members m ON m.bundle_id=b.id AND m.sim_job_id=r.sim_job_id
      AND m.source_kind=b.source_kind AND m.member_kind='report' AND m.sequence=r.sequence AND m.content_signature=r.content_signature
    JOIN progressive_remote_report_inventories i ON i.sim_job_id=r.sim_job_id AND i.sequence=r.sequence
      AND i.report_content_signature=r.content_signature
    JOIN progressive_remote_progress_receipts ap ON ap.sim_job_id=r.sim_job_id AND ap.sequence=r.sequence
      AND ap.content_signature=r.content_signature
    WHERE r.sim_job_id=${execution.scope.executionId}::uuid AND r.archived_at BETWEEN b.verified_at AND clock_timestamp()
      AND ap.applied_at BETWEEN r.received_at AND r.archived_at
      AND r.report->'archivedReport'='true'::jsonb AND r.result_payload_hash IS NULL
    ORDER BY r.sequence LIMIT 33`);
  const root = members[0];
  requireFirstWake(root && members.length <= 32 && root.firstSequence === 1 && root.lastSequence === members.length &&
    root.memberCount === members.length && root.storedByteSize <= 128 * 1024 &&
    members.every((m, i) => m.bundleId === root.bundleId && m.sequence === i + 1 &&
      (!i || (Number(m.receivedAt) >= Number(members[i-1].receivedAt) && Number(m.appliedAt) >= Number(members[i-1].appliedAt))) &&
      m.reportByteSize > 0 && m.reportByteSize <= 128 * 1024 && /^[0-9a-f]{64}$/.test(m.reportSha256)),
  "diagnostic requires one complete bounded verified report archive");
  const owner = { executionId: execution.scope.executionId, solverId: execution.solverId,
    promiseId: execution.promiseId, assignmentSignature: execution.contentSignature };
  return { members, owner, catalogSha256: analysisContentHash({ owner, members: [...members] }) };
}

async function restore(db: DB, execution: Execution, pins: Awaited<ReturnType<typeof catalog>>): Promise<Restored> {
  const { members, owner, catalogSha256 } = pins;
  try {
    const { header: _header, ...root } = members[0];
    assertProgressiveReportArchiveIdentity(root);
    const reports: ProgressiveRemoteReport[] = [];
    const settledHeaders: ReturnType<typeof sql>[] = [];
    const visited = await visitInstalledRemoteJsonl(root, owner, entry => {
      const m = members[reports.length];
      const bytes = reportTextIdentity(entry.reportText);
      requireFirstWake(m && entry.kind === "report" && entry.sourceKind === "remote" && entry.executionId === owner.executionId &&
        entry.sequence === m.sequence && entry.contentSignature === m.signature &&
        bytes.byteSize === m.reportByteSize && bytes.sha256 === m.reportSha256, "diagnostic archive member differs");
      const { report, contentSignature } = validateProgressiveRemoteReport(
        reportValidationValue(parseReportJson(entry.reportText)), execution);
      validateProgressiveRemoteReportOrder(report, reports.at(-1) ?? null);
      // Mirror progressive_report_compact_header only after authenticating
      // the original. Neither a header nor a source index can replace it.
      const { solver_budget_progress: _budget, scheduling: _scheduling, ...status } = report.status;
      const header = { ...report, status, result: report.result && { state: report.result.state }, archivedReport: true };
      requireFirstWake(report.sequence === m.sequence && contentSignature === m.signature &&
        report.status.solver_budget_error == null &&
        progressiveRemoteReportInventory(report, contentSignature).inventorySignature === m.inventory &&
        report.status.total_cases === 1 && (report.sequence === members.length ||
          (report.status.state === "running" && report.status.completed_cases === 0 &&
            report.result === null && report.stopProof === null)), "diagnostic has competing history");
      if (analysisContentHash(header) !== analysisContentHash(m.header)) {
        requireFirstWake(report.sequence < members.length, "diagnostic terminal header differs");
        // After settlement, the status compactor can reduce an earlier running
        // report again. Require the exact database projection of the signed
        // original. A subset comparison would silently accept lost diagnostics.
        settledHeaders.push(sql`(public.progressive_settled_status_header(
          public.progressive_report_compact_header(${entry.reportText}::jsonb)) =
          ${JSON.stringify(m.header)}::jsonb) IS TRUE`);
      }
      reports.push(report);
    });
    // The transport authenticates the compressed generation through EOF.
    // Never use a callback result before the reader has returned successfully.
    requireFirstWake(visited && reports.length === members.length, "diagnostic report restore incomplete");
    if (settledHeaders.length) {
      const [row] = await db.execute<{ matches: boolean }>(
        sql`SELECT ${sql.join(settledHeaders, sql` AND `)} AS matches`);
      requireFirstWake(row?.matches === true, "diagnostic settled status differs");
    }
    const terminal = reports.at(-1)!;
    const finalProgress = terminal.status.solver_budget_progress;
    requireFirstWake(finalProgress?.cases.length === 1 && reports.slice(0, -1).every(report => {
      const progress = report.status.solver_budget_progress;
      return !progress || (Date.parse(progress.observed_at) <= Date.parse(finalProgress.observed_at) &&
        progress.cases.every(c => c.solver_active_seconds <= finalProgress.cases[0].solver_active_seconds));
    }), "diagnostic budget observation regressed");
    return { catalogSha256, terminal };
  } catch {
    throw new FirstWakeRefused("First-attempt FAST wake: complete authenticated diagnostic report restore required");
  }
}

// Only the explicit operator prepares remote bytes. A writer always installs
// a scope, even when empty, so a race can only refuse under admission locks.
export async function withFirstWakeDiagnostics<T>(db: DB, solverId: string,
  selection: { predecessor: string } | { child: string }, run: () => Promise<T>) {
  const digest = "predecessor" in selection ? sql`${selection.predecessor}` :
    sql`(SELECT predecessor_review_sha256 FROM progressive_first_wake_policies
      WHERE review_sha256=${selection.child} AND solver_id=${solverId}::uuid)`;
  const jobs = await db.execute<Row>(sql`SELECT d.sim_job_id,d.envelope,d.promise_id,d.content_signature
    FROM progressive_first_wake_policies p JOIN progressive_first_wake_disables off USING(review_sha256)
    JOIN progressive_first_wake_grants g USING(review_sha256) JOIN progressive_first_wake_claims c USING(unit_id)
    JOIN registered_short_work_only_windows w ON w.id=c.window_id AND w.solver_id=p.solver_id AND w.ended_at>=off.disabled_at
      AND w.plan->>'firstWakeReviewSha256'=p.review_sha256 AND w.plan->>'policy'=${FIRST_WAKE_POLICY} AND w.plan->'version'='7'::jsonb
    JOIN progressive_cfd_attempts a ON a.token=c.attempt_token AND a.unit_id=g.unit_id AND a.outcome='failed'
    JOIN sim_jobs j ON j.id=a.sim_job_id AND j.status='failed' AND j.engine_state='failed'
    JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id AND d.solver_id=p.solver_id
    WHERE p.review_sha256=${digest} AND p.solver_id=${solverId}::uuid
      AND EXISTS (SELECT FROM progressive_remote_diagnostic_receipts r WHERE r.sim_job_id=j.id
        AND r.receipt @> '{"kind":"retained-progressive-diagnostic","version":2,"failureKind":"hard_solver"}'::jsonb)
      AND NOT EXISTS (SELECT FROM progressive_cfd_evidence e WHERE e.attempt_token=a.token)
    ORDER BY g.position LIMIT 49`);
  requireFirstWake(jobs.length <= FIRST_WAKE_LIMIT, "too many diagnostic executions");
  const proofs = new Map<string, Restored>();
  for (const job of jobs) {
    const execution = verifyProgressiveRemoteExecution(job.envelope, { executionId: job.sim_job_id, solverId,
      promiseId: job.promise_id, contentSignature: job.content_signature });
    proofs.set(job.sim_job_id, await restore(db, execution, await catalog(db, execution)));
  }
  return prepared.run(proofs, run);
}

// A signed attempt without a point can only settle this failed claim. Never
// treat it as solved evidence, a new attempt allowance or a source of credit.
export async function verifyFirstWakeDiagnostic(db: DB, r: Row, execution: Execution) {
  const auth = r.request_payload.remoteStartAuthorization;
  requireFirstWake(r.outcome === "failed" && r.credited === false && ["gap", "pending"].includes(r.unit_state) &&
    r.job_status === "failed" && r.engine_state === "failed" && r.promise_status === "cancelled" &&
    r.active_seconds > 0 && r.active_seconds < 900 && r.last_sequence <= 32 &&
    r.proof.fence === "terminal_result" && r.proof.ownership_basis === "recorded_execution_namespace" &&
    auth?.kind === "authorized" && Object.keys(auth).length === 5 &&
    Date.parse(auth.authorizedAt) >= Math.floor(Number(r.claimed_at) * 1000) &&
    Date.parse(auth.expiresAt) - Date.parse(auth.authorizedAt) <= PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS &&
    r.completed_cases === 1 && r.total_cases === 1,
  "zero-point diagnostic needs a stopped failed physical claim");
  const pins = await catalog(db, execution);
  const scope = prepared.getStore();
  const proof = scope ? scope.get(r.sim_job_id) : await restore(db, execution, pins);
  requireFirstWake(proof && proof.catalogSha256 === pins.catalogSha256 && pins.members.length === r.last_sequence,
    "diagnostic report catalog changed");
  const { terminal } = proof;
  const last = pins.members.at(-1)!;
  const result = terminal.result;
  const progress = terminal.status.solver_budget_progress!;
  const measured = progress.cases[0];
  requireFirstWake(isFinalProgressiveRemoteReport(terminal) && terminal.status.state === "failed" &&
    terminal.status.completed_cases === 1 && analysisContentHash(terminal.stopProof) === r.proof_signature &&
    result?.state === "failed" && result.polars.length === 1 && result.polars[0].points.length === 0 &&
    result.polars[0].attempts?.length === 1 && !result.polars[0].rans_precalc_promotion &&
    measured.solver_running === false && measured.limit_seconds === 900 && measured.aoa_deg === 0 &&
    measured.speed === 30 && [0.5, 1, 2].includes(measured.chord) && measured.solver_active_seconds === r.active_seconds,
  "diagnostic terminal, stop or measured charge differs");
  const [source] = progressiveReportedPointSources(result);
  const { point } = source;
  requireFirstWake(progressiveReportedDiagnosticFailureKind(point) === "hard_solver" &&
    point.cl === null && point.cd === null && point.cm === null && point.unsteady === false &&
    [point.cl_cd, point.cl_std, point.cd_std, point.cm_std].every(value => value == null) &&
    point.aoa_deg === 0 && point.case_slug === "c" + String(measured.chord).replace(".", "p") + "_u30" &&
    point.solver_active_seconds === r.active_seconds && !point.fast_wake_hold_guard &&
    (point.solver_budget == null || (point.solver_budget.version === 1 && point.solver_budget.scope === "physical_case_v1" &&
      point.solver_budget.limit_seconds === 900 && point.solver_budget.exhausted === false)),
  "diagnostic requires one structured zero-point hard solver failure");
  const observation = { job_id: r.sim_job_id, observed_at: progress.observed_at, case: measured };
  const rows = await db.execute<Row>(sql`SELECT revision.snapshot,dr.receipt,
      extract(epoch FROM dr.received_at)::text AS received_at,extract(epoch FROM job."ingestedAt")::text AS ingested_at,
      extract(epoch FROM job."finishedAt")::text AS finished_at,rp.observation,rp.observation_signature
    FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
    JOIN sim_jobs job ON job.id=a.sim_job_id
    JOIN progressive_cfd_execution_recipes recipe ON recipe.id=a.execution_recipe_id
    JOIN simulation_preset_revisions revision ON revision.id=recipe.execution_revision_id
    JOIN progressive_remote_diagnostic_receipts dr ON dr.sim_job_id=job.id
    JOIN progressive_cfd_runtime_progress rp ON rp.attempt_token=a.token AND rp.engine_job_id=job.id::text
    JOIN sync_sweep_promise_points pt ON pt.promise_id=${r.promise_id}::uuid
    WHERE a.token=${r.attempt_token}::uuid AND job.id=${r.sim_job_id}::uuid AND job.simulation_preset_revision_id=revision.id
      AND u.retry_after IS NULL AND rp.active_seconds=a.active_seconds AND NOT rp.solver_running AND rp.limit_seconds=900
      AND rp.observed_at=(rp.observation->>'observed_at')::timestamptz
      AND rp.observed_at BETWEEN (job.request_payload#>>'{remoteStartAuthorization,authorizedAt}')::timestamptz
        AND ${terminal.stopProof!.observed_at}::timestamptz
      AND (dr.receipt->>'receivedAt')::timestamptz BETWEEN ${terminal.stopProof!.observed_at}::timestamptz AND dr.received_at
      AND dr.received_at<=job."ingestedAt" AND job."ingestedAt"<=a.finished_at
      AND job."finishedAt" BETWEEN dr.received_at AND a.finished_at
      AND dr.sequence=${last.sequence} AND dr.point_content_signature=${source.contentSignature}
      AND (SELECT count(*) FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=job.id)=1
      AND pt.aoa_deg=0 AND pt.airfoil_id=job.airfoil_id AND pt.simulation_preset_revision_id=revision.id
      AND pt.status='cancelled' AND pt.result_id IS NULL AND pt.result_attempt_id IS NULL
      AND (SELECT count(*) FROM sync_sweep_promise_points p WHERE p.promise_id=pt.promise_id)=1
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts x WHERE x.sim_job_id=job.id AND x.token<>a.token)
      AND NOT EXISTS (SELECT FROM progressive_cfd_evidence x WHERE x.attempt_token=a.token)
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans x WHERE x.unit_id=u.id)
      AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews x WHERE x.unit_id=u.id)
      AND NOT EXISTS (SELECT FROM progressive_remote_evidence_receipts x WHERE x.sim_job_id=job.id)
      AND NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads x WHERE x.promise_id=pt.promise_id)
      AND NOT EXISTS (SELECT FROM results x WHERE x.sim_job_id=job.id OR x.engine_job_id=job.id::text)
      AND NOT EXISTS (SELECT FROM result_attempts x WHERE x.sim_job_id=job.id OR x.engine_job_id=job.id::text)
      AND NOT EXISTS (SELECT FROM solver_evidence_artifacts x WHERE x.sim_job_id=job.id OR x.engine_job_id=job.id::text)
    LIMIT 2`);
  requireFirstWake(rows.length === 1, "diagnostic receipt, time, ownership or absence of physical evidence differs");
  const { snapshot, ...retained } = rows[0];
  const receipt = retained.receipt;
  requireFirstWake(analysisContentHash(retained.observation) === retained.observation_signature &&
    analysisContentHash(observation) === retained.observation_signature &&
    Number(pins.members[0].receivedAt) * 1000 >= Date.parse(auth.authorizedAt) &&
    Number(last.receivedAt) <= Number(retained.received_at) && Number(last.appliedAt) >= Number(retained.received_at) &&
    Number(last.appliedAt) <= Number(retained.ingested_at) &&
    typeof receipt?.receivedAt === "string" && Number.isFinite(Date.parse(receipt.receivedAt)) &&
    new Date(receipt.receivedAt).toISOString() === receipt.receivedAt &&
    analysisContentHash(receipt) === analysisContentHash({
      kind: "retained-progressive-diagnostic", version: 2, failureKind: "hard_solver", executionId: r.sim_job_id,
      sequence: last.sequence, pointContentSignature: source.contentSignature, reportContentSignature: last.signature,
      receivedAt: receipt.receivedAt,
    }), "diagnostic receipt, report or runtime signature differs");
  try {
    assertProgressiveRemotePhysicalCase({ ...source, report: terminal, envelope: execution }, snapshot);
  } catch {
    throw new FirstWakeRefused("First-attempt FAST wake: diagnostic physical case differs");
  }
  return {
    point: { sequence: last.sequence, point_content_signature: source.contentSignature, engine_case_slug: point.case_slug },
    reportSignature: last.signature,
    retained: { unitState: r.unit_state, diagnosticSha256: analysisContentHash(retained), catalogSha256: pins.catalogSha256 },
  };
}
