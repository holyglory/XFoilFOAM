import { hasProgressStorageColumns, prepareProgressPage, type ProgressPage } from "./progressive-repeated-progress";
import { resolveStoredProgressiveReport } from "@aerodb/db/progressive-report-reader";
import {
  acknowledgeProgressiveCfdExecutionStop,
  canonicalAnalysisJson,
  recordProgressiveCfdRuntimeProgress,
  settleProgressiveCfdExecution,
  validateProgressiveRemoteReport,
  verifyProgressiveRemoteExecution,
  type DB,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db";
import { sql } from "drizzle-orm";
import { effectiveProgressiveStageSql } from "@aerodb/db/progressive-execution-policy";
import { releaseResultClaimsForJob } from "@aerodb/db/result-claim-lifecycle";
import { indexProgressiveRemoteReport } from "@aerodb/db/progressive-remote-inventory";
import { persistEngineRuntimeForJob } from "./engine-provenance";
import { settleProgressiveRemoteJob } from "./progressive-remote-settlement";
import { requestRetainedProgressiveClassification } from "./progressive-retained-classification";
import { observeSweeperPhase } from "./progressive-phase-diagnostics";
import { configuredDeploymentRole } from "./config";
import { issueProgressiveRemoteDiagnosticReceipts } from "@aerodb/db/progressive-remote-diagnostic-receipts";
import { activeReconcileConcurrency, runWithConcurrency } from "./reconcile";
import {
  progressiveReportJobsSql,
  progressiveReportPressureSql,
  progressiveSettlementJobsSql,
} from "./progressive-progress-selection";

const MAX_PROGRESSIVE_REPORTS_PER_EXECUTION = 16;
const MAX_PROGRESSIVE_REPORT_JOBS_PER_RECONCILIATION = 8;
const MAX_PROGRESSIVE_TERMINAL_JOBS_PER_RECONCILIATION = 8;
const MAX_PROGRESSIVE_CAMPAIGN_JOBS_PER_RECONCILIATION =
  MAX_PROGRESSIVE_REPORT_JOBS_PER_RECONCILIATION + MAX_PROGRESSIVE_TERMINAL_JOBS_PER_RECONCILIATION;
const HIGH_PROGRESSIVE_REPORTS_PER_EXECUTION = 256;
const HIGH_PROGRESSIVE_REPORT_JOBS_PER_RECONCILIATION = 48;
const HIGH_PROGRESSIVE_TERMINAL_JOBS_PER_RECONCILIATION = 32;
const HIGH_PROGRESSIVE_CAMPAIGN_JOBS_PER_RECONCILIATION =
  HIGH_PROGRESSIVE_REPORT_JOBS_PER_RECONCILIATION + HIGH_PROGRESSIVE_TERMINAL_JOBS_PER_RECONCILIATION;
const LIVE_REPORT_LANE_DELAY_MS = 15_000;
const LIVE_REPORT_LANE_REPORT_LIMIT = MAX_PROGRESSIVE_REPORTS_PER_EXECUTION;
const LIVE_REPORT_LANE_EXECUTION_LIMIT = 6;
const LIVE_REPORT_LANE_FAIR_WINDOW = 96;
// Reports are authenticated and indexed in bounded pages, then committed one
// at a time so a campaign lock never spans a whole report drain.
const PROGRESSIVE_REPORT_PREPARATION_PAGE_SIZE = 8;
export const PROGRESSIVE_REPORT_BACKPRESSURE_LIMIT = 2_000;
export const PROGRESSIVE_TERMINAL_REPORT_JOB_PRESSURE_LIMIT = 8;
export const PROGRESSIVE_TERMINAL_REPORT_AGE_PRESSURE_MS = 60_000;

export function progressiveReportBackpressureIsActive(
  pendingReports: number,
  pendingTerminalJobs = 0,
  oldestTerminalAgeMs = 0,
): boolean {
  return (Number.isFinite(pendingReports) && pendingReports >= PROGRESSIVE_REPORT_BACKPRESSURE_LIMIT) ||
    (Number.isFinite(pendingTerminalJobs) && pendingTerminalJobs > 0 &&
      (pendingTerminalJobs >= PROGRESSIVE_TERMINAL_REPORT_JOB_PRESSURE_LIMIT ||
        (Number.isFinite(oldestTerminalAgeMs) && oldestTerminalAgeMs >= PROGRESSIVE_TERMINAL_REPORT_AGE_PRESSURE_MS)));
}

async function lockProgressOwner(connection: DB, executionId: string) {
    const [dispatch] =
      await connection.execute(sql`SELECT envelope, content_signature, solver_id, promise_id
      FROM progressive_remote_dispatches WHERE sim_job_id = ${executionId}::uuid`);
    if (!dispatch)
      throw new Error("Remote progress has no exact dispatch owner");
    const envelope = verifyProgressiveRemoteExecution(
      dispatch.envelope as ProgressiveRemoteExecutionEnvelope,
      {
        executionId,
        solverId: String(dispatch.solver_id),
        promiseId: String(dispatch.promise_id),
        contentSignature: String(dispatch.content_signature),
      },
    );
    await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE id = ${envelope.scope.epochId}::uuid FOR SHARE`,
    );
    // Runtime and stop receipts also lock the campaign. Take it before the job,
    // in the same order as publication and settlement.
    const [campaign] = await connection.execute(sql`SELECT campaign.id FROM sim_campaigns campaign JOIN sim_jobs job ON job.campaign_id = campaign.id
      WHERE job.id = ${executionId}::uuid FOR UPDATE OF campaign`);
    if (!campaign) return null;
    const [job] = await connection.execute(
      sql`SELECT engine_job_id, status, engine_state, completed_cases, request_payload
      FROM sim_jobs WHERE id = ${executionId}::uuid FOR UPDATE`,
    );
    if (
      !job ||
      (job.engine_job_id !== null && job.engine_job_id !== executionId) ||
      canonicalAnalysisJson(
        (job.request_payload as Record<string, unknown>).engineRequest,
      ) !== canonicalAnalysisJson(envelope.request) ||
      canonicalAnalysisJson(
        (job.request_payload as Record<string, unknown>).progressive,
      ) !== canonicalAnalysisJson(envelope.scope)
    )
      throw new Error(
        "Remote progress conflicts with immutable hub execution ownership",
      );
    return {job,envelope};
}

async function applyProgressiveRemoteProgressInTransaction(connection: DB, executionId: string) {
    const owner = await lockProgressOwner(connection, executionId);
    if (!owner) return { kind: "waiting" as const };
    const {job,envelope} = owner;
    let [stored] =
      await connection.execute(sql`SELECT report.sequence, report.content_signature, resolve_progressive_report(to_jsonb(report.*)) AS report,
        EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
          WHERE receipt.sim_job_id = report.sim_job_id AND receipt.sequence = report.sequence) AS progress_applied,
        EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
          WHERE inventory.sim_job_id = report.sim_job_id AND inventory.sequence = report.sequence) AS progress_indexed
      FROM progressive_remote_reports report
      WHERE report.sim_job_id = ${executionId}::uuid AND (NOT EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
        WHERE receipt.sim_job_id = report.sim_job_id AND receipt.sequence = report.sequence)
        OR NOT EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
          WHERE inventory.sim_job_id = report.sim_job_id AND inventory.sequence = report.sequence))
      ORDER BY report.sequence LIMIT 1`);
    if (!stored && job.engine_job_id === null && job.status === "pending") {
      [stored] =
        await connection.execute(sql`SELECT report.sequence, report.content_signature, resolve_progressive_report(to_jsonb(report.*)) AS report,
        TRUE AS progress_applied, TRUE AS progress_indexed
      FROM progressive_remote_reports report
      WHERE report.sim_job_id = ${executionId}::uuid
        AND EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
          WHERE receipt.sim_job_id = report.sim_job_id AND receipt.sequence = report.sequence)
        AND EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
          WHERE inventory.sim_job_id = report.sim_job_id AND inventory.sequence = report.sequence)
      ORDER BY report.sequence DESC LIMIT 1`);
    }
    if (!stored) return { kind: "idle" as const };
    const validated = validateProgressiveRemoteReport(await resolveStoredProgressiveReport(connection, "remote", stored, executionId), envelope);
    if (validated.contentSignature !== stored.content_signature)
      throw new Error(
        "Remote progress bytes differ from their immutable receipt",
      );
    return applyVerifiedProgress(connection, executionId, job, validated, {
      progress_applied: stored.progress_applied === true, progress_indexed: stored.progress_indexed === true,
    });
}

type PreparedProgressiveRemoteReport = {
  sequence: number;
  contentSignature: string;
  validated: ReturnType<typeof validateProgressiveRemoteReport>;
  progressIndexed: boolean;
};

type PreparedProgressiveRemoteReportResult =
  | { kind: "idle" }
  | { kind: "unavailable" }
  | { kind: "report"; report: PreparedProgressiveRemoteReport };

/**
 * Read and authenticate the next report without taking the campaign lock.
 * The write transaction rechecks only the immutable sequence/signature and
 * the current receipt flags before applying the already verified body.
 */
async function prepareProgressiveRemoteReport(
  db: DB,
  executionId: string,
  hasStorageColumns: boolean,
): Promise<PreparedProgressiveRemoteReportResult> {
  const [dispatch] = await db.execute(sql`SELECT envelope, content_signature, solver_id, promise_id
    FROM progressive_remote_dispatches WHERE sim_job_id = ${executionId}::uuid`);
  if (!dispatch)
    return { kind: "unavailable" };
  const envelope = verifyProgressiveRemoteExecution(
    dispatch.envelope as ProgressiveRemoteExecutionEnvelope,
    {
      executionId,
      solverId: String(dispatch.solver_id),
      promiseId: String(dispatch.promise_id),
      contentSignature: String(dispatch.content_signature),
    },
  );
  const [job] = await db.execute(sql`SELECT engine_job_id, status
    FROM sim_jobs WHERE id = ${executionId}::uuid`);
  if (!job) return { kind: "idle" };
  const storageColumns = hasStorageColumns
    ? sql`report.result_payload_hash AS result_payload_hash, report.archived_at AS archived_at,`
    : sql`NULL::text AS result_payload_hash, NULL::timestamptz AS archived_at,`;
  let [stored] = await db.execute(sql`SELECT report.sequence, report.content_signature,
      ${storageColumns}
      resolve_progressive_report(to_jsonb(report.*)) AS report,
      EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
        WHERE inventory.sim_job_id = report.sim_job_id AND inventory.sequence = report.sequence) AS progress_indexed
    FROM progressive_remote_reports report
    WHERE report.sim_job_id = ${executionId}::uuid AND (NOT EXISTS (
        SELECT 1 FROM progressive_remote_progress_receipts receipt
        WHERE receipt.sim_job_id = report.sim_job_id AND receipt.sequence = report.sequence)
      OR NOT EXISTS (
        SELECT 1 FROM progressive_remote_report_inventories inventory
        WHERE inventory.sim_job_id = report.sim_job_id AND inventory.sequence = report.sequence))
    ORDER BY report.sequence LIMIT 1`);
  if (!stored && job.engine_job_id === null && job.status === "pending") {
    [stored] = await db.execute(sql`SELECT report.sequence, report.content_signature,
        ${storageColumns}
        resolve_progressive_report(to_jsonb(report.*)) AS report,
        TRUE AS progress_indexed
      FROM progressive_remote_reports report
      WHERE report.sim_job_id = ${executionId}::uuid
        AND EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
          WHERE receipt.sim_job_id = report.sim_job_id AND receipt.sequence = report.sequence)
        AND EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
          WHERE inventory.sim_job_id = report.sim_job_id AND inventory.sequence = report.sequence)
      ORDER BY report.sequence DESC LIMIT 1`);
  }
  if (!stored) return { kind: "idle" };
  const validated = validateProgressiveRemoteReport(
    await resolveStoredProgressiveReport(db, "remote", stored, executionId),
    envelope,
  );
  if (validated.contentSignature !== stored.content_signature)
    throw new Error("Remote progress bytes differ from their immutable receipt");
  return {
    kind: "report",
    report: {
      sequence: Number(stored.sequence),
      contentSignature: String(stored.content_signature),
      validated,
      progressIndexed: stored.progress_indexed === true,
    },
  };
}

function preparedProgressiveRemoteReportFromPage(
  page: ProgressPage,
  index: number,
): PreparedProgressiveRemoteReport {
  const head = page.heads[index];
  const validated = page.reports[index];
  if (!head || !validated)
    throw new Error("Prepared remote progress page is incomplete");
  return {
    sequence: head.sequence,
    contentSignature: head.signature,
    validated,
    progressIndexed: true,
  };
}

async function applyPreparedProgressiveRemoteReportInTransaction(
  connection: DB,
  executionId: string,
  prepared: PreparedProgressiveRemoteReport,
) {
  const owner = await lockProgressOwner(connection, executionId);
  if (!owner) return { kind: "waiting" as const };
  const [stored] = await connection.execute(sql`SELECT report.content_signature,
      EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
        WHERE receipt.sim_job_id = report.sim_job_id AND receipt.sequence = report.sequence) AS progress_applied,
      EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
        WHERE inventory.sim_job_id = report.sim_job_id AND inventory.sequence = report.sequence) AS progress_indexed
    FROM progressive_remote_reports report
    WHERE report.sim_job_id = ${executionId}::uuid AND report.sequence = ${prepared.sequence}`);
  if (!stored || String(stored.content_signature) !== prepared.contentSignature)
    return { kind: "changed" as const };
  return applyVerifiedProgress(connection, executionId, owner.job, prepared.validated, {
    progress_applied: stored.progress_applied === true,
    progress_indexed: stored.progress_indexed === true,
  });
}

async function applyVerifiedProgress(connection: DB, executionId: string, job: Record<string, unknown>,
  validated: ReturnType<typeof validateProgressiveRemoteReport>, stored: {progress_applied:boolean;progress_indexed:boolean}) {
    const report = validated.report;
    if (!stored.progress_indexed)
      await indexProgressiveRemoteReport(connection, {
        report,
        reportContentSignature: validated.contentSignature,
      });
    const jobReflectsReport =
      job.engine_job_id === executionId &&
      job.engine_state !== null &&
      job.status !== "pending" &&
      Number(job.completed_cases) >= report.status.completed_cases;
    if (stored.progress_applied && jobReflectsReport)
      return { kind: "indexed" as const, sequence: report.sequence };
    await connection.execute(sql`UPDATE sim_jobs SET engine_job_id = ${executionId}, engine_state = ${report.status.state},
      completed_cases = ${report.status.completed_cases},
      status = CASE WHEN "ingestedAt" IS NOT NULL OR status = 'cancelled' THEN status ELSE ${["completed", "failed", "cancelled"].includes(report.status.state) ? "ingesting" : report.status.state === "running" ? "running" : "submitted"}::sim_job_status END,
      "updatedAt" = clock_timestamp() WHERE id = ${executionId}::uuid`);
    await persistEngineRuntimeForJob(
      connection,
      executionId,
      report.status.engine ?? report.result?.engine,
    );
    const [scope] = await connection.execute(sql`SELECT EXISTS (
      SELECT 1 FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
      JOIN progressive_work work ON work.id = unit.work_id JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
      JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
      WHERE attempt.sim_job_id = ${executionId}::uuid AND generation.status = 'active' AND work.stage = ${effectiveProgressiveStageSql()}
        AND generation.plan_revision_id = campaign.current_plan_revision_id AND campaign.status IN ('active', 'attention', 'paused')
        AND attempt.outcome = 'running' AND unit.state IN ('leased', 'blocked')) AS accepts_progress`);
    const progress = report.status.solver_budget_progress;
    const cancelled = report.status.state === "cancelled";
    const stop = cancelled ? report.stopProof : null;
    // A final cancellation can be the first report of work on a sibling angle.
    // Validate even a closed scope for contradictions before acknowledging its
    // stop. Only the current scope can still accept measured work.
    if (progress && (stop || (!cancelled && scope.accepts_progress)))
      await recordProgressiveCfdRuntimeProgress(connection, {
        simJobId: executionId,
        engineJobId: executionId,
        progress,
        stoppedCancellation: stop ? { proof: stop, acceptsProgress: scope.accepts_progress === true } : undefined,
      });
    if (report.stopProof)
      await acknowledgeProgressiveCfdExecutionStop(connection, {
        simJobId: executionId,
        proof: report.stopProof,
      });
    if (report.stopProof) await issueProgressiveRemoteDiagnosticReceipts(connection, executionId);
    let settled: Awaited<
      ReturnType<typeof settleProgressiveCfdExecution>
    > | null = null;
    if (
      report.stopProof?.ownership_basis === "never_started_cancellation_fence"
    ) {
      const finished =
        await connection.execute(sql`UPDATE sim_jobs SET status = 'cancelled', engine_state = 'cancelled',
        "ingestedAt" = clock_timestamp(), "finishedAt" = clock_timestamp(),
        error = 'Exact remote execution fence proves this submission never started'
        WHERE id = ${executionId}::uuid AND (ingest_lease_expires_at IS NULL OR ingest_lease_expires_at <= clock_timestamp()) RETURNING id`);
      if (finished.length !== 1)
        throw new Error(
          "Never-started remote execution has an active evidence-ingestion owner",
        );
      await releaseResultClaimsForJob(connection, executionId, [
        "queued",
        "running",
      ]);
      settled = await settleProgressiveCfdExecution(connection, executionId);
    }
    if (!stored.progress_applied)
      await connection.execute(sql`INSERT INTO progressive_remote_progress_receipts(sim_job_id, sequence, content_signature)
        VALUES (${executionId}::uuid, ${report.sequence}, ${validated.contentSignature})`);
  return {
    kind: "applied" as const,
    sequence: report.sequence,
    stopped: report.stopProof !== null,
    settled,
  };
}

export async function applyProgressiveRemoteProgress(
  db: DB,
  executionId: string,
) {
  const result = await observeSweeperPhase("report_apply_exact", () =>
    db.transaction(async (transaction) =>
      applyProgressiveRemoteProgressInTransaction(
        transaction as unknown as DB,
        executionId,
      ),
    ),
  );
  if (result.kind === "applied" && result.stopped)
    await requestRetainedProgressiveClassification(db, executionId);
  return result;
}

async function applyProgressiveRemoteProgressBatch(
  db: DB,
  executionId: string,
  reportLimit = MAX_PROGRESSIVE_REPORTS_PER_EXECUTION,
  signal?: AbortSignal,
) {
  const batchReceipt = {
    applied: 0,
    indexed: 0,
    stopped: 0,
    idle: false,
    errors: [] as Array<{ executionId: string; reason: string }>,
  };
  const canPrepare = reportLimit > 1 && await hasProgressStorageColumns(db);
  let page: ProgressPage | undefined;
  let pageIndex = 0;
  let changedRetries = 0;
  for (let reportPass = 0; reportPass < reportLimit;) {
    try {
      signal?.throwIfAborted();
      if (!page || pageIndex >= page.reports.length) {
        page = canPrepare
          ? await prepareProgressPage(
              db,
              executionId,
              Math.min(reportLimit - reportPass, PROGRESSIVE_REPORT_PREPARATION_PAGE_SIZE),
            )
          : undefined;
        pageIndex = 0;
      }
      let prepared: PreparedProgressiveRemoteReport;
      if (page && pageIndex < page.reports.length) {
        // The page is verified outside the write transaction. Each member is
        // committed independently so the campaign lock is released between
        // reports while preserving the original sequence order.
        prepared = preparedProgressiveRemoteReportFromPage(page, pageIndex);
      } else {
        const next = await prepareProgressiveRemoteReport(db, executionId, canPrepare);
        if (next.kind === "unavailable") {
          // Preserve the exact ownership error path for a missing dispatch;
          // ordinary reports stay on the preflighted path above.
          const fallback = await db.transaction(async (transaction) =>
            applyProgressiveRemoteProgressInTransaction(
              transaction as unknown as DB,
              executionId,
            ),
          );
          if (fallback.kind === "idle") {
            batchReceipt.idle = true;
            break;
          }
          if (fallback.kind === "waiting") break;
          reportPass += 1;
          if (fallback.kind === "indexed") batchReceipt.indexed += 1;
          if (fallback.kind === "applied") {
            batchReceipt.applied += 1;
            if (fallback.stopped) batchReceipt.stopped += 1;
          }
          continue;
        }
        if (next.kind === "idle") {
          batchReceipt.idle = true;
          break;
        }
        prepared = next.report;
        page = undefined;
        pageIndex = 0;
      }
      if (!prepared.progressIndexed) {
        // Inventory writes are immutable and can be authenticated before the
        // campaign/job write lock is taken.
        await indexProgressiveRemoteReport(db, {
          report: prepared.validated.report,
          reportContentSignature: prepared.validated.contentSignature,
        });
        prepared.progressIndexed = true;
      }
      const result = await db.transaction(async (transaction) =>
        applyPreparedProgressiveRemoteReportInTransaction(
          transaction as unknown as DB,
          executionId,
          prepared,
        ),
      );
      if (result.kind === "changed") {
        page = undefined;
        pageIndex = 0;
        changedRetries += 1;
        if (changedRetries > 2)
          throw new Error("Prepared remote progress changed during apply");
        continue;
      }
      changedRetries = 0;
      reportPass += 1;
      if (page) pageIndex += 1;
      if (result.kind === "indexed") batchReceipt.indexed += 1;
      if (result.kind === "applied") {
        batchReceipt.applied += 1;
        if (result.stopped) batchReceipt.stopped += 1;
      }
      if (result.kind === "waiting") break;
    } catch (error) {
      batchReceipt.errors.push({
        executionId,
        reason: error instanceof Error ? error.message : String(error),
      });
      break;
    }
  }
  if (batchReceipt.stopped > 0) await requestRetainedProgressiveClassification(db, executionId);
  return batchReceipt;
}

// A terminal retention read can occupy this worker for minutes. Keep one
// process-wide hub flight and let one delayed report-only pass use the same
// pool. It never enters terminal selection or settlement. The global timer is
// shared by concurrent campaign workers, so four slow settlements do not make
// four report lanes.
const progressiveReportFlights = new Set<string>();
type LiveReportLaneResult = {
  selectedJobCount: number;
  applied: number;
  indexed: number;
  stopped: number;
  errors: number;
};
type LiveReportLaneFlight = {
  controller: AbortController;
  timer: ReturnType<typeof setTimeout> | undefined;
  started: boolean;
  promise: Promise<void>;
  resolve: () => void;
  finish: () => void;
};
let progressiveLiveReportLaneFlight: LiveReportLaneFlight | undefined;
const progressiveLiveReportLaneRecent = new Set<string>();

function rememberLiveReportLaneJobs(jobIds: readonly string[]) {
  for (const jobId of jobIds) {
    progressiveLiveReportLaneRecent.delete(jobId);
    progressiveLiveReportLaneRecent.add(jobId);
  }
  while (progressiveLiveReportLaneRecent.size > LIVE_REPORT_LANE_FAIR_WINDOW) {
    const oldest = progressiveLiveReportLaneRecent.values().next().value as string | undefined;
    if (oldest === undefined) break;
    progressiveLiveReportLaneRecent.delete(oldest);
  }
}

async function selectLiveReportLaneJobs(db: DB, settlingExecutionId: string) {
  const read = async () => {
    const candidates = await db.execute(
      progressiveReportJobsSql(
        undefined,
        MAX_PROGRESSIVE_REPORT_JOBS_PER_RECONCILIATION,
        {
          automatic: true,
          activeOnly: true,
          excludeJobIds: [
            ...progressiveReportFlights,
            settlingExecutionId,
            ...progressiveLiveReportLaneRecent,
          ],
        },
      ),
    );
    return candidates.filter((candidate) =>
      !progressiveReportFlights.has(String(candidate.sim_job_id)) &&
      String(candidate.sim_job_id) !== settlingExecutionId,
    );
  };
  let selected = await read();
  // Once every visible live job has had a turn, begin a new bounded cycle.
  // Main flights remain excluded on the reset query.
  if (!selected.length && progressiveLiveReportLaneRecent.size) {
    progressiveLiveReportLaneRecent.clear();
    selected = await read();
  }
  const bounded = selected.slice(0, LIVE_REPORT_LANE_EXECUTION_LIMIT);
  rememberLiveReportLaneJobs(bounded.map((candidate) => String(candidate.sim_job_id)));
  return bounded;
}

async function runLiveReportLane(
  db: DB,
  settlingExecutionId: string,
  signal: AbortSignal,
) : Promise<LiveReportLaneResult> {
  signal.throwIfAborted();
  const receipt: LiveReportLaneResult = {
    selectedJobCount: 0,
    applied: 0,
    indexed: 0,
    stopped: 0,
    errors: 0,
  };
  const selected = await selectLiveReportLaneJobs(db, settlingExecutionId);
  for (const candidate of selected) {
    signal.throwIfAborted();
    const executionId = String(candidate.sim_job_id);
    if (progressiveReportFlights.has(executionId)) continue;
    progressiveReportFlights.add(executionId);
    receipt.selectedJobCount += 1;
    try {
      const batch = await observeSweeperPhase("report_live_lane", () =>
        applyProgressiveRemoteProgressBatch(
          db,
          executionId,
          LIVE_REPORT_LANE_REPORT_LIMIT,
          signal,
        ),
      );
      signal.throwIfAborted();
      await db.execute(sql`UPDATE sim_jobs SET "polledAt"=clock_timestamp()
        WHERE id=${executionId}::uuid`);
      receipt.applied += batch.applied;
      receipt.indexed += batch.indexed;
      receipt.stopped += batch.stopped;
      receipt.errors += batch.errors.length;
    } catch (error) {
      if (signal.aborted) throw error;
      receipt.errors += 1;
    } finally {
      progressiveReportFlights.delete(executionId);
    }
  }
  return receipt;
}

function stopLiveReportLane() {
  const flight = progressiveLiveReportLaneFlight;
  if (!flight) return;
  flight.controller.abort();
  if (!flight.started) {
    if (flight.timer) clearTimeout(flight.timer);
    flight.timer = undefined;
    flight.finish();
  }
}

function scheduleLiveReportLane(
  db: DB,
  settlingExecutionId: string,
  signal: AbortSignal,
) {
  if (signal.aborted) return Promise.resolve();
  const existing = progressiveLiveReportLaneFlight;
  if (existing) return existing.promise;
  const controller = new AbortController();
  let resolve!: () => void;
  const promise = new Promise<void>((done) => { resolve = done; });
  const flight: LiveReportLaneFlight = {
    controller,
    timer: undefined as ReturnType<typeof setTimeout> | undefined,
    started: false,
    promise,
    resolve,
    finish: () => undefined,
  };
  const finish = () => {
    if (progressiveLiveReportLaneFlight !== flight) return;
    if (flight.timer) clearTimeout(flight.timer);
    flight.timer = undefined;
    signal.removeEventListener("abort", abort);
    progressiveLiveReportLaneFlight = undefined;
    flight.resolve();
  };
  const abort = () => {
    flight.controller.abort();
    if (!flight.started) finish();
  };
  flight.finish = finish;
  progressiveLiveReportLaneFlight = flight;
  signal.addEventListener("abort", abort, { once: true });
  flight.timer = setTimeout(() => {
    flight.timer = undefined;
    if (signal.aborted || flight.controller.signal.aborted) {
      finish();
      return;
    }
    flight.started = true;
    runLiveReportLane(db, settlingExecutionId, flight.controller.signal)
      .then((result) => console.log(JSON.stringify({
        component: "progressive-live-report-lane",
        settlingExecutionId,
        ...result,
      })))
      .catch((error: unknown) => {
        if (!flight.controller.signal.aborted)
          console.error(
            "[sweeper] progressive live report lane failed:",
            error instanceof Error ? error.message : "unknown error",
          );
      })
      .finally(finish);
  }, LIVE_REPORT_LANE_DELAY_MS);
  flight.timer.unref?.();
  return promise;
}

async function settleProgressiveRemoteJobWithLiveReportLane(
  db: DB,
  executionId: string,
  automatic: boolean,
  signal?: AbortSignal,
) {
  if (!automatic || configuredDeploymentRole() !== "hub" || !signal)
    return settleProgressiveRemoteJob(db, executionId);
  const lane = scheduleLiveReportLane(db, executionId, signal);
  try {
    return await settleProgressiveRemoteJob(db, executionId);
  } finally {
    stopLiveReportLane();
    await lane;
  }
}

type ProgressiveProgressJob = {
  sim_job_id: string;
  campaign_id: string;
  historical_only?: boolean;
  review_started_at?: string;
};

type ProgressiveProgressReceipt = {
  applied: number;
  indexed: number;
  stopped: number;
  settled: number;
  historicalSettled?: number;
  waiting: number;
  errors: Array<{ executionId: string; reason: string }>;
};

async function reconcileProgressiveRemoteCampaign(
  db: DB,
  _campaignId: string,
  jobs: readonly ProgressiveProgressJob[],
  reportLimit: number,
  campaignJobLimit: number,
  automatic: boolean,
  signal?: AbortSignal,
): Promise<ProgressiveProgressReceipt> {
  const receipt: ProgressiveProgressReceipt = {
    applied: 0,
    indexed: 0,
    stopped: 0,
    settled: 0,
    waiting: 0,
    errors: [],
  };

  for (const job of jobs.slice(0, campaignJobLimit)) {
    const executionId = String(job.sim_job_id);
    if (progressiveReportFlights.has(executionId)) continue;
    progressiveReportFlights.add(executionId);
    try {
      // One span for the job's bounded drain, including preparation and exact
      // fallback. Reports and individual angles do not start their own spans.
      const batch = await observeSweeperPhase("report_apply_batch", () =>
        applyProgressiveRemoteProgressBatch(db, executionId, reportLimit),
      );
      receipt.applied += batch.applied;
      receipt.indexed += batch.indexed;
      receipt.stopped += batch.stopped;
      receipt.errors.push(...batch.errors);
      if (batch.idle && batch.errors.length === 0) {
        // This boundary includes terminal ingestion, retention and settlement.
        // Historical-only reviews have a separate fixed bucket.
        const terminal = await observeSweeperPhase(
          job.historical_only ? "report_historical_settlement" : "report_terminal_settlement",
          () => settleProgressiveRemoteJobWithLiveReportLane(db, executionId, automatic, signal),
        );
        if (terminal.kind === "settled") {
          receipt.settled += 1;
          // A historical review can still release real unit work. Only a
          // repeated settlement without report or unit progress is paced.
          if (job.historical_only && !batch.applied && !batch.indexed && !batch.stopped &&
            !terminal.counts.complete && !terminal.counts.retry && !terminal.counts.gaps && !terminal.counts.cancelled)
            receipt.historicalSettled = (receipt.historicalSettled ?? 0) + 1;
        } else receipt.waiting += 1;
      }
    } catch (error) {
      receipt.errors.push({
        executionId,
        reason: error instanceof Error ? error.message : String(error),
      });
    } finally {
      // A rejected ownership/custody proof remains rejected. Rotate its poll
      // timestamp so repeated closed-settlement errors do not pin that lane.
      try {
        // Automatic selection records its snapshot time, so evidence arriving
        // during a slow review remains fresh on the next pass. Selection returns
        // PG text, retaining microseconds without a driver-dependent Date.
        await db.execute(sql`UPDATE sim_jobs SET "polledAt" = ${job.review_started_at
          ? sql`${job.review_started_at}::timestamptz`
          : sql`clock_timestamp()`} WHERE id = ${executionId}::uuid`);
      } catch (error) {
        receipt.errors.push({ executionId, reason: error instanceof Error ? error.message : String(error) });
      }
      progressiveReportFlights.delete(executionId);
    }
  }
  return receipt;
}

export async function selectProgressiveRemoteProgressJobs(
  db: DB,
  jobIds?: string[],
  reportBudget = MAX_PROGRESSIVE_REPORT_JOBS_PER_RECONCILIATION,
  options: { automatic?: boolean } = {},
) {
  const jobs = await db.execute(progressiveReportJobsSql(jobIds, reportBudget, options));
  const terminalJobs = await db.transaction(
    async (transaction) => {
      // This frequent read does not amortize JIT compilation. Restore the
      // caller's setting explicitly as this may be a nested savepoint.
      const [settings] = await transaction.execute(sql`SHOW jit`);
      await transaction.execute(sql`SET LOCAL jit = off`);
      const selected = await transaction.execute(
        progressiveSettlementJobsSql(jobIds, options),
      );
      await transaction.execute(
        sql`SELECT set_config('jit', ${String(settings.jit)}, true)`,
      );
      return selected;
    },
    { accessMode: "read only" },
  );
  return { jobs, terminalJobs };
}

export async function reconcileProgressiveRemoteProgress(
  db: DB,
  options: { jobIds?: string[]; automatic?: boolean; signal?: AbortSignal } = {},
) {
  if (
    options.jobIds &&
    (options.jobIds.length > 32 ||
      new Set(options.jobIds).size !== options.jobIds.length ||
      options.jobIds.some(
        (id) =>
          !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(
            id,
          ),
      ))
  )
    throw new Error("Invalid bounded progressive progress scope");
  const automatic = options.automatic === true && options.jobIds === undefined;
  const receipt: ProgressiveProgressReceipt = {
    applied: 0,
    indexed: 0,
    stopped: 0,
    settled: 0,
    waiting: 0,
    errors: [] as Array<{ executionId: string; reason: string }>,
  };
  if (automatic) receipt.historicalSettled = 0;
  if (options.jobIds?.length === 0) return receipt;
  const drainStarted = performance.now();
  const [backlog] = await db.execute(progressiveReportPressureSql(options.jobIds));
  const reportBacklogIsPressured = progressiveReportBackpressureIsActive(
    Number(backlog?.pending_reports ?? 0),
    Number(backlog?.pending_terminal_jobs ?? 0),
    Number(backlog?.oldest_terminal_age_ms ?? 0),
  );
  const reportJobLimit = reportBacklogIsPressured
    ? HIGH_PROGRESSIVE_REPORT_JOBS_PER_RECONCILIATION
    : MAX_PROGRESSIVE_REPORT_JOBS_PER_RECONCILIATION;
  const { jobs, terminalJobs } = await selectProgressiveRemoteProgressJobs(db, options.jobIds, reportJobLimit, { automatic });
  const reportLimit = reportBacklogIsPressured
    ? HIGH_PROGRESSIVE_REPORTS_PER_EXECUTION
    : MAX_PROGRESSIVE_REPORTS_PER_EXECUTION;
  const campaignJobLimit = reportBacklogIsPressured
    ? HIGH_PROGRESSIVE_CAMPAIGN_JOBS_PER_RECONCILIATION
    : MAX_PROGRESSIVE_CAMPAIGN_JOBS_PER_RECONCILIATION;
  const selectedTerminalJobs = terminalJobs.slice(
    0,
    reportBacklogIsPressured
      ? HIGH_PROGRESSIVE_TERMINAL_JOBS_PER_RECONCILIATION
      : MAX_PROGRESSIVE_TERMINAL_JOBS_PER_RECONCILIATION,
  );
  const selectedReportJobs = jobs.slice(0, reportJobLimit);
  const selectedJobs = (automatic
    ? [...selectedReportJobs, ...selectedTerminalJobs]
    : [...selectedTerminalJobs, ...selectedReportJobs]) as unknown as Array<ProgressiveProgressJob>;
  const groupedJobs = new Map<string, ProgressiveProgressJob[]>();
  for (const job of selectedJobs) {
    const campaignJobs = groupedJobs.get(String(job.campaign_id)) ?? [];
    if (!campaignJobs.some((candidate) => candidate.sim_job_id === job.sim_job_id))
      campaignJobs.push(job);
    groupedJobs.set(String(job.campaign_id), campaignJobs);
  }
  await runWithConcurrency(
    [...groupedJobs.entries()],
    activeReconcileConcurrency(),
    async ([campaignId, campaignJobs]) => {
      try {
        const batch = await reconcileProgressiveRemoteCampaign(
          db,
          campaignId,
          campaignJobs,
          reportLimit,
          campaignJobLimit,
          automatic,
          options.signal,
        );
        receipt.applied += batch.applied;
        receipt.indexed += batch.indexed;
        receipt.stopped += batch.stopped;
        receipt.settled += batch.settled;
        if (automatic) receipt.historicalSettled = (receipt.historicalSettled ?? 0) + (batch.historicalSettled ?? 0);
        receipt.errors.push(...batch.errors);
        receipt.waiting += batch.waiting;
      } catch (error) {
        receipt.errors.push({
          executionId: campaignId,
          reason: error instanceof Error ? error.message : String(error),
        });
      }
    },
  );
  console.log(JSON.stringify({
    component: "progressive-report-drain",
    checkedAt: new Date().toISOString(),
    durationMs: performance.now() - drainStarted,
    pendingReports: Number(backlog?.pending_reports ?? 0),
    pendingTerminalJobs: Number(backlog?.pending_terminal_jobs ?? 0),
    oldestTerminalAgeMs: Number(backlog?.oldest_terminal_age_ms ?? 0),
    pressured: reportBacklogIsPressured,
    reportJobLimit,
    campaignJobLimit,
    selectedJobCount: [...groupedJobs.values()].reduce((count, group) => count + Math.min(group.length, campaignJobLimit), 0),
    ...(automatic ? { historicalSettled: receipt.historicalSettled } : {}),
    applied: receipt.applied, stopped: receipt.stopped, settled: receipt.settled,
    waiting: receipt.waiting, errors: receipt.errors.length,
  }));
  return receipt;
}
