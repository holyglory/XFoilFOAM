import {
  type DB,
  simJobs,
  sweeperState,
  solverDirectLifecycleSql,
  solverLocalExecutionSql,
  solverCpuReservationSql,
  solverCpuReservedJobIdsSql,
} from "@aerodb/db";
import {
  EngineError,
  type EngineClient,
  type EngineMaintenanceDiskResponse,
} from "@aerodb/engine-client";
import { statfs } from "node:fs/promises";
import { AsyncLocalStorage } from "node:async_hooks";
import { performance } from "node:perf_hooks";
import { and, desc, eq, inArray, isNull, or, sql, type SQL } from "drizzle-orm";

import { cancelJobAndReleaseClaims, type SimJobRow } from "./reconcile";
import {
  MAX_FORECAST_QUEUE_JOBS,
  diskCaseReserve,
  exactDiskCaseReserve,
  queuedDiskExposure,
  queuedJobReserve,
  unknownDiskJobReserve,
} from "./queued-disk-exposure";
import { configuredDeploymentRole } from "./config";

const GIB = 1024 ** 3;
const MIB = 1024 ** 2;

export const DEFAULT_DISK_MAX_USED_PCT = 95;
export const DEFAULT_DISK_MIN_FREE_BYTES = 20 * GIB;
// One ordinary 26-case FAST-URANS batch at the calibrated per-case reserve.
// This is intentionally larger than the 24.375 GiB full RANS batch reserve.
export const DEFAULT_DISK_JOB_RESERVE_BYTES = 40 * GIB;
// Production on 2026-08-28 measured 8.69 GiB p99 reclaimed working data per
// execution slot. Thirty GiB retains over 3x that observation, covers the
// supported 24.375 GiB full RANS batch with explicit headroom, and avoids
// pretending that every CPU slot owns a separate maximum-shaped job.
export const DEFAULT_DISK_IDLE_SLOT_RESERVE_BYTES = 30 * GIB;
export const DEFAULT_DISK_RANS_CASE_RESERVE_BYTES = 320 * MIB;
export const DEFAULT_DISK_PRECALC_CASE_RESERVE_BYTES = 1.5 * GIB;
export const DEFAULT_DISK_FULL_CASE_RESERVE_BYTES = 6 * GIB;
export const DEFAULT_DISK_EMERGENCY_USED_PCT = 98;
export const DISK_PRESSURE_CANCELLATION_MARKER =
  "Storage pressure emergency: cancelled disposable solver work for restart";

export interface DiskAdmissionConfig {
  maxUsedPct: number;
  minFreeBytes: number;
  /** Conservative reserve for the next job before its exact shape is known. */
  jobReserveBytes: number;
  /** Measured working-set reserve for one idle execution slot. */
  idleSlotReserveBytes: number;
  ransCaseReserveBytes?: number;
  precalcCaseReserveBytes?: number;
  fullCaseReserveBytes?: number;
}

export interface LocalDiskJob {
  totalCases: number;
  completedCases: number;
  requestPayload: unknown;
  /** Execution capacity is deliberately not a storage multiplier. */
  admissionCpuSlots?: number;
}

export interface DiskAdmissionExposure {
  activeLocalJobCount: number;
  /** Future local growth only; bytes already present are in free_bytes. */
  activeLocalReservedBytes: number;
  /** Present only for the full configured-capacity forecast. */
  configuredLocalCpuSlots?: number;
  activeLocalCpuSlots?: number;
  idleLocalCpuSlots?: number;
  idleLocalReservedBytes?: number;
}

export interface DiskAdmissionDecision {
  allowed: boolean;
  reason: string | null;
  usedPct: number | null;
  freeBytes: number | null;
  requiredFreeBytes: number | null;
  /** Consider one remote candidate; this is never permission to submit it. */
  candidateFallbackEligible?: boolean;
}

/** Stable identities and ownership are mandatory for the narrower remote gate. */
export interface CandidateDiskJob extends LocalDiskJob {
  id: string;
  status: string;
  engineState: string | null;
  engineJobId: string | null;
  reserved: boolean;
}

export interface CandidateDiskScope {
  activeJobs: readonly CandidateDiskJob[];
  queuedJobs: readonly CandidateDiskJob[];
  /** False when either bounded read could have omitted an exposure. */
  complete: boolean;
}

export const DISK_ADMISSION_WAIT_MS = 5_000;
export const DISK_ADMISSION_READ_WAIT_MS = 20_000;

interface RemoteDiskAdmissionPass {
  fallback: boolean;
  attempted: boolean;
}
const remoteDiskAdmissionPass = new AsyncLocalStorage<RemoteDiskAdmissionPass>();

/** Propagates one pass's budget through progressive, legacy and recovery calls. */
export function withRemoteDiskAdmissionPass<Value>(fallback: boolean, operation: () => Promise<Value>): Promise<Value> {
  return remoteDiskAdmissionPass.run({ fallback, attempted: false }, operation);
}

export function remoteDiskCandidateAttempted(): boolean {
  return remoteDiskAdmissionPass.getStore()?.attempted ?? false;
}

function resolvedDiskConfig(config: DiskAdmissionConfig): DiskAdmissionConfig {
  return {
    ...config,
    ransCaseReserveBytes:
      config.ransCaseReserveBytes ?? DEFAULT_DISK_RANS_CASE_RESERVE_BYTES,
    precalcCaseReserveBytes:
      config.precalcCaseReserveBytes ?? DEFAULT_DISK_PRECALC_CASE_RESERVE_BYTES,
    fullCaseReserveBytes:
      config.fullCaseReserveBytes ?? DEFAULT_DISK_FULL_CASE_RESERVE_BYTES,
  };
}

export function diskPressureEmergencyFromEnv(): number {
  const value = positiveEnv(
    "SWEEPER_DISK_EMERGENCY_USED_PCT",
    DEFAULT_DISK_EMERGENCY_USED_PCT,
  );
  return value > 0 && value < 100 ? value : DEFAULT_DISK_EMERGENCY_USED_PCT;
}

export function isDiskPressureEmergency(
  decision: DiskAdmissionDecision,
  thresholdPct = diskPressureEmergencyFromEnv(),
  minFreeBytes = diskAdmissionConfigFromEnv().minFreeBytes,
): boolean {
  return (
    (decision.usedPct != null && decision.usedPct >= thresholdPct) ||
    (decision.freeBytes != null && decision.freeBytes < minFreeBytes)
  );
}

function positiveEnv(name: string, fallback: number): number {
  const parsed = Number(process.env[name]);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

export function diskAdmissionConfigFromEnv(): DiskAdmissionConfig {
  const maxUsedPct = positiveEnv(
    "SWEEPER_DISK_MAX_USED_PCT",
    DEFAULT_DISK_MAX_USED_PCT,
  );
  return {
    maxUsedPct:
      maxUsedPct > 0 && maxUsedPct < 100
        ? maxUsedPct
        : DEFAULT_DISK_MAX_USED_PCT,
    minFreeBytes:
      positiveEnv(
        "SWEEPER_DISK_MIN_FREE_GIB",
        DEFAULT_DISK_MIN_FREE_BYTES / GIB,
      ) * GIB,
    jobReserveBytes:
      positiveEnv(
        "SWEEPER_DISK_JOB_RESERVE_GIB",
        DEFAULT_DISK_JOB_RESERVE_BYTES / GIB,
      ) * GIB,
    idleSlotReserveBytes:
      positiveEnv(
        "SWEEPER_DISK_IDLE_SLOT_RESERVE_GIB",
        DEFAULT_DISK_IDLE_SLOT_RESERVE_BYTES / GIB,
      ) * GIB,
    ransCaseReserveBytes:
      positiveEnv(
        "SWEEPER_DISK_RANS_CASE_RESERVE_GIB",
        DEFAULT_DISK_RANS_CASE_RESERVE_BYTES / GIB,
      ) * GIB,
    precalcCaseReserveBytes:
      positiveEnv(
        "SWEEPER_DISK_PRECALC_CASE_RESERVE_GIB",
        DEFAULT_DISK_PRECALC_CASE_RESERVE_BYTES / GIB,
      ) * GIB,
    fullCaseReserveBytes:
      positiveEnv(
        "SWEEPER_DISK_FULL_CASE_RESERVE_GIB",
        DEFAULT_DISK_FULL_CASE_RESERVE_BYTES / GIB,
      ) * GIB,
  };
}

function gib(bytes: number): string {
  return (bytes / GIB).toFixed(1);
}

function objectPayload(value: unknown): Record<string, unknown> | null {
  return value != null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

/**
 * Estimate only growth which has not happened yet. Production evidence on
 * 2026-07-27 measured p95 uncompressed archives at 0.235 GiB for RANS,
 * 1.196 GiB for FAST URANS and 3.739 GiB for FINAL URANS. The FAST default is
 * 25% above its measured p95 (and over 2x the 0.5–0.62 GiB/case observed in
 * the 2026-08-11 hub run). Unknown/malformed work keeps a full ordinary-job
 * reserve or the larger upper bound of its remaining case scope.
 */
export function diskAdmissionExposureForJobs(
  jobs: readonly LocalDiskJob[],
  config: DiskAdmissionConfig = diskAdmissionConfigFromEnv(),
  configuredCpuSlots?: number,
  queuedJobs: readonly LocalDiskJob[] = [],
): DiskAdmissionExposure {
  const reserveConfig = {
    ...config,
    ransCaseReserveBytes:
      config.ransCaseReserveBytes ?? DEFAULT_DISK_RANS_CASE_RESERVE_BYTES,
    precalcCaseReserveBytes:
      config.precalcCaseReserveBytes ?? DEFAULT_DISK_PRECALC_CASE_RESERVE_BYTES,
    fullCaseReserveBytes:
      config.fullCaseReserveBytes ?? DEFAULT_DISK_FULL_CASE_RESERVE_BYTES,
  };
  let activeLocalReservedBytes = 0;
  let activeLocalCpuSlots = 0;
  for (const job of jobs) {
    activeLocalCpuSlots +=
      Number.isInteger(job.admissionCpuSlots) &&
      (job.admissionCpuSlots ?? 0) > 0
        ? (job.admissionCpuSlots as number)
        : 1;
    if (
      !Number.isSafeInteger(job.totalCases) ||
      job.totalCases < 1 ||
      !Number.isSafeInteger(job.completedCases) ||
      job.completedCases < 0 ||
      job.completedCases > job.totalCases
    ) {
      activeLocalReservedBytes += unknownDiskJobReserve(job, reserveConfig);
      continue;
    }

    // Keep one case of packaging headroom after the engine reports every case
    // complete but before reconciliation has stripped its working directory.
    const remainingCases = Math.max(1, job.totalCases - job.completedCases);
    const payload = objectPayload(job.requestPayload);
    // Preserve the legacy null-payload RANS contract. A structured engine
    // request must prove its execution tier instead of relying on an absent hint.
    const perCaseBytes =
      payload && "engineRequest" in payload
        ? exactDiskCaseReserve(job, reserveConfig)
        : job.requestPayload == null
          ? reserveConfig.ransCaseReserveBytes
          : diskCaseReserve(payload?.uransFidelity, reserveConfig);
    if (perCaseBytes === null) {
      activeLocalReservedBytes += unknownDiskJobReserve(job, reserveConfig);
      continue;
    }
    const bytes = Math.ceil(remainingCases * perCaseBytes);
    if (!Number.isSafeInteger(bytes) || bytes <= 0)
      throw new Error("Disk forecast exceeds finite storage bounds");
    activeLocalReservedBytes += bytes;
  }
  if (!Number.isSafeInteger(activeLocalReservedBytes))
    throw new Error("Disk forecast exceeds finite storage bounds");
  const exposure: DiskAdmissionExposure = {
    activeLocalJobCount: jobs.length,
    activeLocalReservedBytes,
  };
  if (Number.isInteger(configuredCpuSlots) && (configuredCpuSlots ?? 0) > 0) {
    const capacity = configuredCpuSlots as number;
    const idleLocalCpuSlots = Math.max(0, capacity - activeLocalCpuSlots);
    return {
      ...exposure,
      configuredLocalCpuSlots: capacity,
      activeLocalCpuSlots,
      idleLocalCpuSlots,
      // Reserve measured per-slot working growth, not a maximum-shaped job
      // for every CPU slot. The separate job reserve remains the fail-closed
      // fallback for one unresolved/malformed active job.
      idleLocalReservedBytes: queuedDiskExposure(
        queuedJobs,
        idleLocalCpuSlots,
        reserveConfig,
      ).reservedBytes,
    };
  }
  return exposure;
}

export function configuredDiskCapacitySlots(
  state: { cpuSlots: number | null; maxConcurrentJobs: number | null } | null,
  env: NodeJS.ProcessEnv = process.env,
): number {
  if (Number.isInteger(state?.cpuSlots) && (state?.cpuSlots ?? 0) > 0)
    return state!.cpuSlots as number;
  if (
    Number.isInteger(state?.maxConcurrentJobs) &&
    (state?.maxConcurrentJobs ?? 0) > 0
  )
    return state!.maxConcurrentJobs as number;
  const workerBudget = Number(env.AIRFOILFOAM_WORKER_CPU_BUDGET);
  return Number.isInteger(workerBudget) && workerBudget > 0 ? workerBudget : 2;
}

export function queuedDiskJobScope() {
  return and(
    solverLocalExecutionSql(),
    eq(simJobs.status, "pending"),
    isNull(simJobs.engineState),
    isNull(simJobs.engineJobId),
    sql`NOT coalesce(${solverCpuReservationSql()}, false)`,
  );
}

function activeDiskJobScope(
  reserved: SQL = sql`${simJobs.id} IN (${solverCpuReservedJobIdsSql()})`,
) {
  return and(
    solverLocalExecutionSql(),
    or(
      reserved,
      inArray(simJobs.status, ["submitted", "running", "ingesting"]),
      // Stop proof releases CPU ownership, not the remaining packaging work.
      and(
        isNull(simJobs.ingestedAt),
        isNull(simJobs.strippedAt),
        sql`(${simJobs.engineJobId} IS NOT NULL OR ${simJobs.submittedAt} IS NOT NULL)`,
      ),
      inArray(simJobs.engineState, [
        "submitting", "submission_cancel_pending", "submission_identity_conflict",
        "cancelling", "cancel_pending",
        "pending", "running",
      ]),
    ),
  );
}

/** Geometry-free projection; retain every hint used by the exact shape proof. */
function diskRequestProjection() {
  // Keep the legacy null/no-engine-request distinction used by the fleet
  // forecast while omitting geometry, report bodies and other unused payload.
  return sql<Record<string, unknown>>`CASE
    WHEN ${simJobs.requestPayload} IS NULL OR ${simJobs.requestPayload} = 'null'::jsonb THEN NULL
    ELSE jsonb_build_object(
    'uransFidelity', ${simJobs.requestPayload}->'uransFidelity',
    'remoteProgressiveExecution', ${simJobs.requestPayload}->'remoteProgressiveExecution'->'scope')
    || CASE WHEN ${simJobs.requestPayload} ? 'engineRequest' THEN jsonb_build_object(
    'engineRequest', jsonb_build_object(
      'solver', ${simJobs.requestPayload}#>'{engineRequest,solver}',
      'aoa', ${simJobs.requestPayload}#>'{engineRequest,aoa}',
      'chord_lengths', ${simJobs.requestPayload}#>'{engineRequest,chord_lengths}',
      'speeds', ${simJobs.requestPayload}#>'{engineRequest,speeds}',
      'execution_id', ${simJobs.requestPayload}#>'{engineRequest,execution_id}',
      'continue_from', ${simJobs.requestPayload}#>'{engineRequest,continue_from}',
      'budget_override_s', ${simJobs.requestPayload}#>'{engineRequest,budget_override_s}',
      'corrective_tail_periods', ${simJobs.requestPayload}#>'{engineRequest,corrective_tail_periods}'))
    ELSE '{}'::jsonb END END`;
}

/** Call on the permit's connection. Overflow is evidence of an incomplete read. */
export async function loadCandidateDiskAdmissionScope(db: DB): Promise<CandidateDiskScope> {
  // One statement snapshot prevents progress between reads from hiding a row
  // which moved from the queue into a durable reservation. Unknown ownership
  // remains in the queue and fails proof instead of disappearing from scope.
  const reserved = sql`disk_reservation.id IS NOT NULL`;
  const active = activeDiskJobScope(reserved);
  const rows = (await db.execute(sql`
    WITH disk_reservations AS MATERIALIZED (${solverCpuReservedJobIdsSql()}),
    disk_scope AS MATERIALIZED (
      SELECT ${simJobs.id} AS id, ${simJobs.status} AS status,
        ${simJobs.engineState} AS "engineState", ${simJobs.engineJobId} AS "engineJobId",
        ${simJobs.totalCases} AS "totalCases", ${simJobs.completedCases} AS "completedCases",
        ${simJobs.admissionCpuSlots} AS "admissionCpuSlots",
        ${diskRequestProjection()} AS "requestPayload",
        (${reserved}) AS reserved,
        coalesce(${active}, false) AS active
      FROM ${simJobs}
      LEFT JOIN disk_reservations disk_reservation ON disk_reservation.id = ${simJobs.id}
      WHERE ${solverLocalExecutionSql()}
        AND (${simJobs.status} = 'pending' OR coalesce(${active}, false))
    ), active_disk_jobs AS (
      SELECT * FROM disk_scope WHERE active LIMIT ${MAX_FORECAST_QUEUE_JOBS + 1}
    ), queued_disk_jobs AS (
      SELECT * FROM disk_scope WHERE NOT active LIMIT ${MAX_FORECAST_QUEUE_JOBS + 1}
    )
    SELECT * FROM active_disk_jobs UNION ALL SELECT * FROM queued_disk_jobs
  `)) as unknown as Array<CandidateDiskJob & { active: boolean }>;
  const activeJobs = rows.filter(job => job.active);
  const queuedJobs = rows.filter(job => !job.active);
  return {
    activeJobs, queuedJobs,
    complete: activeJobs.length <= MAX_FORECAST_QUEUE_JOBS && queuedJobs.length <= MAX_FORECAST_QUEUE_JOBS,
  };
}

function candidateScopeError(scope: CandidateDiskScope, config: DiskAdmissionConfig): string | null {
  if (!scope.complete || scope.activeJobs.length > MAX_FORECAST_QUEUE_JOBS ||
      scope.queuedJobs.length > MAX_FORECAST_QUEUE_JOBS)
    return "the complete local disk scope could not be proved within the 4,096-row bound";
  const ids = new Set<string>();
  for (const job of [...scope.activeJobs, ...scope.queuedJobs]) {
    if (!job.id || ids.has(job.id)) return "local disk ownership is ambiguous";
    ids.add(job.id);
    if (!Number.isSafeInteger(job.admissionCpuSlots) || (job.admissionCpuSlots ?? 0) < 1 ||
        typeof job.reserved !== "boolean" || job.engineState === "submission_identity_conflict" ||
        job.engineState === "submission_cancel_pending")
      return "local disk ownership or planned CPU slots are unknown";
    if (exactDiskCaseReserve(job, config) === null)
      return "an active or queued local job has unknown disk exposure";
    const remoteScope = objectPayload(job.requestPayload)?.remoteProgressiveExecution;
    const executionId = objectPayload(objectPayload(job.requestPayload)?.engineRequest)?.execution_id;
    if ((executionId != null && executionId !== job.id) ||
        (remoteScope != null && executionId !== job.id) ||
        (executionId != null && job.engineJobId != null && job.engineJobId !== executionId))
      return "an assigned execution has conflicting engine ownership";
  }
  for (const job of scope.queuedJobs) {
    if (job.status !== "pending" || job.engineState !== null || job.engineJobId !== null ||
        job.reserved || queuedJobReserve(job, config) === null)
      return "a queued local job has unknown exposure or engine ownership";
  }
  for (const job of scope.activeJobs) {
    if (job.status === "pending") {
      if (!job.reserved || job.engineJobId !== null ||
          (job.engineState !== null && job.engineState !== "submitting"))
        return "an in-flight local job has ambiguous engine ownership";
    } else if (job.engineJobId === null) {
      return "an active local job has no exact engine owner";
    }
  }
  return null;
}

/** Whole-job reserve, independent of CPU concurrency; the candidate is counted once. */
export function evaluateCandidateDiskAdmission(
  disk: EngineMaintenanceDiskResponse,
  scope: CandidateDiskScope,
  candidateJobId: string,
  config: DiskAdmissionConfig = diskAdmissionConfigFromEnv(),
): DiskAdmissionDecision {
  try {
    const resolved = resolvedDiskConfig(config);
    if (!Number.isFinite(resolved.maxUsedPct) || resolved.maxUsedPct <= 0 || resolved.maxUsedPct >= 100 ||
        [resolved.minFreeBytes, resolved.jobReserveBytes, resolved.idleSlotReserveBytes,
          resolved.ransCaseReserveBytes, resolved.precalcCaseReserveBytes, resolved.fullCaseReserveBytes]
          .some(value => !Number.isSafeInteger(value) || (value ?? 0) <= 0) ||
        !Number.isSafeInteger(disk.free_bytes) || !Number.isSafeInteger(disk.total_bytes) || disk.free_bytes > disk.total_bytes)
      return { allowed: false, reason: "Storage admission stopped: disk bounds are invalid.",
        usedPct: null, freeBytes: null, requiredFreeBytes: null };
    const proofError = candidateScopeError(scope, resolved);
    const candidate = [...scope.activeJobs, ...scope.queuedJobs].find(job => job.id === candidateJobId);
    const bytes = candidate ? queuedJobReserve(candidate, resolved) : null;
    if (proofError || !candidate || bytes === null || candidate.status !== "pending" ||
        candidate.engineJobId !== null || (candidate.engineState !== null && candidate.engineState !== "submitting"))
      return {
        allowed: false, reason: `Storage admission stopped: ${proofError ?? "the exact pending candidate request is unavailable"}.`,
        usedPct: null, freeBytes: null, requiredFreeBytes: null,
      };
    const exposure = diskAdmissionExposureForJobs(
      scope.activeJobs.filter(job => job.id !== candidateJobId), resolved,
    );
    const decision = evaluateDiskAdmission(disk, { ...exposure, idleLocalReservedBytes: bytes }, resolved);
    if (decision.requiredFreeBytes !== null && !Number.isSafeInteger(decision.requiredFreeBytes))
      return { ...decision, allowed: false, reason: "Storage admission stopped: the whole-job requirement exceeds finite bounds." };
    if (decision.allowed && disk.free_bytes <= decision.requiredFreeBytes!)
      return { ...decision, allowed: false, reason: "Storage admission stopped: free bytes must strictly exceed the whole-job requirement." };
    return decision;
  } catch (error) {
    return unavailableDiskDecision(error);
  }
}

export async function loadDiskAdmissionExposure(
  db: DB,
  config: DiskAdmissionConfig = diskAdmissionConfigFromEnv(),
  scope?: CandidateDiskScope | null,
): Promise<DiskAdmissionExposure> {
  if (scope?.complete && scope.activeJobs.length <= MAX_FORECAST_QUEUE_JOBS &&
      scope.queuedJobs.length <= MAX_FORECAST_QUEUE_JOBS) {
    // The candidate queue deliberately retains ambiguous pending ownership.
    // Match queuedDiskJobScope exactly, including active packaging rows which
    // still satisfy that predicate; never substitute the candidate queue alone.
    const queuedJobs = [...scope.activeJobs, ...scope.queuedJobs].filter(job =>
      job.status === "pending" && job.engineState === null &&
      job.engineJobId === null && !job.reserved);
    if (queuedJobs.length <= MAX_FORECAST_QUEUE_JOBS) {
      const [capacityState] = await db.select({
        cpuSlots: sweeperState.cpuSlots,
        maxConcurrentJobs: sweeperState.maxConcurrentJobs,
      }).from(sweeperState).where(eq(sweeperState.id, 1)).limit(1);
      return diskAdmissionExposureForJobs(
        scope.activeJobs, config, configuredDiskCapacitySlots(capacityState ?? null), queuedJobs,
      );
    }
  }
  const [jobs, [capacityState], queuedJobs] = await Promise.all([
    db
      .select({
        totalCases: simJobs.totalCases,
        completedCases: simJobs.completedCases,
        requestPayload: diskRequestProjection(),
        admissionCpuSlots: simJobs.admissionCpuSlots,
      })
      .from(simJobs)
      .where(activeDiskJobScope()),
    db
      .select({
        cpuSlots: sweeperState.cpuSlots,
        maxConcurrentJobs: sweeperState.maxConcurrentJobs,
      })
      .from(sweeperState)
      .where(eq(sweeperState.id, 1))
      .limit(1),
    db
      .select({
        totalCases: simJobs.totalCases,
        completedCases: simJobs.completedCases,
        admissionCpuSlots: simJobs.admissionCpuSlots,
        requestPayload: sql<
          Record<string, unknown>
        >`jsonb_build_object('uransFidelity',${simJobs.requestPayload}->'uransFidelity',
        'engineRequest',
        jsonb_build_object('solver',${simJobs.requestPayload}#>'{engineRequest,solver}',
          'aoa',${simJobs.requestPayload}#>'{engineRequest,aoa}',
          'chord_lengths',${simJobs.requestPayload}#>'{engineRequest,chord_lengths}',
          'speeds',${simJobs.requestPayload}#>'{engineRequest,speeds}',
          'continue_from',${simJobs.requestPayload}#>'{engineRequest,continue_from}',
          'budget_override_s',${simJobs.requestPayload}#>'{engineRequest,budget_override_s}',
          'corrective_tail_periods',${simJobs.requestPayload}#>'{engineRequest,corrective_tail_periods}'))`,
      })
      .from(simJobs)
      .where(queuedDiskJobScope())
      .limit(MAX_FORECAST_QUEUE_JOBS + 1),
  ]);
  return diskAdmissionExposureForJobs(
    jobs,
    config,
    configuredDiskCapacitySlots(capacityState ?? null),
    queuedJobs,
  );
}

/**
 * A closed admission gate cannot stop bytes already being produced by active
 * OpenFOAM children. At the emergency high-water mark, cancel a bounded batch
 * of reproducible jobs and release their claimed points for a clean restart.
 * Retention recognizes the exact marker and strips these job directories
 * without waiting for the ordinary terminal-age or remote-delivery fences.
 */
export async function cancelDisposableJobsForDiskPressure(
  db: DB,
  engine: EngineClient,
  limit = 8,
): Promise<number> {
  const jobs = (await db
    .select()
    .from(simJobs)
    .where(
      and(
        solverDirectLifecycleSql(),
        or(
          inArray(simJobs.status, ["submitted", "running"]),
          and(
            eq(simJobs.status, "pending"),
            eq(simJobs.engineState, "submitting"),
          ),
        ),
      ),
    )
    .orderBy(desc(simJobs.completedCases), desc(simJobs.updatedAt))
    .limit(Math.max(0, Math.trunc(limit)))) as SimJobRow[];

  let cancelled = 0;
  for (const job of jobs) {
    if (job.engineJobId) {
      try {
        await engine.cancelJob(job.engineJobId);
      } catch (error) {
        if (!(error instanceof EngineError && error.status === 404)) {
          console.error(
            `[sweeper] DISK EMERGENCY: engine cancellation failed for ${job.engineJobId}: ${
              error instanceof Error ? error.message : String(error)
            }`,
          );
          continue;
        }
      }
    }
    if (
      await cancelJobAndReleaseClaims(
        db,
        job,
        DISK_PRESSURE_CANCELLATION_MARKER,
      )
    ) {
      cancelled += 1;
    }
  }
  if (cancelled) {
    console.warn(
      `[sweeper] DISK EMERGENCY: cancelled ${cancelled} disposable job(s); their points were released for restart`,
    );
  }
  return cancelled;
}

/**
 * Reserve measured future growth of local engine work plus a calibrated
 * working-set envelope for the bounded next admission batch. Upstream promises
 * computed on another solver are intentionally absent: their durable archive
 * uploads directly to GCS, while the fixed system floor covers the hub's
 * bounded fresh-generation verification.
 */
export function evaluateDiskAdmission(
  disk: EngineMaintenanceDiskResponse,
  exposure: DiskAdmissionExposure,
  config: DiskAdmissionConfig = diskAdmissionConfigFromEnv(),
): DiskAdmissionDecision {
  const valid =
    Number.isFinite(disk.total_bytes) &&
    disk.total_bytes > 0 &&
    Number.isFinite(disk.free_bytes) &&
    disk.free_bytes >= 0 &&
    Number.isFinite(disk.used_pct) &&
    disk.used_pct >= 0 &&
    disk.used_pct <= 100 &&
    Number.isInteger(exposure.activeLocalJobCount) &&
    exposure.activeLocalJobCount >= 0 &&
    Number.isFinite(exposure.activeLocalReservedBytes) &&
    exposure.activeLocalReservedBytes >= 0 &&
    (exposure.idleLocalReservedBytes == null ||
      (Number.isFinite(exposure.idleLocalReservedBytes) &&
        exposure.idleLocalReservedBytes >= 0));
  if (!valid) {
    return {
      allowed: false,
      reason:
        "Storage admission stopped: the engine returned an invalid disk measurement.",
      usedPct: null,
      freeBytes: null,
      requiredFreeBytes: null,
    };
  }

  const idleReserveBytes =
    exposure.idleLocalReservedBytes ?? config.jobReserveBytes;
  const requiredFreeBytes =
    config.minFreeBytes + exposure.activeLocalReservedBytes + idleReserveBytes;
  const reasons: string[] = [];
  if (disk.used_pct >= config.maxUsedPct) {
    reasons.push(
      `${disk.used_pct.toFixed(1)}% used (admission limit ${config.maxUsedPct.toFixed(1)}%)`,
    );
  }
  if (disk.free_bytes < requiredFreeBytes) {
    const idleReserveDescription =
      exposure.configuredLocalCpuSlots != null &&
      exposure.idleLocalCpuSlots != null
        ? `${gib(idleReserveBytes)} GiB for ${exposure.idleLocalCpuSlots} idle of ${exposure.configuredLocalCpuSlots} configured CPU slots`
        : `${gib(idleReserveBytes)} GiB for the next local job`;
    reasons.push(
      `${gib(disk.free_bytes)} GiB free; ${gib(requiredFreeBytes)} GiB required (${gib(config.minFreeBytes)} GiB system floor + ${gib(exposure.activeLocalReservedBytes)} GiB remaining local work across ${exposure.activeLocalJobCount} job${exposure.activeLocalJobCount === 1 ? "" : "s"} + ${idleReserveDescription})`,
    );
  }
  return {
    allowed: reasons.length === 0,
    reason:
      reasons.length === 0
        ? null
        : `Storage admission stopped: ${reasons.join("; ")}. Existing jobs may reconcile and ingest, but no new solver job will be submitted.`,
    usedPct: disk.used_pct,
    freeBytes: disk.free_bytes,
    requiredFreeBytes,
  };
}

let lastLoggedReason: string | null | undefined;
let lastDiskMeasurementFallback: string | null | undefined;
const pendingDiskMeasurements = new WeakMap<EngineClient, Promise<EngineMaintenanceDiskResponse>>();
const pendingDiskReads = new WeakMap<DB, Promise<DiskAdmissionDecision>>();

/** Loop-level reads do not own the submission lock, but still have finite waits. */
async function boundedDiskAdmissionRead(db: DB, engine: EngineClient): Promise<DiskAdmissionDecision> {
  if (pendingDiskReads.has(db)) throw new Error("a previous disk scope read is still in flight");
  const deadline = performance.now() + DISK_ADMISSION_READ_WAIT_MS;
  let expired = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const pending = db.transaction(async rawTx => {
    const tx = rawTx as unknown as DB;
    if (expired || performance.now() >= deadline) throw new Error("disk scope read timed out");
    await tx.execute(sql`SET LOCAL lock_timeout = '5s'`);
    await tx.execute(sql`SET LOCAL statement_timeout = '5s'`);
    // Admission reads are short-lived. Compiling their reservation plan can
    // consume the statement budget before PostgreSQL evaluates any ownership.
    await tx.execute(sql`SET LOCAL jit = off`);
    const config = diskAdmissionConfigFromEnv();
    const scope = configuredDeploymentRole() === "remote-solver"
      ? await loadCandidateDiskAdmissionScope(tx) : null;
    const exposure = await loadDiskAdmissionExposure(tx, config, scope);
    if (expired || performance.now() >= deadline) throw new Error("disk scope read timed out");
    const disk = await freshMeasuredDisk(engine);
    if (expired || performance.now() >= deadline) throw new Error("disk scope read timed out");
    const decision = evaluateDiskAdmission(disk, exposure, config);
    if (!decision.allowed && scope)
      decision.candidateFallbackEligible = candidateFallbackEligible(disk, scope, config);
    return decision;
  });
  pendingDiskReads.set(db, pending);
  const release = () => {
    if (pendingDiskReads.get(db) === pending) pendingDiskReads.delete(db);
  };
  void pending.then(release, release);
  try {
    return await Promise.race([
      pending,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          expired = true;
          reject(new Error("disk scope read timed out"));
        }, DISK_ADMISSION_READ_WAIT_MS);
      }),
    ]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

/** A timed-out probe still owns its slot until its underlying work settles. */
async function freshMeasuredDisk(engine: EngineClient): Promise<EngineMaintenanceDiskResponse> {
  if (pendingDiskMeasurements.has(engine))
    throw new Error("a previous disk measurement is still in flight");
  const pending = measuredDisk(engine);
  pendingDiskMeasurements.set(engine, pending);
  const release = () => {
    if (pendingDiskMeasurements.get(engine) === pending) pendingDiskMeasurements.delete(engine);
  };
  void pending.then(release, release);
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      pending,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error("disk measurement timed out")), DISK_ADMISSION_WAIT_MS);
      }),
    ]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

function unavailableDiskDecision(error: unknown): DiskAdmissionDecision {
  return {
    allowed: false,
    reason: `Storage admission stopped: disk proof unavailable (${error instanceof Error ? error.message : String(error)}).`,
    usedPct: null, freeBytes: null, requiredFreeBytes: null,
  };
}

function candidateFallbackEligible(
  disk: EngineMaintenanceDiskResponse,
  scope: CandidateDiskScope,
  config: DiskAdmissionConfig,
): boolean {
  const resolved = resolvedDiskConfig(config);
  if (candidateScopeError(scope, resolved)) return false;
  const base = evaluateDiskAdmission(disk, {
    ...diskAdmissionExposureForJobs(scope.activeJobs, resolved), idleLocalReservedBytes: 0,
  }, resolved);
  return base.allowed && disk.free_bytes > base.requiredFreeBytes!;
}

// Each intent already consumes its entire remaining case in the fleet
// forecast. Prove that inclusion from the SAME bounded snapshot. Never add
// the candidates a second time or substitute a one-job fallback estimate.
function pilotExposureProved(
  scope: CandidateDiskScope, ids: readonly string[], config: DiskAdmissionConfig,
): boolean {
  const missing = new Set(ids);
  if (!scope.complete || missing.size !== ids.length ||
      scope.queuedJobs.some(job => missing.has(job.id))) return false;
  for (const job of scope.activeJobs) {
    if (!ids.includes(job.id)) continue;
    const payload = objectPayload(job.requestPayload);
    const execution = objectPayload(payload?.remoteProgressiveExecution);
    const request = objectPayload(payload?.engineRequest);
    if (!missing.delete(job.id) || !job.reserved || job.status !== "pending" ||
        job.engineState !== "submitting" || job.engineJobId !== null ||
        job.admissionCpuSlots !== 1 || job.totalCases !== 1 || job.completedCases !== 0 ||
        execution?.executionId !== job.id || execution.stage !== 2 ||
        request?.execution_id !== job.id || objectPayload(request.solver)?.force_transient !== false ||
        objectPayload(request.solver)?.transient_fallback !== false ||
        queuedJobReserve(job, config) === null) return false;
  }
  return missing.size === 0;
}

/** Must run on the global permit's locked connection, immediately before submit. */
export async function refreshSubmissionDiskAdmission(
  db: DB,
  engine: EngineClient,
  candidateJobId: string | readonly string[],
  allowCandidateFallback = true,
): Promise<DiskAdmissionDecision> {
  try {
    const pass = remoteDiskAdmissionPass.getStore();
    if (pass?.fallback) {
      if (pass.attempted) return unavailableDiskDecision("this remote pass already considered its one candidate");
      pass.attempted = true;
    }
    const config = diskAdmissionConfigFromEnv();
    const remote = allowCandidateFallback && configuredDeploymentRole() === "remote-solver";
    const scope = remote ? await loadCandidateDiskAdmissionScope(db) : null;
    if (typeof candidateJobId !== "string" && (pass?.fallback || !scope ||
        !pilotExposureProved(scope, candidateJobId, config)))
      return unavailableDiskDecision("dedicated FAST group exposure is incomplete");
    const exposure = await loadDiskAdmissionExposure(db, config, scope);
    // Exposure always precedes the fresh sample. Completed growth must never be
    // subtracted from a measurement taken before that growth reached the disk.
    const disk = await freshMeasuredDisk(engine);
    const fleet = evaluateDiskAdmission(disk, exposure, config);
    if (typeof candidateJobId !== "string") return fleet;
    if (pass?.fallback && scope)
      return evaluateCandidateDiskAdmission(disk, scope, candidateJobId, config);
    if (fleet.allowed || !scope) return fleet;
    // A normal fleet batch must not silently turn into multiple fallback starts
    // if pressure changes after its loop-level forecast.
    if (pass && !pass.fallback) return fleet;
    return evaluateCandidateDiskAdmission(disk, scope, candidateJobId, config);
  } catch (error) {
    return unavailableDiskDecision(error);
  }
}

export function resetDiskAdmissionMemory(): void {
  lastLoggedReason = undefined;
  lastDiskMeasurementFallback = undefined;
}

export function diskMeasurementFromStatfs(input: {
  blocks: number | bigint;
  bfree: number | bigint;
  bavail: number | bigint;
  bsize: number | bigint;
}): EngineMaintenanceDiskResponse {
  const blocks = Number(input.blocks);
  const bavail = Number(input.bavail);
  const bsize = Number(input.bsize);
  const totalBytes = blocks * bsize;
  return {
    total_bytes: totalBytes,
    free_bytes: bavail * bsize,
    // Match the engine endpoint exactly: filesystem-reserved blocks are not
    // available to the solver and therefore count as used for admission.
    used_pct: totalBytes > 0 ? ((blocks - bavail) / blocks) * 100 : Number.NaN,
  };
}

async function measuredDisk(
  engine: EngineClient,
): Promise<EngineMaintenanceDiskResponse> {
  try {
    const disk = await engine.maintenanceDisk();
    if (lastDiskMeasurementFallback) {
      console.log(
        "[sweeper] Engine disk measurement recovered; local statfs fallback is no longer needed.",
      );
    }
    lastDiskMeasurementFallback = null;
    return disk;
  } catch (engineError) {
    const message =
      engineError instanceof Error ? engineError.message : String(engineError);
    try {
      const local = diskMeasurementFromStatfs(
        await statfs(process.env.MEDIA_DIR ?? "/data/airfoilfoam"),
      );
      if (lastDiskMeasurementFallback !== message) {
        console.warn(
          `[sweeper] Engine disk measurement unavailable (${message}); using local media-volume statfs.`,
        );
      }
      lastDiskMeasurementFallback = message;
      return local;
    } catch (localError) {
      const localMessage =
        localError instanceof Error ? localError.message : String(localError);
      throw new Error(
        `engine measurement failed (${message}); local media-volume statfs failed (${localMessage})`,
      );
    }
  }
}

export async function refreshDiskAdmission(
  db: DB,
  engine: EngineClient,
): Promise<DiskAdmissionDecision> {
  let decision: DiskAdmissionDecision;
  try {
    decision = await boundedDiskAdmissionRead(db, engine);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    decision = {
      allowed: false,
      reason: `Storage admission stopped: disk measurement unavailable (${message}).`,
      usedPct: null,
      freeBytes: null,
      requiredFreeBytes: null,
    };
  }

  await db
    .update(sweeperState)
    .set({
      diskAdmissionBlocked: !decision.allowed,
      diskAdmissionReason: decision.reason,
      diskUsedPct: decision.usedPct,
      diskFreeBytes: decision.freeBytes,
      diskRequiredFreeBytes: decision.requiredFreeBytes,
      diskCheckedAt: new Date(),
    })
    .where(eq(sweeperState.id, 1));

  if (decision.reason !== lastLoggedReason) {
    if (decision.reason) console.warn(`[sweeper] ${decision.reason}`);
    else if (lastLoggedReason)
      console.log(
        "[sweeper] Storage admission restored; new jobs may be submitted.",
      );
    lastLoggedReason = decision.reason;
  }
  return decision;
}
