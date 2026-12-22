import type {
  EngineExecutionStopProof,
  JobResult,
  JobStatus,
} from "../../engine-client/src/types";
import { assertFastPilotPoint } from "../../engine-client/src/fast-wake-hold";
import {
  isEngineRuntimeIdentity,
  isEngineIdentity,
  sameEngineIdentity,
} from "../../engine-client/src/engine-identity";
import {
  resolveSolverCaseAllocations,
  solverBudgetCaseKey,
} from "../../engine-client/src/solver-budget";
import { createHash } from "node:crypto";
import { analysisContentHash, canonicalAnalysisEntries, canonicalAnalysisJson } from "./analysis-target";
import { freezeProgressiveReport } from "./progressive-report-reader";
import { hashSignedReportValue } from "./progressive-signed-read";
import { validateProgressiveExecutionStopProof } from "./progressive-execution-stop-proof";
import {
  verifyProgressiveRemoteExecution,
  type ProgressiveRemoteExecutionEnvelope,
} from "./progressive-remote-execution";

export interface ProgressiveRemoteReport {
  version: 1;
  solverId: string;
  promiseId: string;
  executionId: string;
  assignmentSignature: string;
  sequence: number;
  status: JobStatus;
  result: JobResult | null;
  stopProof: EngineExecutionStopProof | null;
}

export function normalizeProgressiveRemoteReportJson<T>(value: T): T {
  const normalize = (current: unknown, path: string): unknown => {
    if (typeof current === "string") return current.replaceAll("\u0000", "");
    if (Array.isArray(current))
      return current.map((item, index) => normalize(item, `${path}[${index}]`));
    if (current !== null && typeof current === "object") {
      const result: Record<string, unknown> = {};
      for (const [key, item] of Object.entries(current)) {
        const normalizedKey = normalize(key, `${path}.<key>`) as string;
        if (Object.hasOwn(result, normalizedKey))
          throw new Error(
            `Progressive report normalization would merge object keys at ${path}`,
          );
        result[normalizedKey] = normalize(item, `${path}.${normalizedKey}`);
      }
      return result;
    }
    return current;
  };

  return normalize(value, "$") as T;
}

type ReportPolar = JobResult["polars"][number];
type ReportPoint = ReportPolar["points"][number];
type ReportedPointSource = {
  point: ReportPoint;
  polar: ReportPolar;
  contentSignature: string;
};

type ReportedPointSourceSets = {
  all: ReportedPointSource[];
  points: ReportedPointSource[];
  attempts: ReportedPointSource[];
};

// Validated reports are frozen before retention and publication consume them.
// Their point signatures are expensive to derive, so keep the derived sets
// weakly keyed to the immutable result object. Mutable fixture and caller
// objects deliberately bypass this cache so mutation remains observable.
const frozenPointSourceSets = new WeakMap<object, ReportedPointSourceSets>();

function pointIdentity(
  result: JobResult,
  polar: ReportPolar,
  point: ReportPoint,
) {
  return {
    kind: "progressive-reported-point-v1",
    executionId: result.job_id,
    chord: polar.chord,
    speed: polar.speed,
    reynolds: polar.reynolds,
    mach: polar.mach ?? null,
    point,
  };
}

export function progressiveReportedPointSignature(result: JobResult, polar: ReportPolar, point: ReportPoint): string {
  return analysisContentHash(pointIdentity(result, polar, point));
}

function buildPointSourceSets(result: JobResult): ReportedPointSourceSets {
  const all = new Map<string, ReportedPointSource>();
  const points = new Map<string, ReportedPointSource>();
  const attempts = new Map<string, ReportedPointSource>();
  for (const polar of result.polars) {
    for (const point of polar.points) {
      const source = {
        point,
        polar,
        contentSignature: progressiveReportedPointSignature(result, polar, point),
      };
      if (!all.has(source.contentSignature)) all.set(source.contentSignature, source);
      if (!points.has(source.contentSignature)) points.set(source.contentSignature, source);
    }
    for (const point of polar.attempts ?? []) {
      const source = {
        point,
        polar,
        contentSignature: progressiveReportedPointSignature(result, polar, point),
      };
      if (!all.has(source.contentSignature)) all.set(source.contentSignature, source);
      if (!attempts.has(source.contentSignature)) attempts.set(source.contentSignature, source);
    }
  }
  return {
    all: [...all.values()],
    points: [...points.values()],
    attempts: [...attempts.values()],
  };
}

function pointSourceSets(result: JobResult): ReportedPointSourceSets {
  if (!Object.isFrozen(result)) return buildPointSourceSets(result);
  const cached = frozenPointSourceSets.get(result);
  if (cached) return cached;
  const built = buildPointSourceSets(result);
  frozenPointSourceSets.set(result, built);
  return built;
}

export function progressiveReportedPointSourceSets(result: JobResult) {
  return pointSourceSets(result);
}

export function progressiveReportedPointSources(result: JobResult) {
  return pointSourceSets(result).all;
}

type PointSelector = {
  alpha: number;
  speed: number;
  chord: number;
  caseSlug: string | null;
};

function assertPointSelector(input: PointSelector) {
  if (
    ![input.alpha, input.speed, input.chord].every(Number.isFinite) ||
    input.chord <= 0 ||
    input.speed < 0
  )
    throw new Error("Reported point requires an exact finite physical cell");
}

function matchesPoint(
  polar: ReportPolar,
  point: ReportPoint,
  input: PointSelector,
) {
  return (
    polar.chord === input.chord &&
    polar.speed === input.speed &&
    point.aoa_deg === input.alpha &&
    (point.case_slug ?? null) === input.caseSlug
  );
}

type ReportedSource = ReturnType<
  typeof progressiveReportedPointSources
>[number];

function selectUniquePoint(candidates: ReportedSource[]) {
  const unique = new Map(
    candidates.map((candidate) => [candidate.contentSignature, candidate]),
  );
  if (unique.size !== 1)
    throw new Error(
      "Reported point is missing or has competing source generations",
    );
  return [...unique.values()][0];
}

export function resolveProgressiveReportedPoint(
  result: JobResult,
  input: PointSelector,
) {
  assertPointSelector(input);
  return selectUniquePoint(
    progressiveReportedPointSources(result).filter(({ polar, point }) =>
      matchesPoint(polar, point, input),
    ),
  );
}

/** The entire report has already been authenticated. Only matching members
 * can compete for this physical cell, including entries in attempts. */
export async function resolveValidatedProgressivePoint(
  result: JobResult,
  input: PointSelector,
) {
  assertPointSelector(input);
  const candidates: ReportedSource[] = [];
  for (const polar of result.polars) {
    for (const point of [...polar.points, ...(polar.attempts ?? [])]) {
      if (matchesPoint(polar, point, input)) {
        const contentSignature = await hashSignedReportValue(
          pointIdentity(result, polar, point),
        );
        candidates.push({ point, polar, contentSignature });
      }
    }
  }
  return selectUniquePoint(candidates);
}

export function isFinalProgressiveRemoteReport(
  report: ProgressiveRemoteReport,
): boolean {
  const cancelledWithoutResult =
    report.result === null &&
    report.status.state === "cancelled" &&
    report.status.completed_cases === 0 &&
    report.stopProof !== null;
  return (
    report.stopProof !== null &&
    ["completed", "failed", "cancelled"].includes(report.status.state) &&
    (report.stopProof.ownership_basis === "never_started_cancellation_fence" ||
      (report.result === null &&
        report.status.state === "failed" &&
        report.status.total_cases === 0 &&
        report.status.completed_cases === 0 &&
        (["deterministic_mesh", "infrastructure"].includes(
          String(report.status.failure_disposition),
        ) || hasPermanentContinuationFailure(report.status))) ||
      cancelledWithoutResult ||
      (report.result !== null &&
        ["completed", "failed", "cancelled"].includes(report.result.state)))
  );
}

export function isMeasuredCancelledProgressiveRemoteReport(
  report: ProgressiveRemoteReport,
): boolean {
  return (
    report.status.state === "cancelled" &&
    report.stopProof?.execution_stopped === true &&
    report.stopProof.ownership_basis !== "never_started_cancellation_fence"
  );
}

/** Shared by full-order validation and an authenticated running, unstopped predecessor. */
export function validateProgressiveReportProgress(
  report: ProgressiveRemoteReport,
  previousSequence: number,
  previousCompletedCases: number,
): void {
  if (report.sequence !== previousSequence + 1)
    throw new Error("Remote reports must arrive in their durable publication order");
  if (report.status.completed_cases < previousCompletedCases)
    throw new Error("Remote report cannot forget previously completed cases");
}

export function validateProgressiveRemoteReportOrder(
  report: ProgressiveRemoteReport,
  previous: ProgressiveRemoteReport | null,
): void {
  validateProgressiveReportProgress(report, previous?.sequence ?? 0, previous?.status.completed_cases ?? 0);
  if (!previous) return;
  if (
    previous.stopProof !== null &&
    (report.stopProof === null ||
      !["completed", "failed", "cancelled"].includes(report.status.state) ||
      report.status.solver_budget_progress?.cases.some(
        (item) => item.solver_running,
      ))
  )
    throw new Error("An acknowledged stopped remote execution cannot resume");
  if (
    isFinalProgressiveRemoteReport(previous) &&
    (!isFinalProgressiveRemoteReport(report) ||
      canonicalAnalysisJson(report.result) !==
        canonicalAnalysisJson(previous.result) ||
      report.status.state !== previous.status.state ||
      report.status.total_cases !== previous.status.total_cases ||
      report.status.completed_cases !== previous.status.completed_cases)
  )
    throw new Error(
      "Final remote execution evidence cannot change after its stop fence",
    );
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function hasPermanentContinuationFailure(value: unknown): boolean {
  return (
    record(value) &&
    (value.continuation_failure_kind === "permanent" ||
      (typeof value.message === "string" &&
        value.message.includes("continuation_source_permanent:")))
  );
}

function hasNoSolverProgress(value: unknown): boolean {
  if (value == null) return true;
  if (!record(value) || !Array.isArray(value.cases)) return false;
  return value.cases.every(
    (item) =>
      record(item) &&
      item.solver_running === false &&
      Number(item.solver_active_seconds) === 0,
  );
}

function assertReportFields(value: unknown, assignment: ProgressiveRemoteExecutionEnvelope) {
  const envelope = verifyProgressiveRemoteExecution(assignment, {
    solverId: assignment.solverId,
    promiseId: assignment.promiseId,
    executionId: assignment.scope.executionId,
    contentSignature: assignment.contentSignature,
  });
  if (
    !record(value) ||
    Object.keys(value).length !== 9 ||
    ![
      "version",
      "solverId",
      "promiseId",
      "executionId",
      "assignmentSignature",
      "sequence",
      "status",
      "result",
      "stopProof",
    ].every((key) => Object.hasOwn(value, key)) ||
    value.version !== 1 ||
    value.solverId !== envelope.solverId ||
    value.promiseId !== envelope.promiseId ||
    value.executionId !== envelope.scope.executionId ||
    value.assignmentSignature !== envelope.contentSignature ||
    !Number.isSafeInteger(value.sequence) ||
    Number(value.sequence) < 1
  )
    throw new Error(
      "Remote report does not identify its exact assigned execution and sequence",
    );
  const states = ["pending", "running", "completed", "failed", "cancelled"];
  const status = value.status;
  const failedBeforeCases =
    record(status) &&
    status.state === "failed" &&
    status.total_cases === 0 &&
    status.completed_cases === 0 &&
    ["deterministic_mesh", "infrastructure"].includes(
      String(status.failure_disposition),
    ) &&
    record(value.stopProof) &&
    (value.result === null ||
      (record(value.result) &&
        Array.isArray(value.result.polars) &&
        value.result.polars.length === 0)) &&
      hasNoSolverProgress(status.solver_budget_progress);
  const cancelledBeforeCases =
    record(status) &&
    status.state === "cancelled" &&
    status.total_cases === 0 &&
    status.completed_cases === 0 &&
    ["deterministic_mesh", "infrastructure"].includes(
      String(status.failure_disposition),
    ) &&
    record(value.stopProof) &&
    (value.result === null ||
      (record(value.result) &&
        Array.isArray(value.result.polars) &&
        value.result.polars.length === 0)) &&
      hasNoSolverProgress(status.solver_budget_progress);
  const permanentContinuationBeforeCases =
    record(status) &&
    status.state === "failed" &&
    status.total_cases === 0 &&
    status.completed_cases === 0 &&
    hasPermanentContinuationFailure(status) &&
    record(value.stopProof) &&
    (value.result === null ||
      (record(value.result) &&
        Array.isArray(value.result.polars) &&
        value.result.polars.length === 0)) &&
    hasNoSolverProgress(status.solver_budget_progress);
  if (
    !record(status) ||
    status.job_id !== envelope.scope.executionId ||
    typeof status.state !== "string" ||
    !states.includes(status.state) ||
    (status.total_cases !== envelope.scope.units.length &&
      !failedBeforeCases &&
      !cancelledBeforeCases &&
      !permanentContinuationBeforeCases &&
      !permanentContinuationBeforeCases &&
      !(
        status.total_cases === 0 &&
        record(value.stopProof) &&
        value.stopProof.ownership_basis === "never_started_cancellation_fence"
      )) ||
    !Number.isSafeInteger(status.completed_cases) ||
    Number(status.completed_cases) < 0 ||
    Number(status.completed_cases) > envelope.scope.units.length
  )
    throw new Error("Remote report has invalid execution progress");
  const expectedEngine = envelope.request.expected_engine!;
  const expectedPool = envelope.request.expected_execution_pool;
  const validateProvenance = (
    item: Record<string, unknown>,
    required: boolean,
  ) => {
    if (
      (required || item.engine != null) &&
      (!isEngineRuntimeIdentity(item.engine) ||
        !sameEngineIdentity(item.engine, expectedEngine))
    )
      throw new Error("Remote report lacks matching real runtime provenance");
    if (envelope.fastFiniteD && item.engine!=null && (!isEngineRuntimeIdentity(item.engine) ||
        item.engine.build_id!==envelope.fastFiniteD.engineBuild ||
        item.engine.application_source_sha256!==envelope.fastFiniteD.applicationSha256))
      throw new Error("Remote finite D FAST report changed the reviewed worker runtime");
    const pinned = envelope.fastRhoRollout;
    if (pinned && item.engine!=null && (!isEngineRuntimeIdentity(item.engine) ||
        item.engine.build_id!==pinned.engineBuild || item.engine.application_source_sha256!==pinned.applicationSha256))
      throw new Error("Remote compact FAST report changed the reviewed worker runtime");
    if (
      (item.execution_pool != null && item.execution_pool !== expectedPool) ||
      (item.requested_execution_pool != null &&
        item.requested_execution_pool !== expectedPool)
    )
      throw new Error("Remote report changed its assigned execution pool");
    if (
      item.requested_engine != null &&
      (!isEngineIdentity(item.requested_engine) ||
        !sameEngineIdentity(item.requested_engine, expectedEngine))
    )
      throw new Error("Remote report changed its requested engine identity");
  };
  validateProvenance(status, false);
  const chord = envelope.request.chord_lengths![0];
  const speed = envelope.request.speeds![0];
  const allocations = resolveSolverCaseAllocations(
    envelope.request.resources,
    envelope.scope.units.map((unit) => ({ chord, speed, aoa_deg: unit.alpha })),
    2,
  );
  const validateCase = (
    physical: { chord: unknown; speed: unknown; aoa_deg: unknown },
    seconds: unknown,
    limit?: unknown,
  ) => {
    if (
      typeof physical.chord !== "number" ||
      typeof physical.speed !== "number" ||
      typeof physical.aoa_deg !== "number"
    )
      throw new Error("Remote report lacks exact physical case coordinates");
    const allocated = allocations.get(
      solverBudgetCaseKey({
        chord: physical.chord,
        speed: physical.speed,
        aoa_deg: physical.aoa_deg,
      }),
    );
    if (
      allocated === undefined ||
      typeof seconds !== "number" ||
      !Number.isFinite(seconds) ||
      seconds < 0 ||
      (limit !== undefined && limit !== allocated)
    )
      throw new Error(
        "Remote report changes an owned physical case or measured budget",
      );
  };
  if (status.solver_budget_progress != null) {
    const progress = status.solver_budget_progress;
    if (
      !record(progress) ||
      progress.version !== 1 ||
      progress.job_id !== envelope.scope.executionId ||
      typeof progress.observed_at !== "string" ||
      !Number.isFinite(Date.parse(progress.observed_at)) ||
      !Array.isArray(progress.cases) ||
      progress.cases.length > envelope.scope.units.length
    )
      throw new Error("Remote report has malformed live solver accounting");
    const seen = new Set<string>();
    for (const item of progress.cases) {
      if (!record(item) || typeof item.solver_running !== "boolean")
        throw new Error("Remote solver activity is not measured");
      if (typeof item.limit_seconds !== "number")
        throw new Error("Remote solver accounting omitted its granted budget");
      validateCase(
        { chord: item.chord, speed: item.speed, aoa_deg: item.aoa_deg },
        item.solver_active_seconds,
        item.limit_seconds,
      );
      const key = JSON.stringify([item.chord, item.speed, item.aoa_deg]);
      if (seen.has(key))
        throw new Error("Remote report repeats a live physical case");
      seen.add(key);
    }
  }
  if (value.result !== null) {
    const result = value.result;
    if (
      !record(result) ||
      result.job_id !== envelope.scope.executionId ||
      typeof result.state !== "string" ||
      !states.includes(result.state) ||
      !Array.isArray(result.polars) ||
      result.polars.length > 1
    )
      throw new Error("Remote report has invalid result ownership");
    validateProvenance(result, result.polars.length > 0);
    for (const polar of result.polars) {
      if (
        !record(polar) ||
        polar.chord !== chord ||
        polar.speed !== speed ||
        !Array.isArray(polar.points) ||
        polar.points.length > envelope.scope.units.length ||
        (polar.attempts != null &&
          (!Array.isArray(polar.attempts) || polar.attempts.length > 2048))
      )
        throw new Error("Remote result changes the assigned polar scope");
      let selectorProof: string | undefined;
      let finiteProof: string | undefined;
      for (const point of [
        ...polar.points,
        ...((polar.attempts as unknown[]) ?? []),
      ]) {
        if (!record(point))
          throw new Error("Remote result contains malformed attempt evidence");
        if (
          typeof point.converged !== "boolean" ||
          typeof point.unsteady !== "boolean"
        )
          throw new Error(
            "Remote result must retain actual convergence and unsteadiness state",
          );
        for (const coefficient of [point.cl, point.cd, point.cm])
          if (
            coefficient != null &&
            (typeof coefficient !== "number" || !Number.isFinite(coefficient))
          )
            throw new Error("Remote result contains a malformed coefficient");
        validateCase(
          { chord, speed, aoa_deg: point.aoa_deg },
          point.solver_active_seconds,
        );
        validateProvenance(point, true);
        assertFastPilotPoint(envelope.request, envelope.scope, point, result.mesh_recovery_version);
        // A single trajectory may be reported in points and attempts. A
        // partial report can carry only one, but two proofs must agree.
        if (envelope.request.solver?.fast_finite_d_version === 1) {
          const proof = canonicalAnalysisJson(point.fast_finite_d_hold_guard ?? null);
          if (finiteProof !== undefined && finiteProof !== proof)
            throw new Error("FAST finite D hold guard disagrees between point and attempt");
          finiteProof = proof;
        }
        if (point.fast_gas_selector_hold_guard != null) {
          const proof = canonicalAnalysisJson(point.fast_gas_selector_hold_guard);
          if (selectorProof !== undefined && selectorProof !== proof)
            throw new Error("FAST gas selector hold guard disagrees between point and attempt");
          selectorProof = proof;
        }
        if (point.solver_budget != null) {
          const guard = point.solver_budget;
          if (
            !record(guard) ||
            guard.version !== 1 ||
            guard.scope !== "physical_case_v1" ||
            typeof guard.exhausted !== "boolean" ||
            typeof guard.limit_seconds !== "number"
          )
            throw new Error(
              "Remote result has malformed budget-guard evidence",
            );
          validateCase(
            { chord, speed, aoa_deg: point.aoa_deg },
            point.solver_active_seconds,
            guard.limit_seconds,
          );
        }
      }
    }
  }
  if (value.stopProof !== null) {
    if (
      !record(value.stopProof) ||
      value.stopProof.job_id !== envelope.scope.executionId ||
      !["completed", "failed", "cancelled"].includes(String(status.state))
    )
      throw new Error(
        "Remote physical-stop proof belongs to a different or nonterminal execution",
      );
    validateProgressiveExecutionStopProof(
      value.stopProof as unknown as EngineExecutionStopProof,
    );
    if (
      value.stopProof.ownership_basis === "never_started_cancellation_fence" &&
      (Number(status.completed_cases) !== 0 ||
        (record(value.result) && (value.result.polars as unknown[]).length))
    )
      throw new Error(
        "A never-started remote execution cannot contain calculated evidence",
      );
  }
}

export async function validateStoredProgressiveReport(
  value: unknown,
  assignment: ProgressiveRemoteExecutionEnvelope,
) {
  const fragments: string[] = [];
  const contentSignature = await hashSignedReportValue(value, fragments);
  const report = JSON.parse(fragments.join("")) as ProgressiveRemoteReport;
  assertReportFields(report, assignment);
  return { report, contentSignature };
}

export function validateProgressiveRemoteReport(
  value: unknown,
  assignment: ProgressiveRemoteExecutionEnvelope,
): { report: ProgressiveRemoteReport; contentSignature: string } {
  assertReportFields(value, assignment);
  const report = JSON.parse(
    canonicalAnalysisJson(value),
  ) as ProgressiveRemoteReport;
  return { report, contentSignature: analysisContentHash(report) };
}

// Only private canonical copies enter this map. A decoded input, a shallowly
// frozen caller object or a matching digest cannot supply cached bytes.
const frozenHistoricalResults = new WeakMap<JobResult, string>();

/** One cold staging group. The first call creates the usual independent
 * canonical copy. Only its deeply frozen result can supply the result bytes
 * for another envelope. Both the domain checks and the signature cover the
 * whole report on every call, including each source's own sequence/status. */
export function validateHistoricalProgressiveReport(
  value: unknown,
  assignment: ProgressiveRemoteExecutionEnvelope,
) {
  assertReportFields(value, assignment);
  const body = value as ProgressiveRemoteReport;
  const result = body.result;
  let text = result && frozenHistoricalResults.get(result);
  let report: ProgressiveRemoteReport;
  if (result && text !== undefined && text !== null) {
    report = JSON.parse(canonicalAnalysisJson({ ...body, result: null }));
    report.result = result;
  } else {
    report = JSON.parse(canonicalAnalysisJson(body));
    if (!report.result) throw new Error("Missing historical report result");
    text = canonicalAnalysisJson(report.result);
  }
  freezeProgressiveReport(report);
  frozenHistoricalResults.set(report.result!, text);
  // Same key order and value serialization as analysisContentHash, with
  // the canonical result inserted at the top level only. No placeholder
  // substitution in nested data and no second full report allocation.
  const hash = createHash("sha256").update("{");
  let first = true;
  for (const [key, item] of canonicalAnalysisEntries(report)) {
    if (!first) hash.update(",");
    first = false;
    hash.update(JSON.stringify(key)).update(":");
    hash.update(key === "result" ? text : canonicalAnalysisJson(item));
  }
  return { report, contentSignature: hash.update("}").digest("hex") };
}
