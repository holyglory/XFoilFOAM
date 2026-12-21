import type { resolveProgressiveRemoteEvidence } from "./progressive-remote-evidence";
import { assertFastPilotPoint } from "../../engine-client/src/fast-wake-hold";
import { progressiveSolverIsTransient } from "@aerodb/core";
import type { SimulationSetupSnapshot } from "./simulation-setup";
import type { PolarRequest } from "../../engine-client/src";
import {
  failedForPoint,
  fidelityForPoint,
  frameTrackForPoint,
  qualityWarningsForPoint,
  solverRegimeForPoint,
  solverPointEvidencePayload,
  stalledForPoint,
  steadyHistoryForPoint,
} from "../../engine-client/src";

export function precisePointMatchesSignedSolver(
  regime: string, snapshot: SimulationSetupSnapshot, recipe: unknown, request: PolarRequest,
): boolean {
  const solver = snapshot.solver;
  const family = solver.flowSolverFamily;
  const signed = request.solver;
  const selection = (recipe as { selection?: { solver?: string } } | null)?.selection;
  if (!family || selection?.solver !== family || signed?.flow_solver_family !== family) return false;
  let transient: boolean;
  try {
    transient = progressiveSolverIsTransient(family, solver.timeCoordinate);
  } catch {
    return false;
  }
  if (regime === "urans") return transient && signed.force_transient === true && signed.urans_fidelity === "full";
  return regime === "rans" && !transient && ["simpleFoam", "rhoSimpleFoam", "rhoCentralFoam"].includes(family) &&
    (signed.force_transient === false || signed.force_transient === undefined) &&
    (family !== "rhoCentralFoam" || (request.expected_local_time_step_version === 1 &&
      signed.local_time_step_smoothing === solver.localTimeStepSmoothing));
}

type ReportedSource = NonNullable<
  Awaited<ReturnType<typeof resolveProgressiveRemoteEvidence>>
>;
type PhysicalPolar = Pick<
  ReportedSource["polar"],
  "speed" | "chord" | "reynolds" | "mach"
>;

export function progressiveRemotePointProjection(source: ReportedSource) {
  return projectSignedProgressivePoint(
    source.point,
    source.polar,
    source.envelope,
    source.report.result!.engine,
    source.report.result!.mesh_recovery_version,
  );
}

/** Inputs are the original signed point, physical polar and dispatch. */
export function projectSignedProgressivePoint(
  point: ReportedSource["point"],
  polar: PhysicalPolar,
  envelope: ReportedSource["envelope"],
  resultEngine: NonNullable<ReportedSource["report"]["result"]>["engine"],
  meshRecoveryVersion: number | null | undefined,
) {
  // Retained and prepared sources can reach projection without decoding a new report.
  assertFastPilotPoint(envelope.request, envelope.scope, point, meshRecoveryVersion);
  const context = `progressive remote ${envelope.scope.executionId}/${point.case_slug ?? "unidentified-case"}/${point.aoa_deg}`;
  const transient =
    typeof envelope.request.solver?.force_transient === "boolean"
      ? envelope.request.solver.force_transient
      : ["pimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"].includes(
          envelope.request.solver?.flow_solver_family ?? "",
        );
  const fidelity = fidelityForPoint(
    point,
    transient ? envelope.request.solver?.urans_fidelity : undefined,
    context,
  );
  const frameTrack = frameTrackForPoint(point, context);
  const steadyHistory = steadyHistoryForPoint(point, context);
  const qualityWarnings = qualityWarningsForPoint(point);
  const failed = failedForPoint(point);
  const rawHistory = point.force_history;
  return {
    aoaDeg: point.aoa_deg,
    status: failed ? ("failed" as const) : ("done" as const),
    source: failed ? ("queued" as const) : ("solved" as const),
    regime: solverRegimeForPoint(point, fidelity, context),
    fidelity,
    reynolds: polar.reynolds,
    speed: polar.speed,
    chord: polar.chord,
    mach: polar.mach ?? null,
    cl: point.cl ?? null,
    cd: point.cd ?? null,
    cm: point.cm ?? null,
    clCd: point.cl_cd ?? null,
    clStd: point.cl_std ?? null,
    cdStd: point.cd_std ?? null,
    cmStd: point.cm_std ?? null,
    stalled: stalledForPoint(point),
    unsteady: point.unsteady,
    converged: point.converged,
    finalResidual: point.final_residual ?? null,
    iterations: point.iterations ?? null,
    yPlusAvg: point.y_plus_avg ?? null,
    yPlusMax: point.y_plus_max ?? null,
    nCells: point.n_cells ?? null,
    firstOrderFallback: point.first_order_fallback,
    strouhal: point.strouhal ?? null,
    error: point.error ?? null,
    qualityWarnings,
    frameTrack: frameTrack as Record<string, unknown> | null,
    steadyHistory: steadyHistory as Record<string, unknown> | null,
    methodKey: point.method_key ?? null,
    engine: point.engine ?? resultEngine ?? null,
    engineJobId: envelope.scope.executionId,
    engineCaseSlug: point.case_slug ?? null,
    evidencePayload: solverPointEvidencePayload(point, {
      fidelity,
      frameTrack,
      steadyHistory,
      meshRecoveryVersion,
    }),
    forceHistory: rawHistory
      ? {
          t: rawHistory.t,
          cl: rawHistory.cl,
          cd: rawHistory.cd,
          cm: rawHistory.cm ?? null,
          clMean: point.cl ?? null,
          clRms: point.cl_std ?? null,
          cdMean: point.cd ?? null,
          cdRms: point.cd_std ?? null,
          strouhal: point.strouhal ?? null,
          sheddingFreqHz: rawHistory.shedding_freq_hz ?? null,
          sampleCount: rawHistory.samples ?? null,
        }
      : undefined,
  };
}

export function assertProgressiveRemotePhysicalCase(
  source: Parameters<typeof progressiveRemotePointProjection>[0],
  snapshot: {
    flowState?: { speedMps?: number; mach?: number | null };
    referenceGeometry?: { referenceLengthM?: number };
    derived?: { mach?: number | null; reynolds?: number | null };
  },
) {
  const reported = progressiveRemotePointProjection(source);
  const speed = snapshot.flowState?.speedMps;
  const chord = snapshot.referenceGeometry?.referenceLengthM;
  const mach = snapshot.derived?.mach ?? snapshot.flowState?.mach;
  const reynolds = snapshot.derived?.reynolds;
  if (
    typeof speed !== "number" ||
    !Number.isFinite(speed) ||
    speed <= 0 ||
    typeof chord !== "number" ||
    !Number.isFinite(chord) ||
    chord <= 0 ||
    typeof mach !== "number" ||
    !Number.isFinite(mach) ||
    mach < 0 ||
    mach > 3 ||
    typeof reynolds !== "number" ||
    !Number.isFinite(reynolds) ||
    reynolds <= 0 ||
    typeof reported.reynolds !== "number" ||
    !Number.isFinite(reported.reynolds) ||
    reported.reynolds <= 0 ||
    reported.speed !== speed ||
    reported.chord !== chord ||
    (reported.mach != null && reported.mach !== mach) ||
    !Number.isSafeInteger(Math.round(reynolds)) ||
    Math.round(reported.reynolds) !== Math.round(reynolds)
  )
    throw new Error(
      "Historical progressive evidence differs from the exact reported physical case",
    );
}
