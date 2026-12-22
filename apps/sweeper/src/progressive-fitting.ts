import {
  hasAmbiguousRansForceGeneration,
  NON_PHYSICAL_COEFFICIENT_LIMIT,
} from "@aerodb/core";
import {
  analysisContentHash,
  claimProgressivePolarFit,
  deriveProgressiveFitHistories,
  failProgressivePolarFit,
  PROGRESSIVE_FIT_HISTORY_OVERFLOW_ERROR,
  ProgressiveFitPreparationError,
  progressiveEvidencePreservesGeometry,
  SOURCE_GEOMETRY_MESH_VERSION,
  storeProgressivePolarFit,
  type DB,
  type ProgressiveFitEvidence,
  type ProgressiveFitLease,
} from "@aerodb/db";
import type { AttemptEvidenceArchiveReader } from "@aerodb/db/attempt-evidence-reader";
import { sweeperAttemptArchiveReader } from "./attempt-evidence-consumer-reader";
import type {
  EngineClient,
  ProgressiveCoefficientVector,
  ProgressivePolarFitRequest,
  ProgressivePolarHistory,
  ProgressivePolarModelPolicy,
  ProgressivePolarObservation,
} from "@aerodb/engine-client";

const ASSUMPTIONS = {
  version: "progressive-fit-assumptions-v9",
  sourceGeometryMeshVersion: SOURCE_GEOMETRY_MESH_VERSION,
  historyOrigin: "recorded-source-before-windowing-v1",
  informativeWindow: "post-startup-suffix-v1",
  minimumUncertifiedConvectiveTransits: 1,
  acquisition: "fixed-posterior-coverage-v1",
  priorLiftStd: 0.3,
  priorMomentStd: 0.1,
  priorDragStdFloor: 0.002,
  priorDragRelativeStd: 0.5,
  historyNoiseFloor: [0.01, 0.001, 0.002] as ProgressiveCoefficientVector,
  model: {
    fast_discrepancy_std: [0.4, 0.4, 0.1],
    precise_discrepancy_std: [0.15, 0.15, 0.03],
    slope_std: [0.5, 0.3, 0.1],
    local_std: [0.15, 0.2, 0.03],
    fast_noise_floor: [0.03, 0.03, 0.005],
    precise_noise_floor: [0.01, 0.01, 0.001],
    correlation_length_deg: 2,
    lineage_correlation: 0.8,
    calibration_status: "unvalidated",
    validation_id: null,
  } satisfies Omit<ProgressivePolarModelPolicy, "policy_id">,
};

const HISTORY_BIAS_STD: ProgressiveCoefficientVector = [0.3, 0.5, 0.1];
const HISTORY_BIAS_ANGLE_SCOPE: readonly [number, number] = [-5, 20];
const HISTORY_BIAS_MACHES = [
  0.08814658492111002,
  0.26443975476333004,
  0.48774443656347544,
];
const HISTORY_BIAS_REYNOLDS = new Set([
  102280,
  204560,
  306840,
  613679,
  1022799,
  3068397,
  4091196,
  565949,
  1131898,
  11318975,
  22637950,
]);
const HISTORY_BIAS_ENGINE = {
  adapter_contract_version: 1,
  application_source_sha256:
    "000c67ccc21bc286cd189ff82c063c0ca497fee3bb2d99790d4d848e71708f6e",
  binary_sha256:
    "36b5e8b213ab5b968cd94bbbf464ea9681619192fe71550cfbd4bdb678108f6e",
  build_id: "progressive-7f2af74-20260919",
  distribution: "opencfd",
  family: "openfoam",
  numerics_revision: "1",
  package_sha256:
    "aa20712a33e41ad7cbe5ee895355aedd7fcbdaf456ae1d4f33db3135827bc07d",
  source_revision:
    "481094fdf34f11ed6d0d603ee59a858a0124236d",
  version: "2606",
};

export const PROGRESSIVE_FIT_POLICY_ID = `${ASSUMPTIONS.version}-${analysisContentHash(ASSUMPTIONS)}`;
export const PROGRESSIVE_FIT_BIAS_POLICY_ID = `${ASSUMPTIONS.version}-source-bound-bias-v1-${analysisContentHash({
  angleScope: HISTORY_BIAS_ANGLE_SCOPE,
  engine: HISTORY_BIAS_ENGINE,
  mach: HISTORY_BIAS_MACHES,
  multipliers: [1, 1, 1],
  reynolds: [...HISTORY_BIAS_REYNOLDS].sort((left, right) => left - right),
})}`;

function record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function finite(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

function physicalCoefficients(
  values: unknown[],
): values is ProgressiveCoefficientVector {
  return (
    values.length === 3 &&
    values.every(finite) &&
    values[1] > 0 &&
    Math.abs(values[0]) <= NON_PHYSICAL_COEFFICIENT_LIMIT &&
    Math.abs(values[2]) <= NON_PHYSICAL_COEFFICIENT_LIMIT
  );
}

interface Candidate {
  evidence: ProgressiveFitEvidence;
  observation: ProgressivePolarObservation;
  history: ProgressivePolarHistory | null;
}

export interface ProgressiveBiasApplicability {
  physicalIdentity: string;
  numericalIdentity: string;
  angleScope: [number, number];
}

function engineIdentity(value: unknown): Record<string, unknown> | null {
  const engine = record(value);
  if (!engine) return null;
  const identity = Object.fromEntries(
    Object.keys(HISTORY_BIAS_ENGINE).map((key) => [key, engine[key]]),
  );
  return Object.entries(HISTORY_BIAS_ENGINE).every(
    ([key, expected]) => identity[key] === expected,
  )
    ? identity
    : null;
}

export function progressiveBiasApplicability(
  source: ProgressiveFitLease["source"],
): ProgressiveBiasApplicability | null {
  const mach = source.physical.derived.mach;
  const reynolds = source.physical.derived.reynolds;
  const alpha = Array.isArray(source.prediction.alpha)
    ? source.prediction.alpha.filter(finite)
    : [];
  if (
    source.physical.branch !== "increasing" ||
    mach === null ||
    !HISTORY_BIAS_MACHES.some((candidate) => Math.abs(mach - candidate) < 1e-12) ||
    !Number.isFinite(reynolds) ||
    !HISTORY_BIAS_REYNOLDS.has(Math.round(reynolds)) ||
    alpha.length !== (source.prediction.alpha as unknown[]).length ||
    alpha.length < 2 ||
    Math.min(...alpha) < HISTORY_BIAS_ANGLE_SCOPE[0] ||
    Math.max(...alpha) > HISTORY_BIAS_ANGLE_SCOPE[1] ||
    source.evidence.length === 0 ||
    source.evidence.some((evidence) => evidence.stage !== 2)
  )
    return null;
  const numerical = source.evidence.map((evidence) => {
    const engine = engineIdentity(evidence.payload.engine);
    const methodKey = evidence.payload.method_key;
    const fidelity = evidence.payload.fidelity;
    if (
      !engine ||
      (methodKey !== "openfoam.rans" && methodKey !== "openfoam.urans") ||
      (fidelity !== "trans" && fidelity !== "urans_precalc")
    )
      return null;
    return analysisContentHash({
      engine,
      fidelity,
      methodKey,
      version: "history-bias-numerical-v1",
    });
  });
  if (!numerical[0] || numerical.some((identity) => identity !== numerical[0]))
    return null;
  const { airfoilId: _airfoilId, geometry: _geometry, ...condition } =
    source.physical;
  return {
    physicalIdentity: analysisContentHash({
      condition,
      version: "history-bias-physical-v1",
    }),
    numericalIdentity: numerical[0],
    angleScope: [...HISTORY_BIAS_ANGLE_SCOPE],
  };
}

function excluded(candidate: Candidate, reason: string): Candidate {
  return {
    ...candidate,
    history: null,
    observation: {
      ...candidate.observation,
      coefficients: null,
      standard_error: null,
      eligible: false,
      exclusion_reason: reason,
    },
  };
}

function candidateFor(
  lease: ProgressiveFitLease,
  evidence: ProgressiveFitEvidence,
  applicability: ProgressiveBiasApplicability | null,
): Candidate {
  const payload = evidence.payload;
  const observation: ProgressivePolarObservation = {
    observation_id: `attempt-${evidence.resultAttemptId}`,
    result_id: evidence.resultId,
    attempt_id: evidence.resultAttemptId,
    lineage_id: evidence.lineageId,
    target_signature: lease.source.targetId,
    branch: lease.source.physical.branch,
    method: evidence.stage === 2 ? "openfoam_fast" : "openfoam_precise",
    alpha: evidence.alpha,
    coefficients: null,
    standard_error: null,
    eligible: true,
    numerical_convergence:
      payload.converged === true ? "converged" : "unconverged",
    statistical_certification: "informative_uncertified",
    exclusion_reason: null,
    ...(applicability
      ? {
          physical_identity: applicability.physicalIdentity,
          numerical_identity: applicability.numericalIdentity,
        }
      : {}),
  };
  const candidate: Candidate = { evidence, observation, history: null };
  if (
    payload.unsteady !== true &&
    !["urans_precalc", "urans_full"].includes(String(payload.fidelity)) &&
    hasAmbiguousRansForceGeneration(payload)
  )
    return excluded(candidate, "ambiguous-rans-force-generation");
  if (evidence.steadySchemeExclusion)
    return excluded(candidate, evidence.steadySchemeExclusion);
  if (["exclude", "defer"].includes(evidence.review?.verdict ?? ""))
    return excluded(candidate, `review_${evidence.review!.verdict}`);
  if (evidence.classification?.state === "superseded_by_urans")
    return excluded(candidate, "superseded_by_urans");
  if (
    ["infrastructure", "deterministic_mesh", "material_domain"].includes(
      String(payload.failure_disposition),
    )
  )
    return excluded(candidate, `failure_${payload.failure_disposition}`);
  if (
    evidence.classification?.reasons.some((reason) =>
      ["non-physical-coefficients", "non-positive-drag"].includes(reason),
    )
  )
    return excluded(candidate, "nonphysical_coefficients");
  if (
    typeof payload.error === "string" &&
    /(?:^|\n)\s*(?:FOAM FATAL ERROR\b|floating point exception\b|divergence guard:|solver diverged\b)/i.test(
      payload.error,
    )
  )
    return excluded(candidate, "divergent_or_fatal_solver_evidence");
  if (!progressiveEvidencePreservesGeometry(lease.source.physical, payload))
    return excluded(candidate, "unverified_source_geometry");
  const transient = record(payload.force_history);
  const steady = record(payload.steady_history);
  const raw = transient ?? steady;
  if (raw) {
    const coordinateKind = transient ? "physical_time" : "iteration";
    const coordinate = raw[transient ? "t" : "iterations"];
    const channels = [raw.cl, raw.cd, raw.cm];
    if (
      !Array.isArray(coordinate) ||
      coordinate.length < 4 ||
      !coordinate.every(finite) ||
      coordinate.some(
        (value, index) => index > 0 && value <= coordinate[index - 1],
      ) ||
      channels.some(
        (channel) =>
          !Array.isArray(channel) || channel.length !== coordinate.length,
      )
    )
      return excluded(candidate, "malformed_or_insufficient_history");
    const coefficients = coordinate.map((_, index) =>
      channels.map((channel) => (channel as number[])[index]),
    );
    if (!coefficients.every(physicalCoefficients))
      return excluded(candidate, "nonphysical_history_coefficients");
    const frameWindow = record(record(payload.frame_track)?.window);
    const steadyWindow = record(raw.window);
    const start = transient
      ? (raw.window_start ?? frameWindow?.t_start)
      : steadyWindow?.start_iter;
    if (!finite(start) || start < coordinate[0] || start > coordinate.at(-1)!)
      return excluded(candidate, "missing_informative_window");
    let informativeStart = start;
    const origin = transient
      ? (raw.source_start_time ?? coordinate[0])
      : coordinate[0];
    if (!finite(origin) || origin > coordinate[0])
      return excluded(candidate, "invalid_history_origin");
    if (transient && evidence.classification?.state !== "accepted") {
      const length = lease.source.physical.reference.referenceLengthM;
      const speed = lease.source.physical.flow.speedMps;
      if (!finite(length) || length <= 0 || !finite(speed) || speed <= 0)
        return excluded(candidate, "missing_physical_history_scale");
      informativeStart = Math.max(
        start,
        origin +
          (ASSUMPTIONS.minimumUncertifiedConvectiveTransits * length) / speed,
      );
      if (informativeStart >= coordinate.at(-1)!)
        return excluded(candidate, "startup_only_history");
    }
    const iat = evidence.interpretation?.maxIatSeconds;
    const correlation = transient && finite(iat) && iat > 0 ? iat : null;
    candidate.history = {
      observation,
      artifact_sha256: analysisContentHash(raw),
      coordinate_kind: coordinateKind,
      coordinate,
      coefficients: coefficients as ProgressiveCoefficientVector[],
      informative_start: informativeStart,
      correlation_time: correlation,
      correlation_evidence_id:
        correlation === null ? null : evidence.interpretation!.id,
    };
    return candidate;
  }
  const values = [payload.cl, payload.cd, payload.cm];
  if (
    payload.converged !== true ||
    payload.unsteady === true ||
    payload.stalled === true ||
    payload.error ||
    !physicalCoefficients(values)
  )
    return excluded(candidate, "insufficient_informative_evidence");
  const floor =
    evidence.stage === 2
      ? ASSUMPTIONS.model.fast_noise_floor
      : ASSUMPTIONS.model.precise_noise_floor;
  observation.coefficients = values;
  observation.standard_error = [
    floor[0],
    Math.max(1e-12, values[1] * floor[1]),
    floor[2],
  ];
  observation.statistical_certification =
    evidence.classification?.state === "accepted"
      ? "steady"
      : "informative_uncertified";
  return candidate;
}

function overlaps(left: Candidate, right: Candidate): boolean {
  if (left.evidence.lineageId !== right.evidence.lineageId) return false;
  if (
    left.history?.coordinate_kind !== "physical_time" ||
    right.history?.coordinate_kind !== "physical_time"
  )
    return true;
  return (
    Math.min(
      left.history.coordinate.at(-1)!,
      right.history.coordinate.at(-1)!,
    ) >
    Math.max(left.history.informative_start, right.history.informative_start)
  );
}

export function buildProgressiveFitRequest(
  lease: ProgressiveFitLease,
): ProgressivePolarFitRequest {
  const { source } = lease;
  const alpha = source.prediction.alpha as number[];
  const coefficients = source.prediction
    .coefficients as ProgressiveCoefficientVector[];
  const biasApplicability = progressiveBiasApplicability(source);
  if (
    !Array.isArray(alpha) ||
    !Array.isArray(coefficients) ||
    alpha.length !== coefficients.length ||
    !coefficients.every(physicalCoefficients)
  )
    throw new Error("Stored NeuralFoil prior is malformed");
  const ordered = source.evidence
    .map((evidence) => candidateFor(lease, evidence, biasApplicability))
    .sort(
      (left, right) =>
        right.evidence.createdAt.localeCompare(left.evidence.createdAt) ||
        right.evidence.resultAttemptId.localeCompare(
          left.evidence.resultAttemptId,
        ),
    );
  const accepted: Candidate[] = [];
  const candidates = ordered.map((candidate) => {
    if (!candidate.observation.eligible) return candidate;
    if (accepted.some((other) => overlaps(candidate, other)))
      return excluded(candidate, "overlapping_lineage_evidence");
    accepted.push(candidate);
    return candidate;
  });
  const historyInputs = candidates.flatMap((candidate) =>
    candidate.history
      ? [{ history: candidate.history, payload: candidate.evidence.payload }]
      : [],
  );
  const histories = historyInputs.map((input) => input.history);
  const observations = candidates
    .filter((candidate) => !candidate.history)
    .map((candidate) => candidate.observation);
  const directCount = observations.filter((row) => row.eligible).length;
  const blocksPerHistory = Math.min(
    3,
    Math.floor((128 - directCount) / Math.max(1, histories.length)),
  );
  if (
    blocksPerHistory < 1 ||
    histories.length > 64
  )
    throw new Error(PROGRESSIVE_FIT_HISTORY_OVERFLOW_ERROR);
  const boundedHistories = deriveProgressiveFitHistories(historyInputs).map(
    (derivation) => derivation.history,
  );
  const duration = Math.max(
    1e-12,
    ...histories
      .filter((history) => history.coordinate_kind === "physical_time")
      .map((history) => history.coordinate.at(-1)! - history.informative_start),
  );
  return {
    epoch_id: source.epochId,
    lease_token: lease.token,
    prior: {
      target_signature: source.targetId,
      prediction_id: source.predictionId,
      branch: source.physical.branch,
      alpha,
      coefficients,
      standard_deviation: coefficients.map((row) => [
        ASSUMPTIONS.priorLiftStd,
        Math.max(
          ASSUMPTIONS.priorDragStdFloor,
          row[1] * ASSUMPTIONS.priorDragRelativeStd,
        ),
        ASSUMPTIONS.priorMomentStd,
      ]),
    provenance: {
      model: source.prediction.model,
      geometry_fit: source.prediction.geometry_fit,
      geometry_provenance: source.prediction.geometry_provenance,
      ...(biasApplicability
        ? { bias_applicability: biasApplicability }
        : {}),
      },
    },
    observations,
    histories: boundedHistories,
    history_policy: histories.length
      ? {
          block_duration: duration / blocksPerHistory,
          minimum_samples: 4,
          maximum_blocks: blocksPerHistory,
          noise_floor: ASSUMPTIONS.historyNoiseFloor,
        }
      : null,
    policy: {
      ...ASSUMPTIONS.model,
      policy_id: biasApplicability
        ? PROGRESSIVE_FIT_BIAS_POLICY_ID
        : PROGRESSIVE_FIT_POLICY_ID,
      ...(biasApplicability
        ? { uncertified_fast_bias_std: HISTORY_BIAS_STD }
        : {}),
    },
  };
}

/** Replay offsets describe custody of full originals, not the Python API. */
export function progressiveFitEngineRequest(
  request: ProgressivePolarFitRequest,
): ProgressivePolarFitRequest {
  return {
    ...request,
    histories: request.histories.map((history) => {
      const { sample_offset: _sampleOffset, ...wireHistory } = history as
        ProgressivePolarHistory & { sample_offset?: number };
      return wireHistory;
    }),
  };
}

export async function runProgressiveFitBatch(
  db: DB,
  engine: Pick<EngineClient, "fitProgressivePolar">,
  owner: string,
  options: {
    archiveReader?: AttemptEvidenceArchiveReader;
    requireSweeperEnabled?: boolean;
    requireCfdEvidence?: boolean;
    currentCampaignEvidenceOnly?: boolean;
    reviewedRefit?: { predictionId: string; epoch: string; version: number };
  } = {},
): Promise<{ claimed: number; stored: number; errors: string[] }> {
  let lease: ProgressiveFitLease | null;
  try {
    lease = await claimProgressivePolarFit(db, {
      owner,
      leaseSeconds: 180,
      ...(options.reviewedRefit ? {
        predictionId: options.reviewedRefit.predictionId,
        reviewedRefit: options.reviewedRefit,
      } : {}),
      archiveReader: options.archiveReader ?? sweeperAttemptArchiveReader(),
      requireCfdEvidence: options.requireCfdEvidence ?? true,
      currentCampaignEvidenceOnly: options.currentCampaignEvidenceOnly ?? false,
      requireSweeperEnabled: options.requireSweeperEnabled ?? true,
    });
  } catch (error) {
    if (!(error instanceof ProgressiveFitPreparationError)) throw error;
    return { claimed: 1, stored: 0, errors: [error.message] };
  }
  if (!lease) return { claimed: 0, stored: 0, errors: [] };
  try {
    const request = buildProgressiveFitRequest(lease);
    const response = await engine.fitProgressivePolar(progressiveFitEngineRequest(request), {
      timeoutMs: 120_000,
    });
    await storeProgressivePolarFit(db, lease, request, response);
    return { claimed: 1, stored: 1, errors: [] };
  } catch (error) {
    await failProgressivePolarFit(db, lease, String(error));
    return { claimed: 1, stored: 0, errors: [String(error)] };
  }
}
