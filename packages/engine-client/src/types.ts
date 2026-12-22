// Request/response shapes for the Python CFD solver API, ported from
// src/airfoilfoam/models.py. JSON uses snake_case — keep these field names exact.

import type { PointFidelity, SteadyHistory, UransFidelity } from "./fidelity";
import type {
  GasThermodynamicModel,
  ProgressiveSolverFamily,
} from "@aerodb/core";
import type { FrameTrack } from "./frame-track";
import type { AperiodicMeanCertificate } from "./aperiodic-mean-certificate";
import type { NoSheddingCertificate } from "./no-shedding-certificate";
import type { RansHoldCertificate } from "./rans-hold-certificate";
import type { UransCycleCertificate } from "./urans-cycle-certificate";

export interface EngineExecutionStopProof {
  ownership_basis?:
    | "recorded_execution_namespace"
    | "never_started_cancellation_fence"
    | null;
  version: 1;
  job_id: string;
  execution_stopped: boolean;
  producer_stopped: boolean;
  namespace_verified: boolean;
  remaining: number[] | null;
  observed_at: string;
  error: string | null;
  fence: "cancel_marker" | "terminal_result" | null;
}

/** Logical numerical implementation identity. Runtime/build provenance is
 * deliberately separate: rebuilding an image without changing numerics must
 * not split a compatible polar, while a distribution/version/numerics change
 * must never be silently merged with prior evidence. */
export interface EngineIdentity {
  /** Stable extensible slug. Current adapters support `openfoam`; future
   * engines do not require a core contract migration. */
  family: string;
  /** Distribution/implementation slug (`opencfd`, `foundation`, or a future
   * engine's own canonical implementation). */
  distribution: string;
  version: string;
  numerics_revision: string;
  adapter_contract_version: number;
}

/** Exact runtime that acknowledged or produced a job/result. These fields are
 * evidence provenance and are intentionally excluded from compatibility keys. */
export interface EngineRuntimeIdentity extends EngineIdentity {
  build_id: string;
  source_revision?: string | null;
  image_digest?: string | null;
  /** Deterministic SHA-256 of the adapter/application source tree copied into
   * the worker image. This is distinct from the upstream solver package or
   * solver executable checksum. */
  application_source_sha256?: string | null;
  binary_sha256?: string | null;
  /** Digest of the installed Foundation/OpenCFD package when execution is
   * package-backed rather than a single canonical solver binary. */
  package_sha256?: string | null;
  architecture?: string | null;
}

/** One logical adapter target advertised by the solver gateway. This is not a
 * runtime acknowledgement: no worker build has executed merely because the
 * gateway knows how to route to this adapter. */
export interface EngineCapabilityDescriptor {
  engine: EngineIdentity;
  routing_key: string;
  analysis_methods: string[];
  steady: boolean;
  transient: boolean;
  volume_fields: boolean;
  mesh_evidence: boolean;
  stored_media: boolean;
  custom_field_rendering: boolean;
  multi_element_geometry: boolean;
  supported_turbulence_models: string[];
  supported_image_fields: string[];
}

/** Gateway capability response. Exact runtime/build provenance deliberately
 * does not appear in its inventories; it is acknowledged by job status and
 * result payloads only after a worker has accepted/executed the request.
 * Legacy single-adapter fields remain optional during the rolling cutover. */
export interface EngineCapabilities {
  fast_gas_projection_version?: number | null;
  fast_wake_version?: number | null;
  fast_rho_tail_version?: number | null;
  fast_rho_tail_v2_version?: number | null;
  fast_finite_d_version?: number | null;
  fast_gas_selector_version?: number | null;
  fast_gas_selector_v2_version?: number | null;
  solver_budget_version?: number;
  local_time_step_version?: number;
  engine?: EngineRuntimeIdentity | null;
  /** Queue/routing key accepted by this adapter API. */
  routing_key?: string;
  default_engine?: EngineIdentity | null;
  supported_engines?: EngineIdentity[];
  registered_disabled_engines?: EngineIdentity[];
  /** Gateway-wide logical adapter inventory. */
  engines?: EngineCapabilityDescriptor[];
  methods?: string[];
  supports_steady?: boolean;
  supports_unsteady?: boolean;
  supports_volumetric_fields?: boolean;
  supports_mesh_evidence?: boolean;
  supports_continuation?: boolean;
  meshers?: string[];
  turbulence_models?: string[];
  openfoam_image?: string | null;
  runner?: string | null;
  mesh_recovery_version?: number;
  urans_recovery_version?: number;
}

export type AirfoilFormat = "auto" | "selig" | "lednicer";

export interface AirfoilInput {
  name?: string;
  format?: AirfoilFormat;
  coordinates?: string;
  points?: [number, number][];
}

export interface FluidProperties {
  gas?: GasThermodynamicModel;
  density?: number;
  dynamic_viscosity?: number;
  kinematic_viscosity?: number;
}

export interface RoughnessParams {
  sand_grain_height?: number;
  roughness_constant?: number;
}

export type TurbulenceModelName =
  | "kOmega"
  | "kOmegaSST"
  | "kOmegaSSTLM"
  | "kEpsilon"
  | "SpalartAllmaras";

export interface TurbulenceParams {
  model?: TurbulenceModelName;
  intensity?: number;
  viscosity_ratio?: number;
}

export interface MeshParams {
  mesher?: string;
  farfield_radius_chords?: number;
  wake_length_chords?: number;
  n_surface?: number;
  n_radial?: number;
  n_wake?: number;
  target_y_plus?: number;
  first_cell_height_chords?: number;
  span_chords?: number;
}

export type ImageFieldName =
  | "velocity_magnitude"
  | "velocity_x"
  | "velocity_y"
  | "pressure"
  | "pressure_coefficient"
  | "vorticity"
  | "turbulent_kinetic_energy"
  | "turbulent_viscosity";

export const ALL_IMAGE_FIELDS: ImageFieldName[] = [
  "velocity_magnitude",
  "velocity_x",
  "velocity_y",
  "pressure",
  "pressure_coefficient",
  "vorticity",
  "turbulent_kinetic_energy",
  "turbulent_viscosity",
];

export interface SolverParams {
  fast_rho_tail_version?: 1 | 2;
  fast_finite_d_version?: 1;
  compressible_startup?: "uniform_freestream";
  compressible_transonic?: false;
  fast_gas_selector_version?: 1 | 2;
  flow_solver_family?: ProgressiveSolverFamily;
  turbulent_prandtl?: number;
  local_time_step_smoothing?: number;
  turbulence?: TurbulenceParams;
  n_iterations?: number;
  urans_initialization_iterations?: number;
  convergence_tolerance?: number;
  momentum_scheme?: string;
  transient_fallback?: boolean;
  rans_failure_policy?: RansFailurePolicy;
  force_transient?: boolean;
  /** Controller-selected repeated PRECALC attempt: install the conservative
   * pressure/transport/PIMPLE recovery rung before the first transient step. */
  urans_quality_recovery?: boolean;
  warm_start?: boolean;
  transient_cycles?: number;
  transient_discard_fraction?: number;
  transient_max_courant?: number;
  transient_auto_refine?: boolean;
  /** URANS fidelity ladder (pinned contract 1, see fidelity.ts): the engine
   *  derives min periods / solver budget / mesh scale from this literal.
   *  Absent = engine defaults (legacy full-fidelity behavior). */
  urans_fidelity?: UransFidelity;
  write_images?: ImageFieldName[];
  image_zoom_chords?: number;
}

export type RansFailurePolicy =
  | "continue"
  | "abort_for_precalc"
  | "replace_precalc";

export interface AoASpec {
  angles?: number[];
  start?: number;
  stop?: number;
  step?: number;
}

export type ResourcePolicy =
  | "auto"
  | "airfoil_parallel"
  | "case_parallel"
  | "exclusive";

export interface SolverCaseAllocation {
  chord: number;
  speed: number;
  aoa_deg: number;
  limit_seconds: number;
}

export interface ResourceParams {
  case_solver_budget_seconds?: number;
  case_solver_allocations?: SolverCaseAllocation[];
  cpu_budget?: number | null;
  case_concurrency?: number | null;
  solver_processes?: number | null;
  queue_pressure?: number | null;
  policy?: ResourcePolicy;
}

/** Continuation source (amendment C, 2026-07-08): a prior URANS solve stopped
 *  by the engine's wall-clock budget guard left its case directory saved on
 *  the volume. The engine copies/links that case into the new job and RESUMES
 *  the transient from latestTime (the existing chunk-restart mechanics across
 *  jobs), merging coefficient history via the restart-segment machinery. */
export interface ContinueFrom {
  engine_job_id: string;
  case_slug: string;
}

export interface PolarRequest {
  execution_id?: string;
  expected_urans_initialization_version?: number;
  expected_solver_budget_version?: number;
  expected_local_time_step_version?: number;
  /** Exact logical implementation requested by the control plane. New clients
   * always send this field; omission remains accepted only for legacy callers. */
  expected_engine?: EngineIdentity;
  /** DB-selected enabled execution-pool route. The engine API and worker both
   * reject a mismatch before CFD execution. */
  expected_execution_pool?: string;
  airfoil: AirfoilInput;
  chord_lengths?: number[];
  speeds?: number[];
  aoa: AoASpec;
  fluid?: FluidProperties;
  flow_state?: { temperature_k: number; pressure_pa: number };
  roughness?: RoughnessParams;
  mesh?: MeshParams;
  urans_mesh?: MeshParams;
  urans_precalc_mesh?: MeshParams;
  solver?: SolverParams;
  resources?: ResourceParams;
  /** Amendment C: resume from a saved case state instead of a fresh solve. */
  continue_from?: ContinueFrom | null;
  /** Amendment C: increased wall-clock solver budget [s] for the continuation
   *  (+2h/+6h UI choices); replaces the fidelity-derived tier budget. */
  budget_override_s?: number | null;
  /** Exact raw-archive clean-cycle recommendation for the resumed transient:
   * one to three additional whole periods. Valid only with continue_from. */
  corrective_tail_periods?: number | null;
  /** Required worker mesh-repair strategy for this submission. PRECALC callers
   * set it from a live capability probe; API and worker reject mismatches. */
  expected_mesh_recovery_version?: number | null;
  /** Required durable URANS recovery contract. Automatic continuation and
   * corrective final recovery callers pin the exact live version. */
  expected_urans_recovery_version?: number | null;
}

export type JobState =
  | "pending"
  | "running"
  | "completed"
  | "failed"
  | "cancelled";

/** Engine worker-boot orphan reconciliation message — pinned byte-for-byte to
 *  `ORPHAN_MESSAGE` in src/airfoilfoam/storage.py. A failed job status/result
 *  carrying exactly this message means "the worker container restarted
 *  mid-solve and the celery task died": an infrastructure interruption, NOT
 *  solver failure evidence. The sweeper matches on this literal to release the
 *  job's unsolved claims for a re-solve instead of terminal-failing them
 *  (incident 2026-07-04: 12 campaign points +3 symmetry mirrors were
 *  terminal-failed with empty error text by a worker restart).
 *  Drift is a test failure on BOTH sides:
 *  - node:   apps/sweeper/test/orphan-message-pin.test.ts
 *  - python: tests/test_orphan_reconcile.py::test_orphan_message_is_pinned_for_node_clients */
export const WORKER_RESTART_ORPHAN_MESSAGE =
  "worker restarted mid-solve; task lost";

export type JobPhase =
  | "pending"
  | "waiting_cpu"
  | "meshing"
  | "solving_rans"
  | "solving_urans"
  | "postprocessing"
  | "ingesting"
  | "completed"
  | "failed"
  | "cancelled";

export interface SchedulingMetadata {
  requested_policy: ResourcePolicy;
  resolved_policy: ResourcePolicy;
  worker_cpu_budget: number;
  resolved_cpu_budget: number;
  resolved_case_concurrency: number;
  solver_processes: number;
  mesh_build_count: number;
  aoa_case_count: number;
  mesh_reuse_mode: "symlink" | "copy";
  queue_depth?: number | null;
}

export interface JobStatus {
  job_id: string;
  state: JobState;
  phase?: JobPhase;
  total_cases: number;
  completed_cases: number;
  solver_budget_progress?: {
    version: 1;
    job_id: string;
    observed_at: string;
    cases: Array<{
      chord: number;
      speed: number;
      aoa_deg: number;
      solver_active_seconds: number;
      limit_seconds: number;
      solver_running: boolean;
    }>;
  } | null;
  solver_budget_error?: string | null;
  message?: string | null;
  task_id?: string | null;
  queued_at?: string | null;
  started_at?: string | null;
  updated_at?: string | null;
  phase_started_at?: string | null;
  last_progress_at?: string | null;
  active_solver?: string | null;
  active_case_slug?: string | null;
  active_aoa_deg?: number | null;
  active_pids?: number[];
  cpu_tokens_waiting?: number;
  cpu_tokens_held?: number;
  scheduling?: SchedulingMetadata | null;
  /** Capability acknowledged by the worker executing this job; absent/null
   * while only queued by the API or when produced by a legacy worker. */
  mesh_recovery_version?: number | null;
  /** Typed terminal failure when execution ended before per-angle attempt
   * evidence existed. Null/absent on non-terminal and legacy jobs. */
  failure_disposition?: FailureDisposition | null;
  /** Continuation-stage failure policy. `transient` means the same immutable
   * source may recover after storage/provider capacity returns; `permanent`
   * means unchanged continuation is invalid and must become a critical,
   * non-physical control-plane outcome. */
  continuation_failure_kind?: ContinuationFailureKind | null;
  /** Runtime acknowledgement. Missing only on historical responses from the
   * retired OpenCFD-v2406 runtime. */
  engine?: EngineRuntimeIdentity | null;
  /** Logical engine accepted at submission. Present before a worker runtime
   * is assigned, so pending Foundation jobs still acknowledge exact routing. */
  requested_engine?: EngineIdentity | null;
  requested_execution_pool?: string | null;
  execution_pool?: string | null;
}

/** Only returned by the authenticated, live worker probe. */
export interface FastFiniteDWorkerReadiness {
  engine: EngineIdentity;
  execution_pool: string;
  fast_finite_d_version: 1;
}

export interface FastRhoTailV2WorkerReadiness extends FastRhoTailWorkerReadiness {
  fast_rho_tail_v2_version: 2;
}

export interface FastRhoTailWorkerReadiness {
  fast_gas_projection_version: 1;
  engine: EngineIdentity;
  execution_pool: string;
  fast_rho_tail_version: 1;
}

export interface FastGasSelectorWorkerReadiness {
  fast_gas_projection_version: 1;
  engine: EngineIdentity;
  execution_pool: string;
  fast_gas_selector_version: 1;
}

export interface FastGasSelectorV2WorkerReadiness extends FastGasSelectorWorkerReadiness {
  fast_gas_selector_v2_version: 2;
}

export interface FastWakeWorkerReadiness {
  engine: EngineIdentity;
  execution_pool: string;
  fast_wake_version: 1;
}

export interface EngineHealth {
  fast_gas_projection_version?: number | null;
  fast_wake_version?: number | null;
  fast_rho_tail_version?: number | null;
  fast_rho_tail_v2_version?: number | null;
  fast_finite_d_version?: number | null;
  fast_gas_selector_version?: number | null;
  fast_gas_selector_v2_version?: number | null;
  neuralfoil_geometry_fit_version?: number;
  status: string;
  role?: string | null;
  version: string;
  build_id?: string | null;
  package_file?: string | null;
  /** Monotonic engine-side automatic PRECALC mesh-repair strategy. Missing
   * means the legacy strategy (0); malformed/unreachable health is unknown
   * and must never authorize reopening deterministic blockers. */
  mesh_recovery_version?: number;
  /** Durable cross-job URANS recovery contract. Missing means legacy version
   * zero and must not authorize continuation or corrective final recovery. */
  urans_recovery_version?: number;
  /** Per-execution staging of registered immutable restart archives. */
  checkpoint_archive_version?: number;
  urans_initialization_version?: number;
  local_time_step_version?: number;
  solver_budget_version?: number;
  /** Structured engine/runtime identity. Top-level version/build_id remain for
   * legacy control-plane and operator compatibility during rollout. */
  engine?: EngineRuntimeIdentity | null;
  /** Gateway-wide logical routing inventory. Neither this nor default_engine
   * is evidence that a particular worker runtime/build is currently online. */
  default_engine?: EngineIdentity | null;
  supported_engines?: EngineIdentity[];
  registered_disabled_engines?: EngineIdentity[];
  /** Non-secret immutable-evidence storage contract currently served by the
   * gateway. A certified OpenCFD 2606 pool must match its canary receipt
   * exactly; absence is unsafe for cutover attestation. */
  evidence_storage?: {
    backend: "gcs" | "volume";
    bucket: string | null;
    object_prefix: string;
    archive_format: string;
    compression: string;
    zstd_level: number;
    remote_only: boolean;
  } | null;
}

/** GET /cache/stats — disk truth about the engine mesh/seed cache. */
export interface EngineCacheStats {
  mesh_entries: number;
  seed_entries: number;
  total_bytes: number;
  cap_bytes: number;
  oldest_last_used: string | null;
}

export interface EngineStripJobRequest {
  keep_case_state?: boolean;
}

export interface EngineStripJobResponse {
  job_id?: string;
  unknown_entries?: string[];
  bytes_freed: number;
  files_removed: number;
  kept_case_state: boolean;
}

/** Versioned endpoint backed by exact per-file full-strip archive coverage. */
export interface EngineCoveredStripJobResponse extends EngineStripJobResponse {
  covered_strip_version: 1;
}

export interface EngineDeleteJobResponse {
  bytes_freed: number;
}

export interface EvidenceCleanupDatabaseAssociation {
  result_id: string;
  result_attempt_id: string;
  source_artifact_id: string;
  archive_id: string;
  member_association_count: number;
  member_associations_sha256: string;
  manifest_member_set_sha256: string;
}

export interface RemoteEvidencePointerPayload {
  schemaVersion: number;
  format: "tar+zstd";
  bucket: string;
  objectKey: string;
  generation: string;
  storedSha256: string;
  storedSize: number;
  tarSha256: string;
  tarSize: number;
  crc32c: string;
  zstdLevel: number;
  createdAt: string;
}

export interface VerifyRemoteEvidenceManifestRequest {
  remote: RemoteEvidencePointerPayload;
  manifestBase64: string;
  manifestSha256: string;
  manifestByteSize: number;
  manifestMemberSetSha256: string;
  manifestMemberCount: number;
}

export interface VerifyRemoteEvidenceManifestResponse {
  state: "verified";
  remote: RemoteEvidencePointerPayload;
  manifestSha256: string;
  manifestByteSize: number;
  manifestMemberSetSha256: string;
  manifestMemberCount: number;
}

/** The physical clean-cycle ceilings are part of the cross-runtime archive
 * reducer contract. A FAST trajectory ends at nine measured periods; FINAL
 * ends at twelve. They are not UI preferences and must never be silently
 * widened by a client that receives a reducer response. */
export const ARCHIVE_CLEAN_CYCLE_MAX_PERIODS = {
  urans_precalc: 9,
  urans_full: 12,
} as const;

export type ArchiveCleanCycleFidelity =
  keyof typeof ARCHIVE_CLEAN_CYCLE_MAX_PERIODS;

export type ArchiveCleanCycleReductionState =
  | "accepted"
  | "continuation_required"
  /** The exact archive reached its FAST/FINAL recovery period cap. */
  | "recovery_exhausted"
  | "rerun_required"
  | "missing_evidence";

/** Additive progress proof emitted by new archive reducers. The containing
 * diagnostics object deliberately remains extensible because historical
 * archives carry free-form evidence context. This nested object is exact so a
 * producer/client version mismatch fails closed rather than minting another
 * physical continuation from ambiguous counters. */
export interface ArchiveCleanCycleRecoveryProgress {
  measuredPeriods: number;
  maxPeriods: number;
  recommendedAdditionalPeriods?: number;
}

export type ArchiveCleanCycleReductionDiagnostics = Record<string, unknown> & {
  recoveryProgress?: ArchiveCleanCycleRecoveryProgress;
};

export type ArchiveCleanCycleRecoveryProgressParseResult =
  | { ok: true; value: ArchiveCleanCycleRecoveryProgress | null }
  | { ok: false; errors: string[] };

function isArchiveCleanCycleRecord(
  value: unknown,
): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function archiveCleanCyclePositiveInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

function archiveCleanCycleExactKeys(
  value: Record<string, unknown>,
  expected: readonly string[],
  at: string,
  errors: string[],
): void {
  for (const key of expected) {
    if (!Object.hasOwn(value, key)) errors.push(`${at}: missing key "${key}"`);
  }
  for (const key of Object.keys(value)) {
    if (!expected.includes(key)) {
      errors.push(`${at}: unexpected key "${key}" (contract drift)`);
    }
  }
}

/**
 * Parse the optional v1 recovery-progress proof.
 *
 * Absence is intentionally valid: responses written before this contract used
 * legacy fields such as `auditedPeriods` and `maximumPeriods`. Once a producer
 * opts into `recoveryProgress`, however, all counters must agree exactly with
 * the requested FAST/FINAL tier and the reducer state. This keeps historical
 * responses readable without allowing new responses to hide an over-cap or
 * unbounded continuation behind untyped diagnostics.
 */
export function parseArchiveCleanCycleRecoveryProgress(
  diagnostics: Record<string, unknown>,
  context: {
    state: ArchiveCleanCycleReductionState;
    fidelity: ArchiveCleanCycleFidelity;
  },
): ArchiveCleanCycleRecoveryProgressParseResult {
  if (!Object.hasOwn(diagnostics, "recoveryProgress")) {
    return { ok: true, value: null };
  }

  const errors: string[] = [];
  const raw = diagnostics.recoveryProgress;
  const at = "diagnostics.recoveryProgress";
  if (!isArchiveCleanCycleRecord(raw)) {
    return {
      ok: false,
      errors: [
        `${at}: expected object, got ${raw === null ? "null" : typeof raw}`,
      ],
    };
  }

  const continuation = context.state === "continuation_required";
  const exhausted = context.state === "recovery_exhausted";
  if (!continuation && !exhausted) {
    errors.push(
      `${at}: only valid for continuation_required or recovery_exhausted`,
    );
  }
  archiveCleanCycleExactKeys(
    raw,
    continuation
      ? ["measuredPeriods", "maxPeriods", "recommendedAdditionalPeriods"]
      : ["measuredPeriods", "maxPeriods"],
    at,
    errors,
  );

  if (!archiveCleanCyclePositiveInteger(raw.measuredPeriods)) {
    errors.push(`${at}.measuredPeriods: expected positive safe integer`);
  }
  if (!archiveCleanCyclePositiveInteger(raw.maxPeriods)) {
    errors.push(`${at}.maxPeriods: expected positive safe integer`);
  }

  const expectedMaximum = ARCHIVE_CLEAN_CYCLE_MAX_PERIODS[context.fidelity];
  if (
    archiveCleanCyclePositiveInteger(raw.maxPeriods) &&
    raw.maxPeriods !== expectedMaximum
  ) {
    errors.push(
      `${at}.maxPeriods: expected ${expectedMaximum} for ${context.fidelity}`,
    );
  }

  if (continuation) {
    if (
      archiveCleanCyclePositiveInteger(raw.measuredPeriods) &&
      archiveCleanCyclePositiveInteger(raw.maxPeriods) &&
      raw.measuredPeriods >= raw.maxPeriods
    ) {
      errors.push(
        `${at}.measuredPeriods: continuation must remain below maxPeriods`,
      );
    }
    if (!archiveCleanCyclePositiveInteger(raw.recommendedAdditionalPeriods)) {
      errors.push(
        `${at}.recommendedAdditionalPeriods: expected positive safe integer`,
      );
    } else {
      if (raw.recommendedAdditionalPeriods > 3) {
        errors.push(
          `${at}.recommendedAdditionalPeriods: expected integer from 1 through 3`,
        );
      }
      if (
        archiveCleanCyclePositiveInteger(raw.measuredPeriods) &&
        archiveCleanCyclePositiveInteger(raw.maxPeriods) &&
        raw.recommendedAdditionalPeriods > raw.maxPeriods - raw.measuredPeriods
      ) {
        errors.push(
          `${at}.recommendedAdditionalPeriods: exceeds remaining physical-period budget`,
        );
      }
    }
  }

  if (
    exhausted &&
    archiveCleanCyclePositiveInteger(raw.measuredPeriods) &&
    archiveCleanCyclePositiveInteger(raw.maxPeriods) &&
    raw.measuredPeriods !== raw.maxPeriods
  ) {
    errors.push(
      `${at}.measuredPeriods: exhausted recovery must equal maxPeriods exactly`,
    );
  }

  if (errors.length > 0) return { ok: false, errors };
  return {
    ok: true,
    value: continuation
      ? {
          measuredPeriods: raw.measuredPeriods as number,
          maxPeriods: raw.maxPeriods as number,
          recommendedAdditionalPeriods:
            raw.recommendedAdditionalPeriods as number,
        }
      : {
          measuredPeriods: raw.measuredPeriods as number,
          maxPeriods: raw.maxPeriods as number,
        },
  };
}

/** Read-only archive reducer request.  The caller supplies only the exact
 * generation-pinned GCS pointer and target fidelity; the engine reads raw
 * force coefficients and actual field writes from the authenticated archive.
 */
export interface ArchiveCleanCycleReductionRequest {
  remote: RemoteEvidencePointerPayload;
  fidelity: ArchiveCleanCycleFidelity;
}

/** Immutable raw-evidence interpretation returned to the sweeper ledger.
 * This is intentionally not a result upsert or canonical-selection command. */
export interface ArchiveCleanCycleReductionResponse {
  state: ArchiveCleanCycleReductionState;
  inputEvidenceSignature: string;
  point: PolarPoint;
  diagnostics: ArchiveCleanCycleReductionDiagnostics;
}

export interface PrepareBrokeredLegacyEvidenceRequest {
  caseSlug: string;
  evidenceBase: string;
  legacyArchiveName: "openfoam_evidence.tar.gz" | "engine_evidence.tar.gz";
  legacyArchiveSha256: string;
  legacyArchiveByteSize: number;
  manifestSha256: string;
  manifestByteSize: number;
}

export interface PrepareBrokeredLegacyEvidenceResponse {
  state: "prepared";
  artifact: EngineEvidenceArtifact;
}

export interface FinalizeRemoteEvidenceRequest {
  case_slug: string;
  evidence_base: string;
  remote: RemoteEvidencePointerPayload;
  database_associations: EvidenceCleanupDatabaseAssociation[];
}

export interface FinalizeRemoteEvidenceResponse {
  state: "complete" | "no_local_bytes";
  evidence_base: string;
  bytes_freed: number;
  verification: string;
  association_count: number;
}

export interface EngineMaintenanceJobItem {
  job_id: string;
  mtime_epoch: number;
  bytes: number | null;
}

export interface EngineMaintenanceJobsResponse {
  items: EngineMaintenanceJobItem[];
}

export interface EngineMaintenanceDiskResponse {
  total_bytes: number;
  free_bytes: number;
  used_pct: number;
}

export interface EngineTaskSummary {
  worker: string;
  task_id: string | null;
  name: string | null;
  job_id: string | null;
  redelivered: boolean;
  time_start?: number | null;
}

export interface EngineWorkerQueueBinding {
  worker: string;
  queues: string[];
  /** Pool/queue the worker itself claims in deliberately exposed live config. */
  execution_pool?: string | null;
  /** Exact live worker build. Null/malformed values cannot authorize a pool. */
  engine?: EngineRuntimeIdentity | null;
}

export interface EngineQueueDescriptor {
  routing_key: string;
  enabled: boolean;
  depth: number | null;
  engine: EngineIdentity;
}

export interface EngineQueueState {
  queue_depth: number | null;
  /** Legacy/default queue depth plus exact per-route inventory. */
  default_queue_depth?: number | null;
  queue_depths?: Record<string, number | null>;
  queue_enabled?: Record<string, boolean>;
  queues?: EngineQueueDescriptor[];
  /** Fresh Celery inspector evidence. Null/error means worker availability is
   * unknown and must not authorize enabling an execution pool. */
  worker_queues?: EngineWorkerQueueBinding[] | null;
  worker_queues_error?: string | null;
  worker_runtime_error?: string | null;
  inspection_errors?: Record<string, string>;
  /** Exact workers represented by each active/reserved/scheduled inspector
   * snapshot. Maintenance must reject snapshots whose coverage differs from
   * the live worker inventory. */
  inspection_workers?: Record<string, string[]>;
  active: EngineTaskSummary[];
  reserved: EngineTaskSummary[];
  scheduled: EngineTaskSummary[];
  active_count: number;
  reserved_count: number;
  scheduled_count: number;
  job_ids: string[];
  duplicates: Record<string, number>;
  redelivered: EngineTaskSummary[];
}

export interface JobRuntimeSummary {
  job_id: string;
  exists: boolean;
  cancelled: boolean;
  process_count: number;
  processes?: {
    pid: number;
    command?: string | null;
    cwd?: string | null;
    case_slug?: string | null;
    solver_mode?: string | null;
    elapsed_sec?: number | null;
  }[];
  active_pids?: number[];
  direct_process_count?: number | null;
  heartbeat_process_count?: number | null;
  runtime_heartbeat_at?: string | null;
  runtime_heartbeat_age_sec?: number | null;
  runtime_error?: string | null;
  worker_pid?: number | null;
  runtime_phase?: JobPhase | null;
  runtime_active_solver?: string | null;
  runtime_active_case_slug?: string | null;
  runtime_active_aoa_deg?: number | null;
  runtime_cpu_tokens_waiting?: number | null;
  runtime_cpu_tokens_held?: number | null;
  runtime_current_case?: string | null;
  runtime_last_progress_at?: string | null;
  status_readable: boolean;
  status_error?: string | null;
  status_state?: JobState | null;
  status_phase?: JobPhase | null;
  status_message?: string | null;
  status_total_cases?: number | null;
  status_completed_cases?: number | null;
  status_task_id?: string | null;
  status_queued_at?: string | null;
  status_started_at?: string | null;
  status_updated_at?: string | null;
  status_phase_started_at?: string | null;
  status_last_progress_at?: string | null;
  status_active_solver?: string | null;
  status_active_case_slug?: string | null;
  status_active_aoa_deg?: number | null;
  status_cpu_tokens_waiting?: number | null;
  status_cpu_tokens_held?: number | null;
  status_failure_disposition?: FailureDisposition | null;
  status_continuation_failure_kind?: ContinuationFailureKind | null;
  result_readable: boolean;
  result_error?: string | null;
  has_result: boolean;
  result_state?: JobState | null;
  result_message?: string | null;
  result_failure_disposition?: FailureDisposition | null;
  result_continuation_failure_kind?: ContinuationFailureKind | null;
}

export interface JobRuntimeResponse {
  jobs: JobRuntimeSummary[];
}

export interface PolarPoint {
  solver_active_seconds?: number | null;
  solver_budget?: {
    version: 1;
    scope: "physical_case_v1";
    limit_seconds: number;
    exhausted: boolean;
  } | null;
  case_slug?: string | null;
  /** Exact child transient that produced this attempt. Required for new
   * restartable URANS evidence; absent on legacy engine results. */
  continuation_transient_subdir?: string | null;
  aoa_deg: number;
  cl?: number | null;
  cd?: number | null;
  cm?: number | null;
  cl_cd?: number | null;
  cl_std?: number | null;
  cd_std?: number | null;
  cm_std?: number | null;
  unsteady: boolean;
  /** Extensible numerical method identity. Keep `regime`/`unsteady` as the
   * existing OpenFOAM classification; future solvers use their own namespaced
   * method key without widening the RANS/URANS enum. */
  method_key?: string | null;
  converged: boolean;
  final_residual?: number | null;
  iterations?: number | null;
  y_plus_avg?: number | null;
  y_plus_max?: number | null;
  n_cells?: number | null;
  first_order_fallback: boolean;
  images: Record<string, string>;
  strouhal?: number | null;
  video?: Record<string, string>;
  mean_images?: Record<string, string>;
  force_history?: EngineForceHistory | null;
  /** URANS recording contract (task #23/#24): period-locked frame track with
   *  time-weighted stats. `null` on steady/no-shedding points; absent on
   *  legacy engine versions that predate the contract. */
  frame_track?: FrameTrack | null;
  /** Per-cycle URANS evidence certification. Kept separate from the strict
   * frame_track shape so reducer policy can evolve without breaking media
   * transport. Null for steady/no-shedding points; absent on legacy runs. */
  urans_cycle_certificate?: UransCycleCertificate | null;
  /** Statistically stationary, explicitly non-periodic URANS mean. Undefined
   * is legacy evidence; null means a current producer did not certify it. */
  aperiodic_mean_certificate?: AperiodicMeanCertificate | null;
  /** Proof-bearing current-engine no-shedding observation. `undefined` is
   * legacy omission; explicit `null` means the engine could not certify the
   * physical slow-wake horizon and must fail closed downstream. */
  no_shedding_certificate?: NoSheddingCertificate | null;
  /** Dedicated all-channel steady RANS final-window proof. `undefined` is
   * legacy engine evidence; explicit `null` means a current engine could not
   * certify its raw Cl/Cd/Cm hold and must fail closed downstream. */
  rans_hold_certificate?: RansHoldCertificate | null;
  /** Positive proof emitted only for an accepted compact-wake SIMPLE hold. */
  fast_wake_hold_guard?: FastWakeHoldGuard;
  /** Same strict final-window fields, independently validated against the rho log grammar. */
  fast_rho_tail_hold_guard?: FastWakeHoldGuard | FastRhoTailHoldGuardV2;
  fast_finite_d_hold_guard?: FastFiniteDHoldGuard;
  /** Positive final hold and the immutable startup decision for the same case. */
  fast_gas_selector_hold_guard?: FastGasSelectorHoldGuard | FastGasSelectorHoldGuardV2;
  /** Fidelity ladder echo (pinned contract 1): the tier this point was solved
   *  at. Absent on legacy engine versions that predate the ladder. */
  fidelity?: PointFidelity | null;
  /** Oscillating-averaged steady solve evidence (pinned contract 2): shipped
   *  whenever the steady solve used oscillating-averaging; null for classic
   *  pointwise convergence; absent on legacy engine versions. */
  steady_history?: SteadyHistory | null;
  quality_warnings?: string[];
  evidence_artifacts?: EngineEvidenceArtifact[];
  /** Machine-readable rejection provenance. Only `hard_solver` represents
   * aerodynamic/numerical evidence eligible for conditional whole-polar URANS;
   * mesh and infrastructure failures remain repair/retry work. Optional for
   * compatibility with stored results from pre-contract engine builds. */
  failure_disposition?: FailureDisposition;
  error?: string | null;
  /** Exact runtime that produced this point. Point-level provenance prevents
   * partial/restarted jobs from inheriting an unverified controller default. */
  engine?: EngineRuntimeIdentity | null;
}

export type FailureDisposition =
  | "none"
  | "hard_solver"
  | "deterministic_mesh"
  | "material_domain"
  | "infrastructure";

export type ContinuationFailureKind = "transient" | "permanent";

export interface FastWakeHoldGuard {
  version: 1;
  start_iteration: number;
  end_iteration: number;
  sample_count: 200;
  k_bound_iterations: 0;
  omega_bound_iterations: 0;
  pressure_limited_iterations: 0;
  log_sha256: string;
  coefficient_sha256: string;
}

export interface FastRhoTailHoldGuardV2 extends Omit<FastWakeHoldGuard, "version"> {
  version: 2;
  mesh_manifest_sha256: string;
  final_u_sha256: string;
  final_t_sha256: string;
  final_p_sha256: string;
  max_local_mach: number;
  sonic_cells: 0;
}

export interface FastFiniteDHoldGuard extends Omit<FastRhoTailHoldGuardV2, "version"> {
  version: 1;
  startup_sha256: string;
}

export interface FastGasSelectorHoldGuard extends FastWakeHoldGuard {
  selected: "stock" | "segmented";
  selection_sha256: string;
}

export interface FastGasSelectorHoldGuardV2 extends Omit<FastGasSelectorHoldGuard, "version"> {
  version: 2;
  trigger: "none" | "enthalpy" | "stock_sonic";
  stock_decision_sha256: string;
  selected_gate_sha256: string;
}

export interface EngineEvidenceArtifact {
  kind: string;
  path: string;
  url?: string | null;
  mime_type: string;
  sha256: string;
  byte_size: number;
  role?: string | null;
  field?: string | null;
  metadata?: Record<string, unknown>;
}

export interface RenderFieldRequest {
  case_slug: string;
  evidence_base: string;
  airfoil_points: [number, number][];
  chord: number;
  speed: number;
  field: ImageFieldName;
  role: "instantaneous" | "mean";
  zoom_chords?: number;
  colormap?: string | null;
  levels?: number;
  vmin?: number | null;
  vmax?: number | null;
  frame_index?: number | null;
  width_px?: number;
  height_px?: number;
  params_hash?: string | null;
  source_mode?: "auto" | "archive";
  remote?: RemoteEvidencePointerPayload;
}

export interface FieldExtentsRequest {
  case_slug: string;
  evidence_base: string;
  airfoil_points: [number, number][];
  chord: number;
  speed: number;
  fields?: ImageFieldName[];
  zoom_chords?: number;
  max_frames?: number | null;
  source_mode?: "auto" | "archive";
  remote?: RemoteEvidencePointerPayload;
}

export interface FieldExtent {
  min: number;
  max: number;
  finite_count: number;
}

export interface FieldExtentsResponse {
  fields: Partial<Record<ImageFieldName, FieldExtent>>;
  window_start?: number | null;
  window_end?: number | null;
}

export interface FieldScaleRequest {
  vmin: number;
  vmax: number;
}

export interface RenderDefaultMediaRequest {
  case_slug: string;
  evidence_base: string;
  airfoil_points: [number, number][];
  chord: number;
  speed: number;
  fields?: ImageFieldName[];
  scales: Partial<Record<ImageFieldName, FieldScaleRequest>>;
  unsteady?: boolean;
  zoom_chords?: number;
  scale_version?: number;
  render_profile_key?: string;
  source_mode?: "auto" | "archive";
  remote?: RemoteEvidencePointerPayload;
}

export interface RenderedDefaultMedia {
  kind: "image" | "video";
  field: ImageFieldName;
  role: "instantaneous" | "mean";
  path: string;
  url: string;
  mime_type: string;
  sha256: string;
  byte_size: number;
}

export interface RenderDefaultMediaResponse {
  images: RenderedDefaultMedia[];
  mean_images: RenderedDefaultMedia[];
  videos: RenderedDefaultMedia[];
  window_start?: number | null;
  window_end?: number | null;
  scale_version: number;
  render_profile_key: string;
}

export interface RenderFieldResponse {
  kind: "image";
  field: ImageFieldName;
  role: "instantaneous" | "mean";
  path: string;
  url: string;
  mime_type: string;
  sha256: string;
  byte_size: number;
  params_hash: string;
}

export interface EngineForceHistory {
  t: number[];
  cl: number[];
  cd: number[];
  cm: number[];
  shedding_freq_hz?: number | null;
  samples?: number | null;
  period_s?: number | null;
  retained_cycles?: number | null;
  window_start?: number | null;
  window_end?: number | null;
  source_start_time?: number | null;
}

export interface Polar {
  speed: number;
  chord: number;
  reynolds: number;
  mach?: number | null;
  points: PolarPoint[];
  attempts?: PolarPoint[];
  rans_precalc_promotion?: RansPrecalcPromotion | null;
}

export interface RansPrecalcPromotion {
  trigger_aoa_deg: number;
  failure_disposition: "hard_solver";
  attempted_aoas: number[];
  intentionally_omitted_aoas: number[];
}

export interface JobResult {
  job_id: string;
  state: JobState;
  polars: Polar[];
  message?: string | null;
  scheduling?: SchedulingMetadata | null;
  /** Capability acknowledged by the worker that produced this result. */
  mesh_recovery_version?: number | null;
  /** Typed terminal failure when execution ended before per-angle attempt
   * evidence existed. Null/absent on non-terminal and legacy results. */
  failure_disposition?: FailureDisposition | null;
  /** Continuation-stage failure policy, emitted only when staging the exact
   * saved source failed before CFD began. */
  continuation_failure_kind?: ContinuationFailureKind | null;
  /** Exact runtime acknowledged by the worker that produced this result. */
  engine?: EngineRuntimeIdentity | null;
  requested_engine?: EngineIdentity | null;
  requested_execution_pool?: string | null;
  execution_pool?: string | null;
  /** Distinct methods that actually produced evidence in this job. */
  method_keys?: string[];
}
