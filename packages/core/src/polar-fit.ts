import type {
  PolarFit,
  PolarFitMetrics,
  PolarFitPoint,
  PolarFitStatus,
  ResultClassificationRegion,
  ResultClassificationState,
  ResultRegime,
} from "./types";
import {
  URANS_BUDGET_STOP_MARKER,
  URANS_CONTINUATION_REQUIRED_MARKER,
} from "./urans-quality";
import { selectedCleanCycleQualityReasons } from "./urans-cycle-policy";
import { parseNoSheddingCertificate } from "./no-shedding-certificate";
import { parseAperiodicMeanCertificate } from "./aperiodic-mean-certificate";

// v2: solver-stalled applies only to non-converged STEADY points; unsteady
// rows are judged on the URANS evidence gate (converged + force history +
// video). Under v1 every unsteady row carried stalled=true from ingest and was
// mislabelled solver-stalled → rejected, so no URANS point could ever be
// accepted and RANS supersession was dead in practice.
// v3 (frame-track): unsteady acceptance ALSO requires, for evidence carrying
// the engine's frame_track payload, stationary=true and periods_retained >=
// FRAME_TRACK_MIN_PERIODS — honest reasons "non-stationary" /
// "insufficient-periods". frameTrack null/absent = legacy pre-contract
// evidence (or steady point) → the v2 gate stands unchanged, so a deploy
// never mass-rejects history.
// frame-track-v3 addendum (2026-07-07): non-physical-coefficients magnitude
// gate added for ALL rows (see NON_PHYSICAL_COEFFICIENT_LIMIT). The version
// string is NOT bumped on purpose: it is a provenance stamp on
// result_classifications rows (polar-cache upsert rewrites every verdict
// column on each refresh) — no code path compares it to trigger
// re-classification, so bumping would change nothing and only fragment the
// stamp history.
// v4 (fidelity ladder, 2026-07-07): the frame-track period gate becomes
// FIDELITY-AWARE (urans_precalc >= 3 retained periods, urans_full >= 5 —
// unknown/legacy fidelity keeps the strict full bar), and oscillating-steady
// rows whose steady_history.mean_stable is literally true are accepted as
// RANS evidence (the not-converged / solver-stalled gates are waived for
// exactly that shape; every other gate still applies). Reasons stay
// rejection-only — the oscillating-averaging note is surfaced through the
// quality-warnings marker the ingest path persists, never through reasons.
// v5 (bounded continuation, 2026-07-11): a wall-budget-stopped or
// continuation-required URANS row is incomplete evidence.  The saved case may
// be resumed, but its partial coefficients must not enter any polar meanwhile.
// v6 (low-angle branch coherence, 2026-07-14): a converged steady-RANS row
// can still be an alternate numerical branch. A narrowly bounded attached
// baseline + discontinuity check routes only the incoherent low-angle run to
// preliminary URANS; it never invents replacement coefficients.
// v7 (certified no-shedding URANS, 2026-08-13): current no-shedding evidence
// remains URANS for numerical provenance, but its strict physical observation
// certificate replaces periodic video/frame/cycle requirements. The shared
// certificate parser fails closed on malformed or contradictory payloads.
// v8 (aperiodic statistical mean): a strict current certificate may replace
// phase-periodic frame/cycle stationarity, but never solved/media/identity or
// finite-coefficient gates.
export const POLAR_CLASSIFIER_VERSION = "fidelity-ladder-v9";

/** A derived-media absence, not an aerodynamic verdict. The point remains
 * rejected until real stored video exists, but it belongs to automatic media
 * remediation / blocked availability rather than human coefficient review. */
export const MISSING_URANS_VIDEO_REASON = "missing-urans-video";
// v6 invalidates fits whose selected RANS evidence may contain an alternate
// low-angle branch that now requires preliminary URANS confirmation.
export const POLAR_FIT_VERSION = "evidence-lowess-v8";

/** Canonical classifier reason for restartable but incomplete URANS evidence. */
export const INCOMPLETE_URANS_INTEGRATION_REASON =
  "incomplete-urans-integration";

/** Exact cross-runtime quality markers embedded in otherwise descriptive
 * warnings.  Surrounding measurements may vary; the pinned marker literals do
 * not. */
export function hasIncompleteUransIntegrationWarning(
  warnings: readonly string[] | null | undefined,
): boolean {
  return Boolean(
    warnings?.some(
      (warning) =>
        warning.includes(URANS_BUDGET_STOP_MARKER) ||
        warning.includes(URANS_CONTINUATION_REQUIRED_MARKER),
    ),
  );
}

/** Physical wall defects apply to either fidelity, including an archived interpretation. */
export const CROSSED_WALL_REASON = "crossed-airfoil-wall-v1" as const;

/** Stable rejection reason for a steady-RANS point whose newest force-output
 * segment contains competing classic and numbered generations. */
export const AMBIGUOUS_RANS_FORCE_GENERATION_REASON =
  "ambiguous-rans-force-generation";

const RANS_FORCE_SEGMENT_START =
  /^(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE]([+-]?[0-9]+))?$/;
const RANS_FORCE_OUTPUT = /^(coefficient|forceCoeffs)(?:_([0-9]+))?\.dat$/;
const RANS_FORCE_MAX_COMPONENT_LENGTH = 64;
// Keep the textual bound below float64 overflow even with the longest
// accepted mantissa component (64 chars), so path parsing cannot throw in a
// downstream numeric reader.
const RANS_FORCE_MAX_EXPONENT = 230;

function parseRansForceSegmentStart(value: string): number | null {
  if (value.length > RANS_FORCE_MAX_COMPONENT_LENGTH) return null;
  const match = RANS_FORCE_SEGMENT_START.exec(value);
  if (!match) return null;
  if (
    match[1] !== undefined &&
    (match[1].length > 4 ||
      Math.abs(Number(match[1])) > RANS_FORCE_MAX_EXPONENT)
  ) {
    return null;
  }
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
}

/**
 * Detects the raw OpenFOAM force-file shape that cannot prove which output
 * generation supplied a steady-RANS point.
 *
 * The case key is the complete path prefix before `postProcessing/forceCoeffs1`.
 * A later numeric segment resolves a competing pair in an earlier
 * continuation; a classic file beside a numbered file in the newest segment
 * remains unresolved. This deliberately reads paths only: iteration counters
 * and hold-certificate end values do not identify the file generation. Both
 * OpenCFD and Foundation filenames are accepted, while malformed paths and
 * non-force artifacts are ignored.
 */
export function hasAmbiguousRansForceGeneration(payload: unknown): boolean {
  if (!isRecord(payload)) return false;

  const artifactLists = [
    payload.evidence_artifacts,
    payload.evidenceArtifacts,
  ].filter((value): value is unknown[] => Array.isArray(value));
  const latestByCase = new Map<
    string,
    {
      start: number;
      startText: string;
      dialect: string;
      classic: boolean;
      numberedGenerations?: Map<string, string>;
      ambiguous: boolean;
    }
  >();

  for (const artifacts of artifactLists) {
    for (const artifact of artifacts) {
      if (!isRecord(artifact)) continue;
      if (
        artifact.kind !== "force_coefficients" &&
        artifact.role !== "force_coefficients"
      ) {
        continue;
      }
      if (
        typeof artifact.path !== "string" ||
        artifact.path.length > 4096 ||
        artifact.path.startsWith("/") ||
        artifact.path.includes("//")
      ) {
        continue;
      }

      const segments = artifact.path.split("/");
      const index = segments.length - 4;
      if (
        index < 0 ||
        segments[index] !== "postProcessing" ||
        segments[index + 1] !== "forceCoeffs1"
      ) {
        continue;
      }
      const startText = segments[index + 2]!;
      const outputName = segments[index + 3]!;
      const start = parseRansForceSegmentStart(startText);
      if (start === null || outputName.length > 128) continue;
      const output = RANS_FORCE_OUTPUT.exec(outputName);
      if (output === null) continue;

      const caseKey = segments.slice(0, index).join("/");
      const dialect = output[1]!;
      const generation = output[2];
      const classic = generation === undefined;
      let latest = latestByCase.get(caseKey);
      if (latest && start < latest.start) continue;
      // Artifact order is arbitrary. A later real continuation replaces
      // every ambiguity at the previous start, including directory aliases.
      if (!latest || start > latest.start) {
        latest = { start, startText, dialect, classic, ambiguous: false };
        latestByCase.set(caseKey, latest);
      } else if (
        latest.startText !== startText ||
        latest.dialect !== dialect ||
        latest.classic !== classic
      ) {
        latest.ambiguous = true;
      }
      if (latest.ambiguous || generation === undefined) continue;
      const key = generation.replace(/^0+(?=\d)/, "");
      latest.numberedGenerations ??= new Map<string, string>();
      const previous = latest.numberedGenerations.get(key);
      if (previous === undefined) latest.numberedGenerations.set(key, generation);
      else if (previous !== generation) latest.ambiguous = true;
    }
  }
  for (const latest of latestByCase.values()) {
    if (latest.ambiguous) return true;
  }
  return false;
}

/** Minimum retained shedding periods for FULL-fidelity URANS acceptance
 *  (frame-track gate). Cross-runtime parity pin: the engine's early-stop
 *  retention (src/airfoilfoam/pipeline.py URANS_STABLE_RETAINED_CYCLES) must
 *  be >= this value, or every early-stopped point would be rejected here by
 *  construction (adversarial review F1/F2, 2026-07-07). Kept exported under
 *  the historical name; fidelity-aware callers read the pair below. */
export const FRAME_TRACK_MIN_PERIODS = 5;
export const FRAME_TRACK_MIN_PERIODS_FULL = FRAME_TRACK_MIN_PERIODS;
/** Precalc tier (fidelity ladder contract 1): the engine records >= 3 periods
 *  on the half-resolution mesh, so acceptance demands >= 3 — the verify queue
 *  re-solves accepted precalc points at full fidelity afterwards. */
export const FRAME_TRACK_MIN_PERIODS_PRECALC = 3;
/** Absorb only floating-point representation noise at an exact period floor.
 * Production has emitted mathematically complete three-period windows as
 * 2.9999999999999987; this epsilon is many orders below one solver sample. */
export const FRAME_TRACK_PERIOD_EPSILON = 1e-9;

/** Shared finite period floor for classification, diagnostics, and continuation
 * progress. Never coerce raw evidence or round the retained measurement. */
export function meetsFrameTrackPeriodMinimum(
  periods: unknown,
  minPeriods: number,
): boolean {
  return (
    typeof periods === "number" &&
    Number.isFinite(periods) &&
    typeof minPeriods === "number" &&
    Number.isFinite(minPeriods) &&
    periods + FRAME_TRACK_PERIOD_EPSILON >= minPeriods
  );
}

/** Minimum retained periods demanded of a frame_track given the row's
 *  fidelity tier. Unknown/legacy/absent fidelity keeps the strict full bar. */
export function frameTrackMinPeriodsFor(
  fidelity: string | null | undefined,
): number {
  return fidelity === "urans_precalc"
    ? FRAME_TRACK_MIN_PERIODS_PRECALC
    : FRAME_TRACK_MIN_PERIODS_FULL;
}

/** Non-physical coefficient magnitude bound (|cl| / |cm| beyond this =
 *  numerically diverged evidence, never real aerodynamics).
 *  Rationale for 5: the highest legitimate section coefficients this database
 *  can produce stay far below it — post-stall flat-plate-like rows peak near
 *  cl ~ 2.5, high-lift sections (e.g. S1223) near cl ~ 2.4, and |cm| for real
 *  airfoils stays under ~1. A 2x+ margin over every physical case keeps false
 *  rejections impossible while catching divergence, which lands orders of
 *  magnitude beyond it (prod job b01a7d46: long-horizon URANS splitting-error
 *  blow-up graded cl mean -79.8 with excursions ±945k). That case happened to
 *  carry other reject reasons; a diverged row with POSITIVE drag and no
 *  frame_track payload would have passed every prior numeric gate — this
 *  bound closes that hole for steady and unsteady rows alike. */
export const NON_PHYSICAL_COEFFICIENT_LIMIT = 5;

/** Raw frame_track jsonb as persisted at ingest (snake_case engine contract
 *  shape). Typed loosely on purpose: the gate reads only the two verdict
 *  fields and FAILS CLOSED on drifted/missing values — a malformed payload
 *  can never be accepted as stationary evidence. */
export interface FrameTrackEvidence {
  stationary?: unknown;
  periods_retained?: unknown;
  [key: string]: unknown;
}

/**
 * Per-cycle clean-tail certificate carried beside (never inside) the strict
 * frame_track contract.  Kept structurally loose here because raw evidence
 * must be retained even if a new engine drifts; the classifier reads a small
 * fail-closed subset while the engine-client parser records exact drift.
 */
export interface UransCycleCertificateEvidence {
  reducer_version?: unknown;
  required_clean_cycles?: unknown;
  terminal_clean_cycles?: unknown;
  selected_cycle_start_index?: unknown;
  certified?: unknown;
  cycles?: unknown;
  [key: string]: unknown;
}

export const URANS_CLEAN_CYCLE_CERTIFICATE_VERSION = "clean-cycle-v3";

/**
 * Proof-only steady RANS final-window contract.  The engine-client performs
 * the full transport parser; core deliberately repeats the small, fail-closed
 * acceptance subset because historical JSON can reach a cache rebuild without
 * passing through a live engine client.
 */
export interface RansHoldChannelEvidence {
  mean?: unknown;
  min_value?: unknown;
  max_value?: unknown;
  peak_to_peak?: unknown;
  relative_spread?: unknown;
  [key: string]: unknown;
}

export interface RansHoldCertificateEvidence {
  reducer_version?: unknown;
  sample_count?: unknown;
  required_sample_count?: unknown;
  start_iteration?: unknown;
  end_iteration?: unknown;
  relative_tolerance?: unknown;
  absolute_floor?: unknown;
  certified?: unknown;
  cl?: RansHoldChannelEvidence;
  cd?: RansHoldChannelEvidence;
  cm?: RansHoldChannelEvidence;
  [key: string]: unknown;
}

export const RANS_HOLD_CERTIFICATE_VERSION = "rans-hold-v1";
export const RANS_HOLD_REQUIRED_SAMPLES = 200;

/**
 * A read-model proof that an accepted coefficient interpretation was reduced
 * from the *current*, generation-pinned evidence archive of this exact
 * attempt.  This is deliberately smaller than the interpretation row: the
 * database join proves selection ownership/current-archive identity while the
 * core classifier merely decides whether it may use the selected coefficients
 * instead of the original engine summary.
 *
 * It is not a client-supplied override.  The only producer is the canonical
 * result read model, after the append-only selection and archive ownership
 * checks have both succeeded.
 */
export interface SelectedArchiveInterpretationEvidence {
  id?: unknown;
  source?: unknown;
  state?: unknown;
  regime?: unknown;
  sourceArchiveId?: unknown;
  inputEvidenceSignature?: unknown;
  [key: string]: unknown;
}

/** Raw steady_history jsonb as persisted at ingest (snake_case engine
 *  contract shape, ladder contract 2). Typed loosely on purpose: the gate
 *  reads only mean_stable and FAILS CLOSED — anything but a literal `true`
 *  never waives the steady convergence gates. */
export interface SteadyHistoryEvidence {
  mean_stable?: unknown;
  note?: unknown;
  [key: string]: unknown;
}

export interface PolarEvidencePoint {
  id?: string | null;
  attemptId?: string | null;
  a: number;
  cl: number | null;
  cd: number | null;
  cm: number | null;
  ld?: number | null;
  status: string;
  source: string;
  regime: ResultRegime | null;
  converged: boolean;
  stalled: boolean;
  unsteady?: boolean;
  error?: string | null;
  /** Structured engine cause for a rejected solve. Legacy evidence may omit it;
   * only a solved/error-free legacy RANS row can then count as a hard failure. */
  failureDisposition?:
    | "none"
    | "hard_solver"
    | "deterministic_mesh"
    | "material_domain"
    | "infrastructure"
    | null;
  finalResidual?: number | null;
  iterations?: number | null;
  firstOrderFallback?: boolean | null;
  /** Exclusion attached to this exact execution by its archived dictionary. */
  steadySchemeExclusion?: string;
  validForPolar?: boolean | null;
  sourceGeometryCompatible?: boolean;
  /** SQL projects this from immutable evidence_artifacts without returning
   * the artifact list. Pure callers may instead provide evidencePayload. */
  ambiguousRansForceGeneration?: boolean | null;
  evidencePayload?: unknown;
  hasForceHistory?: boolean;
  hasVideo?: boolean;
  /** Engine frame_track payload (results.frame_track / attempt evidence
   *  payload). null/undefined = legacy pre-contract evidence or steady point
   *  → frame-track gate not applied. */
  frameTrack?: FrameTrackEvidence | null;
  /** Undefined = pre-clean-cycle legacy attempt; null = a current engine
   * explicitly failed to ship a certificate for a shedding point and must
   * fail closed. */
  uransCycleCertificate?: UransCycleCertificateEvidence | null;
  /** Undefined is a legacy omission, null means the current URANS producer
   * did not certify a non-shedding wake, and a strict valid object proves a
   * physical steady-equivalent observation without periodic media. */
  noSheddingCertificate?: unknown;
  /** Undefined is legacy omission; null means the current producer did not
   * certify a statistically stationary non-periodic mean. */
  aperiodicMeanCertificate?: unknown;
  /** Undefined is pre-hold legacy evidence.  Explicit null is a current
   * steady-RANS producer that could not prove its exact raw final window;
   * that is an ordinary targeted URANS handoff, not a terminal result. */
  ransHoldCertificate?: RansHoldCertificateEvidence | null;
  /** Fidelity ladder tier ('rans' | 'urans_precalc' | 'urans_full';
   *  results.fidelity / attempt evidence payload). null/undefined = legacy
   *  pre-ladder evidence → strict full-fidelity period bar. */
  fidelity?: string | null;
  /** Oscillating-averaged steady solve evidence (results.steady_history /
   *  attempt evidence payload). mean_stable === true accepts the row as RANS
   *  evidence despite converged=false. null/undefined = classic pointwise
   *  convergence or legacy evidence. */
  steadyHistory?: SteadyHistoryEvidence | null;
  /** Engine non-fatal quality diagnostics.  Restartable integration markers
   * are classification evidence, not display-only metadata. */
  qualityWarnings?: string[] | null;
  /**
   * Present only when the result's current canonical selection points at an
   * accepted, generation-pinned archive reduction for the exact current
   * attempt.  In that case the selected interpretation—not a stale engine
   * summary—is the coefficient evidence for this result-level projection.
   */
  selectedArchiveInterpretation?: SelectedArchiveInterpretationEvidence | null;
}

export interface PolarEvidenceClassification {
  evidence: PolarEvidencePoint;
  state: ResultClassificationState;
  region: ResultClassificationRegion;
  confidence: number;
  reasons: string[];
}

export interface ClassifiedPolar {
  classifications: PolarEvidenceClassification[];
  needsUransAoas: number[];
  hardRejectedAoas: number[];
  lowAoaFailure: boolean;
}

function finite(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

const SHA256_HEX = /^[0-9a-f]{64}$/;
const UUID_TEXT =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

/**
 * This is intentionally a narrow, fail-closed proof.  A selected archive
 * interpretation is allowed to supersede stale point payload gates only for
 * a periodic or physically steady-equivalent URANS result reduced from a
 * current immutable archive. Other interpretation types continue through the
 * legacy/raw-evidence path.
 */
export function hasCertifiedSelectedArchiveInterpretation(
  p: PolarEvidencePoint,
): boolean {
  const interpretation = p.selectedArchiveInterpretation;
  return (
    p.regime === "urans" &&
    isRecord(interpretation) &&
    interpretation.source === "archive_backfill" &&
    interpretation.state === "accepted" &&
    (interpretation.regime === "periodic" ||
      interpretation.regime === "steady_equivalent") &&
    typeof interpretation.id === "string" &&
    UUID_TEXT.test(interpretation.id) &&
    typeof interpretation.sourceArchiveId === "string" &&
    UUID_TEXT.test(interpretation.sourceArchiveId) &&
    typeof interpretation.inputEvidenceSignature === "string" &&
    SHA256_HEX.test(interpretation.inputEvidenceSignature)
  );
}

function ldOf(p: PolarEvidencePoint): number | null {
  if (finite(p.ld)) return p.ld;
  if (!finite(p.cl) || !finite(p.cd) || p.cd === 0) return null;
  return p.cl / p.cd;
}

function median(values: number[], fallback: number): number {
  const xs = values
    .filter((x) => Number.isFinite(x) && x > 0)
    .sort((a, b) => a - b);
  if (!xs.length) return fallback;
  const mid = Math.floor(xs.length / 2);
  return xs.length % 2 ? xs[mid] : (xs[mid - 1] + xs[mid]) / 2;
}

function nominalStep(points: PolarEvidencePoint[]): number {
  const xs = [...new Set(points.map((p) => p.a).filter(Number.isFinite))].sort(
    (a, b) => a - b,
  );
  return median(
    xs.slice(1).map((x, i) => x - xs[i]),
    1,
  );
}

interface LinearFit {
  slope: number;
  intercept: number;
  maxResidual: number;
}

function linearFit(points: PolarEvidencePoint[]): LinearFit | null {
  const usable = points.filter((p) => finite(p.a) && finite(p.cl));
  if (usable.length < 2) return null;
  const mx = usable.reduce((sum, p) => sum + p.a, 0) / usable.length;
  const my = usable.reduce((sum, p) => sum + (p.cl ?? 0), 0) / usable.length;
  let num = 0;
  let den = 0;
  for (const p of usable) {
    const dx = p.a - mx;
    num += dx * ((p.cl ?? 0) - my);
    den += dx * dx;
  }
  if (den <= 0) return null;
  const slope = num / den;
  const intercept = my - slope * mx;
  const maxResidual = Math.max(
    ...usable.map((p) => Math.abs((p.cl ?? 0) - (intercept + slope * p.a))),
  );
  return { slope, intercept, maxResidual };
}

/** Oscillating-steady acceptance shape (v4): a STEADY row whose solve settled
 *  into a bounded oscillation and shipped steady_history with a literal
 *  mean_stable === true. Fails closed on anything else (drifted payloads,
 *  unsteady rows, missing history). */
export function isOscillatingSteadyStable(p: PolarEvidencePoint): boolean {
  return (
    !p.unsteady &&
    p.steadyHistory != null &&
    p.steadyHistory.mean_stable === true
  );
}

/** Pointwise evidence gate: every rejection reason derivable from the point
 *  ALONE (no polar-shape context). Empty array = the point would classify
 *  accepted (or needs_urans, which only ever DOWNGRADES an accepted point via
 *  polar-shape heuristics — never resurrects a rejected one). Exported (pure)
 *  so the sweeper's ingest replace-guard can pre-classify an INCOMING payload
 *  with the exact gate the post-ingest classifier applies, instead of a
 *  drift-prone re-implementation. */
export function baseRejectionReasons(p: PolarEvidencePoint): string[] {
  const reasons: string[] = [];
  if (p.sourceGeometryCompatible === false)
    reasons.push("unverified-source-geometry");
  if (p.steadySchemeExclusion === CROSSED_WALL_REASON)
    reasons.push(CROSSED_WALL_REASON);
  else if (isSteadyRansEvidence(p)) {
    if (p.steadySchemeExclusion) reasons.push(p.steadySchemeExclusion);
    else if (p.firstOrderFallback) reasons.push("rans-declared-first-order-fallback");
  }
  if (
    isSteadyRansEvidence(p) &&
    (p.ambiguousRansForceGeneration === true ||
      hasAmbiguousRansForceGeneration(p.evidencePayload))
  ) {
    reasons.push(AMBIGUOUS_RANS_FORCE_GENERATION_REASON);
  }
  // A selected archive interpretation is the current, authenticated
  // coefficient reduction for this exact periodic URANS attempt.  It may
  // supersede stale engine-summary *quality* gates, but never basic result
  // identity, coefficients, source/status, or stored-media obligations.
  const archiveBacked = hasCertifiedSelectedArchiveInterpretation(p);
  if (p.status !== "done" || p.source !== "solved") reasons.push("not-solved");
  if (!finite(p.cl) || !finite(p.cd) || !finite(p.cm))
    reasons.push("missing-coefficients");
  if (finite(p.cd) && p.cd <= 0) reasons.push("non-positive-drag");
  // Diverged-magnitude gate: catches numerically blown-up rows whose drag
  // stayed positive (so non-positive-drag is silent) — steady and unsteady
  // alike. See NON_PHYSICAL_COEFFICIENT_LIMIT for the bound rationale.
  if (
    (finite(p.cl) && Math.abs(p.cl) > NON_PHYSICAL_COEFFICIENT_LIMIT) ||
    (finite(p.cm) && Math.abs(p.cm) > NON_PHYSICAL_COEFFICIENT_LIMIT)
  ) {
    reasons.push("non-physical-coefficients");
  }
  if (p.error) reasons.push("solver-error");
  if (p.failureDisposition === "material_domain")
    reasons.push("material-domain");
  // Oscillating-steady acceptance (v4, ladder contract 2): a steady solve that
  // settled into a bounded oscillation and was mean-averaged over a stable
  // window (steady_history.mean_stable === true) IS valid RANS evidence — the
  // pointwise not-converged / solver-stalled verdicts are waived for exactly
  // that shape. Every other gate (coefficients, magnitude, error) still
  // applies, and the honest note is surfaced via the ingest quality-warning
  // marker, never via reasons (reasons are rejection-only).
  const oscillatingSteady = isOscillatingSteadyStable(p);
  // URANS periodic acceptance is based on the authenticated clean-cycle
  // window, not the old steady-style summary bit.  A re-reduction may prove
  // a usable periodic result despite `converged: false` in the historical
  // attempt payload; only the narrow selected-archive proof can waive it.
  if (p.converged !== true && !oscillatingSteady && !archiveBacked)
    reasons.push("not-converged");
  // `stalled` is the AERODYNAMIC post-stall marker (ingest sets it true for
  // every unsteady point by construction). Solver-stalled is a SOLVER defect:
  // only a non-converged steady point earns it. Unsteady evidence is judged on
  // its own gate below — converged + force history + video (evidence-first
  // honesty; without this split no URANS row could ever classify accepted).
  if (p.stalled && !p.unsteady && !oscillatingSteady)
    reasons.push("solver-stalled");
  // A current steady RANS producer must either provide an exact raw
  // all-channel hold proof or be handed to FAST URANS.  Keep this alongside
  // the pointwise gates rather than inferring proof from display averages.
  reasons.push(...ransHoldCertificateReasons(p));
  if (p.regime === "urans") {
    const noSheddingParse =
      p.noSheddingCertificate === undefined || p.noSheddingCertificate === null
        ? null
        : parseNoSheddingCertificate(p.noSheddingCertificate);
    const certifiedNoShedding =
      p.unsteady === false && noSheddingParse?.ok === true;
    const aperiodicParse =
      p.aperiodicMeanCertificate === undefined ||
      p.aperiodicMeanCertificate === null
        ? null
        : parseAperiodicMeanCertificate(p.aperiodicMeanCertificate);
    const aperiodicCoefficientsMatch =
      aperiodicParse?.ok === true &&
      finite(p.cl) &&
      finite(p.cd) &&
      finite(p.cm) &&
      approximatelyEqual(p.cl, aperiodicParse.value.cl.mean) &&
      approximatelyEqual(p.cd, aperiodicParse.value.cd.mean) &&
      approximatelyEqual(p.cm, aperiodicParse.value.cm.mean);
    const certifiedAperiodic =
      p.unsteady === true &&
      p.fidelity === "urans_precalc" &&
      aperiodicParse?.ok === true &&
      aperiodicCoefficientsMatch;
    if (
      noSheddingParse != null &&
      (!noSheddingParse.ok || p.unsteady !== false)
    ) {
      reasons.push("invalid-no-shedding-certificate");
    }
    if (
      aperiodicParse != null &&
      (!aperiodicParse.ok ||
        p.unsteady !== true ||
        p.fidelity !== "urans_precalc")
    ) {
      reasons.push("invalid-aperiodic-mean-certificate");
    }
    if (aperiodicParse?.ok === true && !aperiodicCoefficientsMatch) {
      reasons.push("aperiodic-mean-coefficient-mismatch");
    }
    // A current accepted archive interpretation is a fresh raw-evidence
    // reduction, not a reinterpretation of the attempt's old summary
    // metadata.  Its exact raw force history has already been authenticated
    // at archive-reduction time, so a stale `quality_warnings`, frame_track,
    // or cycle-certificate payload must not re-reject the selected result.
    // Video remains an independent stored-media obligation: selection never
    // invents a preview artifact and therefore cannot waive that gate.
    if (
      !archiveBacked &&
      !certifiedNoShedding &&
      !certifiedAperiodic &&
      hasIncompleteUransIntegrationWarning(p.qualityWarnings)
    ) {
      reasons.push(INCOMPLETE_URANS_INTEGRATION_REASON);
    }
    if (
      !archiveBacked &&
      !certifiedNoShedding &&
      !certifiedAperiodic &&
      !p.hasForceHistory
    )
      reasons.push("missing-force-history");
    if (certifiedAperiodic && !p.hasForceHistory)
      reasons.push("missing-force-history");
    // A selected steady-equivalent archive proves that the transient wake is
    // physically non-shedding. It owns stored static fields, not a fabricated
    // periodic animation. Periodic URANS still requires its real video.
    const selectedSteadyEquivalent =
      archiveBacked &&
      p.selectedArchiveInterpretation?.regime === "steady_equivalent";
    if (!p.hasVideo && !selectedSteadyEquivalent && !certifiedNoShedding)
      reasons.push(MISSING_URANS_VIDEO_REASON);
    // Frame-track stationarity gate (v3): applies ONLY to evidence whose
    // engine version shipped frame_track (non-null). Reads fail closed — a
    // drifted payload without a literal stationary=true / numeric
    // periods_retained is rejected, never silently accepted.
    // v4: the period bar is fidelity-aware — precalc rows (half-resolution
    // pre-calculation tier) accept at >= 3 retained periods, full/legacy rows
    // keep the strict >= 5 bar.
    if (
      !archiveBacked &&
      !certifiedNoShedding &&
      !certifiedAperiodic &&
      p.frameTrack !== null &&
      p.frameTrack !== undefined
    ) {
      if (p.frameTrack.stationary !== true) reasons.push("non-stationary");
      const periods = p.frameTrack.periods_retained;
      const minPeriods = frameTrackMinPeriodsFor(p.fidelity);
      if (!meetsFrameTrackPeriodMinimum(periods, minPeriods)) {
        reasons.push("insufficient-periods");
      }
    }
    // Clean-cycle v2 gate: a new shedding URANS producer must prove a
    // contiguous terminal clean suffix. `undefined` is preserved as an
    // honest legacy absence so deployment does not silently mass-reject
    // historical attempts; explicit null is a current-contract omission and
    // fails closed. Strict payload-shape validation happens during ingestion,
    // while these checks keep an invalid/uncertified current point out of the
    // legacy canonical projection before a reducer can select it.
    if (
      !archiveBacked &&
      !certifiedNoShedding &&
      !certifiedAperiodic &&
      p.uransCycleCertificate !== undefined
    ) {
      const certificate = p.uransCycleCertificate;
      if (certificate === null) {
        reasons.push("missing-clean-cycle-certificate");
      } else {
        const required = frameTrackMinPeriodsFor(p.fidelity);
        if (
          certificate.reducer_version !== URANS_CLEAN_CYCLE_CERTIFICATE_VERSION
        ) {
          reasons.push("invalid-clean-cycle-certificate");
        }
        if (certificate.certified !== true) {
          reasons.push("uncertified-urans-cycles");
        }
        if (
          certificate.certified === true &&
          certificate.reducer_version === URANS_CLEAN_CYCLE_CERTIFICATE_VERSION
        ) {
          if (
            !(
              typeof certificate.required_clean_cycles === "number" &&
              Number.isInteger(certificate.required_clean_cycles) &&
              certificate.required_clean_cycles === required
            ) ||
            !(
              typeof certificate.terminal_clean_cycles === "number" &&
              Number.isInteger(certificate.terminal_clean_cycles) &&
              certificate.terminal_clean_cycles >= required
            )
          ) {
            reasons.push("insufficient-clean-cycles");
          }
          const cycles = Array.isArray(certificate.cycles)
            ? certificate.cycles
            : [];
          const selected = cycles.filter(
            (cycle) =>
              cycle != null &&
              typeof cycle === "object" &&
              (cycle as { disposition?: unknown }).disposition === "selected",
          );
          const selectedQualityIssues = selected.flatMap((cycle) => {
            const record = cycle as Record<string, unknown>;
            return selectedCleanCycleQualityReasons({
              coefficientSamples: record.coefficient_samples,
              fieldFrames: record.field_frames,
              phaseMaxGap: record.phase_max_gap,
              phaseShiftBins: record.phase_shift_bins,
              cl: {
                shapeError: record.cl_shape_error,
                amplitudeDeviation: record.cl_amplitude_deviation,
                highFrequency: record.cl_high_frequency,
              },
              cd: {
                shapeError: record.cd_shape_error,
                amplitudeDeviation: record.cd_amplitude_deviation,
                highFrequency: record.cd_high_frequency,
              },
              cm: {
                shapeError: record.cm_shape_error,
                amplitudeDeviation: record.cm_amplitude_deviation,
                highFrequency: record.cm_high_frequency,
              },
              reasons: record.reasons,
            });
          });
          if (
            selected.length < required ||
            selectedQualityIssues.some(
              (issue) =>
                issue === "coefficient-samples" || issue === "field-frames",
            )
          ) {
            reasons.push("insufficient-clean-cycle-evidence");
          }
          if (
            selectedQualityIssues.some(
              (issue) =>
                issue !== "coefficient-samples" && issue !== "field-frames",
            )
          ) {
            reasons.push("invalid-clean-cycle-quality");
          }
          // A trustworthy certificate selects exactly one *terminal contiguous
          // suffix*.  Counting isolated "selected" cycles would permit a
          // producer to stitch around a corrupt middle period, defeating the
          // purpose of the clean-tail reducer.  Validate this here as well as
          // at engine-client ingestion: raw historical JSON can bypass the
          // parser, but it must never re-enter a canonical polar projection.
          const selectedStart = certificate.selected_cycle_start_index;
          const normalizedCycles = cycles.map((cycle) => {
            const record =
              cycle != null && typeof cycle === "object"
                ? (cycle as Record<string, unknown>)
                : null;
            return {
              index: record?.index,
              selected: record?.disposition === "selected",
            };
          });
          const startPosition =
            typeof selectedStart === "number" &&
            Number.isInteger(selectedStart) &&
            selectedStart >= 0
              ? normalizedCycles.findIndex(
                  (cycle) => cycle.index === selectedStart,
                )
              : -1;
          const suffixIsValid =
            startPosition >= 0 &&
            normalizedCycles
              .slice(startPosition)
              .every((cycle) => cycle.selected) &&
            normalizedCycles
              .slice(0, startPosition)
              .every((cycle) => !cycle.selected) &&
            normalizedCycles.every(
              (cycle, index) =>
                typeof cycle.index === "number" &&
                Number.isInteger(cycle.index) &&
                (index === 0 ||
                  cycle.index ===
                    (normalizedCycles[index - 1].index as number) + 1),
            ) &&
            selected.length === required;
          if (!suffixIsValid) {
            reasons.push("invalid-clean-cycle-certificate");
          }
        }
      }
    }
  }
  return reasons;
}

function acceptedForShape(c: PolarEvidenceClassification): boolean {
  return (
    c.state === "accepted" &&
    isSteadyRansEvidence(c.evidence) &&
    finite(c.evidence.cl) &&
    finite(c.evidence.cd)
  );
}

/** A no-shedding URANS run is intentionally represented with the physical
 * `rans` regime so downstream media does not fabricate unsteady artifacts.
 * Its fidelity still proves that the solver executed the preliminary/full
 * URANS tier.  It must therefore never be used as a new steady-RANS branch
 * for the shape heuristics, or that completed preliminary evidence is routed
 * back into `needs_urans` and exhausts the recovery ledger. */
function isSteadyRansEvidence(evidence: PolarEvidencePoint): boolean {
  return (
    evidence.regime === "rans" &&
    evidence.fidelity !== "urans_precalc" &&
    evidence.fidelity !== "urans_full"
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function hasExactKeys(
  value: Record<string, unknown>,
  expected: readonly string[],
): boolean {
  return (
    Object.keys(value).length === expected.length &&
    expected.every((key) => Object.hasOwn(value, key))
  );
}

function approximatelyEqual(left: number, right: number): boolean {
  return (
    Math.abs(left - right) <=
    1e-12 * Math.max(1, Math.abs(left), Math.abs(right))
  );
}

function validRansHoldChannel(
  value: unknown,
  absoluteFloor: number,
  relativeTolerance: number,
): boolean {
  if (!isRecord(value)) return false;
  const keys = [
    "mean",
    "min_value",
    "max_value",
    "peak_to_peak",
    "relative_spread",
  ] as const;
  if (!hasExactKeys(value, keys)) return false;
  const mean = value.mean;
  const minimum = value.min_value;
  const maximum = value.max_value;
  const peakToPeak = value.peak_to_peak;
  const relativeSpread = value.relative_spread;
  if (
    !finite(mean) ||
    !finite(minimum) ||
    !finite(maximum) ||
    !finite(peakToPeak) ||
    !finite(relativeSpread) ||
    minimum > mean ||
    mean > maximum ||
    maximum < minimum ||
    peakToPeak < 0 ||
    relativeSpread < 0
  ) {
    return false;
  }
  const expectedPeakToPeak = maximum - minimum;
  const expectedRelativeSpread = peakToPeak / (Math.abs(mean) + absoluteFloor);
  return (
    approximatelyEqual(peakToPeak, expectedPeakToPeak) &&
    approximatelyEqual(relativeSpread, expectedRelativeSpread) &&
    relativeSpread <= relativeTolerance
  );
}

/**
 * `undefined` is deliberately compatible legacy evidence.  A current engine
 * sends either a complete proof object or explicit `null`; that distinction
 * lets us keep historical results visible while routing current unproven RANS
 * to the normal, targeted FAST-URANS ladder.
 */
function ransHoldCertificateReasons(p: PolarEvidencePoint): string[] {
  if (!isSteadyRansEvidence(p) || p.ransHoldCertificate === undefined)
    return [];
  if (p.ransHoldCertificate === null) return ["missing-rans-hold-certificate"];

  const certificate = p.ransHoldCertificate;
  if (!isRecord(certificate)) return ["invalid-rans-hold-certificate"];
  const keys = [
    "reducer_version",
    "sample_count",
    "required_sample_count",
    "start_iteration",
    "end_iteration",
    "relative_tolerance",
    "absolute_floor",
    "certified",
    "cl",
    "cd",
    "cm",
  ] as const;
  if (!hasExactKeys(certificate, keys))
    return ["invalid-rans-hold-certificate"];
  const sampleCount = certificate.sample_count;
  const requiredSampleCount = certificate.required_sample_count;
  const startIteration = certificate.start_iteration;
  const endIteration = certificate.end_iteration;
  const relativeTolerance = certificate.relative_tolerance;
  const absoluteFloor = certificate.absolute_floor;
  const integer = (value: unknown): value is number =>
    finite(value) && Number.isInteger(value);
  if (
    certificate.reducer_version !== RANS_HOLD_CERTIFICATE_VERSION ||
    certificate.certified !== true ||
    !integer(sampleCount) ||
    !integer(requiredSampleCount) ||
    sampleCount !== RANS_HOLD_REQUIRED_SAMPLES ||
    requiredSampleCount !== RANS_HOLD_REQUIRED_SAMPLES ||
    !integer(startIteration) ||
    startIteration < 0 ||
    !integer(endIteration) ||
    endIteration < startIteration ||
    endIteration - startIteration + 1 !== sampleCount ||
    !finite(relativeTolerance) ||
    relativeTolerance <= 0 ||
    !finite(absoluteFloor) ||
    absoluteFloor <= 0 ||
    !validRansHoldChannel(certificate.cl, absoluteFloor, relativeTolerance) ||
    !validRansHoldChannel(certificate.cd, absoluteFloor, relativeTolerance) ||
    !validRansHoldChannel(certificate.cm, absoluteFloor, relativeTolerance)
  ) {
    return ["invalid-rans-hold-certificate"];
  }
  // The certificate is evidence for this exact result, not merely a stable
  // shape that another set of displayed coefficients may borrow.  Bind every
  // projected RANS coefficient to the raw 200-sample window mean before the
  // classifier permits it into a polar.
  if (
    !finite(p.cl) ||
    !finite(p.cd) ||
    !finite(p.cm) ||
    !approximatelyEqual(p.cl, certificate.cl!.mean as number) ||
    !approximatelyEqual(p.cd, certificate.cd!.mean as number) ||
    !approximatelyEqual(p.cm, certificate.cm!.mean as number)
  ) {
    return ["rans-hold-coefficient-mismatch"];
  }
  return [];
}

export interface AutomaticRansPrecalcHandoffEvidence {
  classificationState: string;
  failureDisposition?: string | null;
  status: string;
  source: string;
  error?: string | null;
}

/** Whether exact steady-RANS evidence belongs on the normal automatic
 * RANS -> fast-URANS path.
 *
 * Modern engine evidence is decided by the structured failure disposition:
 * `hard_solver` is physical aerodynamic/numerical evidence, while mesh and
 * infrastructure dispositions remain on their versioned repair paths. A
 * `needs_urans` verdict is already a physical polar-shape handoff. For
 * pre-contract rows with no disposition, completed + solved + error-free
 * provenance is the only admissible fallback; classifier reason strings do
 * not define whether a physical solve happened. */
export function isAutomaticRansPrecalcHandoffEvidence(
  evidence: AutomaticRansPrecalcHandoffEvidence,
): boolean {
  if (
    evidence.failureDisposition === "deterministic_mesh" ||
    evidence.failureDisposition === "material_domain" ||
    evidence.failureDisposition === "infrastructure"
  ) {
    return false;
  }
  if (evidence.classificationState === "needs_urans") return true;
  if (evidence.classificationState !== "rejected") return false;
  if (evidence.failureDisposition === "hard_solver") return true;
  if (evidence.failureDisposition != null) return false;
  return (
    evidence.status === "done" &&
    evidence.source === "solved" &&
    (evidence.error == null || evidence.error.trim() === "")
  );
}

export function isHardRansFailureEvidence(
  evidence: PolarEvidencePoint,
): boolean {
  if (!isSteadyRansEvidence(evidence)) return false;
  return isAutomaticRansPrecalcHandoffEvidence({
    classificationState: "rejected",
    failureDisposition: evidence.failureDisposition,
    status: evidence.status,
    source: evidence.source,
    error: evidence.error,
  });
}

export interface PolarEvidenceClassifierOptions {
  /**
   * The alternate-low-angle branch check requires a single marched solver
   * lane. It is enabled for immutable attempt groups by default. Callers that
   * intentionally assemble selected evidence from several jobs must rely on
   * the selected-attempt downgrade instead of treating that composite as one
   * physical march.
   */
  detectLowAngleAttachedBranch?: boolean;
}

/**
 * Detect an alternate steady-RANS branch at the negative attached-flow end of
 * a polar. A normal post-stall signal is not enough: the candidate run has to
 * disagree strongly with a stable 0..5° attached baseline AND reconnect to a
 * coherent neighboring point through a large opposite-direction jump. This
 * catches a cold-start/warm-march branch switch without assuming symmetry or
 * turning an ordinary negative-angle failure into a whole-polar promotion.
 */
function markLowAngleAttachedBranchDiscontinuities(
  classifications: PolarEvidenceClassification[],
  nominalAoaStep: number,
): void {
  const acceptedRans = classifications
    .filter(acceptedForShape)
    .map((c) => c.evidence)
    .sort((a, b) => a.a - b.a);
  const baseline = acceptedRans.filter((p) => p.a >= 0 && p.a <= 5);
  if (baseline.length < 4) return;

  const fit = linearFit(baseline);
  // A noisy/nonlinear baseline must never become a speculative classifier for
  // the other side of the polar. These values are deliberately much tighter
  // than the observed A18 discontinuity (0.83..0.94 Cl residual, 0.41..0.83
  // Cl/deg slope mismatch), leaving a substantial false-positive margin.
  if (!fit || fit.slope < 0.03 || fit.maxResidual > 0.06) return;

  const residualFloor = Math.max(0.25, fit.maxResidual * 5);
  const candidateResiduals = new Map<PolarEvidencePoint, number>();
  for (const point of acceptedRans) {
    if (point.a < -6 || point.a >= 0 || !finite(point.cl)) continue;
    const predicted = fit.intercept + fit.slope * point.a;
    const residual = point.cl - predicted;
    if (Math.abs(predicted) >= 0.15 && Math.abs(residual) >= residualFloor) {
      candidateResiduals.set(point, residual);
    }
  }
  if (!candidateResiduals.size) return;

  const maximumAdjacentGap = Math.max(1, nominalAoaStep) * 2.5 + 1e-9;
  const slopeMismatchFloor = Math.max(0.25, fit.slope * 3);
  const marked = new Set<PolarEvidencePoint>();

  for (
    let rightmostIndex = 0;
    rightmostIndex < acceptedRans.length - 1;
    rightmostIndex += 1
  ) {
    const rightmost = acceptedRans[rightmostIndex]!;
    const residual = candidateResiduals.get(rightmost);
    if (residual === undefined) continue;
    const next = acceptedRans[rightmostIndex + 1]!;
    // A run is only anomalous when it reconnects to a coherent attached point
    // nearby. This permits one rejected/missing 1° point (A18 Re102 −3°)
    // without treating arbitrary isolated samples as a branch.
    if (candidateResiduals.has(next) || rightmost.a >= 0 || next.a > 0) {
      continue;
    }
    const da = next.a - rightmost.a;
    if (da <= 0 || da > maximumAdjacentGap) continue;
    const localSlope = ((next.cl ?? 0) - (rightmost.cl ?? 0)) / da;
    if (fit.slope - localSlope < slopeMismatchFloor) continue;

    const residualSign = Math.sign(residual);
    let firstIndex = rightmostIndex;
    while (firstIndex > 0) {
      const previous = acceptedRans[firstIndex - 1]!;
      const previousResidual = candidateResiduals.get(previous);
      const gap = acceptedRans[firstIndex]!.a - previous.a;
      if (
        previousResidual === undefined ||
        Math.sign(previousResidual) !== residualSign ||
        gap > maximumAdjacentGap
      ) {
        break;
      }
      firstIndex -= 1;
    }
    for (let index = firstIndex; index <= rightmostIndex; index += 1) {
      marked.add(acceptedRans[index]!);
    }
  }

  for (const point of marked) {
    const target = classifications.find((c) => c.evidence === point);
    if (!target) continue;
    target.state = "needs_urans";
    target.region = "unknown";
    target.confidence = 0.95;
    target.reasons = [
      "low-aoa-attached-branch-discontinuity",
      "attached-baseline-residual",
    ];
  }
}

export function classifyPolarEvidence(
  points: PolarEvidencePoint[],
  options: PolarEvidenceClassifierOptions = {},
): ClassifiedPolar {
  const ordered = [...points].sort((a, b) => a.a - b.a);
  const classifications: PolarEvidenceClassification[] = ordered.map(
    (evidence) => {
      const reasons = baseRejectionReasons(evidence);
      const ransHoldReasons = ransHoldCertificateReasons(evidence);
      // An unavailable or malformed proof on an otherwise solved current RANS
      // point is a normal fidelity handoff, not a terminal solver failure.
      // Keeping it targeted prevents a proof-policy change from falsely
      // triggering whole-polar low-AoA promotion.
      const onlyRansHoldProofIsMissing =
        ransHoldReasons.length > 0 &&
        reasons.length === ransHoldReasons.length &&
        reasons.every((reason) => ransHoldReasons.includes(reason));
      const state: ResultClassificationState = onlyRansHoldProofIsMissing
        ? "needs_urans"
        : reasons.length
          ? "rejected"
          : "accepted";
      return {
        evidence,
        state,
        region: state === "accepted" ? "attached" : "unknown",
        confidence:
          state === "accepted" ? 0.9 : onlyRansHoldProofIsMissing ? 0.98 : 1,
        reasons,
      };
    },
  );

  const initialAcceptedRans = classifications
    .filter(acceptedForShape)
    .map((c) => c.evidence);
  const initialStep = nominalStep(initialAcceptedRans);
  const lowAoaFailure = classifications.some(
    (c) =>
      isSteadyRansEvidence(c.evidence) &&
      c.evidence.a >= 0 &&
      c.evidence.a <= 5 &&
      c.state === "rejected" &&
      isHardRansFailureEvidence(c.evidence),
  );
  if (lowAoaFailure) {
    for (const c of classifications) {
      if (isSteadyRansEvidence(c.evidence) && c.state === "accepted") {
        c.state = "needs_urans";
        c.region = "unknown";
        c.confidence = 0.9;
        c.reasons = ["low-aoa-rans-failure"];
      }
    }
  }

  if (!lowAoaFailure && options.detectLowAngleAttachedBranch !== false) {
    markLowAngleAttachedBranchDiscontinuities(classifications, initialStep);
  }

  // Low-angle branch candidates must not remain input to the independent
  // post-stall heuristic. Recompute after all attached-flow downgrades.
  const acceptedRans = classifications
    .filter(acceptedForShape)
    .map((c) => c.evidence);
  const step = nominalStep(acceptedRans);
  if (!lowAoaFailure && acceptedRans.length >= 5) {
    const baseline = acceptedRans.filter((p) => p.a >= 0 && p.a <= 5);
    const fallback = acceptedRans.filter((p) => p.a >= -4 && p.a <= 6);
    const fit = linearFit(baseline.length >= 3 ? baseline : fallback);
    const slope = fit?.slope ?? null;
    if (slope !== null && slope > 0.005) {
      let peak = acceptedRans[0];
      for (const p of acceptedRans) {
        if ((p.cl ?? -Infinity) > (peak.cl ?? -Infinity)) peak = p;
      }
      const postStallStart = peak.a + Math.max(step * 1.5, 1.5);
      let runningClMax = -Infinity;
      let runningLdMax = -Infinity;
      let runningCdMin = Infinity;
      let prev: PolarEvidencePoint | null = null;

      for (const p of acceptedRans) {
        const cl = p.cl ?? 0;
        const cd = p.cd ?? 0;
        const ld = ldOf(p) ?? 0;
        const previousClMax = runningClMax;
        const previousLdMax = runningLdMax;
        const previousCdMin = runningCdMin;
        runningClMax = Math.max(runningClMax, cl);
        runningLdMax = Math.max(runningLdMax, ld);
        runningCdMin = Math.min(runningCdMin, cd);

        if (!prev || p.a < postStallStart) {
          prev = p;
          continue;
        }
        const da = Math.max(Math.abs(p.a - prev.a), step);
        const localSlope = (cl - (prev.cl ?? cl)) / da;
        const reasons: string[] = [];
        if (localSlope < slope * 0.35) reasons.push("lift-slope-collapse");
        if (
          Number.isFinite(previousClMax) &&
          previousClMax > 0 &&
          (previousClMax - cl) / previousClMax > 0.05
        ) {
          reasons.push("lift-drop-from-running-max");
        }
        if (
          Number.isFinite(previousCdMin) &&
          previousCdMin > 0 &&
          cd / previousCdMin > 1.75
        ) {
          reasons.push("drag-acceleration");
        }
        if (
          Number.isFinite(previousLdMax) &&
          previousLdMax > 0 &&
          ld / previousLdMax < 0.78
        ) {
          reasons.push("ld-collapse");
        }
        if (
          finite(p.iterations) &&
          p.iterations > 0 &&
          finite(p.finalResidual) &&
          p.finalResidual > 1e-4
        ) {
          reasons.push("weak-steady-convergence");
        }

        if (reasons.length >= 2) {
          const target = classifications.find((c) => c.evidence === p);
          if (target) {
            target.state = "needs_urans";
            target.region = "post_stall";
            target.confidence = Math.min(0.95, 0.58 + reasons.length * 0.1);
            target.reasons = reasons;
          }
        } else if (p.a > peak.a) {
          const target = classifications.find((c) => c.evidence === p);
          if (target) target.region = "near_stall";
        }
        prev = p;
      }
    }
  }

  const needsUransAoas = classifications
    .filter((c) => c.state === "needs_urans")
    .map((c) => c.evidence.a)
    .sort((a, b) => a - b);
  const hardRejectedAoas = classifications
    .filter((c) => c.state === "rejected")
    .map((c) => c.evidence.a)
    .sort((a, b) => a - b);

  return { classifications, needsUransAoas, hardRejectedAoas, lowAoaFailure };
}

interface FitInput {
  a: number;
  cl: number;
  cd: number;
  cm: number;
  state: ResultClassificationState;
  regime: ResultRegime | null;
}

function weightFor(p: FitInput): number {
  if (p.state === "needs_urans") return 0.45;
  if (p.regime === "urans") return 1.4;
  return 1;
}

function solve3(a: number[][], b: number[]): [number, number, number] | null {
  const m = a.map((row, i) => [...row, b[i]]);
  for (let col = 0; col < 3; col++) {
    let pivot = col;
    for (let r = col + 1; r < 3; r++) {
      if (Math.abs(m[r][col]) > Math.abs(m[pivot][col])) pivot = r;
    }
    if (Math.abs(m[pivot][col]) < 1e-12) return null;
    [m[col], m[pivot]] = [m[pivot], m[col]];
    const scale = m[col][col];
    for (let c = col; c < 4; c++) m[col][c] /= scale;
    for (let r = 0; r < 3; r++) {
      if (r === col) continue;
      const factor = m[r][col];
      for (let c = col; c < 4; c++) m[r][c] -= factor * m[col][c];
    }
  }
  return [m[0][3], m[1][3], m[2][3]];
}

function localQuadratic(
  points: FitInput[],
  x: number,
  key: "cl" | "cd" | "cm",
  span: number,
): number {
  const normal = [
    [0, 0, 0],
    [0, 0, 0],
    [0, 0, 0],
  ];
  const rhs = [0, 0, 0];
  let totalWeight = 0;
  let weightedAverage = 0;
  for (const p of points) {
    const dx = p.a - x;
    const distanceWeight = Math.exp(-0.5 * (dx / span) ** 2);
    const w = distanceWeight * weightFor(p);
    const basis = [1, dx, dx * dx];
    const y = p[key];
    totalWeight += w;
    weightedAverage += w * y;
    for (let r = 0; r < 3; r++) {
      rhs[r] += w * basis[r] * y;
      for (let c = 0; c < 3; c++) normal[r][c] += w * basis[r] * basis[c];
    }
  }
  const solved = solve3(normal, rhs);
  return solved ? solved[0] : weightedAverage / Math.max(totalWeight, 1e-9);
}

function interpolateAtClZero(
  points: PolarFitPoint[],
  key: "cd" | "cm",
): number {
  for (let i = 1; i < points.length; i++) {
    const a = points[i - 1];
    const b = points[i];
    if (a.cl === 0) return a[key];
    if ((a.cl < 0 && b.cl > 0) || (a.cl > 0 && b.cl < 0) || b.cl === 0) {
      const t = (0 - a.cl) / (b.cl - a.cl || 1);
      return a[key] + t * (b[key] - a[key]);
    }
  }
  return (
    [...points].sort((a, b) => Math.abs(a.cl) - Math.abs(b.cl))[0]?.[key] ?? 0
  );
}

interface FineTargetContext {
  evaluate: (a: number, key: "cl" | "cd" | "cm") => number;
  stepDeg: number;
  minA: number;
  maxA: number;
}

const roundCenti = (x: number): number => Number(x.toFixed(2));

function goldenSectionMax(
  f: (x: number) => number,
  lo: number,
  hi: number,
): number {
  const invPhi = (Math.sqrt(5) - 1) / 2;
  let a = lo;
  let b = hi;
  let c = b - invPhi * (b - a);
  let d = a + invPhi * (b - a);
  let fc = f(c);
  let fd = f(d);
  while (b - a > 1e-5) {
    if (fc > fd) {
      b = d;
      d = c;
      fd = fc;
      c = b - invPhi * (b - a);
      fc = f(c);
    } else {
      a = c;
      c = d;
      fc = fd;
      d = a + invPhi * (b - a);
      fd = f(d);
    }
  }
  return (a + b) / 2;
}

function bisectRoot(f: (x: number) => number, lo: number, hi: number): number {
  let a = lo;
  let b = hi;
  let fa = f(a);
  if (fa === 0) return a;
  for (let i = 0; i < 80 && b - a > 1e-7; i++) {
    const mid = (a + b) / 2;
    const fm = f(mid);
    if (fm === 0) return mid;
    if ((fa < 0 && fm < 0) || (fa > 0 && fm > 0)) {
      a = mid;
      fa = fm;
    } else {
      b = mid;
    }
  }
  return (a + b) / 2;
}

function fitMetrics(
  points: PolarFitPoint[],
  fine: FineTargetContext,
): PolarFitMetrics | null {
  if (points.length < 3) return null;
  const finitePoints = points.filter(
    (p) => finite(p.cl) && finite(p.cd) && finite(p.cm) && finite(p.ld),
  );
  if (finitePoints.length < 3) return null;
  const byLd = [...finitePoints].sort((a, b) => b.ld - a.ld)[0];
  const byCl = [...finitePoints].sort((a, b) => b.cl - a.cl)[0];
  const byCd = [...finitePoints].sort((a, b) => a.cd - b.cd)[0];

  // Fine targets (spec §8): golden-section argmax of the LOWESS-evaluated L/D
  // bracketed ±1 sample step around the coarse-grid argmax, and the Cl root in
  // the sample interval bracketing the coarse Cl = 0 crossing.
  const alphaLdmaxFine = roundCenti(
    goldenSectionMax(
      (a) => fine.evaluate(a, "cl") / fine.evaluate(a, "cd"),
      Math.max(fine.minA, byLd.a - fine.stepDeg),
      Math.min(fine.maxA, byLd.a + fine.stepDeg),
    ),
  );
  // Cl_max fine target (third refinement objective): same golden-section
  // argmax bracket as L/D, applied to the LOWESS-evaluated Cl around the
  // coarse Cl argmax. Null when the coarse argmax sits on an evidence-range
  // boundary — the lift curve is still rising (or falling) at the edge, so no
  // interior maximum is bracketed and predicting one would be invention.
  let alphaClmaxFine: number | null = null;
  const clArgmaxIdx = finitePoints.reduce(
    (best, p, i) => (p.cl > finitePoints[best].cl ? i : best),
    0,
  );
  if (clArgmaxIdx > 0 && clArgmaxIdx < finitePoints.length - 1) {
    alphaClmaxFine = roundCenti(
      goldenSectionMax(
        (a) => fine.evaluate(a, "cl"),
        Math.max(fine.minA, byCl.a - fine.stepDeg),
        Math.min(fine.maxA, byCl.a + fine.stepDeg),
      ),
    );
  }

  let alphaClZeroFine: number | null = null;
  for (let i = 1; i < finitePoints.length; i++) {
    const a = finitePoints[i - 1];
    const b = finitePoints[i];
    if (a.cl === 0) {
      alphaClZeroFine = roundCenti(a.a);
      break;
    }
    if (b.cl === 0) {
      alphaClZeroFine = roundCenti(b.a);
      break;
    }
    if ((a.cl < 0 && b.cl > 0) || (a.cl > 0 && b.cl < 0)) {
      alphaClZeroFine = roundCenti(
        bisectRoot((x) => fine.evaluate(x, "cl"), a.a, b.a),
      );
      break;
    }
  }

  return {
    ldmax: byLd.ld,
    aLd: byLd.a,
    cdmin: byCd.cd,
    clCd: byCd.cl,
    cd0: interpolateAtClZero(finitePoints, "cd"),
    clmax: byCl.cl,
    aStall: byCl.a,
    cm0: interpolateAtClZero(finitePoints, "cm"),
    alphaLdmaxFine,
    alphaClZeroFine,
    alphaClmaxFine,
  };
}

export function buildPolarFit(
  classifications: PolarEvidenceClassification[],
): PolarFit {
  const fitInputs = classifications
    .filter((c) => c.state === "accepted" || c.state === "needs_urans")
    .filter(
      (c) =>
        finite(c.evidence.cl) &&
        finite(c.evidence.cd) &&
        finite(c.evidence.cm) &&
        (c.evidence.cd ?? 0) > 0,
    )
    .map<FitInput>((c) => ({
      a: c.evidence.a,
      cl: c.evidence.cl ?? 0,
      cd: c.evidence.cd ?? 0,
      cm: c.evidence.cm ?? 0,
      state: c.state,
      regime: c.evidence.regime,
    }))
    .sort((a, b) => a.a - b.a);
  const acceptedPointCount = classifications.filter(
    (c) => c.state === "accepted",
  ).length;
  const provisionalPointCount = classifications.filter(
    (c) => c.state === "needs_urans",
  ).length;
  const rejectedPointCount = classifications.filter(
    (c) => c.state === "rejected" || c.state === "superseded_by_urans",
  ).length;

  if (fitInputs.length < 3) {
    return {
      status: "insufficient",
      confidence: 0,
      metrics: null,
      points: [],
      acceptedPointCount,
      provisionalPointCount,
      rejectedPointCount,
    };
  }

  const step = Math.min(
    0.5,
    nominalStep(
      fitInputs.map((p) => ({
        ...p,
        status: "done",
        source: "solved",
        converged: true,
        stalled: false,
      })),
    ),
  );
  const minA = fitInputs[0].a;
  const maxA = fitInputs[fitInputs.length - 1].a;
  const span = Math.max(step * 6, 2.5);
  const evaluate = (a: number, key: "cl" | "cd" | "cm"): number => {
    const value = localQuadratic(fitInputs, a, key, span);
    return key === "cd" ? Math.max(1e-6, value) : value;
  };
  const samples: PolarFitPoint[] = [];
  for (let a = minA; a <= maxA + step * 0.5; a += step) {
    const cl = evaluate(a, "cl");
    const cd = evaluate(a, "cd");
    const cm = evaluate(a, "cm");
    samples.push({ a: Number(a.toFixed(4)), cl, cd, cm, ld: cl / cd });
  }
  const status: PolarFitStatus =
    provisionalPointCount > 0 ? "provisional" : "final";
  const confidenceBase = Math.min(0.98, 0.45 + fitInputs.length * 0.035);
  return {
    status,
    confidence:
      status === "provisional"
        ? Math.min(confidenceBase, 0.74)
        : confidenceBase,
    metrics: fitMetrics(samples, { evaluate, stepDeg: step, minA, maxA }),
    points: samples,
    acceptedPointCount,
    provisionalPointCount,
    rejectedPointCount,
  };
}
