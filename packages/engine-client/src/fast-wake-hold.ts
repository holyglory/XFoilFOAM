import { isFastGasSelectorRequestV1, usesFastGasSelector, isFastRhoTailRequestV1, usesFastRhoTail } from "./fast-rho-tail";
import { isFastWakeRequestV1, usesFastWake } from "./fast-wake";
import type { ProgressiveExecutionScope } from "./progressive-execution";
import { parseRansHoldCertificate } from "./rans-hold-certificate";
import type { EngineEvidenceArtifact, PolarPoint, PolarRequest } from "./types";

const guardKeys = [
  "version", "start_iteration", "end_iteration", "sample_count",
  "k_bound_iterations", "omega_bound_iterations", "pressure_limited_iterations",
  "log_sha256", "coefficient_sha256",
] as const;
const digest = (value: unknown) =>
  typeof value === "string" && value.length === 64 && /^[0-9a-f]{64}$/.test(value);

function isMember(entry: EngineEvidenceArtifact, role: string) {
  return entry.role === role && entry.kind === role && digest(entry.sha256) &&
    Number.isSafeInteger(entry.byte_size) && entry.byte_size > 0;
}

/** Match the single marched a0 case. A native stop writes segment 0. Each
 * continuation starts at the preceding stop and writes exactly 200 steps.
 * The guard names the last segment, never an earlier matching history. */
export function hasFastWakeHoldProof(value: unknown): boolean {
  return hasHoldProof(value, "wake");
}

export function hasFastRhoTailHoldProof(value: unknown): boolean {
  return hasGasHold(value, "rho") && hasGasProjection(value as PolarPoint, "rho");
}

// These are the selected attempt's inputs, never the displaced stock tree.
// The engine recomputes Mach from those bytes before issuing its signed hold.
export const GAS_PROJECTION_FIELDS = [
  "U.freestream", "U.potential", "U.applied", "original/0/T", "original/0/p",
  "original/constant/thermophysicalProperties",
] as const;
export const GAS_STOCK_PASS = "stock-subsonic-v1.json";
export const GAS_TAIL_PASS = "rho-tail-subsonic-v1.json";
export const GAS_REPLACED_STOCK = "openfoam/fast_gas_selector/stock/pressure-initialization.json";

function hasGasProjection(point: PolarPoint, branch: "rho" | "stock" | "segmented") {
  const artifacts = point.evidence_artifacts!;
  const root = "a0/evidence/openfoam/pressure_initialization/";
  const selected = artifacts.filter(a => a.path.startsWith(root));
  const attempt = selected[0]?.path.split("/")[5];
  if (!attempt || !/^attempt-[0-9a-f]{32}$/.test(attempt)) return false;
  const prefix = `${root}${point.case_slug}/${attempt}/`;
  if (!selected.every(a => a.path.startsWith(prefix))) return false;
  const one = (path: string, role: "dictionary" | "quality_evidence" | "log") => {
    const matches = artifacts.filter(a => a.path === path);
    const [entry] = matches;
    return matches.length === 1 && entry.role === role && digest(entry.sha256) &&
      entry.kind === (role === "quality_evidence" ? "field_data" : role) &&
      Number.isSafeInteger(entry.byte_size) && entry.byte_size > 0;
  };
  const receipts = [prefix + GAS_STOCK_PASS, prefix + GAS_TAIL_PASS, "a0/evidence/" + GAS_REPLACED_STOCK,
    prefix + "stock-sonic-refusal-v1.json", prefix + "rho-tail-sonic-refusal-v1.json"];
  const expected = branch === "segmented" ? "a0/evidence/" + GAS_REPLACED_STOCK :
    prefix + (branch === "stock" ? GAS_STOCK_PASS : GAS_TAIL_PASS);
  return GAS_PROJECTION_FIELDS.every(name => one(prefix + name, "dictionary")) &&
    one(prefix + "log.potentialFoam", "log") && one(prefix + "pressure-initialization.json", "quality_evidence") &&
    one(expected, "quality_evidence") && !artifacts.some(a => a.path !== expected && receipts.includes(a.path));
}

export function hasFastGasSelectorHoldProof(value: unknown): boolean {
  if (!hasGasHold(value, "gas")) return false;
  const point = value as PolarPoint;
  const guard = point.fast_gas_selector_hold_guard!;
  const selection = point.evidence_artifacts!.filter(entry =>
    entry.path === "a0/evidence/openfoam/fast_gas_selector/selection.json");
  return (guard.selected === "stock" || guard.selected === "segmented") && digest(guard.selection_sha256) &&
    selection.length === 1 && selection[0].kind === "field_data" && selection[0].role === "quality_evidence" &&
    selection[0].sha256 === guard.selection_sha256 &&
    Number.isSafeInteger(selection[0].byte_size) && selection[0].byte_size > 0 &&
    hasGasProjection(point, guard.selected);
}

function hasGasHold(value: unknown, pilot: "rho" | "gas") {
  if (!hasHoldProof(value, pilot)) return false;
  const point = value as PolarPoint;
  const budget = point.solver_budget;
  const numerical = point.evidence_artifacts!.filter(entry =>
    entry.path === "a0/evidence/openfoam/constant/numericalExecution.json");
  return numerical.length === 1 && isMember(numerical[0], "dictionary") &&
    budget?.version === 1 && budget.scope === "physical_case_v1" && budget.limit_seconds === 900 &&
    budget.exhausted === false && typeof point.solver_active_seconds === "number" &&
    point.solver_active_seconds > 0 && point.solver_active_seconds < 900;
}

const guards = {
  wake: "fast_wake_hold_guard", rho: "fast_rho_tail_hold_guard", gas: "fast_gas_selector_hold_guard",
} as const;

// Only a single matching family may attest to a final window.
function hasHoldProof(value: unknown, pilot: keyof typeof guards): boolean {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const point = value as PolarPoint;
  if (Object.values(guards).some(key => key !== guards[pilot] && Object.hasOwn(point,key))) return false;
  const guard = point[guards[pilot]];
  const keys = pilot === "gas" ? [...guardKeys, "selected", "selection_sha256"] : guardKeys;
  if (!guard || typeof guard !== "object" || Array.isArray(guard) ||
      Object.keys(guard).length !== keys.length || !keys.every(key => Object.hasOwn(guard, key)) ||
      guard.version !== 1 || guard.sample_count !== 200 || guard.k_bound_iterations !== 0 ||
      guard.omega_bound_iterations !== 0 || guard.pressure_limited_iterations !== 0 ||
      !Number.isSafeInteger(guard.start_iteration) || guard.start_iteration < 1 ||
      !Number.isSafeInteger(guard.end_iteration) || guard.end_iteration > (pilot === "wake" ? 1500 : 2300) ||
      guard.end_iteration - guard.start_iteration + 1 !== guard.sample_count ||
      !digest(guard.log_sha256) || !digest(guard.coefficient_sha256) ||
      point.iterations !== guard.end_iteration || point.first_order_fallback !== false ||
      point.converged !== true || point.unsteady !== false || point.error != null ||
      point.failure_disposition !== "none" || point.fidelity !== "rans" ||
      point.method_key !== "openfoam.rans" || !(typeof point.cd === "number" && point.cd > 0)) return false;
  const parsed = parseRansHoldCertificate(point.rans_hold_certificate);
  if (!parsed.ok) return false;
  const hold = parsed.value;
  if (hold.sample_count !== guard.sample_count || hold.required_sample_count !== guard.sample_count ||
      hold.start_iteration !== guard.start_iteration || hold.end_iteration !== guard.end_iteration ||
      hold.relative_tolerance !== 0.0025 || hold.absolute_floor !== 0.001 ||
      hold.cl.mean !== point.cl || hold.cd.mean !== point.cd || hold.cm.mean !== point.cm) return false;

  const slug = point.case_slug;
  if (typeof slug !== "string" || !slug || slug === "." || slug === ".." || /[/\\]/.test(slug) ||
      !Array.isArray(point.evidence_artifacts)) return false;
  const log = `a0/evidence/openfoam/logs/${slug}/log.a0`;
  const base = "a0/evidence/openfoam/postProcessing/forceCoeffs1/";
  let manifestFound = false;
  let logFound = false;
  const segments = new Map<number, string>();
  for (const entry of point.evidence_artifacts) {
    if (!entry || typeof entry.path !== "string") return false;
    if (entry.kind === "manifest" || entry.path === "a0/evidence/evidence_manifest.json") {
      if (manifestFound || entry.kind !== "manifest" || entry.path !== "a0/evidence/evidence_manifest.json" ||
          !digest(entry.sha256) || !Number.isSafeInteger(entry.byte_size) || entry.byte_size <= 0) return false;
      manifestFound = true;
    }
    if (entry.path === log) {
      if (logFound || !isMember(entry, "log") || entry.sha256 !== guard.log_sha256) return false;
      logFound = true;
    }
    if (!entry.path.startsWith(base) || !/\/(?:coefficient|forceCoeffs)[^/]*\.dat$/.test(entry.path)) continue;
    const match = /^(0|[1-9]\d{0,3})\/coefficient\.dat$/.exec(entry.path.slice(base.length));
    if (!match || !isMember(entry, "force_coefficients")) return false;
    const start = Number(match[1]);
    if (segments.has(start)) return false;
    segments.set(start, entry.sha256);
  }
  if (!manifestFound || !logFound || !segments.has(0)) return false;
  const origins = [...segments.keys()].sort((a, b) => a - b);
  return origins.every((origin, i) => !i || origin + guard.sample_count === (origins[i + 1] ?? guard.end_iteration)) &&
    segments.get(origins[origins.length - 1]) === guard.coefficient_sha256;
}

export function assertFastPilotPoint(
  request: PolarRequest, scope: ProgressiveExecutionScope, point: unknown, meshVersion: unknown,
) {
  assertFastWakePoint(request, scope, point, meshVersion);
  const gas = usesFastGasSelector(request);
  const selectorGuard = point != null && typeof point === "object" && Object.hasOwn(point,guards.gas);
  const tailGuard = point != null && typeof point === "object" && Object.hasOwn(point,guards.rho);
  if (gas ? tailGuard : selectorGuard) throw new Error("FAST gas pilot hold guard outside its assigned recipe");
  const supplied = gas ? selectorGuard : tailGuard;
  if (!gas && !usesFastRhoTail(request)) {
    if (supplied) throw new Error("FAST rho tail hold guard outside its assigned recipe");
    return;
  }
  const p = point as PolarPoint;
  const valid = gas ? isFastGasSelectorRequestV1(request) : isFastRhoTailRequestV1(request);
  const proof = gas ? hasFastGasSelectorHoldProof : hasFastRhoTailHoldProof;
  if (!valid || !p || scope.stage !== 2 || scope.units.length !== 1 || scope.continuation ||
      scope.units[0].activeBudgetSeconds !== 900 || scope.units[0].alpha !== p.aoa_deg ||
      p.unsteady !== false || (p.fidelity != null && p.fidelity !== "rans") ||
      (p.converged === false && p.steady_history?.mean_stable && p.rans_hold_certificate !== null) ||
      (p.converged !== false || supplied) && (meshVersion !== 3 || !proof(p)))
    throw new Error(gas ? "FAST gas selector hold guard differs from the signed execution or selection evidence"
      : "FAST rho tail hold guard differs from the signed steady execution or its evidence");
}

/** Run for both original reports and detached projections of signed points.
 * A rejected attempt remains evidence. It can never make a positive claim. */
export function assertFastWakePoint(
  request: PolarRequest, scope: ProgressiveExecutionScope, point: unknown, meshVersion: unknown,
) {
  const supplied = point != null && typeof point === "object" && Object.hasOwn(point, "fast_wake_hold_guard");
  if (!usesFastWake(request)) {
    if (supplied) throw new Error("FAST wake hold guard outside its assigned mesh");
    return;
  }
  const p = point as PolarPoint;
  if (!isFastWakeRequestV1(request) || scope.stage !== 2 || scope.units.length !== 1 || scope.continuation ||
      request.solver?.rans_failure_policy !== "continue" || request.solver.urans_fidelity !== undefined ||
      request.solver.urans_quality_recovery !== undefined || scope.units[0].alpha !== p.aoa_deg ||
      p.unsteady !== false || (p.fidelity != null && p.fidelity !== "rans") ||
      (p.converged === false && p.steady_history?.mean_stable && p.rans_hold_certificate !== null) ||
      (p.converged !== false || supplied) && (meshVersion !== 3 || !hasFastWakeHoldProof(p)))
    throw new Error("FAST wake hold guard differs from the signed steady execution or its evidence");
}
