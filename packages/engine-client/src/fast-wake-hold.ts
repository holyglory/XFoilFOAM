import { isFastFiniteDRequest, usesFastFiniteD, isFastGasSelectorRequestV1, isFastGasSelectorRequestV2, usesFastGasSelector,
  isFastRhoTailRequestV1, isFastRhoTailRequestV2, usesFastRhoTail } from "./fast-rho-tail";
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
export const GAS_V2_STOCK_PASS = "stock-subsonic-v2.json";
export const GAS_V2_SEGMENTED_PASS = "segmented-subsonic-v2.json";
export const GAS_V2_SONIC = "stock-sonic-refusal-v2.json";
export const GAS_V2_ENTHALPY = "stock-enthalpy-refusal-v2.json";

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
    !point.evidence_artifacts!.some(a => /\/(?:stock|segmented)-[^/]+-v2\.json$/.test(a.path)) &&
    hasGasProjection(point, guard.selected);
}

function gasArchiveMembers(point: PolarPoint) {
  const members = new Map<string, EngineEvidenceArtifact>();
  for (const a of point.evidence_artifacts!) {
    if (members.has(a.path) || a.path.includes("\\") || a.path.split("/").some(part => !part || part === "." || part === ".."))
      return null;
    members.set(a.path, a);
  }
  const one = (path: string, role: string, hash?: string) => {
    const entry = members.get(path);
    return !!entry && entry.role === role && entry.kind === (role === "quality_evidence" || role === "y_plus" ? "field_data" : role) &&
      digest(entry.sha256) && (hash === undefined || entry.sha256 === hash) &&
      Number.isSafeInteger(entry.byte_size) && entry.byte_size > 0;
  };
  const same = (left: string, right: string) => {
    const a = members.get(left), b = members.get(right);
    return !!a && !!b && a.sha256 === b.sha256 && a.byte_size === b.byte_size;
  };
  function grid(base: string) {
    return one(base + "constant/numericalExecution.json", "dictionary") &&
      one(base + "mesh_evidence/manifest.json", "mesh_evidence") &&
      one(base + "mesh_evidence/logs/log.checkMesh", "mesh_evidence") &&
      ["boundary", "faces", "neighbour", "owner", "points"].every(name => {
        const path = base + "constant/polyMesh/" + name;
        return members.has(path) !== members.has(path + ".gz") &&
          one(members.has(path) ? path : path + ".gz", "mesh");
      });
  }
  function projection(base: string, scope: string, decision: string, hash?: string) {
    const tree = base + "pressure_initialization/";
    const paths = [...members.keys()].filter(name => name.startsWith(tree));
    const attempt = paths[0]?.slice((tree + scope).length).split("/")[0];
    if (!attempt || !/^attempt-[0-9a-f]{32}$/.test(attempt)) return null;
    const prefix = tree + scope + attempt + "/";
    if (!paths.every(path => path.startsWith(prefix) && (!path.endsWith(".json") ||
          path === prefix + decision || path === prefix + "pressure-initialization.json")) ||
        !GAS_PROJECTION_FIELDS.every(name => one(prefix + name, "dictionary")) ||
        !one(prefix + "log.potentialFoam", "log") || !one(prefix + "pressure-initialization.json", "quality_evidence") ||
        !one(prefix + decision, "quality_evidence", hash) || !grid(base)) return null;
    return { prefix, attempt };
  }
  return { members, one, same, projection, grid };
}

// V2 retains the finite-edge V1 startup decision. There is only one grid
// and one projection. The native verifier calculates Mach from every cell.
// Bind its signed pins here and again to the broker's independent manifest.
export function hasFastRhoTailHoldProofV2(value: unknown): boolean {
  if (!hasGasHold(value, "rho", 2)) return false;
  return compactFields(value as PolarPoint, false);
}

// Native D-v1 paths relative to openfoam/. A null pin requires the exact
// signed and brokered member (geometry or chord dependent).
export const FINITE_D_DICTIONARIES = {
  "fast_finite_d/0/T": "5d423d08bfbcbbb3a41df56f82121747feeb3a56337a69624b0c7eadf1bcabb4",
  "fast_finite_d/0/alphat": "8ee668dad8bb7fc68f87353a06d52b39498c265f200f4049066df2a558f7dd88",
  "fast_finite_d/0/k": "017f2b4fd891920697d97637287e97cb4535c4060044bc58f24864d86dc1e5ae",
  "fast_finite_d/0/nut": "573034f74252789a60f52398c1d7916cd878928417ce6036d6b7710b397bf6f6",
  "fast_finite_d/0/omega": "65536430610a861a9d2335119542e6389e684b30d0be00c9fdbb0b9e106bbfa5",
  "fast_finite_d/0/p": "24edecbb534674d9808997dc5b9f7df9ab4266a5d9243ae4d331d2ddbbffa8bf",
  "constant/aerodynamicReference.json": "7c9ea4f34affe690175ea38f97ae0a2e5a3ba614f10944f8bf3d053fb3e2816f",
  "constant/thermophysicalProperties": "9b9014d3014e0447ac9da38e76c4dce2fef9bc7ce505c722f8b93f7d842ac017",
  "constant/turbulenceProperties": "715e0eeca9b86f0a29f14fd80c71ace3acd9b18558d004f8b995c6adb29d319d",
  "fast_finite_d/U.freestream": "1ddd5c7126a7dbe1db5bb83b3fd82c71d7e5413ef27e06d2295757070eb3e53f",
  "system/fvSchemes": "167be2b16c6ae8830a357a20a0f4e760b6192f94e516f1fdb99cc23f40fd552c",
  "system/fvSolution": "e15dc83c4da1e7321e83c66d9b71ace6741ce6a7229293a8e403418c8b729163",
  "system/controlDict": null,
  "fast_finite_d/0/U": null,
  "fast_finite_d/0/phi": null,
  "fast_finite_d/0/flux105/U.patches": null,
  "fast_finite_d/0/flux105/phi.patches": null
} as const;
export const FINITE_D_STARTUP = "fast_finite_d/startup.json";

export function hasFastFiniteDHoldProof(value: unknown): boolean {
  return hasGasHold(value, "finite") && (value as PolarPoint).aoa_deg === 0 && compactFields(value as PolarPoint, true);
}

function compactFields(point: PolarPoint, finite: boolean) {
  const guard = finite ? point.fast_finite_d_hold_guard! : point.fast_rho_tail_hold_guard!;
  if (!("sonic_cells" in guard) || guard.sonic_cells !== 0 ||
      !Number.isFinite(guard.max_local_mach) || !(guard.max_local_mach > 0 && 1 - guard.max_local_mach > 1e-12) ||
      ![guard.mesh_manifest_sha256, guard.final_u_sha256, guard.final_t_sha256, guard.final_p_sha256].every(digest) ||
      !Number.isSafeInteger(point.n_cells) || !(point.n_cells! > 0)) return false;
  const lookup = gasArchiveMembers(point);
  if (!lookup) return false;
  const { members, one, same, projection } = lookup;
  const root = "a0/evidence/openfoam/";
  const paths = [...members.keys()];
  const yPlus = paths.filter(path => path.startsWith(root + "postProcessing/yPlus/") && path.endsWith("/yPlus.dat"));
  const step = yPlus[0]?.slice((root + "postProcessing/yPlus/").length).split("/")[0];
  const final = `a0/evidence/time_directories/${guard.end_iteration}/`;
  const vtk = `a0/evidence/VTK/${point.case_slug}_${guard.end_iteration}/internal.vtu`;
  const init = root + "logs/" + point.case_slug + "/pressure-initialization.json";
  const thermo = root + "constant/thermophysicalProperties";
  if (finite) {
    const startup = point.fast_finite_d_hold_guard!.startup_sha256;
    const dictionaries = Object.entries(FINITE_D_DICTIONARIES);
    const expected = new Set([root + FINITE_D_STARTUP, ...dictionaries.map(([name]) => root + name)]);
    if (!digest(startup) || !one(root + FINITE_D_STARTUP, "quality_evidence", startup) || !lookup.grid(root) ||
        !dictionaries.every(([name,pin]) => one(root + name, "dictionary", pin ?? undefined)) ||
        same(root + "fast_finite_d/U.freestream", root + "fast_finite_d/0/U") ||
        paths.some(path => (path.startsWith(root + "fast_finite_d/") && !expected.has(path)) ||
          path.startsWith(root + "pressure_initialization/") || path.endsWith("/pressure-initialization.json") ||
          path.endsWith("/log.potentialFoam"))) return false;
  } else {
    const selected = projection(root, point.case_slug + "/", GAS_TAIL_PASS);
    if (!selected || !one(init, "quality_evidence") || !same(init, selected.prefix + "pressure-initialization.json") ||
        !one(thermo, "dictionary") || !same(thermo, selected.prefix + "original/constant/thermophysicalProperties") ||
        same(selected.prefix + "U.freestream", selected.prefix + "U.applied")) return false;
  }
  return !paths.some(path => path.startsWith(root + "fast_gas_selector/") ||
      (path.endsWith("/internal.vtu") && path !== vtk) ||
      (path.startsWith("a0/evidence/time_directories/") && !path.startsWith(final))) &&
    one(root + "mesh_evidence/manifest.json", "mesh_evidence", guard.mesh_manifest_sha256) &&
    one(root + "mesh_evidence/system/blockMeshDict", "mesh_evidence") &&
    one(root + "mesh_evidence/logs/log.blockMesh", "mesh_evidence") &&
    yPlus.length === 1 && /^(0|[1-9][0-9]{0,3})$/.test(step) && Number(step) <= guard.end_iteration &&
    one(root + "postProcessing/yPlus/" + step + "/yPlus.dat", "y_plus") &&
    one(vtk, "vtk_window") && one(final + "U", "time_directory", guard.final_u_sha256) &&
    one(final + "T", "time_directory", guard.final_t_sha256) && one(final + "p", "time_directory", guard.final_p_sha256);
}

/** V2 requires the real, distinct archived stock and selected decisions.
 * The native hold replays the vectors. Custody must also bind these signed
 * references to the independently verified archive for this attempt. */
export function hasFastGasSelectorHoldProofV2(value: unknown): boolean {
  if (!hasGasHold(value, "gas", 2)) return false;
  const point = value as PolarPoint;
  const guard = point.fast_gas_selector_hold_guard!;
  if (guard.version !== 2 || !digest(guard.selection_sha256) ||
      !digest(guard.stock_decision_sha256) || !digest(guard.selected_gate_sha256)) return false;
  const root = "a0/evidence/openfoam/";
  const stock = root + "fast_gas_selector/stock/";
  const lookup = gasArchiveMembers(point);
  if (!lookup) return false;
  const { members, one, same, projection } = lookup;
  const selection = root + "fast_gas_selector/selection.json";
  if (!one(selection, "quality_evidence", guard.selection_sha256) ||
      [...members.keys()].some(path => path.startsWith(root + "fast_gas_selector/") && path !== selection &&
        !(guard.selected === "segmented" && path.startsWith(stock)))) return false;
  const selected = projection(root, point.case_slug + "/",
    guard.selected === "stock" ? GAS_V2_STOCK_PASS : GAS_V2_SEGMENTED_PASS, guard.selected_gate_sha256);
  if (!selected || same(selected.prefix + "U.freestream", selected.prefix + "U.applied")) return false;
  if (guard.selected === "stock")
    return guard.trigger === "none" && guard.stock_decision_sha256 === guard.selected_gate_sha256;
  if (guard.selected !== "segmented" || (guard.trigger !== "stock_sonic" && guard.trigger !== "enthalpy") ||
      guard.stock_decision_sha256 === guard.selected_gate_sha256) return false;
  const original = projection(stock, "", guard.trigger === "enthalpy" ? GAS_V2_ENTHALPY : GAS_V2_SONIC,
    guard.stock_decision_sha256);
  return !!original && original.attempt !== selected.attempt &&
    members.get(stock + "mesh_evidence/manifest.json")!.sha256 !== members.get(root + "mesh_evidence/manifest.json")!.sha256 &&
    one(stock + "pressure-initialization.json", "quality_evidence") &&
    same(stock + "pressure-initialization.json", original.prefix + "pressure-initialization.json") &&
    one(stock + "0/U", "dictionary") && same(stock + "0/U", original.prefix + "U.applied") &&
    same(original.prefix + "U.freestream", original.prefix + "U.applied") === (guard.trigger === "enthalpy") &&
    GAS_PROJECTION_FIELDS.filter(name => name === "U.freestream" || name.startsWith("original/"))
      .every(name => same(original.prefix + name, selected.prefix + name));
}

function hasGasHold(value: unknown, pilot: "rho" | "gas" | "finite", version: 1 | 2 = 1) {
  if (!hasHoldProof(value, pilot, version)) return false;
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
  finite: "fast_finite_d_hold_guard", wake: "fast_wake_hold_guard", rho: "fast_rho_tail_hold_guard", gas: "fast_gas_selector_hold_guard",
} as const;

// Only a single matching family may attest to a final window.
function hasHoldProof(value: unknown, pilot: keyof typeof guards, version: 1 | 2 = 1): boolean {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const point = value as PolarPoint;
  if (Object.values(guards).some(key => key !== guards[pilot] && Object.hasOwn(point,key))) return false;
  const guard = point[guards[pilot]];
  const keys = pilot === "gas" ? [...guardKeys, "selected", "selection_sha256",
    ...(version === 2 ? ["trigger", "stock_decision_sha256", "selected_gate_sha256"] : [])] :
    pilot === "finite" || (pilot === "rho" && version === 2) ? [...guardKeys, ...(pilot === "finite" ? ["startup_sha256"] : []), "mesh_manifest_sha256", "final_u_sha256",
      "final_t_sha256", "final_p_sha256", "max_local_mach", "sonic_cells"] : guardKeys;
  if (!guard || typeof guard !== "object" || Array.isArray(guard) ||
      Object.keys(guard).length !== keys.length || !keys.every(key => Object.hasOwn(guard, key)) ||
      guard.version !== version || guard.sample_count !== 200 || guard.k_bound_iterations !== 0 ||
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
  const finite = usesFastFiniteD(request);
  const finiteGuard = point != null && typeof point === "object" && Object.hasOwn(point,guards.finite);
  const gas = usesFastGasSelector(request);
  const selectorGuard = point != null && typeof point === "object" && Object.hasOwn(point,guards.gas);
  const tailGuard = point != null && typeof point === "object" && Object.hasOwn(point,guards.rho);
  if (finite ? gas || usesFastRhoTail(request) || selectorGuard || tailGuard : finiteGuard)
    throw new Error("FAST finite D hold guard outside its assigned recipe");
  if (gas ? tailGuard : selectorGuard) throw new Error("FAST gas pilot hold guard outside its assigned recipe");
  const supplied = finite ? finiteGuard : gas ? selectorGuard : tailGuard;
  if (!finite && !gas && !usesFastRhoTail(request)) {
    if (supplied) throw new Error("FAST rho tail hold guard outside its assigned recipe");
    return;
  }
  const p = point as PolarPoint;
  const v2 = gas && request.solver?.fast_gas_selector_version === 2;
  const compact = !gas && request.solver?.fast_rho_tail_version === 2;
  const valid = finite ? isFastFiniteDRequest(request) && request.execution_id === scope.executionId && p?.aoa_deg === 0 :
    v2 ? isFastGasSelectorRequestV2(request) : gas ? isFastGasSelectorRequestV1(request) :
    compact ? isFastRhoTailRequestV2(request) && request.execution_id === scope.executionId &&
      request.aoa.angles?.[0] === p?.aoa_deg : isFastRhoTailRequestV1(request);
  const proof = finite ? hasFastFiniteDHoldProof : v2 ? hasFastGasSelectorHoldProofV2 : gas ? hasFastGasSelectorHoldProof :
    compact ? hasFastRhoTailHoldProofV2 : hasFastRhoTailHoldProof;
  if (!valid || !p || scope.stage !== 2 || scope.units.length !== 1 || scope.continuation ||
      scope.units[0].activeBudgetSeconds !== 900 || scope.units[0].alpha !== p.aoa_deg ||
      p.unsteady !== false || (p.fidelity != null && p.fidelity !== "rans") ||
      (p.converged === false && p.steady_history?.mean_stable && p.rans_hold_certificate !== null) ||
      (p.converged !== false || supplied) && (meshVersion !== 3 || !proof(p)))
    throw new Error(finite ? "FAST finite D hold guard differs from the signed execution or its evidence"
      : gas ? "FAST gas selector hold guard differs from the signed execution or selection evidence"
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
