import { createHash, randomUUID } from "node:crypto";
import { evaluateGasState } from "@aerodb/core";
import { describe, expect, it, vi } from "vitest";
import { wakeFixture } from "../../../apps/sweeper/test/fast-wake-capability-fixture";
import { sourceAirModel } from "../../core/test/fixtures/source-air-model";
import { EngineClient } from "../src/client";
import { isFastFiniteDRequest, isFastGasSelectorRequestV1, isFastGasSelectorRequestV2, isFastRhoTailRequestV1, isFastRhoTailRequestV2 } from "../src/fast-rho-tail";
import { ALL_IMAGE_FIELDS } from "../src/types";
import { assertFastPilotPoint, hasFastGasSelectorHoldProof, hasFastGasSelectorHoldProofV2,
  hasFastRhoTailHoldProof, hasFastRhoTailHoldProofV2 } from "../src/fast-wake-hold";
import { OPENCFD_2606_ENGINE } from "../src/engine-identity";
import {
  validateProgressiveExecutionScope,
  type ProgressiveExecutionScope,
} from "../src/progressive-execution";
import type { PolarRequest } from "../src/types";

function fixture() {
  const units = [0, 5].map((alpha, index) => ({
    unitId: randomUUID(),
    alpha,
    token: randomUUID(),
    activeBudgetSeconds: index ? 900 : 740,
  }));
  const scope: ProgressiveExecutionScope = {
    executionContract: "progressive-cfd-v1",
    executionId: randomUUID(),
    epochId: randomUUID(),
    generationId: randomUUID(),
    targetId: "a".repeat(64),
    stage: 2,
    recipeId: "b".repeat(64),
    tokens: units.map((unit) => unit.token),
    units,
  };
  const request: PolarRequest = {
    execution_id: scope.executionId,
    expected_engine: { ...OPENCFD_2606_ENGINE },
    expected_execution_pool: "test-pool",
    expected_solver_budget_version: 2,
    expected_mesh_recovery_version: 1,
    airfoil: { name: "isolated-controller-fixture" },
    chord_lengths: [0.1],
    speeds: [30],
    aoa: { angles: units.map((unit) => unit.alpha) },
    solver: { warm_start: true, flow_solver_family: "rhoSimpleFoam" },
    resources: {
      case_concurrency: 1,
      cpu_budget: 2,
      solver_processes: 2,
      case_solver_allocations: units.map((unit) => ({
        chord: 0.1,
        speed: 30,
        aoa_deg: unit.alpha,
        limit_seconds: unit.activeBudgetSeconds,
      })),
    },
  };
  return { request, scope };
}

function selectorV2Fixture() {
  const setup = wakeFixture();
  const { request } = setup;
  const { scope } = fixture();
  request.airfoil.points = [[2,0],[1,0.1],[0,0],[1,-0.1],[2,0]];
  request.flow_state = { temperature_k: 288.15, pressure_pa: 101325 };
  request.fluid = { gas: sourceAirModel(), density: 1.225, kinematic_viscosity: 1.5e-5 };
  request.speeds = [90];
  for (const mesh of [request.mesh!, request.urans_mesh!, request.urans_precalc_mesh!])
    mesh.mesher = "blockmesh-cgrid";
  request.solver = { ...request.solver, fast_gas_selector_version: 2, n_iterations: 2300,
    flow_solver_family: "rhoSimpleFoam", turbulent_prandtl: 0.85 };
  request.resources!.case_solver_budget_seconds = 900;
  scope.executionId = request.execution_id!;
  scope.units = [{ ...scope.units[0], activeBudgetSeconds: 900 }];
  scope.tokens = [scope.units[0].token];
  return { ...setup, scope: validateProgressiveExecutionScope(request, scope) };
}

function compactFixture() {
  const setup = selectorV2Fixture();
  const { request } = setup;
  request.airfoil.points = [[2,0.01],[1,0.1],[0,0],[1,-0.1],[2,-0.01]];
  request.roughness = { sand_grain_height:0, roughness_constant:0.5 };
  const gas = sourceAirModel();
  const state = evaluateGasState(gas, 288.15, 101325);
  request.fluid = { gas, density:state.density, kinematic_viscosity:state.kinematicViscosity };
  delete request.solver!.fast_gas_selector_version;
  request.solver!.fast_rho_tail_version = 2;
  request.solver!.turbulence = { model:"kOmegaSST", intensity:0.001, viscosity_ratio:10 };
  return setup;
}

describe("registered finite D FAST pilot", () => {
  it("authenticates the exact zero-angle worker probe and one sealed POST independently of potential startup", async () => {
    const { request, health, inventory, workers, engine, pool } = compactFixture();
    delete request.solver!.fast_rho_tail_version;
    request.airfoil.format="selig";
    request.speeds=[166];
    request.fluid!.gas!.provenance="CoolProp 8.0.0 HEOS::Air; nonreacting ideal-gas fit; source audit " +
      "92e5e59716e71c02dfe1788f85d7774f87cc6cb01788e4e841fad39ab947a4f5; " +
      "transport reference 101325 Pa; not an airfoil accuracy certification";
    Object.assign(request.solver!,{fast_finite_d_version:1,compressible_startup:"uniform_freestream",
      compressible_transonic:false,transient_cycles:10,transient_max_courant:4,transient_discard_fraction:0.4,
      image_zoom_chords:2,write_images:[...ALL_IMAGE_FIELDS]});
    request.resources={...request.resources,policy:"auto",cpu_budget:96};
    const client = new EngineClient("http://isolated.invalid",{controlPlaneToken:"fixture"});
    const pin = {expectedFiniteDBuild:"finite-verified"};
    const posted: unknown[]=[];
    let missing="";
    const caps = (surface:string)=>({fast_finite_d_version:missing===surface ? undefined : 1});
    vi.stubGlobal("fetch",async (url:string,init:RequestInit)=>{
      if (url.endsWith("/health")) return Response.json({...health,...caps("health"),build_id:pin.expectedFiniteDBuild});
      if (url.endsWith("/capabilities")) return Response.json({...inventory,...caps("inventory")});
      expect(init.redirect).toBe("error");
      expect(new Headers(init.headers).get("authorization")).toBe("Bearer fixture");
      if (url.includes("-workers")) {
        expect(url).toBe("http://isolated.invalid/capabilities/fast-finite-d-workers?version=1");
        return Response.json({...workers,...caps("workers")});
      }
      expect(url).toBe("http://isolated.invalid/polars");
      expect(init.method).toBe("POST");
      posted.push(JSON.parse(String(init.body)));
      return Response.json({state:"pending",requested_engine:engine,requested_execution_pool:pool});
    });
    try {
      expect(isFastFiniteDRequest(request)).toBe(true);
      expect(isFastRhoTailRequestV2(request)).toBe(false);
      await expect(client.submitPolar(request)).rejects.toThrow("registered");
      expect(isFastFiniteDRequest({...request,resources:{...request.resources,cpu_budget:1,solver_processes:1}})).toBe(true);
      for (const change of [{speeds:[90]},{aoa:{angles:[7]}},{aoa:{angles:[0,7]}},{chord_lengths:[0.051]},
        {execution_id:"55555555-5555-1555-8555-555555555555"},
        {resources:{...request.resources,cpu_budget:95}},{resources:{...request.resources,solver_processes:2}},
        {airfoil:{...request.airfoil,points:[[1,0],[0.5,0.1],[0,0],[0.5,-0.1],[1,0]]}},
        {resources:{...request.resources,case_solver_budget_seconds:899}},
        ...[{fast_rho_tail_version:2},{fast_gas_selector_version:null},{n_iterations:2400},
          {compressible_transonic:true},{compressible_startup:"potential"},{force_transient:true}]
          .map(solver=>({solver:{...request.solver,...solver}}))]) {
        expect(isFastFiniteDRequest({...request,...change} as PolarRequest)).toBe(false);
      }
      for (missing of ["health","inventory","workers"])
        await expect(client.prepareFastFiniteDSubmission(request,pin)).rejects.toThrow("unavailable");
      missing="";
      await expect(client.prepareFastFiniteDSubmission(request,{expectedFiniteDBuild:"stale"})).rejects.toThrow("unavailable");
      await expect(new EngineClient("http://isolated.invalid").prepareFastFiniteDSubmission(request,pin)).rejects.toThrow();
      expect(posted).toEqual([]);
      const original=structuredClone(request);
      const send=await client.prepareFastFiniteDSubmission(request,pin);
      request.speeds=[90];
      await send();
      expect(send).toThrow("expired");
      expect(posted).toEqual([original]);
    } finally {vi.unstubAllGlobals();}
  });
});

describe("explicit finite-edge compact FAST rho tail v2", () => {
  it("only sends the exact registered cold request to a fully confirmed v2 pool", async () => {
    const { request, health, inventory, workers, engine, pool } = compactFixture();
    const client = new EngineClient("http://isolated.invalid", {controlPlaneToken:"fixture"});
    const posted: unknown[] = [];
    const probes: string[] = [];
    let missing = "";
    const caps = (probe:string) => ({
      fast_rho_tail_version:missing === probe+"-base" ? undefined : 1,
      fast_gas_projection_version:missing === probe+"-projection" ? undefined : 1,
      fast_rho_tail_v2_version:missing === probe+"-v2" ? undefined : 2,
    });
    vi.stubGlobal("fetch", async (url:string, init:RequestInit) => {
      if (url.endsWith("/health")) return Response.json({...health,...caps("health"),build_id:"reviewed-compact-engine"});
      if (url.endsWith("/capabilities")) return Response.json({...inventory,...caps("inventory")});
      if (url.includes("-workers")) {
        expect(init.method ?? "GET").toBe("GET");
        expect(init.redirect).toBe("error");
        expect(new Headers(init.headers).get("authorization")).toBe("Bearer fixture");
        expect(new Headers(init.headers).get("cache-control")).toContain("no-store");
        probes.push(url);
        return Response.json({...workers,...caps("workers")});
      }
      expect(url).toBe("http://isolated.invalid/polars");
      posted.push(JSON.parse(String(init.body)));
      return Response.json({state:"pending", requested_engine:engine, requested_execution_pool:pool});
    });
    try {
      const altered = sourceAirModel();
      altered.nasa7.low_coefficients[1] += 1e-10;
      const internal = { ...request.mesh, mesher:"blockmesh-cgrid-finite-compact-v1" };
      for (const change of [
        {speeds:[166]}, {chord_lengths:[Infinity]}, {airfoil:selectorV2Fixture().request.airfoil},
        {airfoil:{...request.airfoil,coordinates:"other"}}, {mesh:{...request.mesh,target_y_plus:1}},
        {mesh:internal}, {urans_mesh:internal}, {urans_precalc_mesh:internal},
        {roughness:{...request.roughness,sand_grain_height:1e-6}},
        {solver:{...request.solver,turbulence:{...request.solver!.turbulence,viscosity_ratio:11}}},
        {solver:{...request.solver,fast_gas_selector_version:undefined}},
        {fluid:{...request.fluid,gas:altered}}, {fluid:{...request.fluid,density:1}},
        {fluid:{...request.fluid,kinematic_viscosity:1e-5}}, {fluid:{...request.fluid,dynamic_viscosity:1e-5}},
        {resources:{...request.resources,solver_processes:2}}, {resources:{...request.resources,case_solver_budget_seconds:901}},
        {continue_from:{engine_job_id:randomUUID(),case_slug:"other"}},
      ]) {
        const bad = {...request,...change};
        expect(isFastRhoTailRequestV2(bad)).toBe(false);
        await expect(client.prepareFastRhoTailSubmission(bad)).rejects.toThrow("execution contract");
      }
      await expect(client.submitPolar(request)).rejects.toThrow("registered start authorization");
      const ordinary = structuredClone(request);
      delete ordinary.solver!.fast_rho_tail_version;
      await expect(client.submitPolar({...ordinary,urans_mesh:internal})).rejects.toThrow("execution contract");
      expect(await new EngineClient("http://isolated.invalid").fastRhoTailV2Workers()).toBeNull();
      expect(probes).toEqual([]);
      for (const surface of ["health","inventory","workers"]) for (const field of ["base","projection","v2"]) {
        missing = surface+"-"+field;
        await expect(client.prepareFastRhoTailSubmission(request)).rejects.toThrow("rho tail v2");
      }
      expect(posted).toEqual([]);
      missing = "";
      const original = structuredClone(request);
      expect(isFastRhoTailRequestV2(request)).toBe(true);
      expect(isFastRhoTailRequestV1(request)).toBe(false);
      await expect(client.prepareFastRhoTailSubmission(request,{expectedRolloutEngineBuild:"stale-build"}))
        .rejects.toThrow("gateway build");
      expect(posted).toEqual([]);
      const send = await client.prepareFastRhoTailSubmission(request,{expectedRolloutEngineBuild:"reviewed-compact-engine"});
      request.solver!.fast_rho_tail_version = 1;
      expect(isFastRhoTailRequestV2(request)).toBe(false);
      expect(isFastRhoTailRequestV1(request)).toBe(true);
      await send();
      expect(send).toThrow("expired");
      expect(posted).toEqual([original]);
      const route = "http://isolated.invalid/capabilities/fast-rho-tail-workers";
      expect(probes).toEqual(Array(11).fill(route+"?version=2"));
      missing = "workers-v2";
      await client.prepareFastRhoTailSubmission(request);
      expect(probes.at(-1)).toBe(route);
    } finally { vi.unstubAllGlobals(); }
  });

  it("binds the signed compact hold to one grid, cold projection and subsonic final field generation", () => {
    const { request, scope } = compactFixture();
    const files: {path:string; role:string; kind:string; sha256:string; byte_size:number}[] = [];
    function file(name:string, role:string, data=name) {
      const sha256 = createHash("sha256").update(data).digest("hex");
      files.push({path:"a0/evidence/"+name, role, kind:["quality_evidence","y_plus"].includes(role) ? "field_data" : role,
        sha256, byte_size:Buffer.byteLength(data)});
      return sha256;
    }
    const slug = "c0p1_u90";
    const prefix = "openfoam/pressure_initialization/"+slug+"/attempt-"+"1".repeat(32)+"/";
    file("evidence_manifest.json","manifest");
    file("openfoam/constant/numericalExecution.json","dictionary");
    for (const path of ["logs/log.checkMesh","logs/log.blockMesh","system/blockMeshDict"])
      file("openfoam/mesh_evidence/"+path,"mesh_evidence");
    for (const part of ["boundary","faces.gz","owner","neighbour","points"]) file("openfoam/constant/polyMesh/"+part,"mesh");
    file("openfoam/constant/thermophysicalProperties","dictionary","air");
    file(prefix+"original/constant/thermophysicalProperties","dictionary","air");
    for (const field of ["U.freestream","U.potential","U.applied","original/0/T","original/0/p"])
      file(prefix+field,"dictionary");
    file(prefix+"log.potentialFoam","log");
    file(prefix+"rho-tail-subsonic-v1.json","quality_evidence");
    file(prefix+"pressure-initialization.json","quality_evidence","init");
    file("openfoam/logs/"+slug+"/pressure-initialization.json","quality_evidence","init");
    file("openfoam/postProcessing/forceCoeffs1/0/coefficient.dat","force_coefficients");
    file("openfoam/postProcessing/yPlus/0/yPlus.dat","y_plus");
    file("VTK/"+slug+"_260/internal.vtu","vtk_window");
    const window = {start_iteration:61, end_iteration:260, sample_count:200};
    const channel = (mean:number) => ({mean,min_value:mean,max_value:mean,peak_to_peak:0,relative_spread:0});
    const guard = {version:2,...window,k_bound_iterations:0,omega_bound_iterations:0,pressure_limited_iterations:0,
      log_sha256:file("openfoam/logs/"+slug+"/log.a0","log"),
      coefficient_sha256:file("openfoam/postProcessing/forceCoeffs1/60/coefficient.dat","force_coefficients"),
      mesh_manifest_sha256:file("openfoam/mesh_evidence/manifest.json","mesh_evidence"),
      final_u_sha256:file("time_directories/260/U","time_directory"),
      final_t_sha256:file("time_directories/260/T","time_directory"),
      final_p_sha256:file("time_directories/260/p","time_directory"),max_local_mach:0.61,sonic_cells:0};
    const point = {aoa_deg:0,case_slug:slug,method_key:"openfoam.rans",fidelity:"rans",unsteady:false,n_cells:44000,
      iterations:260,first_order_fallback:false,converged:true,failure_disposition:"none",cl:0.4,cd:0.01,cm:0,
      rans_hold_certificate:{...window,reducer_version:"rans-hold-v1",required_sample_count:200,
        relative_tolerance:0.0025,absolute_floor:0.001,certified:true,cl:channel(0.4),cd:channel(0.01),cm:channel(0)},
      solver_active_seconds:125,solver_budget:{version:1,scope:"physical_case_v1",limit_seconds:900,exhausted:false},
      fast_rho_tail_hold_guard:guard,evidence_artifacts:files};
    for (const entry of files) {
      expect(hasFastRhoTailHoldProofV2({...point,evidence_artifacts:files.filter(f=>f!==entry)}),entry.path).toBe(false);
      expect(hasFastRhoTailHoldProofV2({...point,evidence_artifacts:[...files,entry]})).toBe(false);
    }
    for (const change of [{version:1},{max_local_mach:NaN},{max_local_mach:1},{max_local_mach:1-1e-13},
      {max_local_mach:0},{sonic_cells:1},{pressure_limited_iterations:1},{mesh_manifest_sha256:"f".repeat(64)},
      {final_p_sha256:guard.final_t_sha256},{final_u_sha256:null},{final_t_sha256:undefined}])
      expect(hasFastRhoTailHoldProofV2({...point,fast_rho_tail_hold_guard:{...guard,...change}})).toBe(false);
    for (const change of [{n_cells:0},{solver_active_seconds:900},{fast_gas_selector_hold_guard:null},
      {evidence_artifacts:files.map(f=>({...f,path:f.path.replace("260/U","259/U")}))},
      {evidence_artifacts:files.map(f=>f.role==="mesh_evidence" ? {...f,kind:"mesh"} : f)},
      {evidence_artifacts:[...files,{...files.at(-1),path:"a0/evidence/"+prefix+"rho-tail-sonic-refusal-v1.json"}]}])
      expect(hasFastRhoTailHoldProofV2({...point,...change})).toBe(false);
    expect(() => assertFastPilotPoint(request,{...scope,executionId:randomUUID()},point,3)).toThrow("hold guard");
    expect(() => assertFastPilotPoint(request,scope,point,2)).toThrow("hold guard");
    expect(hasFastRhoTailHoldProof(point)).toBe(false);
    expect(hasFastRhoTailHoldProofV2(point)).toBe(true);
    expect(() => assertFastPilotPoint(request,scope,point,3)).not.toThrow();
    request.solver!.fast_rho_tail_version = 1;
    expect(() => assertFastPilotPoint(request,scope,point,3)).toThrow("hold guard");
  });
});

describe("explicit sharp gas selector v2", () => {
  it("requires independent gateway, inventory and serving pool support, preserving v1 and one-shot dispatch", async () => {
    const { request, health, inventory, workers, engine, pool } = selectorV2Fixture();
    const client = new EngineClient("http://isolated.invalid", {controlPlaneToken: "fixture"});
    let missing = "";
    const posted: unknown[] = [];
    const caps = (probe: string) => ({ fast_gas_selector_version: 1, fast_gas_projection_version: 1,
      fast_gas_selector_v2_version: missing === probe ? undefined : 2 });
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      if (url.endsWith("/health")) return Response.json({...health, ...caps("health")});
      if (url.endsWith("/capabilities")) return Response.json({...inventory, ...caps("inventory")});
      if (url.includes("-workers")) {
        expect(new Headers(init.headers).get("authorization")).toBe("Bearer fixture");
        expect(url).toBe("http://isolated.invalid/capabilities/fast-gas-selector-workers?version=2");
        return Response.json({...workers, ...caps("workers")});
      }
      expect(url).toBe("http://isolated.invalid/polars");
      posted.push(JSON.parse(String(init.body)));
      return Response.json({state:"pending", requested_engine:engine, requested_execution_pool:pool});
    });
    try {
      expect(isFastGasSelectorRequestV2(request)).toBe(true);
      expect(isFastGasSelectorRequestV1(request)).toBe(false);
      await expect(client.submitPolar(request)).rejects.toThrow("registered start authorization");
      for (missing of ["health", "inventory", "workers"])
        await expect(client.prepareFastGasSelectorSubmission(request)).rejects.toThrow("selector v2");
      expect(posted).toEqual([]);
      missing = "";
      const original = structuredClone(request);
      const send = await client.prepareFastGasSelectorSubmission(request);
      request.solver!.fast_gas_selector_version = 1;
      expect(isFastGasSelectorRequestV2(request)).toBe(false);
      expect(isFastGasSelectorRequestV1(request)).toBe(true);
      await send();
      expect(send).toThrow("expired");
      expect(posted).toEqual([original]);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it.each(["none", "enthalpy", "stock_sonic"] as const)("requires every signed cold-start member for %s", trigger => {
    const { request, scope } = selectorV2Fixture();
    const replaced = trigger !== "none";
    const files: {path:string; role:string; kind:string; sha256:string; byte_size:number}[] = [];
    function file(name: string, role: string, data = name) {
      const sha256 = createHash("sha256").update(data).digest("hex");
      files.push({path:"a0/evidence/" + name, role, kind:role === "quality_evidence" ? "field_data" : role,
        sha256, byte_size:Buffer.byteLength(data)});
      return sha256;
    }
    function start(original: boolean, decision: string) {
      const base = original ? "openfoam/fast_gas_selector/stock/" : "openfoam/";
      file(base + "constant/numericalExecution.json", "dictionary");
      for (const path of ["manifest.json", "logs/log.checkMesh"]) file(base + "mesh_evidence/" + path, "mesh_evidence");
      for (const path of ["boundary", "owner", "neighbour", "faces", "points"]) file(base + "constant/polyMesh/" + path, "mesh");
      const path = base + "pressure_initialization/" + (original ? "" : "c0p1_u90/") +
        "attempt-" + (original ? "a" : "b").repeat(32) + "/";
      const applied = original && trigger === "enthalpy" ? "free" : path + "U.applied";
      for (const field of ["original/0/T", "original/0/p", "original/constant/thermophysicalProperties"])
        file(path + field, "dictionary", field);
      file(path + "U.freestream", "dictionary", "free");
      file(path + "U.potential", "dictionary");
      file(path + "U.applied", "dictionary", applied);
      file(path + "log.potentialFoam", "log");
      file(path + "pressure-initialization.json", "quality_evidence", path);
      if (original) {
        file(base + "0/U", "dictionary", applied);
        file(base + "pressure-initialization.json", "quality_evidence", path);
      }
      return file(path + decision, "quality_evidence");
    }
    const selected = start(false, replaced ? "segmented-subsonic-v2.json" : "stock-subsonic-v2.json");
    const original = replaced ? start(true, trigger === "enthalpy" ? "stock-enthalpy-refusal-v2.json" :
      "stock-sonic-refusal-v2.json") : selected;
    file("evidence_manifest.json", "manifest");
    file("openfoam/postProcessing/forceCoeffs1/0/coefficient.dat", "force_coefficients");
    const window = {start_iteration:61, end_iteration:260, sample_count:200};
    const channel = (mean:number) => ({mean, min_value:mean, max_value:mean, peak_to_peak:0, relative_spread:0});
    const guard = {version:2, ...window, selected:replaced ? "segmented" : "stock", trigger,
      selection_sha256:file("openfoam/fast_gas_selector/selection.json","quality_evidence"),
      stock_decision_sha256:original, selected_gate_sha256:selected,
      log_sha256:file("openfoam/logs/c0p1_u90/log.a0","log"),
      coefficient_sha256:file("openfoam/postProcessing/forceCoeffs1/60/coefficient.dat","force_coefficients"),
      k_bound_iterations:0, omega_bound_iterations:0, pressure_limited_iterations:0};
    const point = {aoa_deg:0, case_slug:"c0p1_u90", method_key:"openfoam.rans", fidelity:"rans", unsteady:false,
      iterations:260, first_order_fallback:false, converged:true, failure_disposition:"none", cl:0.4, cd:0.01, cm:0,
      rans_hold_certificate:{...window, reducer_version:"rans-hold-v1", required_sample_count:200,
        relative_tolerance:0.0025, absolute_floor:0.001, certified:true, cl:channel(0.4), cd:channel(0.01), cm:channel(0)},
      solver_active_seconds:125, solver_budget:{version:1,scope:"physical_case_v1",limit_seconds:900,exhausted:false},
      fast_gas_selector_hold_guard:guard, evidence_artifacts:files};
    expect(hasFastGasSelectorHoldProofV2(point)).toBe(true);
    expect(hasFastGasSelectorHoldProof(point)).toBe(false);
    expect(() => assertFastPilotPoint(request,scope,point,3)).not.toThrow();
    for (const entry of files) {
      expect(hasFastGasSelectorHoldProofV2({...point,evidence_artifacts:files.filter(f => f !== entry)}), entry.path).toBe(false);
      expect(hasFastGasSelectorHoldProofV2({...point,evidence_artifacts:[...files,entry]})).toBe(false);
    }
    for (const change of [{version:1}, {trigger:trigger === "enthalpy" ? "stock_sonic" : "enthalpy"},
      {stock_decision_sha256:"f".repeat(64)}, {selected_gate_sha256:"e".repeat(64)}, {omega_bound_iterations:1}])
      expect(hasFastGasSelectorHoldProofV2({...point,fast_gas_selector_hold_guard:{...guard,...change}})).toBe(false);
    expect(hasFastGasSelectorHoldProofV2({...point,solver_active_seconds:900})).toBe(false);
    // A clipped primary has an archived log and all startup decisions, but
    // no hold, coefficients or signed permission to publish a solved point.
    const failed = {
      aoa_deg: point.aoa_deg, case_slug: point.case_slug, method_key: point.method_key,
      fidelity: "rans", unsteady: false, converged: false, first_order_fallback: false,
      failure_disposition: "hard_solver", cl: null, cd: null, cm: null, rans_hold_certificate: null,
      solver_active_seconds: 4.5, solver_budget: point.solver_budget,
      error: "HardSolverError: pressure_limited at rhoSimpleFoam startup step 2",
      quality_warnings: ["FAST gas selector guard v2 rejected: pressure_limited"],
      evidence_artifacts: files.filter(f => f.role !== "force_coefficients"),
    };
    expect(() => assertFastPilotPoint(request, scope, failed, 3)).not.toThrow();
    expect(hasFastGasSelectorHoldProofV2(failed)).toBe(false);
    expect(() => assertFastPilotPoint(request, scope, {...failed, converged:true}, 3)).toThrow("selection evidence");
    expect(() => assertFastPilotPoint(request, scope, {...failed, fast_gas_selector_hold_guard:guard}, 3))
      .toThrow("selection evidence");
    request.solver!.fast_gas_selector_version = 1;
    expect(() => assertFastPilotPoint(request, scope, {...failed,
      quality_warnings:["FAST gas selector guard v1 rejected: pressure_limited"]}, 3)).not.toThrow();
    expect(() => assertFastPilotPoint(request,scope,point,3)).toThrow("selection evidence");
  });
});

describe("shared progressive execution ownership", () => {
  it("retains distinct case budgets and returns scope independent of mutable input", () => {
    const { request, scope } = fixture();
    const before = structuredClone(request);
    const validated = validateProgressiveExecutionScope(request, scope);
    expect(validated).toEqual(scope);
    scope.units[0].activeBudgetSeconds = 900;
    scope.tokens.reverse();
    expect(validated.units[0].activeBudgetSeconds).toBe(740);
    expect(validated.tokens[0]).toBe(validated.units[0].token);
    expect(request).toEqual(before);
  });

  it("accepts one exact saved preliminary-URANS continuation allocation", () => {
    const { request, scope } = fixture();
    const sourceResultAttemptId = randomUUID();
    const sourceJobId = randomUUID();
    const extensionId = randomUUID();
    const unit = scope.units[0];
    scope.units = [unit];
    scope.tokens = [unit.token];
    scope.continuation = {
      extensionId,
      sourceResultAttemptId,
      engineJobId: sourceJobId,
      engineCaseSlug: "c0p1_u30/a0",
      extensionSeconds: 740,
    };
    request.aoa = { angles: [unit.alpha] };
    request.resources = {
      ...request.resources,
      case_solver_allocations: [
        { chord: 0.1, speed: 30, aoa_deg: unit.alpha, limit_seconds: 740 },
      ],
    };
    request.solver = {
      ...request.solver,
      flow_solver_family: "rhoPimpleFoam",
      force_transient: true,
      urans_fidelity: "precalc",
    };
    request.expected_urans_recovery_version = 14;
    request.continue_from = {
      engine_job_id: sourceJobId,
      case_slug: "c0p1_u30/a0",
    };
    request.budget_override_s = 740;
    expect(validateProgressiveExecutionScope(request, scope)).toMatchObject({
      continuation: {
        extensionId,
        sourceResultAttemptId,
        engineJobId: sourceJobId,
        extensionSeconds: 740,
      },
      units: [{ activeBudgetSeconds: 740 }],
    });
  });

  it("accepts one exact saved full-URANS continuation allocation", () => {
    const { request, scope } = fixture();
    const sourceResultAttemptId = randomUUID();
    const sourceJobId = randomUUID();
    const extensionId = randomUUID();
    const unit = scope.units[0];
    scope.stage = 3;
    unit.activeBudgetSeconds = 43_200;
    scope.units = [unit];
    scope.tokens = [unit.token];
    scope.continuation = {
      extensionId,
      sourceResultAttemptId,
      engineJobId: sourceJobId,
      engineCaseSlug: "c0p1_u30/a0",
      extensionSeconds: 43_200,
    };
    request.aoa = { angles: [unit.alpha] };
    request.resources = {
      ...request.resources,
      case_solver_allocations: [
        { chord: 0.1, speed: 30, aoa_deg: unit.alpha, limit_seconds: 43_200 },
      ],
    };
    request.solver = {
      ...request.solver,
      flow_solver_family: "rhoPimpleFoam",
      force_transient: true,
      urans_fidelity: "full",
    };
    request.expected_urans_recovery_version = 14;
    request.continue_from = {
      engine_job_id: sourceJobId,
      case_slug: "c0p1_u30/a0",
    };
    request.budget_override_s = 43_200;
    expect(validateProgressiveExecutionScope(request, scope)).toMatchObject({
      continuation: {
        extensionId,
        sourceResultAttemptId,
        engineJobId: sourceJobId,
        extensionSeconds: 43_200,
      },
      units: [{ activeBudgetSeconds: 43_200 }],
    });
  });

  it("rejects a continuation without the durable URANS recovery capability", () => {
    const { request, scope } = fixture();
    const sourceResultAttemptId = randomUUID();
    const sourceJobId = randomUUID();
    const extensionId = randomUUID();
    const unit = scope.units[0];
    scope.units = [unit];
    scope.tokens = [unit.token];
    scope.continuation = {
      extensionId,
      sourceResultAttemptId,
      engineJobId: sourceJobId,
      engineCaseSlug: "c0p1_u30/a0",
      extensionSeconds: 740,
    };
    request.aoa = { angles: [unit.alpha] };
    request.resources = {
      ...request.resources,
      case_solver_allocations: [
        { chord: 0.1, speed: 30, aoa_deg: unit.alpha, limit_seconds: 740 },
      ],
    };
    request.solver = {
      ...request.solver,
      flow_solver_family: "rhoPimpleFoam",
      force_transient: true,
      urans_fidelity: "precalc",
    };
    request.expected_urans_recovery_version = 1;
    request.continue_from = {
      engine_job_id: sourceJobId,
      case_slug: "c0p1_u30/a0",
    };
    request.budget_override_s = 740;
    expect(() => validateProgressiveExecutionScope(request, scope)).toThrow(
      "Progressive continuation is not bound to its exact saved URANS case",
    );
  });

  it("preserves uniform precise allocations and all supported pressure conventions", () => {
    for (const family of [
      "simpleFoam",
      "rhoSimpleFoam",
      "pimpleFoam",
      "rhoPimpleFoam",
      "rhoCentralFoam",
    ] as const) {
      const { request, scope } = fixture();
      scope.stage = 3;
      scope.units.forEach((unit) => {
        unit.activeBudgetSeconds = 43000;
      });
      request.solver!.flow_solver_family = family;
      delete request.resources!.case_solver_allocations;
      request.resources!.case_solver_budget_seconds = 43000;
      expect(validateProgressiveExecutionScope(request, scope)).toEqual(scope);
    }
  });

  it.each([
    [
      "execution UUID",
      ({ request }) => {
        request.execution_id = randomUUID();
      },
    ],
    [
      "missing budget capability",
      ({ request }) => {
        delete request.expected_solver_budget_version;
      },
    ],
    [
      "unknown contract",
      ({ scope }) => {
        (scope as unknown as Record<string, unknown>).executionContract =
          "next";
      },
    ],
    [
      "missing epoch",
      ({ scope }) => {
        scope.epochId = "";
      },
    ],
    [
      "foreign target representation",
      ({ scope }) => {
        scope.targetId = randomUUID();
      },
    ],
    [
      "baseline stage",
      ({ scope }) => {
        (scope as unknown as Record<string, unknown>).stage = 1;
      },
    ],
    [
      "duplicate unit",
      ({ scope }) => {
        scope.units[1].unitId = scope.units[0].unitId;
      },
    ],
    [
      "duplicate attempt",
      ({ scope }) => {
        scope.units[1].token = scope.units[0].token;
      },
    ],
    [
      "foreign token",
      ({ scope }) => {
        scope.tokens[0] = randomUUID();
      },
    ],
    [
      "duplicate token list",
      ({ scope }) => {
        scope.tokens[1] = scope.tokens[0];
      },
    ],
    [
      "foreign angle",
      ({ request }) => {
        request.aoa.angles![0] = -2;
      },
    ],
    [
      "duplicate request angle",
      ({ request }) => {
        request.aoa.angles![1] = 0;
      },
    ],
    [
      "hidden angle range",
      ({ request }) => {
        request.aoa.start = -5;
      },
    ],
    [
      "extra physical condition",
      ({ request }) => {
        request.speeds!.push(90);
      },
    ],
    [
      "rounded physical condition",
      ({ request }) => {
        request.speeds![0] += 1e-9;
      },
    ],
    [
      "inflated allocation",
      ({ request }) => {
        request.resources!.case_solver_allocations![0].limit_seconds = 900;
      },
    ],
    [
      "overspent fast budget",
      ({ scope }) => {
        scope.units[0].activeBudgetSeconds = 901;
      },
    ],
    [
      "nonfinite allocation",
      ({ scope }) => {
        scope.units[0].activeBudgetSeconds = Infinity;
      },
    ],
    [
      "shared plus per-case allocation",
      ({ request }) => {
        request.resources!.case_solver_budget_seconds = 900;
      },
    ],
    [
      "unbound continuation",
      ({ request }) => {
        request.continue_from = {
          engine_job_id: randomUUID(),
          case_slug: "foreign-case",
        };
      },
    ],
    [
      "budget override",
      ({ request }) => {
        request.budget_override_s = 900;
      },
    ],
    [
      "mesh march disabled",
      ({ request }) => {
        request.solver!.warm_start = false;
      },
    ],
    [
      "concurrent angle rewrite",
      ({ request }) => {
        request.resources!.case_concurrency = 2;
      },
    ],
    [
      "missing pool",
      ({ request }) => {
        delete request.expected_execution_pool;
      },
    ],
    [
      "missing engine",
      ({ request }) => {
        delete request.expected_engine;
      },
    ],
    [
      "unknown mesh capability",
      ({ request }) => {
        request.expected_mesh_recovery_version = -1;
      },
    ],
  ] satisfies Array<[string, (input: ReturnType<typeof fixture>) => void]>)(
    "rejects %s before execution",
    (_name, mutate) => {
      const input = fixture();
      mutate(input);
      expect(() =>
        validateProgressiveExecutionScope(input.request, input.scope),
      ).toThrow();
    },
  );
});
