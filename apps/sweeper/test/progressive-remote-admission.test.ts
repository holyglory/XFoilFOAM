import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ENGINE_IDENTITY_MISMATCH_CODE,
  EngineError,
  OPENCFD_2606_ENGINE,
  EngineClient,
} from "@aerodb/engine-client";
import type { DB, ProgressiveCfdLease } from "@aerodb/db";
import { wakeFixture } from "./fast-wake-capability-fixture";
import * as submission from "../src/progressive-remote-submission";
import { composeProgressiveCfdJob } from "../src/progressive-cfd-jobs";
import { observedProgressiveRemoteCapabilities } from "../src/progressive-remote-capabilities";
import { parseProgressiveRemoteCapabilities } from "../src/progressive-remote-admission";
import {
  progressiveWorkerCapabilityMetadata,
  ordinaryCompactProtocol,
  recordFastWakeProbeRequest,
  recordFastFiniteDProbeRequest,
  recordFastRhoTailProbeRequest,
  recordFastRhoTailV2ProbeRequest,
  recordFastGasSelectorProbeRequest,
  recordFastGasSelectorV2ProbeRequest,
  refreshProgressiveWorkerCapabilities,
  runProgressiveWorkerCapabilityService,
} from "../src/progressive-worker-capabilities";

vi.mock("node:timers/promises", () => ({
  setTimeout: (
    milliseconds: number,
    value: unknown,
    options: { signal: AbortSignal },
  ) =>
    new Promise((resolve, reject) => {
      const finish = () => {
        clearTimeout(timer);
        options.signal.removeEventListener("abort", finish);
        if (options.signal.aborted) reject(new Error("aborted"));
        else resolve(value);
      };
      const timer = setTimeout(finish, milliseconds);
      options.signal.addEventListener("abort", finish, { once: true });
      if (options.signal.aborted) finish();
    }),
}));

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

function serviceFixture() {
  const execute = vi.fn().mockResolvedValue([{ remote_solver_enabled: true }]);
  const db = { execute } as unknown as DB;
  const healthDetails = vi.fn().mockResolvedValue({
    status: "ok",
    solver_budget_version: 2,
    mesh_recovery_version: 1,
    urans_recovery_version: 14,
    supported_engines: [OPENCFD_2606_ENGINE],
  });
  const inventory = vi.fn().mockResolvedValue({
    solver_budget_version: 2,
    default_engine: OPENCFD_2606_ENGINE,
    engines: [
      {
        engine: OPENCFD_2606_ENGINE,
        routing_key: "isolated-pool",
        analysis_methods: ["rans"],
        steady: true,
        transient: true,
        mesh_evidence: true,
        volume_fields: true,
        stored_media: true,
        custom_field_rendering: true,
        multi_element_geometry: false,
        supported_turbulence_models: ["kOmegaSST"],
        supported_image_fields: ["pressure"],
      },
    ],
  });
  const fastWakeWorkers = vi.fn().mockResolvedValue(wakeFixture().workers);
  const fastFiniteDWorkers = vi.fn();
  const fastRhoTailWorkers = vi.fn();
  const fastRhoTailV2Workers = vi.fn();
  const fastGasSelectorWorkers = vi.fn();
  const fastGasSelectorV2Workers = vi.fn();
  return {
    db,
    execute,
    healthDetails,
    inventory,
    fastWakeWorkers,
    fastFiniteDWorkers,
    fastRhoTailWorkers,
    fastRhoTailV2Workers,
    fastGasSelectorWorkers,
    fastGasSelectorV2Workers,
    engine: {
      healthDetails,
      capabilities: inventory,
      fastWakeWorkers,
      fastFiniteDWorkers,
      fastRhoTailWorkers,
      fastRhoTailV2Workers,
      fastGasSelectorWorkers,
      fastGasSelectorV2Workers,
    } as unknown as EngineClient,
  };
}

it.each([
  [1, 1, 1],
  [1, undefined, undefined],
  [undefined, 1, undefined],
  [2, 1, undefined],
])(
  "advertises explicit local stepping only when both observations agree (%s, %s)",
  async (healthVersion, inventoryVersion, expected) => {
    const fixture = serviceFixture();
    const health = await fixture.healthDetails();
    const inventory = await fixture.inventory();
    fixture.healthDetails.mockResolvedValue({
      ...health,
      local_time_step_version: healthVersion,
    });
    fixture.inventory.mockResolvedValue({
      ...inventory,
      local_time_step_version: inventoryVersion,
    });
    await refreshProgressiveWorkerCapabilities(fixture.db, fixture.engine);
    const observed = progressiveWorkerCapabilityMetadata(
      fixture.db,
    ).progressiveExecution;
    expect(observed).toBeTruthy();
    expect(
      (observed as { localTimeStepVersion?: number }).localTimeStepVersion,
    ).toBe(expected);
  },
);

describe("registered FAST wake capability", () => {
  const selected = "11111111-1111-4111-8111-111111111111";
  const read = (db: DB) => progressiveWorkerCapabilityMetadata(db, performance.now(), selected);

  it("only advertises ordinary compact submission on a supporting controller and exact gateway build", () => {
    const supported = { FAST_RHO_ROLLOUT_SUBMISSION_VERSION: 1 };
    for (const version of [undefined, null, false, 0, "1", 2])
      expect(ordinaryCompactProtocol({ FAST_RHO_ROLLOUT_SUBMISSION_VERSION: version }, "engine")).toEqual({});
    for (const build of [undefined, null, 1, "", "old engine"])
      expect(ordinaryCompactProtocol(supported, build)).toEqual({});
    expect(ordinaryCompactProtocol(supported, "engine")).toEqual({
      fastRhoRolloutVersion: 1, fastRhoRolloutEngineBuild: "engine",
    });
  });

  it.each(["rho tail", "rho tail v2", "gas selector", "gas selector v2"])("keeps %s readiness independent and registration-bound with no default worker probe", async family => {
    const compact = family === "rho tail v2";
    const gas = family === "gas selector";
    const v2 = compact || family === "gas selector v2";
    const required = v2 ? 2 : 1;
    const base = compact ? {fast_rho_tail_version:1} : v2 ? {fast_gas_selector_version:1} : {};
    const versionKey = compact ? "fast_rho_tail_v2_version" : v2 ? "fast_gas_selector_v2_version" : gas ? "fast_gas_selector_version" : "fast_rho_tail_version";
    const gateway = compact ? "fastRhoTailV2GatewayVersion" : v2 ? "fastGasSelectorV2GatewayVersion" : gas ? "fastGasSelectorGatewayVersion" : "fastRhoTailGatewayVersion";
    const worker = compact ? "fastRhoTailV2Version" : v2 ? "fastGasSelectorV2Version" : gas ? "fastGasSelectorVersion" : "fastRhoTailVersion";
    const probe = compact ? recordFastRhoTailV2ProbeRequest : v2 ? recordFastGasSelectorV2ProbeRequest : gas ? recordFastGasSelectorProbeRequest : recordFastRhoTailProbeRequest;
    vi.useFakeTimers();
    vi.spyOn(performance,"now").mockImplementation(()=>Date.now());
    const f = serviceFixture();
    const lookup = compact ? f.fastRhoTailV2Workers : v2 ? f.fastGasSelectorV2Workers : gas ? f.fastGasSelectorWorkers : f.fastRhoTailWorkers;
    const {health,inventory,workers} = wakeFixture();
    f.healthDetails.mockResolvedValue({...health,...base,[versionKey]:required,fast_gas_projection_version:1,
      build_id:"controller-test-gateway"});
    f.inventory.mockResolvedValue({...inventory,...base,[versionKey]:required,fast_gas_projection_version:1});
    await refreshProgressiveWorkerCapabilities(f.db,f.engine,selected);
    expect(lookup).not.toHaveBeenCalled();
    expect(read(f.db).progressiveExecution?.[gateway]).toBe(required);
    const ordinary = compact && "FAST_RHO_ROLLOUT_SUBMISSION_VERSION" in submission &&
      submission.FAST_RHO_ROLLOUT_SUBMISSION_VERSION===1;
    expect(read(f.db).progressiveExecution?.fastRhoRolloutVersion).toBe(ordinary ? 1 : undefined);
    expect(read(f.db).progressiveExecution?.fastRhoRolloutEngineBuild).toBe(ordinary ? "controller-test-gateway" : undefined);
    expect(read(f.db).progressiveExecution?.[worker]).toBeUndefined();
    for (const [version,projection] of [[undefined,1],[v2 ? 1 : 2,1],[true,1],[String(required),1],
      [required,undefined],[required,true],[required,2],[required,"1"],[required,1]]) {
      await vi.advanceTimersByTimeAsync(30_001);
      probe(f.db,selected,true);
      lookup.mockResolvedValue({...workers,...base,[versionKey]:version,fast_gas_projection_version:projection});
      await refreshProgressiveWorkerCapabilities(f.db,f.engine,selected);
      const expected = version===required && projection===1 ? required : undefined;
      expect(read(f.db).progressiveExecution?.[worker]).toBe(expected);
      expect(read(f.db).progressiveExecution?.fastGasProjectionVersion).toBe(expected ? 1 : undefined);
      if (v2) expect(read(f.db).progressiveExecution?.fastGasSelectorVersion).toBeUndefined();
      if (compact) expect(read(f.db).progressiveExecution?.fastRhoTailVersion).toBeUndefined();
      expect(read(f.db).progressiveExecution?.fastWakeVersion).toBeUndefined();
      expect(progressiveWorkerCapabilityMetadata(f.db,performance.now(),"other")
        .progressiveExecution?.[worker]).toBeUndefined();
    }
    if (!compact) expect(f.fastRhoTailV2Workers).not.toHaveBeenCalled();
    if (!v2 || compact) expect(f.fastGasSelectorV2Workers).not.toHaveBeenCalled();
    if (!gas) expect(f.fastGasSelectorWorkers).not.toHaveBeenCalled();
    if (gas || v2) expect(f.fastRhoTailWorkers).not.toHaveBeenCalled();
    expect(f.fastWakeWorkers).not.toHaveBeenCalled();
    if (compact) {
      const sample = read(f.db);
      for (const change of [
        {fastRhoTailGatewayVersion:undefined}, {fastRhoTailV2GatewayVersion:undefined},
        {fastRhoTailV2Version:"2"}, {fastRhoTailV2Version:1}, {fastGasProjectionVersion:undefined},
        {engine:OPENCFD_2606_ENGINE}, {meshRecoveryVersion:4}, {executionPools:["other"]},
      ]) expect(parseProgressiveRemoteCapabilities({...sample.progressiveExecution,...change})
        ?.fastRhoTailV2Version).toBeUndefined();
      expect(observedProgressiveRemoteCapabilities(sample,
        new Date(Date.parse(sample.progressiveExecutionObservedAt!)+60_000))).toBeNull();
      await vi.advanceTimersByTimeAsync(30_001);
      probe(f.db,selected,true);
      lookup.mockRejectedValueOnce(new Error("offline"));
      await refreshProgressiveWorkerCapabilities(f.db,f.engine,selected);
      expect(read(f.db).progressiveExecution?.fastRhoTailV2Version).toBeUndefined();
      expect(read(f.db).progressiveExecution?.fastRhoTailV2GatewayVersion).toBe(2);
    }
    probe(f.db,selected,false);
    expect(read(f.db).progressiveExecution?.[worker]).toBeUndefined();
    expect(read(f.db).progressiveExecution?.fastGasProjectionVersion).toBeUndefined();
  });

  it("requires a fresh, separate finite D worker proof tied to the registration and gateway", async () => {
    vi.useFakeTimers();
    vi.spyOn(performance,"now").mockImplementation(()=>Date.now());
    const f = serviceFixture();
    const {health,inventory,workers} = wakeFixture();
    const gateway = {fast_finite_d_version:1, build_id:"reviewed-finite-d"};
    f.healthDetails.mockResolvedValue({...health,...gateway});
    f.inventory.mockResolvedValue({...inventory,...gateway});
    await refreshProgressiveWorkerCapabilities(f.db,f.engine,selected);
    expect(f.fastFiniteDWorkers).not.toHaveBeenCalled();
    const capabilities = () => read(f.db).progressiveExecution;
    expect(capabilities()).toMatchObject({fastFiniteDGatewayVersion:1,fastFiniteDEngineBuild:gateway.build_id});
    expect(capabilities()?.fastFiniteDVersion).toBeUndefined();
    for (const version of [undefined, true, "1", 2, 1]) {
      await vi.advanceTimersByTimeAsync(30_001);
      recordFastFiniteDProbeRequest(f.db,selected,true);
      f.fastFiniteDWorkers.mockResolvedValue({...workers,fast_finite_d_version:version});
      await refreshProgressiveWorkerCapabilities(f.db,f.engine,selected);
      expect(capabilities()?.fastFiniteDVersion).toBe(version===1 ? 1 : undefined);
      expect(capabilities()?.fastGasProjectionVersion).toBeUndefined();
      expect(progressiveWorkerCapabilityMetadata(f.db,performance.now(),"other")
        .progressiveExecution?.fastFiniteDVersion).toBeUndefined();
    }
    for (const change of [{fastFiniteDEngineBuild:""}, {fastFiniteDGatewayVersion:undefined},
      {engine:OPENCFD_2606_ENGINE}, {meshRecoveryVersion:4}, {executionPools:["other"]}])
      expect(parseProgressiveRemoteCapabilities({...capabilities(),...change})?.fastFiniteDVersion).toBeUndefined();
    recordFastFiniteDProbeRequest(f.db,selected,false);
    expect(capabilities()?.fastFiniteDVersion).toBeUndefined();
    expect(f.fastRhoTailV2Workers).not.toHaveBeenCalled();
    expect(f.fastGasSelectorV2Workers).not.toHaveBeenCalled();
  });

  it("uses only the ordinary two HTTP reads until this registration receives the pilot hint", async () => {
    vi.useFakeTimers();
    vi.spyOn(performance, "now").mockImplementation(() => Date.now());
    const f = serviceFixture();
    const { health, inventory } = wakeFixture();
    f.healthDetails.mockResolvedValue(health);
    f.inventory.mockResolvedValue(inventory);
    await refreshProgressiveWorkerCapabilities(f.db, f.engine, selected);
    expect(f.healthDetails).toHaveBeenCalledOnce();
    expect(f.inventory).toHaveBeenCalledOnce();
    expect(f.fastWakeWorkers).not.toHaveBeenCalled();
    expect(read(f.db).progressiveExecution?.fastWakeGatewayVersion).toBe(1);
    expect(read(f.db).progressiveExecution?.fastWakeVersion).toBeUndefined();
    recordFastWakeProbeRequest(f.db, "different-worker", true);
    await vi.advanceTimersByTimeAsync(30_001);
    await refreshProgressiveWorkerCapabilities(f.db, f.engine, selected);
    expect(f.fastWakeWorkers).not.toHaveBeenCalled();
    recordFastWakeProbeRequest(f.db, selected, true);
    await vi.advanceTimersByTimeAsync(30_001);
    await Promise.all([1, 2].map(() => refreshProgressiveWorkerCapabilities(f.db, f.engine, selected)));
    expect(f.fastWakeWorkers).toHaveBeenCalledOnce();
    expect(read(f.db).progressiveExecution?.fastWakeVersion).toBe(1);
    expect(progressiveWorkerCapabilityMetadata(f.db, performance.now(), "other")
      .progressiveExecution?.fastWakeVersion).toBeUndefined();
    await vi.advanceTimersByTimeAsync(30_001);
    expect(read(f.db).progressiveExecution?.fastWakeVersion).toBeUndefined();
    await refreshProgressiveWorkerCapabilities(f.db, f.engine, selected);
    expect(f.fastWakeWorkers).toHaveBeenCalledOnce();
    expect(read(f.db).progressiveExecution?.solverBudgetVersion).toBe(2);
  });

  it.each(["missing", "old", "mistyped", "foreign", "wrong pool", "unavailable"])(
    "keeps ordinary routing but refuses a %s worker confirmation", async failure => {
      const f = serviceFixture();
      const { health, inventory, workers } = wakeFixture();
      f.healthDetails.mockResolvedValue(health);
      f.inventory.mockResolvedValue(inventory);
      const proof = {
        missing: null, old: { ...workers, fast_wake_version: 2 },
        mistyped: { ...workers, fast_wake_version: true },
        foreign: { ...workers, engine: OPENCFD_2606_ENGINE },
        "wrong pool": { ...workers, execution_pool: "other" },
      };
      if (failure === "unavailable") f.fastWakeWorkers.mockRejectedValue(new Error("offline"));
      else f.fastWakeWorkers.mockResolvedValue(proof[failure as keyof typeof proof]);
      recordFastWakeProbeRequest(f.db, selected, true);
      await refreshProgressiveWorkerCapabilities(f.db, f.engine, selected);
      expect(f.fastWakeWorkers).toHaveBeenCalledOnce();
      const observed = read(f.db).progressiveExecution;
      expect(observed?.fastWakeVersion).toBeUndefined();
      expect(observed?.solverBudgetVersion).toBe(2);
    });

  it.each([
    [1, 1, 1], [undefined, undefined, undefined], [1, undefined, undefined],
    [undefined, 1, undefined], [2, 1, undefined], [1, 2, undefined],
    ["1", 1, undefined], [1, true, undefined],
  ])("requires both live versions (%s, %s)", async (a, b, expected) => {
    const { db, healthDetails, inventory, engine } = serviceFixture();
    const fixture = wakeFixture();
    healthDetails.mockResolvedValue({ ...fixture.health, fast_wake_version: a });
    inventory.mockResolvedValue({ ...fixture.inventory, fast_wake_version: b });
    recordFastWakeProbeRequest(db, selected, true);
    await refreshProgressiveWorkerCapabilities(db, engine, selected);
    const heartbeat = read(db);
    const capabilities = observedProgressiveRemoteCapabilities(heartbeat, new Date());
    expect(capabilities?.solverBudgetVersion).toBe(2);
    expect(capabilities?.fastWakeVersion).toBe(expected);
    const expired = new Date(Date.parse(heartbeat.progressiveExecutionObservedAt!) + 60_000);
    expect(observedProgressiveRemoteCapabilities(heartbeat, expired)).toBeNull();
  });

  it("does not grant a forged version, adapter, mesh strategy or unrelated queue", async () => {
    const f = serviceFixture();
    const { health, inventory } = wakeFixture();
    f.healthDetails.mockResolvedValue(health);
    f.inventory.mockResolvedValue(inventory);
    recordFastWakeProbeRequest(f.db, selected, true);
    await refreshProgressiveWorkerCapabilities(f.db, f.engine, selected);
    const positive = read(f.db).progressiveExecution;
    expect(positive?.fastWakeVersion).toBe(1);
    for (const change of [
      { fastWakeVersion: "1" }, { fastWakeVersion: true }, { fastWakeVersion: 2 },
      { fastWakeGatewayVersion: undefined }, { fastWakeGatewayVersion: "1" },
      { engine: OPENCFD_2606_ENGINE }, { meshRecoveryVersion: 4 }, { executionPools: ["other"] },
    ]) {
      const parsed = parseProgressiveRemoteCapabilities({ ...positive, ...change });
      expect(parsed?.solverBudgetVersion).toBe(2);
      expect(parsed?.fastWakeVersion).toBeUndefined();
    }
    const wrongPool = serviceFixture();
    inventory.engines![0].routing_key = "other";
    wrongPool.healthDetails.mockResolvedValue(health);
    wrongPool.inventory.mockResolvedValue(inventory);
    recordFastWakeProbeRequest(wrongPool.db, selected, true);
    await refreshProgressiveWorkerCapabilities(wrongPool.db, wrongPool.engine, selected);
    const advertised = read(wrongPool.db).progressiveExecution;
    expect(advertised?.executionPools).toEqual(["other"]);
    expect(advertised?.fastWakeVersion).toBeUndefined();
  });

  it("withdraws only the experimental capability immediately on failed refresh", async () => {
    vi.useFakeTimers();
    vi.spyOn(performance, "now").mockImplementation(() => Date.now());
    const f = serviceFixture();
    const { health, inventory } = wakeFixture();
    f.healthDetails.mockResolvedValue(health);
    f.inventory.mockResolvedValue(inventory);
    recordFastWakeProbeRequest(f.db, selected, true);
    await refreshProgressiveWorkerCapabilities(f.db, f.engine, selected);
    const previous = read(f.db);
    expect(previous.progressiveExecution?.fastWakeVersion).toBe(1);
    f.inventory.mockRejectedValue(new Error("offline"));
    await vi.advanceTimersByTimeAsync(30_001);
    await refreshProgressiveWorkerCapabilities(f.db, f.engine, selected);
    const next = read(f.db);
    expect(next.progressiveExecutionObservedAt).toBe(previous.progressiveExecutionObservedAt);
    expect(next.progressiveExecution?.solverBudgetVersion).toBe(2);
    expect(next.progressiveExecution?.fastWakeVersion).toBeUndefined();
  });

  it("cannot compose a local or unsupported lease even with forged recipe metadata", async () => {
    const { request } = wakeFixture();
    const lease = { stage: 2, recipe: { mesh: request.mesh, fastWakeVersion: 1 } } as unknown as ProgressiveCfdLease;
    const transaction = vi.fn();
    for (const extra of [{ fastWakeVersion: 1 }, { remoteSolverId: "worker" },
      { remoteSolverId: "worker", fastWakeVersion: 2 }]) {
      await expect(composeProgressiveCfdJob({ transaction } as unknown as DB, [lease], {
        meshRecoveryVersion: 3, solverBudgetVersion: 2, cpuSlots: 1, ...extra,
      })).rejects.toThrow("FAST wake");
    }
    const compact = { stage:2, remainingActiveSeconds:900, fastPilot:{solverId:"worker",windowId:"window"},
      recipe:{recipe_id:"openfoam-fast-rho-tail-v2",mesh:{mesher:"blockmesh-cgrid"}} } as unknown as ProgressiveCfdLease;
    const worker = {remoteSolverId:"worker",meshRecoveryVersion:3,solverBudgetVersion:2,cpuSlots:1,fastRhoTailV2Version:2};
    for (const extra of [{fastPilot:undefined},{stage:3},{remainingActiveSeconds:899},
      {budgetExtension:{}},{recoveryPlanId:"plan"},{localStepPolicyId:"local"}]) {
      await expect(composeProgressiveCfdJob({transaction} as unknown as DB,
        [{...compact,...extra} as ProgressiveCfdLease],worker)).rejects.toThrow("FAST rho tail");
    }
    await expect(composeProgressiveCfdJob({transaction} as unknown as DB,[compact],
      {...worker,fastRhoTailV2Version:undefined,fastRhoTailVersion:1})).rejects.toThrow("FAST rho tail");
    await expect(composeProgressiveCfdJob({transaction} as unknown as DB,[compact,compact],worker))
      .rejects.toThrow("FAST rho tail");
    expect(transaction).not.toHaveBeenCalled();
  });

  it("does not trust payload versions or let unknown or secondary wake meshes bypass the client", async () => {
    const { request, health, inventory } = wakeFixture();
    const engine = new EngineClient("http://isolated.invalid");
    const transport = vi.fn(async (url: string) => Response.json(url.endsWith("/health")
      ? { ...health, fast_wake_version: undefined, build_id: "05399527" } : inventory));
    vi.stubGlobal("fetch", transport);
    const forged = { ...request, fast_wake_version: 1, fastWakeVersion: 1 };
    await expect(engine.submitPolar(forged)).rejects.toMatchObject({ code: "fast_wake_version_mismatch" });
    for (const change of [
      { mesh: { mesher: "blockmesh-cgrid-fast-wake-v2" } },
      { mesh: { mesher: "blockmesh-cgrid" } },
      { urans_mesh: { ...request.mesh, target_y_plus: 1 } },
      { expected_execution_pool: "other" }, { expected_engine: OPENCFD_2606_ENGINE },
      { resources: { ...request.resources, solver_processes: 2 } },
    ])
      await expect(engine.submitPolar({ ...request, ...change })).rejects.toMatchObject({ code: "fast_wake_version_mismatch" });
    expect(transport.mock.calls.map(([url]) => url)).toEqual([
      "http://isolated.invalid/health", "http://isolated.invalid/capabilities",
    ]);
  });

  it.each(["rho", "rho v2", "gas selector", "gas selector v2"])("refuses an older or changed %s execution, then posts only the single reviewed request", async family => {
    const compact = family==="rho v2";
    const v2 = compact || family==="gas selector v2";
    const gas = family==="gas selector" || family==="gas selector v2";
    const marker = gas ? "fast_gas_selector_version" : "fast_rho_tail_version";
    const basePath = gas ? "/capabilities/fast-gas-selector-workers" : "/capabilities/fast-rho-tail-workers";
    const path = basePath + (v2 ? "?version=2" : "");
    const { sourceAirModel } = await import("../../../packages/core/test/fixtures/source-air-model");
    const { request, health, inventory, workers, engine, pool } = wakeFixture();
    request.speeds = [90];
    if (gas) request.airfoil.points = [[2,0],[1,0.1],[0,0],[1,-0.1],[2,0]];
    request.fluid = { gas: sourceAirModel(), density: 1.225, kinematic_viscosity: 1.5e-5 };
    request.flow_state = { temperature_k: 288.15, pressure_pa: 101325 };
    if (compact) {
      const air = sourceAirModel();
      const density = 101325/(air.gas_constant*288.15);
      request.airfoil.points = [[1,0.001],[0.5,0.05],[0,0],[0.5,-0.05],[1,-0.001]];
      request.fluid = {gas:air,density,kinematic_viscosity:air.reference_dynamic_viscosity/density};
      request.roughness = {sand_grain_height:0,roughness_constant:0.5};
      request.solver!.turbulence = {model:"kOmegaSST",intensity:0.001,viscosity_ratio:10};
    }
    for (const mesh of [request.mesh!, request.urans_mesh!, request.urans_precalc_mesh!])
      mesh.mesher = "blockmesh-cgrid";
    Object.assign(request.solver!, {
      [marker]: v2 ? 2 : 1, flow_solver_family: "rhoSimpleFoam", turbulent_prandtl: 0.85, n_iterations: 2300,
    });
    request.resources!.case_solver_budget_seconds = 900;
    const client = new EngineClient("http://isolated.invalid", { controlPlaneToken: "fixture" });
    let installed = false;
    let legacy = "";
    const v2Markers = (side:string) => v2 && legacy !== "v2-"+side
      ? compact ? {fast_rho_tail_v2_version:2} : {fast_gas_selector_v2_version:2} : {};
    const posted: unknown[] = [];
    const preflight = (candidate: typeof request) => gas
      ? client.prepareFastGasSelectorSubmission(candidate) : compact
      ? client.prepareFastRhoTailSubmission(candidate) : client.submitPolar(candidate);
    const calls: string[] = [];
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      calls.push(url);
      if (url.endsWith("/health")) return Response.json(installed
        ? { ...health, [marker]: 1, ...v2Markers("health"), fast_gas_projection_version:legacy==="health" ? undefined : 1 }
        : { ...health, build_id: "05399527" });
      if (url.endsWith("/capabilities")) return Response.json({ ...inventory, [marker]: 1, ...v2Markers("inventory"),
        fast_gas_projection_version:legacy==="inventory" ? undefined : 1 });
      if (url.endsWith(path)) {
        expect(new Headers(init.headers).get("authorization")).toBe("Bearer fixture");
        expect(init.redirect).toBe("error");
        return Response.json({ ...workers, [marker]: 1, ...v2Markers("workers"), fast_gas_projection_version:legacy==="workers" ? undefined : 1 });
      }
      expect(new Headers(init.headers).has("authorization")).toBe(false);
      posted.push(JSON.parse(String(init.body)));
      return Response.json({ state: "pending", requested_engine: engine, requested_execution_pool: pool });
    });
    if (gas || compact) {
      await expect(client.submitPolar(request)).rejects.toThrow("registered start authorization");
      expect(calls).toEqual([]);
    }
    await expect(preflight(request)).rejects.toMatchObject({ code: marker + "_mismatch" });
    installed = true;
    for (legacy of ["health","inventory","workers",...(v2 ? ["v2-health","v2-inventory","v2-workers"] : [])])
      await expect(preflight(request)).rejects.toMatchObject({code:marker+"_mismatch"});
    expect(posted).toEqual([]);
    legacy = "";
    for (const edit of [{ [marker]: true }, { compressible_pressure_consistent: true },
      { compressible_startup: "freestream" }, { momentum_scheme: "upwind" }, { n_iterations: 2301 }]) {
      const bad = structuredClone(request);
      Object.assign(bad.solver!, edit);
      await expect(preflight(bad)).rejects.toMatchObject({ code: marker + "_mismatch" });
    }
    if (compact) {
      for (const change of [
        {speeds:[166]}, {aoa:{angles:[0,1]}}, {fluid:{...request.fluid,density:request.fluid!.density!*1.01}},
        {roughness:{...request.roughness,sand_grain_height:0.001}},
        {airfoil:{points:[[1,0],[0.5,0.05],[0,0],[0.5,-0.05],[1,0]] as [number,number][]}},
        {mesh:{...request.mesh,target_y_plus:1},urans_mesh:undefined,urans_precalc_mesh:undefined},
        {mesh:{...request.mesh,mesher:"blockmesh-cgrid-finite-compact-v1"}},
        {urans_mesh:{...request.mesh,target_y_plus:1}},
        {solver:{...request.solver,fast_gas_selector_version:2 as const}},
        {resources:{...request.resources,case_solver_budget_seconds:901}},
      ]) await expect(preflight({...request,...change})).rejects.toMatchObject({code:marker+"_mismatch"});
    }
    if (gas) {
      // BACJ repeats the first point after a finite vertical segment. Test
      // both orientations and a rescaled contour with a nonunit chord.
      const capped = [[1,0.00095],[0.99,0.00315],[0,0],[0.99,0.00061],[1,-0.00041],[1,0.00095]];
      for (const points of [capped,[...capped].reverse(),capped.map(([x,y])=>[x*2,y*2]),
        capped.map(([x,y])=>[x,-y]).reverse(), [[1,0],[0,0],[0.99999,0]], [[1,0],[0,0],[1,1e-14]]]) {
        const bad = structuredClone(request);
        bad.airfoil.points = points as [number,number][];
        await expect(preflight(bad)).rejects.toMatchObject({code:marker+"_mismatch"});
      }
      for (const bad of [
        {...request,solver:{...request.solver,fast_rho_tail_version:1 as const}},
        {...request,mesh:{...request.mesh!,mesher:"blockmesh-cgrid-fast-wake-v1"}},
        {...request,resources:{...request.resources,case_solver_budget_seconds:901}},
        {...request,speeds:[120]}, {...request,aoa:{angles:[0,1]}},
      ]) await expect(preflight(bad)).rejects.toMatchObject({code:marker+"_mismatch"});
    }
    const original = structuredClone(request);
    const send = gas ? await client.prepareFastGasSelectorSubmission(request) : await client.prepareFastRhoTailSubmission(request);
    if (v2) {
      expect(calls).toContain("http://isolated.invalid"+path);
      expect(calls).not.toContain("http://isolated.invalid"+basePath);
    }
    request.speeds[0] = 166;
    await send();
    expect(send).toThrow("expired");
    expect(posted).toEqual([original]);
  });

  it("binds live readiness to one exact request and expires before an unstarted post", async () => {
    const { health, inventory, workers, request, engine: logical, pool } = wakeFixture();
    const client = new EngineClient("http://isolated.invalid", { controlPlaneToken: "fixture" });
    const original = structuredClone(request);
    const posts: unknown[] = [];
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      if (url.endsWith("/health")) return Response.json(health);
      if (url.endsWith("/capabilities")) return Response.json(inventory);
      if (url.endsWith("/capabilities/fast-wake-workers")) {
        expect(new Headers(init.headers).get("authorization")).toBe("Bearer fixture");
        expect(init.redirect).toBe("error");
        expect(new Headers(init.headers).get("cache-control")).toBe("no-store, no-cache");
        return Response.json(workers);
      }
      expect(new Headers(init.headers).has("authorization")).toBe(false);
      posts.push(JSON.parse(String(init.body)));
      return Response.json({ state: "pending", requested_engine: logical, requested_execution_pool: pool });
    });
    const clock = vi.spyOn(performance, "now").mockReturnValue(0);
    const expired = await client.prepareFastWakeSubmission(request);
    clock.mockReturnValue(60_000);
    expect(expired).toThrow("expired");
    const send = await client.prepareFastWakeSubmission(request);
    request.aoa.angles = [5];
    await send();
    expect(send).toThrow("expired");
    expect(posts).toEqual([original]);
  });
});

it.each([undefined, 0, 1, 2])("advertises only the supported staged checkpoint reader (%s)", async version => {
  const fixture = serviceFixture();
  const health = await fixture.healthDetails();
  fixture.healthDetails.mockResolvedValue({ ...health, checkpoint_archive_version: version });
  await refreshProgressiveWorkerCapabilities(fixture.db, fixture.engine);
  const metadata = progressiveWorkerCapabilityMetadata(fixture.db);
  const capabilities = parseProgressiveRemoteCapabilities(metadata.progressiveExecution);
  expect(capabilities).toBeTruthy();
  expect(capabilities?.checkpointArchiveVersion).toBe(version === 1 ? 1 : undefined);
});

it("refreshes remote eligibility beyond sixty seconds without a controller tick and stops cleanly", async () => {
  vi.useFakeTimers();
  vi.spyOn(performance, "now").mockImplementation(() => Date.now());
  const fixture = serviceFixture();
  const owner = new AbortController();
  const running = runProgressiveWorkerCapabilityService(
    fixture.db,
    fixture.engine,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(
    progressiveWorkerCapabilityMetadata(fixture.db).progressiveExecution,
  ).toEqual(capabilities());
  const first = progressiveWorkerCapabilityMetadata(
    fixture.db,
  ).progressiveExecutionObservedAt;
  await vi.advanceTimersByTimeAsync(70000);
  expect(fixture.healthDetails).toHaveBeenCalledTimes(3);
  expect(
    progressiveWorkerCapabilityMetadata(fixture.db).progressiveExecution,
  ).toEqual(capabilities());
  expect(
    progressiveWorkerCapabilityMetadata(fixture.db)
      .progressiveExecutionObservedAt,
  ).not.toBe(first);
  owner.abort();
  await running;
  await vi.advanceTimersByTimeAsync(60000);
  expect(fixture.healthDetails).toHaveBeenCalledTimes(3);
});

it("clears eligibility when the role is disabled without probing the engine", async () => {
  vi.useFakeTimers();
  vi.spyOn(performance, "now").mockImplementation(() => Date.now());
  const fixture = serviceFixture();
  await refreshProgressiveWorkerCapabilities(fixture.db, fixture.engine);
  fixture.execute.mockResolvedValue([{ remote_solver_enabled: false }]);
  const owner = new AbortController();
  const running = runProgressiveWorkerCapabilityService(
    fixture.db,
    fixture.engine,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(
    progressiveWorkerCapabilityMetadata(fixture.db).progressiveExecution,
  ).toBeNull();
  expect(fixture.healthDetails).toHaveBeenCalledOnce();
  owner.abort();
  await running;
});

it("bounds a slow observation, shares concurrent refreshes and ignores a late response", async () => {
  vi.useFakeTimers();
  vi.spyOn(performance, "now").mockImplementation(() => Date.now());
  const fixture = serviceFixture();
  await refreshProgressiveWorkerCapabilities(fixture.db, fixture.engine);
  const sampledAt = progressiveWorkerCapabilityMetadata(
    fixture.db,
  ).progressiveExecutionObservedAt;
  await vi.advanceTimersByTimeAsync(30001);
  let release: (value: unknown) => void = () => {};
  fixture.healthDetails.mockImplementationOnce(
    () =>
      new Promise((resolve) => {
        release = resolve;
      }),
  );
  const first = refreshProgressiveWorkerCapabilities(
    fixture.db,
    fixture.engine,
  );
  const second = refreshProgressiveWorkerCapabilities(
    fixture.db,
    fixture.engine,
  );
  await vi.advanceTimersByTimeAsync(4999);
  expect(fixture.healthDetails).toHaveBeenCalledTimes(2);
  expect(
    progressiveWorkerCapabilityMetadata(fixture.db).progressiveExecution,
  ).not.toBeNull();
  await vi.advanceTimersByTimeAsync(1);
  await Promise.all([first, second]);
  expect(
    progressiveWorkerCapabilityMetadata(fixture.db).progressiveExecution,
  ).not.toBeNull();
  expect(
    progressiveWorkerCapabilityMetadata(fixture.db)
      .progressiveExecutionObservedAt,
  ).toBe(sampledAt);
  await refreshProgressiveWorkerCapabilities(fixture.db, fixture.engine);
  expect(fixture.healthDetails).toHaveBeenCalledTimes(2);
  await vi.advanceTimersByTimeAsync(24999);
  expect(
    progressiveWorkerCapabilityMetadata(fixture.db).progressiveExecution,
  ).toBeNull();
  release({
    status: "ok",
    solver_budget_version: 2,
    mesh_recovery_version: 1,
    urans_recovery_version: 14,
    supported_engines: [OPENCFD_2606_ENGINE],
  });
  await vi.advanceTimersByTimeAsync(0);
  expect(
    progressiveWorkerCapabilityMetadata(fixture.db).progressiveExecution,
  ).toBeNull();
});
it("drains a bounded in-flight observation during shutdown without scheduling another probe", async () => {
  vi.useFakeTimers();
  vi.spyOn(performance, "now").mockImplementation(() => Date.now());
  const fixture = serviceFixture();
  fixture.healthDetails.mockImplementation(() => new Promise(() => {}));
  const owner = new AbortController();
  let finished = false;
  const running = runProgressiveWorkerCapabilityService(
    fixture.db,
    fixture.engine,
    owner.signal,
  ).then(() => {
    finished = true;
  });
  await vi.advanceTimersByTimeAsync(1000);
  owner.abort();
  await vi.advanceTimersByTimeAsync(3999);
  expect(finished).toBe(false);
  await vi.advanceTimersByTimeAsync(1);
  await running;
  expect(finished).toBe(true);
  expect(
    progressiveWorkerCapabilityMetadata(fixture.db).progressiveExecution,
  ).toBeNull();
  await vi.advanceTimersByTimeAsync(60000);
  expect(fixture.healthDetails).toHaveBeenCalledOnce();
});

function capabilities() {
  return {
    version: 1,
    solverBudgetVersion: 2,
    meshRecoveryVersion: 1,
    uransRecoveryVersion: 14,
    engine: { ...OPENCFD_2606_ENGINE },
    executionPools: ["isolated-pool"],
  };
}

describe("remote progressive capability admission", () => {
  it("retains a valid capability observation across a transient refresh failure", async () => {
    const db = {} as DB;
    let now = 1000;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => now);
    const healthDetails = vi.fn(async () => ({
      status: "ok",
      version: "fixture",
      solver_budget_version: 2,
      mesh_recovery_version: 1,
      urans_recovery_version: 14,
      supported_engines: [OPENCFD_2606_ENGINE],
    }));
    const inventory = vi.fn(async () => ({
      solver_budget_version: 2,
      default_engine: OPENCFD_2606_ENGINE,
      engines: [
        {
          engine: OPENCFD_2606_ENGINE,
          routing_key: "isolated-pool",
          analysis_methods: ["rans"],
          steady: true,
          transient: true,
          mesh_evidence: true,
          volume_fields: true,
          stored_media: true,
          custom_field_rendering: true,
          multi_element_geometry: false,
          supported_turbulence_models: ["kOmegaSST"],
          supported_image_fields: ["pressure"],
        },
      ],
    }));
    const engine = {
      healthDetails,
      capabilities: inventory,
    } as unknown as EngineClient;
    try {
      expect(
        progressiveWorkerCapabilityMetadata(db).progressiveExecution,
      ).toBeNull();
      await Promise.all([
        refreshProgressiveWorkerCapabilities(db, engine),
        refreshProgressiveWorkerCapabilities(db, engine),
      ]);
      expect(healthDetails).toHaveBeenCalledTimes(1);
      expect(inventory).toHaveBeenCalledWith({ timeoutMs: 5000 });
      expect(
        progressiveWorkerCapabilityMetadata(db).progressiveExecution,
      ).toEqual(capabilities());
      const sampledAt =
        progressiveWorkerCapabilityMetadata(db).progressiveExecutionObservedAt;
      expect(Number.isFinite(Date.parse(sampledAt!))).toBe(true);
      now += 30001;
      healthDetails.mockRejectedValueOnce(
        new Error("isolated gateway unavailable"),
      );
      await refreshProgressiveWorkerCapabilities(db, engine);
      expect(
        progressiveWorkerCapabilityMetadata(db).progressiveExecution,
      ).not.toBeNull();
      now += 30000;
      expect(
        progressiveWorkerCapabilityMetadata(db).progressiveExecution,
      ).toBeNull();
      now += 1;
      await refreshProgressiveWorkerCapabilities(db, engine);
      expect(
        progressiveWorkerCapabilityMetadata(db).progressiveExecution,
      ).not.toBeNull();
      now += 60000;
      expect(progressiveWorkerCapabilityMetadata(db)).toEqual({
        progressiveExecution: null,
        progressiveExecutionObservedAt: null,
      });
    } finally {
      clock.mockRestore();
    }
  });

  it.each([
    ["incompatible response", { status: "degraded" }],
    [
      "malformed identity response",
      {
        status: "ok",
        solver_budget_version: 2,
        mesh_recovery_version: 1,
        urans_recovery_version: 14,
        supported_engines: [{ version: "not-an-engine" }],
      },
    ],
  ])(
    "invalidates a previously valid observation after an answered %s",
    async (_label, healthPatch) => {
      const db = {} as DB;
      let now = 1000;
      const clock = vi.spyOn(performance, "now").mockImplementation(() => now);
      const fixture = serviceFixture();
      await refreshProgressiveWorkerCapabilities(db, fixture.engine);
      now += 30001;
      fixture.healthDetails.mockResolvedValueOnce(healthPatch);
      await refreshProgressiveWorkerCapabilities(db, fixture.engine);
      expect(progressiveWorkerCapabilityMetadata(db)).toEqual({
        progressiveExecution: null,
        progressiveExecutionObservedAt: null,
      });
      now += 1;
      await refreshProgressiveWorkerCapabilities(db, fixture.engine);
      expect(fixture.healthDetails).toHaveBeenCalledTimes(2);
      clock.mockRestore();
    },
  );

  it("invalidates an explicit engine identity mismatch without treating it as transport failure", async () => {
    const db = {} as DB;
    let now = 1000;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => now);
    const fixture = serviceFixture();
    await refreshProgressiveWorkerCapabilities(db, fixture.engine);
    now += 30001;
    fixture.healthDetails.mockRejectedValueOnce(
      new EngineError(
        "engine identity mismatch",
        undefined,
        ENGINE_IDENTITY_MISMATCH_CODE,
      ),
    );
    await refreshProgressiveWorkerCapabilities(db, fixture.engine);
    expect(progressiveWorkerCapabilityMetadata(db)).toEqual({
      progressiveExecution: null,
      progressiveExecutionObservedAt: null,
    });
    clock.mockRestore();
  });
  it("retains exact advertised capabilities without fabricating unsteady support", () => {
    const source = capabilities();
    const parsed = parseProgressiveRemoteCapabilities(source);
    expect(parsed).toEqual(source);
    source.executionPools[0] = "changed";
    source.engine.version = "other";
    expect(parsed?.executionPools).toEqual(["isolated-pool"]);
    expect(parsed?.engine.version).toBe("2606");
    expect(
      parseProgressiveRemoteCapabilities({
        ...capabilities(),
        uransRecoveryVersion: null,
      })?.uransRecoveryVersion,
    ).toBeNull();
  });

  it.each([
    null,
    undefined,
    {},
    [],
    { ...capabilities(), version: 2 },
    { ...capabilities(), solverBudgetVersion: 1 },
    { ...capabilities(), solverBudgetVersion: "2" },
    { ...capabilities(), meshRecoveryVersion: null },
    { ...capabilities(), meshRecoveryVersion: -1 },
    { ...capabilities(), meshRecoveryVersion: 1.5 },
    { ...capabilities(), uransRecoveryVersion: undefined },
    { ...capabilities(), uransRecoveryVersion: Infinity },
    { ...capabilities(), engine: { version: "2606" } },
    { ...capabilities(), executionPools: [] },
    { ...capabilities(), executionPools: [""] },
    { ...capabilities(), executionPools: ["pool", "pool"] },
    { ...capabilities(), executionPools: [null] },
    {
      ...capabilities(),
      executionPools: Array.from({ length: 17 }, (_, index) => `pool-${index}`),
    },
  ])(
    "withholds admission for malformed or ambiguous capabilities %#",
    (value) => {
      expect(parseProgressiveRemoteCapabilities(value)).toBeNull();
    },
  );
});
