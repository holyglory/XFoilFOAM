import { afterEach, describe, expect, it, vi } from "vitest";
import { monitorEventLoopDelay, performance } from "node:perf_hooks";
import type { DB, Sql } from "@aerodb/db";
import { acknowledgeProgressiveRemoteStops } from "../src/progressive-remote-stop-receipt";
import { reconcileProgressiveRemoteProgress } from "../src/progressive-remote-progress";
import { runHubProgressProcess } from "../src/hub-progress-process";
import { runProgressiveHubProgressService } from "../src/progressive-hub-progress-service";
import { prepareProgressiveRemoteFleet } from "../src/progressive-remote-admission";
import { createSweeperPhaseDiagnostics } from "../src/progressive-phase-diagnostics";
import { createLiveReportAssistProcess } from "../src/live-report-assist-process";
import { mkdtemp,readFile,rm } from "node:fs/promises";
import { readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fork } from "node:child_process";
import { once } from "node:events";
const phaseDiagnostics = vi.hoisted(() => ({
  observe: undefined as typeof import("../src/progressive-phase-diagnostics").observeSweeperPhase | undefined,
}));
vi.mock("../src/progressive-phase-diagnostics", async () => {
  const actual = await vi.importActual<typeof import("../src/progressive-phase-diagnostics")>("../src/progressive-phase-diagnostics");
  return {
    ...actual,
    observeSweeperPhase: <T>(phase: Parameters<typeof actual.observeSweeperPhase>[0], work: () => Promise<T>) =>
      (phaseDiagnostics.observe ?? actual.observeSweeperPhase)(phase, work),
  };
});
vi.mock("../src/progressive-remote-admission", () => ({
  prepareProgressiveRemoteFleet: vi.fn(),
}));

vi.mock("../src/progressive-remote-stop-receipt", () => ({
  acknowledgeProgressiveRemoteStops: vi.fn(),
}));
vi.mock("../src/progressive-remote-progress", () => ({
  reconcileProgressiveRemoteProgress: vi.fn(),
}));
afterEach(() => {
  phaseDiagnostics.observe = undefined;
  vi.restoreAllMocks();
  vi.resetAllMocks();
  vi.useRealTimers();
});

it("keeps one persistent owner-driven assist, releases its whole reservation after drain, and falls back only after reaping",async()=>{
  vi.useRealTimers();
  const directory=await mkdtemp(join(tmpdir(),"live-assist-owners-")),events=join(directory,"events.ndjson");
  vi.stubEnv("LIVE_ASSIST_TEST_EVENTS",events);
  const root=new AbortController(),owner=new AbortController();
  const ids=["00000000-0000-4000-8000-000000000001"],reserved=new Set<string>();
  const claim=vi.fn(async()=>{for(const id of ids)reserved.add(id);return ids;});
  const release=vi.fn((ids:readonly string[])=>{for(const id of ids)reserved.delete(id);});
  const fallbackRelease=vi.fn(async()=>{});
  const fallback=vi.fn(()=>({release:fallbackRelease}));
  const assist=createLiveReportAssistProcess({signal:root.signal,claim,release,fallback,
    entry:new URL("../test-support/live-report-assist-peer.mjs",import.meta.url)});
  const log=async()=>String(await readFile(events,"utf8")).trim().split("\n").map(line=>JSON.parse(line));
  try{
    const first=await assist.acquire(ids[0]!,owner.signal),second=await assist.acquire(ids[0]!,owner.signal);
    expect(claim).toHaveBeenCalledOnce();expect(reserved.size).toBe(1);
    await first.release();expect(release).not.toHaveBeenCalled();
    await second.release();expect(release).toHaveBeenCalledOnce();expect(reserved.size).toBe(0);
    const third=await assist.acquire(ids[0]!,owner.signal);await third.release();
    expect(new Set((await log()).map(event=>event.pid)).size).toBe(1);
    for(const event of await log())expect(Object.keys(event).sort()).toEqual(event.kind==="start"
      ? ["executionId","jobIds","kind","owner","pid"] : ["kind","owner","pid"]);
    fallback.mockImplementation(()=>{
      expect(reserved.size).toBe(0);
      const pid=JSON.parse(readFileSync(events,"utf8").split("\n")[0]!).pid;
      expect(()=>process.kill(pid,0)).toThrow();
      return {release:fallbackRelease};
    });
    const failed=await assist.acquire("00000000-0000-4000-8000-000000000002",owner.signal);
    await vi.waitFor(()=>expect(fallback).toHaveBeenCalledOnce(),{timeout:10_000});
    await failed.release();expect(fallbackRelease).toHaveBeenCalledOnce();
  }finally{root.abort();await assist.close();await rm(directory,{recursive:true,force:true});vi.unstubAllEnvs();}
},30_000);

it("bounds isolated assist shutdown and keeps reservations until an unresponsive child has exited",async()=>{
  vi.useRealTimers();const directory=await mkdtemp(join(tmpdir(),"live-assist-drain-")),events=join(directory,"events.ndjson");
  vi.stubEnv("LIVE_ASSIST_TEST_EVENTS",events);
  const root=new AbortController(),owner=new AbortController(),release=vi.fn(),fallback=vi.fn();
  const assist=createLiveReportAssistProcess({signal:root.signal,claim:async()=>["00000000-0000-4000-8000-000000000001"],release,fallback,
    entry:new URL("../test-support/live-report-assist-peer.mjs",import.meta.url)});
  try{
    await assist.acquire("00000000-0000-4000-8000-000000000003",owner.signal);
    const pid=JSON.parse((await readFile(events,"utf8")).split("\n")[0]!).pid;
    root.abort();await new Promise(resolve=>setTimeout(resolve,100));
    expect(release).not.toHaveBeenCalled();expect(()=>process.kill(pid,0)).not.toThrow();
    await assist.close();expect(()=>process.kill(pid,0)).toThrow();
    expect(release).toHaveBeenCalledOnce();expect(fallback).not.toHaveBeenCalled();
  }finally{root.abort();await assist.close();await rm(directory,{recursive:true,force:true});vi.unstubAllEnvs();}
},15_000);

it.each([false,true])("terminates the isolated assist after its owning parent is killed (child CPU blocked: %s)",async(blocked)=>{
  vi.useRealTimers();vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE","hub");
  const directory=await mkdtemp(join(tmpdir(),"live-assist-parent-")),events=join(directory,"pid.json");
  vi.stubEnv("LIVE_ASSIST_TEST_EVENTS",events);
  vi.stubEnv("LIVE_ASSIST_TEST_BLOCKED",blocked?"1":"0");
  const parent=fork(new URL("../test-support/live-report-assist-parent.mjs",import.meta.url),[],
    {execArgv:["--import","tsx"],stdio:["ignore","ignore","ignore","ipc"]});
  let childPid:number|undefined;
  try{
    let timer:ReturnType<typeof setTimeout>|undefined;
    try {await Promise.race([once(parent,"message"),new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error("Assist parent readiness deadline")),30_000);})]);}
    finally {clearTimeout(timer);}
    const state=JSON.parse(await readFile(events,"utf8"));childPid=Number(state.child);
    expect(Number.isInteger(childPid) && childPid!>0).toBe(true);
    const closed=once(parent,"close");parent.kill("SIGKILL");await closed;
    await vi.waitFor(()=>{
      let running=false;
      try {running=readFileSync(`/proc/${childPid}/stat`,"utf8").split(") ")[1]!.charAt(0)!=="Z";}catch{}
      expect(running).toBe(false);
    },{timeout:10_000,interval:100});
  }finally{
    if(parent.exitCode===null && parent.signalCode===null)parent.kill("SIGKILL");
    if(childPid){try{process.kill(childPid,"SIGKILL");}catch{}}
    await rm(directory,{recursive:true,force:true});vi.unstubAllEnvs();
  }
},45_000);

function fixture() {
  vi.useFakeTimers();
  vi.spyOn(console, "log").mockImplementation(() => {});
  vi.mocked(prepareProgressiveRemoteFleet).mockResolvedValue({
    prepared: 0,
    deferred: 0,
    waiting: 1,
    waitingReasons: [],
    errors: [],
  });
  const listeners: Array<() => void> = [];
  const unlisten = vi.fn(async () => {});
  const notifications = {
    listen: vi.fn(async (_name: string, callback: () => void) => {
      listeners.push(callback);
      return { unlisten };
    }),
  } as unknown as Pick<Sql, "listen">;
  const db = {
    execute: vi.fn().mockResolvedValue([{ remote_solver_enabled: false }]),
  } as unknown as DB;
  vi.mocked(acknowledgeProgressiveRemoteStops).mockResolvedValue({
    acknowledged: 0,
    errors: [],
  });
  vi.mocked(reconcileProgressiveRemoteProgress).mockResolvedValue({
    applied: 0,
    indexed: 0,
    stopped: 0,
    settled: 0,
    waiting: 1,
    errors: [],
  });
  return {
    db,
    notifications,
    unlisten,
    notify: () => listeners.forEach((listener) => listener()),
  };
}

it("drains reports in the real hub child and finishes its parent's admission on shutdown", async () => {
  const scope = fixture();
  vi.useRealTimers();
  const controller = new AbortController();
  let resolve!: () => void;
  const pending = new Promise<void>((done) => { resolve = done; });
  vi.mocked(prepareProgressiveRemoteFleet).mockImplementationOnce(async () => {
    await pending;
    return {prepared: 0, deferred: 0, waiting: 0, waitingReasons: [], errors: []};
  });
  let stopped = false;
  const worker = runHubProgressProcess(scope.db, controller.signal).finally(() => { stopped = true; });
  try {
    await vi.waitFor(() => expect(prepareProgressiveRemoteFleet).toHaveBeenCalledWith(scope.db), {timeout: 30_000});
    expect(acknowledgeProgressiveRemoteStops).not.toHaveBeenCalled();
    expect(reconcileProgressiveRemoteProgress).not.toHaveBeenCalled();
    controller.abort();
    await new Promise((done) => setTimeout(done, 100));
    expect(stopped).toBe(false);
  } finally {
    controller.abort();
    resolve();
    await worker;
  }
  expect(stopped).toBe(true);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledOnce();
}, 45_000);

it("releases exact stop receipts before replay and drains available ordered reports without controller ticks", async () => {
  const scope = fixture();
  const order: string[] = [];
  vi.mocked(prepareProgressiveRemoteFleet).mockImplementation(async () => {
    order.push("admission");
    return {
      prepared: 0,
      deferred: 0,
      waiting: 1,
      waitingReasons: [],
      errors: [],
    };
  });
  vi.mocked(acknowledgeProgressiveRemoteStops).mockImplementation(async () => {
    order.push("stop");
    return { acknowledged: 0, errors: [] };
  });
  vi.mocked(reconcileProgressiveRemoteProgress)
    .mockImplementationOnce(async () => {
      order.push("progress");
      return {
        applied: 1,
        indexed: 0,
        stopped: 0,
        settled: 0,
        waiting: 0,
        errors: [],
      };
    })
    .mockImplementation(async () => {
      order.push("progress");
      return {
        applied: 0,
        indexed: 0,
        stopped: 0,
        settled: 0,
        waiting: 1,
        errors: [],
      };
    });
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(order).toEqual(
    expect.arrayContaining(["stop", "progress", "admission"]),
  );
  expect(order.indexOf("stop")).toBeLessThan(order.indexOf("progress"));
  expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledWith(scope.db, {
    automatic: true,
    signal: owner.signal,
  });
  expect(order.filter((entry) => entry === "admission").length).toBeGreaterThan(
    0,
  );
  await vi.advanceTimersByTimeAsync(4999);
  const beforeNotify = order.length;
  scope.notify();
  await vi.advanceTimersByTimeAsync(0);
  expect(order.length).toBeGreaterThan(beforeNotify);
  owner.abort();
  await running;
  expect(scope.unlisten).toHaveBeenCalledOnce();
});

it("keeps the remote admission service independent of stage bookkeeping", async () => {
  const scope = fixture();
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(5000);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledTimes(2);
  owner.abort();
  await running;
  expect(scope.unlisten).toHaveBeenCalledOnce();
});

it("paces an unchanged historical-only settlement until a notification or the timed wake", async () => {
  const scope = fixture();
  const historical = {
    applied: 0, indexed: 0, stopped: 0, settled: 2, historicalSettled: 2,
    waiting: 0, errors: [],
  };
  vi.mocked(reconcileProgressiveRemoteProgress).mockResolvedValueOnce(historical);
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(scope.db, scope.notifications, owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledOnce();
    await vi.advanceTimersByTimeAsync(4999);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledOnce();
    vi.mocked(reconcileProgressiveRemoteProgress).mockResolvedValueOnce(historical);
    scope.notify();
    await vi.advanceTimersByTimeAsync(0);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(4999);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(1);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(3);
  } finally {
    owner.abort();
    await running;
  }
  expect(scope.unlisten).toHaveBeenCalledOnce();
});

it.each(["applied", "indexed", "stopped", "settled", "acknowledged"] as const)(
  "keeps draining real %s work beside historical reviews",
  async (kind) => {
    const scope = fixture();
    vi.mocked(reconcileProgressiveRemoteProgress).mockResolvedValueOnce({
      applied: kind === "applied" ? 1 : 0,
      indexed: kind === "indexed" ? 1 : 0,
      stopped: kind === "stopped" ? 1 : 0,
      settled: kind === "settled" ? 3 : 2,
      historicalSettled: 2, waiting: 0, errors: [],
    });
    if (kind === "acknowledged") vi.mocked(acknowledgeProgressiveRemoteStops)
      .mockResolvedValueOnce({ acknowledged: 1, errors: [] });
    const owner = new AbortController();
    const running = runProgressiveHubProgressService(scope.db, scope.notifications, owner.signal);
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(2);
      expect(acknowledgeProgressiveRemoteStops).toHaveBeenCalledTimes(2);
    } finally {
      owner.abort();
      await running;
    }
  },
);

it("retains a notification arriving during an unchanged historical review", async () => {
  const scope = fixture();
  let release!: () => void;
  vi.mocked(reconcileProgressiveRemoteProgress).mockImplementationOnce(() => new Promise((resolve) => {
    release = () => resolve({
      applied: 0, indexed: 0, stopped: 0, settled: 2, historicalSettled: 2,
      waiting: 0, errors: [],
    });
  }));
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(scope.db, scope.notifications, owner.signal);
  await vi.advanceTimersByTimeAsync(0);
  scope.notify();
  release();
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(2);
  } finally {
    owner.abort();
    await running;
  }
});

it("retains notifications and drains an in-flight acknowledgement on shutdown", async () => {
  const scope = fixture();
  let release!: () => void;
  vi.mocked(acknowledgeProgressiveRemoteStops).mockImplementation(
    () =>
      new Promise((resolve) => {
        release = () => resolve({ acknowledged: 0, errors: [] });
      }),
  );
  const owner = new AbortController();
  let finished = false;
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  ).then(() => {
    finished = true;
  });
  await vi.advanceTimersByTimeAsync(0);
  scope.notify();
  scope.notify();
  owner.abort();
  expect(finished).toBe(false);
  expect(acknowledgeProgressiveRemoteStops).toHaveBeenCalledOnce();
  release();
  await running;
  expect(scope.unlisten).toHaveBeenCalledOnce();
  expect(finished).toBe(true);
  expect(prepareProgressiveRemoteFleet).not.toHaveBeenCalled();
});

it("keeps filling available assignments without waiting for another controller tick", async () => {
  const scope = fixture();
  vi.mocked(prepareProgressiveRemoteFleet).mockResolvedValueOnce({
    prepared: 2,
    deferred: 0,
    waiting: 1,
    waitingReasons: [],
    errors: [],
  });
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(5000);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledTimes(2);
  owner.abort();
  await running;
});

it("continues after deferring an owned target, then sleeps when no further progress is ready", async () => {
  const scope = fixture();
  vi.mocked(prepareProgressiveRemoteFleet).mockResolvedValueOnce({
    prepared: 0,
    deferred: 2,
    waiting: 0,
    waitingReasons: [],
    errors: [],
  });
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(5000);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledTimes(2);
  owner.abort();
  await running;
  expect(scope.unlisten).toHaveBeenCalledOnce();
});

it("applies new reports while an assignment refill is still pending and waits for it on shutdown", async () => {
  const scope = fixture();
  let release!: () => void;
  vi.mocked(prepareProgressiveRemoteFleet).mockImplementation(
    () =>
      new Promise((resolve) => {
        release = () =>
          resolve({
            prepared: 0,
            deferred: 0,
            waiting: 1,
            waitingReasons: [],
            errors: [],
          });
      }),
  );
  const owner = new AbortController();
  let finished = false;
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  ).then(() => {
    finished = true;
  });
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(prepareProgressiveRemoteFleet).toHaveBeenCalledOnce();
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledOnce();
    scope.notify();
    await vi.advanceTimersByTimeAsync(0);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(2);
    expect(prepareProgressiveRemoteFleet).toHaveBeenCalledOnce();
    owner.abort();
    await vi.advanceTimersByTimeAsync(0);
    expect(finished).toBe(false);
  } finally {
    owner.abort();
    release();
    await running;
  }
  expect(finished).toBe(true);
});

function diagnosticFixture(now = () => Date.now()) {
  vi.useFakeTimers();
  const histogram = {
    count: 1, max: 250_000_000,
    enable: vi.fn(), disable: vi.fn(), reset: vi.fn(),
  };
  const delay = vi.fn(() => histogram as unknown as ReturnType<typeof monitorEventLoopDelay>);
  const utilization = vi.fn((previous?: ReturnType<typeof performance.eventLoopUtilization>) =>
    previous
      ? { active: 1200, idle: 300, utilization: 0.8 }
      : { active: 0, idle: 0, utilization: 0 });
  const log = vi.spyOn(console, "warn").mockImplementation(() => {});
  return {
    observe: createSweeperPhaseDiagnostics({ now, delay, utilization }),
    histogram, delay, utilization, log,
    events: () => log.mock.calls.map(([line]) => JSON.parse(String(line))),
  };
}

describe("slow sweeper phase diagnostics", () => {
  it.each([false, true])("times the real progress-service batch through a slow reconciliation (failed=%s)", async (failed) => {
    const service = fixture();
    const scope = diagnosticFixture();
    phaseDiagnostics.observe = scope.observe;
    const error = new Error("report reconciliation failed");
    const errors = vi.spyOn(console, "error").mockImplementation(() => {});
    let finish!: () => void;
    vi.mocked(reconcileProgressiveRemoteProgress).mockImplementationOnce(() => new Promise((resolve, reject) => {
      finish = () => failed ? reject(error) : resolve({
        applied: 0, indexed: 0, stopped: 0, settled: 0, waiting: 1, errors: [],
      });
    }));
    const owner = new AbortController();
    const running = runProgressiveHubProgressService(service.db, service.notifications, owner.signal);
    try {
      await vi.advanceTimersByTimeAsync(2100);
      expect(scope.events()).toEqual([
        expect.objectContaining({ phase: "hub_progress_batch", active: 1, completed: 0 }),
        expect.objectContaining({ phase: "report_reconciliation", active: 1, completed: 0 }),
      ]);
      expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledOnce();
    } finally {
      owner.abort();
      finish();
      await running;
    }
    expect(service.unlisten).toHaveBeenCalledOnce();
    expect(prepareProgressiveRemoteFleet).not.toHaveBeenCalled();
    if (failed) {
      expect(errors).toHaveBeenCalledOnce();
      expect(errors).toHaveBeenCalledWith("[sweeper] progressive hub progress failed:", error.message);
    } else expect(errors).not.toHaveBeenCalled();
    expect(scope.histogram.disable).toHaveBeenCalledOnce();
    await vi.advanceTimersByTimeAsync(29_900);
    expect(scope.events().slice(2)).toEqual([
      expect.objectContaining({ phase: "hub_progress_batch", active: 0, completed: 1, failed: Number(failed), slowCompleted: 1 }),
      expect.objectContaining({ phase: "report_reconciliation", active: 0, completed: 1, failed: Number(failed), slowCompleted: 1 }),
    ]);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("keeps fast success and synchronous failure quiet and releases the sampler", async () => {
    const scope = diagnosticFixture();
    const result = { payload: "private-result" };
    const error = new Error("private-driver-error");
    await expect(scope.observe("local_claim", async () => result)).resolves.toBe(result);
    await expect(scope.observe("remote_claim", () => { throw error; })).rejects.toBe(error);
    expect(scope.log).not.toHaveBeenCalled();
    expect(scope.delay.mock.calls).toEqual([[{ resolution: 100 }], [{ resolution: 100 }]]);
    expect(scope.histogram.enable).toHaveBeenCalledTimes(2);
    expect(scope.histogram.disable).toHaveBeenCalledTimes(2);
    expect(vi.getTimerCount()).toBe(0);
  });

  const completionCases = ([
    "remote_claim", "report_apply_batch", "report_apply_exact",
    "report_running_preflight", "report_terminal_settlement", "report_historical_settlement", "retained_classification_job",
    "worker_report_catalog", "worker_report_owner", "worker_report_restore",
    "worker_report_verify", "worker_report_sql", "worker_report_prepared",
    "worker_report_pending", "worker_report_freeze", "worker_report_clone",
  ] as const).flatMap(phase => [false, true].map(failed => ({ phase, failed })));
  it.each(completionCases)("reports a slow settled $phase with monotonic time (failed=$failed)", async ({ phase, failed }) => {
    let elapsed = 0;
    const scope = diagnosticFixture(() => elapsed);
    const result = { id: "private-result-id", payload: "private-result-body" };
    const error = new Error("private-SQL-and-bound-values");
    const work = scope.observe(phase, async () => {
      elapsed = 2500;
      vi.setSystemTime(Date.now() - 60_000);
      if (failed) throw error;
      return result;
    });
    if (failed) await expect(work).rejects.toBe(error);
    else await expect(work).resolves.toBe(result);
    expect(scope.events()).toEqual([expect.objectContaining({
      component: "sweeper-slow-phase", phase, sampleIntervalMs: 100,
      active: 0, completed: 1, failed: Number(failed), slowCompleted: 1,
      elapsedMaxMs: 2500, oldestActiveMs: 0,
      sample: expect.objectContaining({
        elapsedMs: 2500, eventLoopDelayMaxMs: 250, samplerDelayMaxMs: 2400,
        eventLoopUtilization: 0.8, eventLoopActiveMs: 1200, eventLoopIdleMs: 300,
        processCpuUserMs: expect.any(Number), processCpuSystemMs: expect.any(Number),
        rssBytes: expect.any(Number), heapUsedBytes: expect.any(Number), externalBytes: expect.any(Number),
      }),
    })]);
    const [event] = scope.events();
    expect(Object.keys(event).sort()).toEqual([
      "active", "completed", "component", "elapsedMaxMs", "failed", "oldestActiveMs",
      "phase", "sample", "sampleIntervalMs", "since", "slowCompleted", "timestamp",
    ]);
    expect(Object.keys(event.sample).sort()).toEqual([
      "elapsedMs", "eventLoopActiveMs", "eventLoopDelayMaxMs",
      "eventLoopDelayWindowObservedAt", "eventLoopDelayWindowStartedAt",
      "eventLoopIdleMs", "eventLoopUtilization", "externalBytes", "heapUsedBytes",
      "observedAt", "processCpuSystemMs", "processCpuUserMs", "rssBytes",
      "samplerDelayMaxMs", "startedAt",
    ]);
    expect(Date.parse(event.timestamp)).toBe(Date.now());
    expect(Date.parse(event.sample.startedAt) - Date.parse(event.timestamp)).toBe(60_000);
    expect(JSON.stringify(scope.events())).not.toContain("private-");
    expect(scope.histogram.disable).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("shares one sampler across overlapping phases and retains rate-limited completion counts", async () => {
    const scope = diagnosticFixture();
    let finishFirst!: () => void;
    let finishSecond!: () => void;
    let failProgress!: (error: Error) => void;
    const first = scope.observe("report_apply_batch", () => new Promise<void>((resolve) => { finishFirst = resolve; }));
    const second = scope.observe("report_apply_batch", () => new Promise<void>((resolve) => { finishSecond = resolve; }));
    const progress = scope.observe("retained_classification_job", () => new Promise<void>((_resolve, reject) => { failProgress = reject; }));
    const error = new Error("private-report-payload");
    const rejected = expect(progress).rejects.toBe(error);
    await vi.advanceTimersByTimeAsync(1999);
    expect(scope.log).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);
    expect(scope.events()).toEqual([
      expect.objectContaining({ phase: "report_apply_batch", active: 2, completed: 0, oldestActiveMs: 2000 }),
      expect.objectContaining({ phase: "retained_classification_job", active: 1, completed: 0, oldestActiveMs: 2000 }),
    ]);
    expect(scope.delay).toHaveBeenCalledOnce();
    expect(scope.histogram.enable).toHaveBeenCalledOnce();
    expect(scope.histogram.reset).not.toHaveBeenCalled();
    finishFirst();
    await first;
    expect(scope.histogram.disable).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(100);
    finishSecond();
    failProgress(error);
    await Promise.all([second, rejected]);
    expect(scope.histogram.disable).toHaveBeenCalledOnce();
    expect(scope.log).toHaveBeenCalledTimes(2);
    // Only the unreferenced trailing report remains after all application work.
    expect(vi.getTimerCount()).toBe(1);
    await vi.advanceTimersByTimeAsync(29_900);
    expect(scope.events().slice(2)).toEqual([
      expect.objectContaining({ phase: "report_apply_batch", active: 0, completed: 2, failed: 0, slowCompleted: 2, elapsedMaxMs: 2100 }),
      expect.objectContaining({ phase: "retained_classification_job", active: 0, completed: 1, failed: 1, slowCompleted: 1, elapsedMaxMs: 2100 }),
    ]);
    expect(JSON.stringify(scope.events())).not.toContain("private-");
    expect(vi.getTimerCount()).toBe(0);
  });

  it("bounds shared delay windows without losing an overlapping phase's earlier peak", async () => {
    const scope = diagnosticFixture();
    const startedAt = new Date().toISOString();
    scope.histogram.reset.mockImplementation(() => {
      scope.histogram.count = 0;
      scope.histogram.max = 0;
    });
    let finishFirst!: () => void;
    let finishLater!: () => void;
    const first = scope.observe("remote_claim", () => new Promise<void>((resolve) => { finishFirst = resolve; }));
    let later: Promise<void> | undefined;
    try {
      await vi.advanceTimersByTimeAsync(30_000);
      const nextWindowStartedAt = new Date().toISOString();
      expect(scope.histogram.reset).toHaveBeenCalledOnce();
      // Only a new genuine sample belongs to the new shared window.
      scope.histogram.count = 1;
      scope.histogram.max = 10_000_000;
      later = scope.observe("local_claim", () => new Promise<void>((resolve) => { finishLater = resolve; }));
      await vi.advanceTimersByTimeAsync(2100);
      expect(scope.events().slice(1)).toEqual([
        expect.objectContaining({ phase: "remote_claim", active: 1,
          sample: expect.objectContaining({
            eventLoopDelayMaxMs: 250,
            eventLoopDelayWindowStartedAt: startedAt,
            eventLoopDelayWindowObservedAt: nextWindowStartedAt,
          }),
        }),
        expect.objectContaining({ phase: "local_claim", active: 1,
          sample: expect.objectContaining({
            eventLoopDelayMaxMs: 10,
            eventLoopDelayWindowStartedAt: nextWindowStartedAt,
          }),
        }),
      ]);
      expect(scope.delay).toHaveBeenCalledOnce();
    } finally {
      finishFirst();
      finishLater?.();
      await Promise.all([first, later]);
      await vi.advanceTimersByTimeAsync(30_000);
    }
    expect(scope.histogram.disable).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each(["setup", "sample", "completion", "logging"] as const)(
    "preserves the application error when diagnostic %s fails", async (stage) => {
      let stalledMs = 0;
      // Keep elapsed time moving with fake timers after the simulated stall,
      // including the rate-limited trailing report after a sampling failure.
      const scope = diagnosticFixture(() => Date.now() + stalledMs);
      const error = new Error("original-application-error");
      if (stage === "setup") scope.histogram.enable.mockImplementation(() => { throw new Error("diagnostic"); });
      if (stage === "sample") Object.defineProperty(scope.histogram, "count", {
        get: () => { throw new Error("diagnostic"); },
      });
      if (stage === "logging") scope.log.mockImplementation(() => { throw new Error("diagnostic"); });
      let reject!: (reason: Error) => void;
      const work = scope.observe("local_claim", () => new Promise<void>((_resolve, fail) => { reject = fail; }));
      const rejected = expect(work).rejects.toBe(error);
      stalledMs = 2500;
      if (stage === "sample") await vi.advanceTimersByTimeAsync(100);
      if (stage === "completion") scope.utilization.mockImplementation(() => { throw new Error("diagnostic"); });
      reject(error);
      await rejected;
      expect(scope.histogram.disable).toHaveBeenCalledOnce();
      expect(vi.getTimerCount()).toBe(stage === "sample" ? 1 : 0);
      await vi.advanceTimersByTimeAsync(30_000);
      expect(vi.getTimerCount()).toBe(0);
      if (stage === "sample") expect(scope.events()).toEqual([expect.objectContaining({
        phase: "local_claim", active: 0, completed: 1, failed: 1, slowCompleted: 1, sample: null,
      })]);
    },
  );

  it("preserves successful results when logging throws and reports missing delay samples as unavailable", async () => {
    let elapsed = 0;
    const scope = diagnosticFixture(() => elapsed);
    scope.histogram.count = 0;
    const result = { payload: "private-success" };
    await expect(scope.observe("local_claim", async () => {
      elapsed = 2500;
      return result;
    })).resolves.toBe(result);
    expect(scope.events()[0].sample.eventLoopDelayMaxMs).toBeNull();
    scope.log.mockImplementation(() => { throw new Error("logging failed"); });
    await expect(scope.observe("remote_claim", async () => {
      elapsed += 2500;
      return result;
    })).resolves.toBe(result);
    expect(scope.log).toHaveBeenCalledTimes(2);
    expect(scope.histogram.disable).toHaveBeenCalledTimes(2);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("records a real event-loop stall with the native low-frequency histogram", async () => {
    vi.useRealTimers();
    const log = vi.spyOn(console, "warn").mockImplementation(() => {});
    let thresholdClock = 0;
    const histograms: ReturnType<typeof monitorEventLoopDelay>[] = [];
    const delay = vi.fn((options: Parameters<typeof monitorEventLoopDelay>[0]) => {
      const histogram = monitorEventLoopDelay(options);
      vi.spyOn(histogram, "disable");
      vi.spyOn(histogram, "reset");
      histograms.push(histogram);
      return histogram;
    });
    const observe = createSweeperPhaseDiagnostics({
      now: () => thresholdClock,
      utilization: (previous) => performance.eventLoopUtilization(previous), delay,
    });
    await observe("local_claim", async () => {
      // A native sample needs two timer turns. Under load a fixed sleep can
      // resume before those turns; wait for the real histogram to be ready.
      await vi.waitFor(() => {
        expect(histograms[0].count).toBeGreaterThan(0);
      }, { timeout: 2000, interval: 25 });
      const countBeforeStall = histograms[0].count;
      const until = performance.now() + 180;
      while (performance.now() < until) { /* deliberate bounded event-loop stall */ }
      // Keep the span alive until the native timer has measured the stall,
      // independently of whether it runs before or after the JS sampler.
      await vi.waitFor(() => {
        expect(histograms[0].count).toBeGreaterThan(countBeforeStall);
        expect(histograms[0].max / 1e6).toBeGreaterThan(150);
      }, { timeout: 2000, interval: 25 });
      // Accelerate only the reporting threshold; the histogram and CPU/ELU
      // readings above remain real, including their measured blocking delay.
      thresholdClock = 2500;
    });
    const event = JSON.parse(String(log.mock.calls[0][0]));
    expect(event.sample.eventLoopDelayMaxMs).toBeGreaterThan(150);
    expect(event.sample.eventLoopUtilization).toBeGreaterThan(0);
    expect(event.sample.processCpuUserMs + event.sample.processCpuSystemMs).toBeGreaterThan(20);
    expect(event.sample.rssBytes).toBeGreaterThan(0);
    expect(log).toHaveBeenCalledOnce();
    expect(delay).toHaveBeenCalledWith({ resolution: 100 });
    expect(histograms[0].disable).toHaveBeenCalledOnce();
    expect(histograms[0].reset).not.toHaveBeenCalled();
  });
});
