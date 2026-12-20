import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { DB } from "@aerodb/db";
import type { EngineClient } from "@aerodb/engine-client";
import { PgDialect } from "drizzle-orm/pg-core";

const hooks = vi.hoisted(() => ({
  submit: vi.fn(),
  observe: vi.fn(),
  precalcRecoveries: vi.fn(),
  recoveryDue: vi.fn(),
  disk: vi.fn(),
}));
vi.mock("../src/disk-admission", async (original) => ({
  ...await original<typeof import("../src/disk-admission")>(),
  refreshDiskAdmission: hooks.disk,
}));
vi.mock("../src/progressive-remote-submission", () => ({
  submitProgressiveRemoteJob: hooks.submit,
}));
vi.mock("../src/progressive-remote-observation", () => ({
  observeProgressiveRemoteJob: hooks.observe,
}));
vi.mock("../src/urans-ladder", () => ({
  submitRemotePromisePrecalcRecoveries: hooks.precalcRecoveries,
  remotePromisePrecalcRecoveryDue: hooks.recoveryDue,
}));
vi.mock("../src/engine-backoff", () => ({
  engineBackoffActive: () => false,
  clearEngineUnreachable: vi.fn(),
  recordEngineUnreachable: vi.fn(),
}));

import { admitRemoteSolverTick } from "../src/remote-solver";

beforeEach(() => {
  vi.resetAllMocks();
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET", "");
  vi.stubEnv("AIRFOILFOAM_EVIDENCE_REMOTE_ONLY", "false");
  vi.stubEnv(
    "ENGINE_CONTROL_PLANE_TOKEN",
    "parallel-admission-isolated-fixture-token",
  );
  vi.stubEnv("SWEEPER_ACTIVE_RECONCILE_CONCURRENCY", "4");
  vi.stubEnv("SWEEPER_REMOTE_MAX_ADMISSIONS_PER_TICK", "");
  hooks.precalcRecoveries.mockResolvedValue(false);
  hooks.recoveryDue.mockResolvedValue(false);
  hooks.disk.mockResolvedValue({ allowed: true });
});
afterEach(() => vi.unstubAllEnvs());

function fixture(
  reserved = 0,
  cpuBudget = 4,
  jobCount = 4,
  weights?: readonly number[],
) {
  const settings = {
    id: 1,
    remoteSolverEnabled: true,
    upstreamBaseUrl: "https://hub.example/api/sync/v1",
    remoteSolverRegisteredId: randomUUID(),
    remoteSolverAuthToken: "fixture",
    remoteSolverCpuBudget: cpuBudget,
  };
  const jobs = Array.from({ length: weights?.length ?? jobCount }, (_, index) => ({
    id: randomUUID(),
    admission_cpu_slots: weights?.[index] ?? 1,
  }));
  const expectedIds = jobs.map((job) => job.id);
  const slotsById = new Map(jobs.map((job) => [job.id, job.admission_cpu_slots]));
  const reservedSlots = () => reserved + hooks.submit.mock.calls.reduce(
    (sum, call) => sum + slotsById.get(call[2])!,
    0,
  );
  const updates: Record<string, unknown>[] = [];
  const assignmentLimits: number[] = [];
  const reservedSnapshots: number[] = [];
  const pendingSnapshots: string[][] = [];
  const dialect = new PgDialect();
  const db = {
    select: () => ({
      from: () => ({ where: () => ({ limit: async () => [settings] }) }),
    }),
    update: () => ({
      set: (values: Record<string, unknown>) => {
        updates.push(values);
        return { where: async () => [] };
      },
    }),
    execute: async (statement: Parameters<DB["execute"]>[0]) => {
      const query = dialect.sqlToQuery(
        statement as Parameters<PgDialect["sqlToQuery"]>[0],
      );
      if (query.sql.includes("SUM(GREATEST(job.admission_cpu_slots")) {
        const slots = reservedSlots();
        pendingSnapshots.push(expectedIds.filter(id => query.params.includes(id)));
        reservedSnapshots.push(slots);
        return [{ slots }];
      }
      if (query.sql.includes("SELECT job.id, job.admission_cpu_slots FROM sim_jobs job")) {
        const limit = Number(query.params.at(-1));
        expect(limit).toBeGreaterThan(0);
        expect(limit).toBeLessThanOrEqual(4);
        assignmentLimits.push(limit);
        expect(limit).toBeLessThanOrEqual(
          cpuBudget - reservedSlots(),
        );
        return jobs.splice(0, limit);
      }
      throw new Error("Unexpected admission query in isolated fixture");
    },
  } as unknown as DB;
  return {
    db,
    expectedIds,
    updates,
    assignmentLimits,
    reservedSnapshots,
    pendingSnapshots,
    engine: {} as EngineClient,
  };
}

it.each(["submitted", "waiting", "stop_required", "observe"])(
  "considers only the first assigned job when the guarded fallback returns %s",
  async (kind) => {
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    hooks.disk.mockResolvedValue({ allowed: false, candidateFallbackEligible: true });
    const scope = fixture(0, 40, 0, [4, 1, 1, 1]);
    hooks.submit.mockResolvedValue({ kind, reason: "fixture outcome" });
    expect(await admitRemoteSolverTick(scope.db, scope.engine, {
      kind: "allow", meshRecoveryVersion: 1,
    })).toBe(kind === "submitted");
    expect(scope.assignmentLimits).toEqual([1]);
    expect(hooks.submit.mock.calls.map(call => call[2])).toEqual([scope.expectedIds[0]]);
    expect(hooks.precalcRecoveries).toHaveBeenCalledTimes(1);
    expect(hooks.precalcRecoveries.mock.invocationCallOrder[0]).toBeLessThan(hooks.submit.mock.invocationCallOrder[0]);
  },
);

it("keeps recovery ahead of assigned work and spends the single fallback on that recovery", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  hooks.disk.mockResolvedValue({ allowed: false, candidateFallbackEligible: true });
  hooks.precalcRecoveries.mockResolvedValue(true);
  const scope = fixture();
  expect(await admitRemoteSolverTick(scope.db, scope.engine, {
    kind: "allow", meshRecoveryVersion: 1,
  })).toBe(true);
  expect(hooks.precalcRecoveries).toHaveBeenCalledTimes(1);
  expect(scope.assignmentLimits).toEqual([]);
  expect(hooks.submit).not.toHaveBeenCalled();
});

it("does not skip an unaffordable first assignment to search for a smaller fallback", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  hooks.disk.mockResolvedValue({ allowed: false, candidateFallbackEligible: true });
  const scope = fixture(3, 4, 0, [2, 1]);
  expect(await admitRemoteSolverTick(scope.db, scope.engine, {
    kind: "allow", meshRecoveryVersion: 1,
  })).toBe(false);
  expect(scope.assignmentLimits).toEqual([1]);
  expect(hooks.submit).not.toHaveBeenCalled();
});

it("refuses remote fallback consideration when the disk proof itself is unsafe", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  hooks.disk.mockResolvedValue({ allowed: false, candidateFallbackEligible: false });
  const scope = fixture();
  expect(await admitRemoteSolverTick(scope.db, scope.engine, {
    kind: "allow", meshRecoveryVersion: 1, diskCandidateFallback: true,
  })).toBe(false);
  expect(hooks.precalcRecoveries).not.toHaveBeenCalled();
  expect(hooks.submit).not.toHaveBeenCalled();
});

it("keeps ordinary remote admission parallel when the complete fleet envelope fits", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  const scope = fixture();
  hooks.submit.mockResolvedValue({ kind: "submitted" });
  expect(await admitRemoteSolverTick(scope.db, scope.engine, {
    kind: "allow", meshRecoveryVersion: 1,
  })).toBe(true);
  expect(scope.assignmentLimits).toEqual([4]);
  expect(hooks.submit.mock.calls.map(call => call[2])).toEqual(scope.expectedIds);
});

it("ignores a candidate-fallback hint on the hub and retains its ordinary policy", async () => {
  const scope = fixture();
  hooks.submit.mockResolvedValue({ kind: "submitted" });
  expect(await admitRemoteSolverTick(scope.db, scope.engine, {
    kind: "allow", meshRecoveryVersion: 1, diskCandidateFallback: true,
  })).toBe(true);
  expect(hooks.disk).not.toHaveBeenCalled();
  expect(scope.assignmentLimits).toEqual([4]);
  expect(hooks.submit).toHaveBeenCalledTimes(4);
});

it("starts independent authorization requests without waiting for the first slow response", async () => {
  const scope = fixture();
  let release: () => void = () => {};
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  hooks.submit.mockImplementation(async () => {
    await gate;
    return { kind: "submitted" };
  });
  const running = admitRemoteSolverTick(scope.db, scope.engine, {
    kind: "allow",
    meshRecoveryVersion: 1,
  });
  try {
    await vi.waitFor(() => expect(hooks.submit).toHaveBeenCalledTimes(4));
  } finally {
    release();
    await running;
  }
  expect(hooks.submit.mock.calls.map((call) => call[2])).toEqual(
    scope.expectedIds,
  );
  expect(hooks.observe).not.toHaveBeenCalled();
});

it("honors the existing configured single-request concurrency", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  vi.stubEnv("SWEEPER_ACTIVE_RECONCILE_CONCURRENCY", "1");
  const scope = fixture();
  let active = 0;
  let maximum = 0;
  hooks.submit.mockImplementation(async () => {
    active += 1;
    maximum = Math.max(maximum, active);
    await Promise.resolve();
    active -= 1;
    return { kind: "submitted" };
  });
  expect(
    await admitRemoteSolverTick(scope.db, scope.engine, {
      kind: "allow",
      meshRecoveryVersion: 1,
    }),
  ).toBe(true);
  expect(maximum).toBe(1);
  expect(hooks.submit.mock.calls.map((call) => call[2])).toEqual(
    scope.expectedIds,
  );
});

it("refills around a slow weighted authorization, holds its slot and joins it before returning", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  vi.stubEnv("SWEEPER_REMOTE_MAX_ADMISSIONS_PER_TICK", "5");
  const scope = fixture(88, 96, 0, [4, 1, 1, 1, 1, 1]);
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  let active = 0;
  let peak = 0;
  hooks.submit.mockImplementation(async (_db, _engine, id) => {
    peak = Math.max(peak, ++active);
    if (id === scope.expectedIds[0]) await gate;
    await Promise.resolve();
    active--;
    return { kind: "submitted" };
  });
  const decision = { kind: "allow" as const, meshRecoveryVersion: 1 };
  let finished = false;
  const running = admitRemoteSolverTick(scope.db, scope.engine, decision)
    .finally(() => { finished = true; });
  try {
    await vi.waitFor(() => expect(hooks.submit).toHaveBeenCalledTimes(5));
    expect(peak).toBe(4);
    expect(scope.assignmentLimits).toEqual([4, 1]);
    expect(scope.pendingSnapshots[1]).toEqual([scope.expectedIds[0]]);
    expect(hooks.recoveryDue).toHaveBeenCalledOnce();
    expect(finished).toBe(false);
    expect(active).toBe(1);
  } finally {
    release();
    await running;
  }
  expect(await running).toBe(true);
  expect(scope.reservedSnapshots.at(-1)).toBe(96);
  expect(hooks.submit.mock.calls.map(call => call[2])).toEqual(scope.expectedIds.slice(0, 5));
});

it("reclaims a refused admission within the same bound without reoffering it or waiting for the slowest start", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  vi.stubEnv("SWEEPER_REMOTE_MAX_ADMISSIONS_PER_TICK", "4");
  const scope = fixture(0, 8, 6);
  let release!: () => void;
  let refuse!: () => void;
  const slow = new Promise<void>(resolve => { release = resolve; });
  const held = new Promise<void>(resolve => { refuse = resolve; });
  hooks.submit.mockImplementationOnce(async () => {
    await slow;
    return { kind: "submitted" };
  }).mockImplementationOnce(async () => {
    await held;
    return { kind: "waiting", reason: "permit not available" };
  }).mockResolvedValue({ kind: "submitted" });
  const running = admitRemoteSolverTick(scope.db, scope.engine, { kind: "allow", meshRecoveryVersion: 1 });
  try {
    await vi.waitFor(() => expect(scope.pendingSnapshots[1]).toEqual(scope.expectedIds.slice(0, 2)));
    expect(hooks.submit).toHaveBeenCalledTimes(4);
    refuse();
    await vi.waitFor(() => expect(hooks.submit).toHaveBeenCalledTimes(5));
  } finally {
    refuse();
    release();
    await running;
  }
  expect(hooks.submit.mock.calls.map(call => call[2])).toEqual(scope.expectedIds.slice(0, 5));
});

it.each(["due", "failed"] as const)("drains before a %s recovery probe can hand off admission", async state => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  const scope = fixture(0, 8, 8);
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  hooks.submit.mockImplementationOnce(async () => {
    await gate;
    return { kind: "submitted" };
  }).mockResolvedValue({ kind: "submitted" });
  hooks.precalcRecoveries.mockResolvedValueOnce(false).mockResolvedValueOnce(true);
  if (state === "due") hooks.recoveryDue.mockResolvedValue(true);
  else hooks.recoveryDue.mockRejectedValue(new Error("recovery read failed"));
  const decision = { kind: "allow" as const, meshRecoveryVersion: 1 };
  let finished = false;
  const running = admitRemoteSolverTick(scope.db, scope.engine, decision).finally(() => { finished = true; });
  try {
    await vi.waitFor(() => expect(hooks.recoveryDue).toHaveBeenCalledOnce());
    expect(hooks.precalcRecoveries).toHaveBeenCalledOnce();
    expect(hooks.submit).toHaveBeenCalledTimes(4);
    expect(finished).toBe(false);
  } finally {
    release();
    await running;
  }
  expect(await running).toBe(state === "due");
  expect(hooks.precalcRecoveries).toHaveBeenCalledTimes(state === "due" ? 2 : 1);
  expect(hooks.submit).toHaveBeenCalledTimes(4);
});

it("retains full-capacity and safety holds before issuing any request", async () => {
  const full = fixture(4);
  expect(
    await admitRemoteSolverTick(full.db, full.engine, {
      kind: "allow",
      meshRecoveryVersion: 1,
    }),
  ).toBe(false);
  const held = fixture();
  expect(
    await admitRemoteSolverTick(held.db, held.engine, {
      kind: "hold",
      reason: "safety_stop",
    }),
  ).toBe(false);
  expect(hooks.submit).not.toHaveBeenCalled();
});

it("does not exceed remote capacity while filling assignment batches", async () => {
  const scope = fixture(0, 8, 12);
  hooks.submit.mockResolvedValue({ kind: "submitted" });

  expect(
    await admitRemoteSolverTick(scope.db, scope.engine, {
      kind: "allow",
      meshRecoveryVersion: 1,
    }),
  ).toBe(true);
  expect(scope.assignmentLimits).toEqual([4, 4]);
  expect(scope.reservedSnapshots).toEqual([0, 4, 8]);
  expect(hooks.submit).toHaveBeenCalledTimes(8);
  expect(hooks.submit.mock.calls.map((call) => call[2])).toEqual(
    scope.expectedIds.slice(0, 8),
  );
  expect(Math.max(...scope.reservedSnapshots)).toBeLessThanOrEqual(8);
});

it("shapes parallel one-slot and four-slot starts to exact headroom at the 96-slot cap", async () => {
  const scope = fixture(91, 96, 0, [4, 4, 1, 1]);
  let release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  hooks.submit.mockImplementation(async () => {
    await gate;
    return { kind: "submitted" };
  });
  const running = admitRemoteSolverTick(scope.db, scope.engine, {
    kind: "allow", meshRecoveryVersion: 1,
  });
  try {
    await vi.waitFor(() => expect(hooks.submit).toHaveBeenCalledTimes(2));
    expect(hooks.submit.mock.calls.map((call) => call[2])).toEqual([
      scope.expectedIds[0], scope.expectedIds[2],
    ]);
  } finally {
    release();
    await running;
  }
  expect(scope.assignmentLimits).toEqual([4]);
  expect(scope.reservedSnapshots).toEqual([91, 96]);
});

it("passes unaffordable assignment prefixes without authorizing or resizing them", async () => {
  const scope = fixture(93, 96, 0, [4, 4, 4, 1, 1, 1]);
  hooks.submit.mockResolvedValue({ kind: "submitted" });
  expect(await admitRemoteSolverTick(scope.db, scope.engine, {
    kind: "allow", meshRecoveryVersion: 1,
  })).toBe(true);
  expect(hooks.submit.mock.calls.map((call) => call[2])).toEqual(
    scope.expectedIds.slice(3),
  );
  expect(scope.assignmentLimits).toEqual([3, 3]);
  expect(scope.reservedSnapshots).toEqual([93, 93, 96]);
  expect(scope.updates.some((update) => "admissionCpuSlots" in update || "requestPayload" in update)).toBe(false);
});

it("withholds authorization for invalid slot weights while affordable siblings progress", async () => {
  const scope = fixture(95, 96, 0, [0, -1, 1.5, NaN, 1]);
  hooks.submit.mockResolvedValue({ kind: "submitted" });
  expect(await admitRemoteSolverTick(scope.db, scope.engine, {
    kind: "allow", meshRecoveryVersion: 1,
  })).toBe(true);
  expect(hooks.submit.mock.calls.map((call) => call[2])).toEqual(scope.expectedIds.slice(4));
  expect(scope.reservedSnapshots).toEqual([95, 95, 95, 95, 95, 96]);
});

it("shares overlapping intake passes while their exact weighted starts await authorization", async () => {
  const scope = fixture(91, 96, 0, [4, 1, 4, 1]);
  let release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  hooks.submit.mockImplementation(async () => {
    await gate;
    return { kind: "submitted" };
  });
  const decision = { kind: "allow" as const, meshRecoveryVersion: 1 };
  const first = admitRemoteSolverTick(scope.db, scope.engine, decision);
  const second = admitRemoteSolverTick(scope.db, scope.engine, decision);
  try {
    await vi.waitFor(() => expect(hooks.submit).toHaveBeenCalledTimes(2));
    expect(hooks.submit.mock.calls.map((call) => call[2])).toEqual(scope.expectedIds.slice(0, 2));
    expect(await admitRemoteSolverTick(scope.db, scope.engine, {
      kind: "hold", reason: "safety_stop",
    })).toBe(false);
    expect(hooks.submit).toHaveBeenCalledTimes(2);
  } finally {
    release();
    expect(await Promise.all([first, second])).toEqual([true, true]);
  }
  expect(scope.assignmentLimits).toEqual([4]);
  expect(scope.reservedSnapshots).toEqual([91, 96]);
  // The completed owner must not suppress a later refill opportunity.
  expect(await admitRemoteSolverTick(scope.db, scope.engine, decision)).toBe(false);
});

it("queues rejected starts without waiting for a blocked stop endpoint or claiming stop proof", async () => {
  const scope = fixture();
  hooks.submit.mockResolvedValue({
    kind: "stop_required",
    reason: "expired exact authorization",
  });
  hooks.observe.mockImplementation(() => new Promise(() => {}));
  expect(
    await admitRemoteSolverTick(scope.db, scope.engine, {
      kind: "allow",
      meshRecoveryVersion: 1,
    }),
  ).toBe(false);
  expect(hooks.observe).not.toHaveBeenCalled();
  expect(
    scope.updates.filter((update) => update.engineState === "cancel_pending"),
  ).toHaveLength(4);
  expect(
    scope.updates.filter((update) => update.engineState === "cancelled"),
  ).toHaveLength(0);
  expect(new Set(hooks.submit.mock.calls.map((call) => call[2])).size).toBe(4);
});

it("continues past stale assignment cleanup to reach later fresh assignments", async () => {
  const scope = fixture(0, 24, 24);
  hooks.submit.mockImplementation(async () => ({
    kind: hooks.submit.mock.calls.length <= 20 ? "stop_required" : "submitted",
    reason: "expired exact authorization",
  }));

  expect(
    await admitRemoteSolverTick(scope.db, scope.engine, {
      kind: "allow",
      meshRecoveryVersion: 1,
    }),
  ).toBe(true);
  expect(hooks.submit).toHaveBeenCalledTimes(24);
  expect(
    scope.updates.filter((update) => update.engineState === "cancel_pending"),
  ).toHaveLength(20);
});

it("applies the default per-tick admission bound across assignment batches", async () => {
  vi.stubEnv("SWEEPER_ACTIVE_RECONCILE_CONCURRENCY", "16");
  const scope = fixture(0, 96, 72);
  hooks.submit.mockResolvedValue({ kind: "submitted" });

  expect(
    await admitRemoteSolverTick(scope.db, scope.engine, {
      kind: "allow",
      meshRecoveryVersion: 1,
    }),
  ).toBe(true);
  expect(scope.assignmentLimits).toEqual(Array(16).fill(4));
  expect(hooks.submit).toHaveBeenCalledTimes(64);
  expect(hooks.submit.mock.calls.map((call) => call[2])).toEqual(
    scope.expectedIds.slice(0, 64),
  );
  expect(Math.max(...scope.reservedSnapshots)).toBeLessThanOrEqual(96);
});

it("respects a smaller per-tick budget before issuing any start requests", async () => {
  vi.stubEnv("SWEEPER_ACTIVE_RECONCILE_CONCURRENCY", "16");
  vi.stubEnv("SWEEPER_REMOTE_MAX_ADMISSIONS_PER_TICK", "2");
  const scope = fixture(0, 24, 8);
  hooks.submit.mockResolvedValue({ kind: "submitted" });
  expect(
    await admitRemoteSolverTick(scope.db, scope.engine, {
      kind: "allow",
      meshRecoveryVersion: 1,
    }),
  ).toBe(true);
  expect(scope.assignmentLimits).toEqual([2]);
  expect(hooks.submit.mock.calls.map((call) => call[2])).toEqual(
    scope.expectedIds.slice(0, 2),
  );
});
