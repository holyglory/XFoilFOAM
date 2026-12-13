import { describe, expect, it } from "vitest";

import {
  activeReconcileConcurrency,
  activeReconcileJobLimit,
  DEFAULT_ACTIVE_RECONCILE_CONCURRENCY,
  DEFAULT_ACTIVE_RECONCILE_JOB_LIMIT,
  prioritizeActiveReconcileJobs,
  runWithConcurrency,
} from "../src/reconcile";

describe("foreground reconciliation budget", () => {
  it("MUST-CATCH: bounds the unconfigured production pass before all high-concurrency jobs", () => {
    expect(activeReconcileJobLimit(undefined)).toBe(
      DEFAULT_ACTIVE_RECONCILE_JOB_LIMIT,
    );
    expect(DEFAULT_ACTIVE_RECONCILE_JOB_LIMIT).toBe(8);
  });

  it("accepts a positive operator override and fails safe on invalid values", () => {
    expect(activeReconcileJobLimit("4")).toBe(4);
    expect(activeReconcileJobLimit("200")).toBe(64);
    expect(activeReconcileJobLimit("0")).toBe(
      DEFAULT_ACTIVE_RECONCILE_JOB_LIMIT,
    );
    expect(activeReconcileJobLimit("not-a-number")).toBe(
      DEFAULT_ACTIVE_RECONCILE_JOB_LIMIT,
    );
  });

  it("MUST-CATCH: polls independent jobs concurrently without exceeding the bounded worker count", async () => {
    let active = 0;
    let peak = 0;
    const visited: number[] = [];

    await runWithConcurrency([0, 1, 2, 3, 4, 5, 6, 7], 4, async (item) => {
      active += 1;
      peak = Math.max(peak, active);
      await new Promise((resolve) => setTimeout(resolve, 5));
      visited.push(item);
      active -= 1;
    });

    expect(peak).toBe(4);
    expect(visited.sort((a, b) => a - b)).toEqual([0, 1, 2, 3, 4, 5, 6, 7]);
  });

  it("defaults to four concurrent polls and caps operator overrides", () => {
    expect(activeReconcileConcurrency(undefined)).toBe(
      DEFAULT_ACTIVE_RECONCILE_CONCURRENCY,
    );
    expect(DEFAULT_ACTIVE_RECONCILE_CONCURRENCY).toBe(4);
    expect(activeReconcileConcurrency("2")).toBe(2);
    expect(activeReconcileConcurrency("200")).toBe(16);
    expect(activeReconcileConcurrency("0")).toBe(
      DEFAULT_ACTIVE_RECONCILE_CONCURRENCY,
    );
    expect(activeReconcileConcurrency("not-a-number")).toBe(
      DEFAULT_ACTIVE_RECONCILE_CONCURRENCY,
    );
  });

  it("reserves oldest polls while terminal-looking rows can release reservations", () => {
    const selected = prioritizeActiveReconcileJobs(
      [
        { id: "live-oldest", engineJobId: "engine-live-a" },
        { id: "terminal-oldest", engineJobId: "engine-finished-a" },
        { id: "live-newer", engineJobId: "engine-live-b" },
        { id: "terminal-newer", engineJobId: "engine-finished-b" },
      ],
      {
        queue_depth: 0,
        active: [],
        reserved: [],
        scheduled: [],
        active_count: 2,
        reserved_count: 0,
        scheduled_count: 0,
        job_ids: ["engine-live-a", "engine-live-b"],
        duplicates: {},
        redelivered: [],
      },
      2,
    );

    expect(selected.map((job) => job.id)).toEqual([
      "live-oldest",
      "terminal-oldest",
    ]);
  });

  it("MUST-CATCH: more than eight poison failures cannot consume every running-partial slot", () => {
    const live = Array.from({ length: 4 }, (_, i) => ({
      id: `unpolled-${i}`, engineJobId: `live-${i}`,
    }));
    const poison = Array.from({ length: 60 }, (_, i) => ({
      id: `poison-${i}`, engineJobId: `failed-${i}`,
    }));
    const candidates = [...live, ...poison];
    const selected = prioritizeActiveReconcileJobs(candidates, {
      queue_depth: 0, active: [], reserved: [], scheduled: [],
      active_count: 4, reserved_count: 0, scheduled_count: 0,
      job_ids: live.map(job => job.engineJobId), duplicates: {}, redelivered: [],
    }, 8);
    expect(selected).toHaveLength(8);
    expect(selected.slice(0, 4)).toEqual(live);
    expect(selected.slice(4)).toEqual(poison.slice(0, 4));
    expect(new Set(selected).size).toBe(8);
    expect(prioritizeActiveReconcileJobs(candidates, null, 8)).toEqual(candidates.slice(0, 8));
    expect(prioritizeActiveReconcileJobs(candidates, null, 1)).toEqual([live[0]]);
  });
});
