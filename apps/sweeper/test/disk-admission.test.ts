import type { DB } from "@aerodb/db";
import { drizzle } from "drizzle-orm/pg-proxy";
import { readFileSync } from "node:fs";
import { describe, expect, it, vi } from "vitest";

import {
  DEFAULT_DISK_IDLE_SLOT_RESERVE_BYTES,
  DEFAULT_DISK_JOB_RESERVE_BYTES,
  DEFAULT_DISK_MAX_USED_PCT,
  DEFAULT_DISK_MIN_FREE_BYTES,
  configuredDiskCapacitySlots,
  diskAdmissionExposureForJobs,
  diskMeasurementFromStatfs,
  evaluateDiskAdmission,
  isDiskPressureEmergency,
  loadDiskAdmissionExposure,
  type LocalDiskJob,
} from "../src/disk-admission";

const GIB = 1024 ** 3;
const config = {
  maxUsedPct: DEFAULT_DISK_MAX_USED_PCT,
  minFreeBytes: DEFAULT_DISK_MIN_FREE_BYTES,
  jobReserveBytes: DEFAULT_DISK_JOB_RESERVE_BYTES,
  idleSlotReserveBytes: DEFAULT_DISK_IDLE_SLOT_RESERVE_BYTES,
};

function exactActiveJob(
  fidelity: "precalc" | "full",
  totalCases = 2,
  completedCases = 1,
): LocalDiskJob {
  return {
    totalCases,
    completedCases,
    admissionCpuSlots: 3,
    requestPayload: {
      remoteSolver: true,
      engineRequest: {
        chord_lengths: [0.1],
        speeds: [25],
        aoa: { angles: Array.from({ length: totalCases }, (_, index) => index) },
        solver: {
          force_transient: true,
          transient_fallback: true,
          urans_fidelity: fidelity,
        },
      },
    },
  };
}

describe("disk admission", () => {
  it("admits a new job when measured use and reserved headroom are safe", () => {
    expect(
      evaluateDiskAdmission(
        { total_bytes: 300 * GIB, free_bytes: 220 * GIB, used_pct: 26.7 },
        {
          activeLocalJobCount: 3,
          activeLocalReservedBytes: 72 * GIB,
        },
        config,
      ),
    ).toMatchObject({
      allowed: true,
      reason: null,
      requiredFreeBytes: 132 * GIB,
    });
  });

  it("blocks at the percentage ceiling even when no job is active", () => {
    const decision = evaluateDiskAdmission(
      { total_bytes: 300 * GIB, free_bytes: 14 * GIB, used_pct: 95.1 },
      {
        activeLocalJobCount: 0,
        activeLocalReservedBytes: 0,
      },
      config,
    );
    expect(decision.allowed).toBe(false);
    expect(decision.reason).toContain("95.1% used");
  });

  it("keeps forecast-only and ordinary high-use admission separate from critical emergency use", () => {
    const forecastOnly = evaluateDiskAdmission(
      { total_bytes: 500 * GIB, free_bytes: 279 * GIB, used_pct: 47.2 },
      {
        activeLocalJobCount: 8,
        activeLocalReservedBytes: 256 * GIB,
      },
      config,
    );
    const ordinaryHighUse = evaluateDiskAdmission(
      { total_bytes: 3_300 * GIB, free_bytes: 531 * GIB, used_pct: 83.9 },
      { activeLocalJobCount: 1, activeLocalReservedBytes: 2 * GIB },
      config,
    );
    const emergency = evaluateDiskAdmission(
      { total_bytes: 500 * GIB, free_bytes: 7.5 * GIB, used_pct: 98.5 },
      { activeLocalJobCount: 1, activeLocalReservedBytes: 2 * GIB },
      config,
    );

    expect(forecastOnly.allowed).toBe(false);
    expect(isDiskPressureEmergency(forecastOnly)).toBe(false);
    expect(isDiskPressureEmergency(ordinaryHighUse)).toBe(false);
    expect(isDiskPressureEmergency(emergency)).toBe(true);
  });

  it("uses the absolute free-space floor as an independent emergency backstop", () => {
    const belowFloor = evaluateDiskAdmission(
      { total_bytes: 1_000 * GIB, free_bytes: 19 * GIB, used_pct: 97 },
      { activeLocalJobCount: 0, activeLocalReservedBytes: 0 },
      config,
    );

    expect(isDiskPressureEmergency(belowFloor, 99, 20 * GIB)).toBe(true);
  });

  it("reserves worst-case growth for active jobs and the next admission", () => {
    const decision = evaluateDiskAdmission(
      { total_bytes: 300 * GIB, free_bytes: 110 * GIB, used_pct: 63.3 },
      {
        activeLocalJobCount: 3,
        activeLocalReservedBytes: 72 * GIB,
      },
      config,
    );
    expect(decision.allowed).toBe(false);
    expect(decision.reason).toContain("132.0 GiB required");
    expect(decision.reason).toContain(
      "72.0 GiB remaining local work across 3 jobs",
    );
  });

  it("keeps every configured CPU slot inside a measured per-slot forecast before the pool fills", () => {
    const empty = diskAdmissionExposureForJobs([], config, 8);
    expect(empty).toEqual({
      activeLocalJobCount: 0,
      activeLocalReservedBytes: 0,
      configuredLocalCpuSlots: 8,
      activeLocalCpuSlots: 0,
      idleLocalCpuSlots: 8,
      idleLocalReservedBytes: 240 * GIB,
    });
    expect(
      evaluateDiskAdmission(
        { total_bytes: 492 * GIB, free_bytes: 259 * GIB, used_pct: 47.4 },
        empty,
        config,
      ),
    ).toMatchObject({
      allowed: false,
      requiredFreeBytes: 260 * GIB,
    });
    const allowed = evaluateDiskAdmission(
      { total_bytes: 492 * GIB, free_bytes: 300 * GIB, used_pct: 39 },
      empty,
      config,
    );
    expect(allowed).toMatchObject({
      allowed: true,
      reason: null,
      requiredFreeBytes: 260 * GIB,
    });
  });

  it("uses CPU reservations only to count occupied capacity, never to multiply active job bytes", () => {
    const exposure = diskAdmissionExposureForJobs(
      [
        {
          totalCases: 2,
          completedCases: 1,
          admissionCpuSlots: 3,
          requestPayload: { uransFidelity: "precalc" },
        },
      ],
      config,
      8,
    );
    expect(exposure).toMatchObject({
      activeLocalJobCount: 1,
      activeLocalReservedBytes: 1.5 * GIB,
      configuredLocalCpuSlots: 8,
      activeLocalCpuSlots: 3,
      idleLocalCpuSlots: 5,
      idleLocalReservedBytes: 150 * GIB,
    });
  });

  it("resolves the disk-capacity contract from persisted slots before deployment fallback", () => {
    expect(
      configuredDiskCapacitySlots(
        { cpuSlots: 8, maxConcurrentJobs: 3 },
        { AIRFOILFOAM_WORKER_CPU_BUDGET: "64" },
      ),
    ).toBe(8);
    expect(
      configuredDiskCapacitySlots(
        { cpuSlots: 0, maxConcurrentJobs: 6 },
        { AIRFOILFOAM_WORKER_CPU_BUDGET: "64" },
      ),
    ).toBe(6);
    expect(
      configuredDiskCapacitySlots(
        { cpuSlots: 0, maxConcurrentJobs: 0 },
        { AIRFOILFOAM_WORKER_CPU_BUDGET: "64" },
      ),
    ).toBe(64);
  });

  it("fails closed on an invalid measurement", () => {
    expect(
      evaluateDiskAdmission(
        { total_bytes: 0, free_bytes: Number.NaN, used_pct: 0 },
        {
          activeLocalJobCount: 0,
          activeLocalReservedBytes: 0,
        },
        config,
      ),
    ).toMatchObject({
      allowed: false,
      usedPct: null,
      freeBytes: null,
      requiredFreeBytes: null,
    });
  });

  it("reserves measured future growth by solver fidelity and remaining cases", () => {
    const exposure = diskAdmissionExposureForJobs(
      [
        {
          totalCases: 78,
          completedCases: 77,
          requestPayload: null,
        },
        {
          totalCases: 8,
          completedCases: 6,
          requestPayload: { uransFidelity: "precalc" },
        },
        {
          totalCases: 1,
          completedCases: 0,
          requestPayload: { uransFidelity: "full" },
        },
      ],
      config,
    );

    expect(exposure).toEqual({
      activeLocalJobCount: 3,
      // 0.3125 GiB RANS + 2 × 1.5 GiB FAST + 1 × 6 GiB FINAL URANS.
      activeLocalReservedBytes: 9.3125 * GIB,
    });
  });

  it("resolves absent outer hints from the engine contract and retains final packaging headroom", () => {
    for (const [fidelity, perCase] of [
      ["full", 6],
      ["precalc", 1.5],
    ] as const) {
      const active = exactActiveJob(fidelity);
      expect(
        diskAdmissionExposureForJobs([active], config).activeLocalReservedBytes,
      ).toBe(perCase * GIB);
      expect(
        diskAdmissionExposureForJobs(
          [{ ...active, completedCases: active.totalCases }],
          config,
        ).activeLocalReservedBytes,
      ).toBe(perCase * GIB);
      const payload = active.requestPayload as Record<string, unknown>;
      expect(
        diskAdmissionExposureForJobs(
          [{ ...active, requestPayload: { ...payload, uransFidelity: "full" } }],
          config,
        ).activeLocalReservedBytes,
      ).toBe(6 * GIB);
      expect(
        diskAdmissionExposureForJobs(
          [{ ...active, requestPayload: { ...payload, uransFidelity: null } }],
          config,
        ).activeLocalReservedBytes,
      ).toBe(perCase * GIB);
      expect(
        diskAdmissionExposureForJobs(
          [{ ...active, requestPayload: { ...payload, uransFidelity: "precalc" } }],
          config,
        ).activeLocalReservedBytes,
      ).toBe(perCase * GIB);
    }
  });

  describe("queued request projection", () => {
    const original = exactActiveJob("precalc", 12, 0).requestPayload as {
      engineRequest: Record<string, unknown>;
    };
    const nullable = {
      ...original,
      uransFidelity: null,
      engineRequest: {
        ...original.engineRequest,
        continue_from: null,
        budget_override_s: null,
        corrective_tail_periods: null,
      },
    };

    it.each([
      { name: "absent outer hint", payload: original, reserveGiB: 18 },
      { name: "nullable hints and overrides", payload: nullable, reserveGiB: 18 },
      {
        name: "full outer hint contradicting preliminary engine fidelity",
        payload: { ...original, uransFidelity: "full" },
        reserveGiB: 72,
      },
      {
        name: "preliminary outer hint contradicting full engine fidelity",
        payload: {
          ...original,
          uransFidelity: "precalc",
          engineRequest: {
            ...original.engineRequest,
            solver: {
              force_transient: true,
              transient_fallback: true,
              urans_fidelity: "full",
            },
          },
        },
        reserveGiB: 72,
      },
      {
        name: "unrecognized outer hint",
        payload: { ...original, uransFidelity: "unexpected" },
        reserveGiB: 72,
      },
      ...[
        {
          name: "continuation",
          override: {
            continue_from: { engine_job_id: "prior-job", case_slug: "c0_u25_a0" },
          },
        },
        { name: "increased budget", override: { budget_override_s: 86_400 } },
        { name: "corrective tail", override: { corrective_tail_periods: 3 } },
        { name: "malformed zero budget", override: { budget_override_s: 0 } },
      ].map(({ name, override }) => ({
        name,
        payload: {
          ...original,
          uransFidelity: "precalc",
          engineRequest: { ...original.engineRequest, ...override },
        },
        reserveGiB: 72,
      })),
    ])("preserves $name at the admission boundary", async ({ payload, reserveGiB }) => {
      // Exercise the real SELECT builder and row decoding without connecting to
      // the shared database. The SQL assertions bind this driver fixture to the
      // projection, which the in-memory reserve tests do not exercise.
      const request: Record<string, unknown> = payload.engineRequest;
      const projectedPayload = {
        uransFidelity: "uransFidelity" in payload ? payload.uransFidelity : null,
        engineRequest: Object.fromEntries(
          [
            "solver",
            "aoa",
            "chord_lengths",
            "speeds",
            "continue_from",
            "budget_override_s",
            "corrective_tail_periods",
          ].map((key) => [key, request[key] ?? null]),
        ),
      };
      const read = vi.fn(async (query: string, _params: unknown[]) => {
        if (query.includes('from "sweeper_state"')) return { rows: [[2, 0]] };
        expect(query).toContain('from "sim_jobs"');
        return query.includes("jsonb_build_object")
          ? { rows: [[12, 0, 1, projectedPayload]] }
          : { rows: [[12, 0, payload, 1]] };
      });
      const exposure = await loadDiskAdmissionExposure(
        drizzle(read) as unknown as DB,
        config,
      );

      expect(read).toHaveBeenCalledTimes(3);
      const [queueQuery, queueParams] =
        read.mock.calls.find(([query]) => query.includes("jsonb_build_object")) ?? [];
      expect(queueQuery).toMatch(
        /^select "total_cases", "completed_cases", "admission_cpu_slots", jsonb_build_object\([\s\S]*\)\) from "sim_jobs" where /,
      );
      expect(queueParams?.at(-1)).toBe(4097);
      const compact = queueQuery!
        .replace(/\s+/gu, "")
        .replaceAll('"sim_jobs"."request_payload"', '"request_payload"');
      expect(compact).toContain(
        `'uransFidelity',"request_payload"->'uransFidelity'`,
      );
      expect(compact).toContain("'engineRequest',jsonb_build_object(");
      for (const key of Object.keys(projectedPayload.engineRequest)) {
        expect(compact).toContain(
          `'${key}',"request_payload"#>'{engineRequest,${key}}'`,
        );
      }

      const reservedBytes = reserveGiB * GIB;
      expect(exposure).toEqual({
        activeLocalJobCount: 1,
        activeLocalReservedBytes: reservedBytes,
        configuredLocalCpuSlots: 2,
        activeLocalCpuSlots: 1,
        idleLocalCpuSlots: 1,
        idleLocalReservedBytes: reservedBytes,
      });
      const freeBytes = config.minFreeBytes + 2 * reservedBytes;
      const disk = {
        total_bytes: 2 * freeBytes,
        free_bytes: freeBytes,
        used_pct: 50,
      };
      expect(evaluateDiskAdmission(disk, exposure, config)).toMatchObject({
        allowed: true,
        requiredFreeBytes: freeBytes,
      });
      expect(
        evaluateDiskAdmission(
          { ...disk, free_bytes: freeBytes - 1 },
          exposure,
          config,
        ).allowed,
      ).toBe(false);
    });
  });

  it("upper-bounds ambiguous active work, invalid counters and continuation without trusting a cheap hint", () => {
    const active = exactActiveJob("precalc", 12, 1);
    const payload = active.requestPayload as {
      engineRequest: Record<string, unknown>;
    };
    for (const changed of [
      { ...payload.engineRequest, continue_from: {} },
      { ...payload.engineRequest, budget_override_s: 86400 },
      {
        ...payload.engineRequest,
        solver: {
          force_transient: true,
          transient_fallback: "true",
          urans_fidelity: "precalc",
        },
      },
      {
        ...payload.engineRequest,
        solver: {
          force_transient: true,
          transient_fallback: true,
          urans_fidelity: "unknown",
        },
      },
    ]) {
      expect(
        diskAdmissionExposureForJobs(
          [
            {
              ...active,
              requestPayload: { uransFidelity: "precalc", engineRequest: changed },
            },
          ],
          config,
        ).activeLocalReservedBytes,
      ).toBe(66 * GIB);
    }
    // Neither a smaller declared total nor invalid progress can hide the
    // larger exact engine shape. No completion is deducted on disagreement.
    expect(
      diskAdmissionExposureForJobs(
        [{ ...active, totalCases: 1, completedCases: 1 }],
        config,
      ).activeLocalReservedBytes,
    ).toBe(72 * GIB);
    expect(
      diskAdmissionExposureForJobs([{ ...active, completedCases: 13 }], config)
        .activeLocalReservedBytes,
    ).toBe(72 * GIB);
    for (const requestPayload of [{}, [], "precalc", { engineRequest: null }])
      expect(
        diskAdmissionExposureForJobs([{ ...active, requestPayload }], config)
          .activeLocalReservedBytes,
      ).toBe(66 * GIB);
    expect(
      diskAdmissionExposureForJobs(
        [{ ...exactActiveJob("precalc"), requestPayload: { engineRequest: {} } }],
        config,
      ).activeLocalReservedBytes,
    ).toBe(DEFAULT_DISK_JOB_RESERVE_BYTES);
    expect(() =>
      diskAdmissionExposureForJobs([{ ...active, totalCases: Infinity }], config),
    ).toThrow("finite storage bounds");
  });

  it("keeps full transient exposure for active steady requests that can fall back after failure", () => {
    const active = exactActiveJob("precalc");
    const payload = active.requestPayload as {
      engineRequest: Record<string, unknown>;
    };
    active.requestPayload = {
      ...payload,
      engineRequest: {
        ...payload.engineRequest,
        solver: {
          force_transient: false,
          transient_fallback: true,
          urans_fidelity: "precalc",
        },
      },
    };
    expect(
      diskAdmissionExposureForJobs([active], config).activeLocalReservedBytes,
    ).toBe(6 * GIB);
  });

  it("does not turn CPU slots into local disk jobs", () => {
    const exposure = diskAdmissionExposureForJobs(
      [
        {
          totalCases: 1,
          completedCases: 0,
          admissionCpuSlots: 40,
          requestPayload: null,
        },
      ],
      config,
    );

    expect(exposure).toEqual({
      activeLocalJobCount: 1,
      activeLocalReservedBytes: 0.3125 * GIB,
    });
    expect(
      evaluateDiskAdmission(
        { total_bytes: 500 * GIB, free_bytes: 70 * GIB, used_pct: 70 },
        exposure,
        config,
      ),
    ).toMatchObject({
      allowed: true,
      requiredFreeBytes: 60.3125 * GIB,
    });
  });

  it("keeps a full unknown-job reserve instead of underestimating malformed work", () => {
    expect(
      diskAdmissionExposureForJobs(
        [
          {
            totalCases: 0,
            completedCases: 0,
            requestPayload: { uransFidelity: "unexpected" },
          },
        ],
        config,
      ),
    ).toEqual({
      activeLocalJobCount: 1,
      activeLocalReservedBytes: DEFAULT_DISK_JOB_RESERVE_BYTES,
    });
  });

  it("allows the observed mixed production workload without weakening a full RANS batch", () => {
    const exposure = diskAdmissionExposureForJobs(
      [
        { totalCases: 78, completedCases: 28, requestPayload: null },
        { totalCases: 78, completedCases: 43, requestPayload: null },
        { totalCases: 78, completedCases: 37, requestPayload: null },
        { totalCases: 78, completedCases: 0, requestPayload: null },
        {
          totalCases: 8,
          completedCases: 1,
          requestPayload: { uransFidelity: "precalc" },
        },
        { totalCases: 2, completedCases: 0, requestPayload: null },
        { totalCases: 2, completedCases: 0, requestPayload: null },
        {
          totalCases: 1,
          completedCases: 0,
          requestPayload: { uransFidelity: "full" },
        },
      ],
      config,
    );
    const decision = evaluateDiskAdmission(
      { total_bytes: 500 * GIB, free_bytes: 215.2 * GIB, used_pct: 56.9 },
      exposure,
      config,
    );

    expect(exposure.activeLocalReservedBytes / GIB).toBeCloseTo(81.5, 5);
    expect(decision).toMatchObject({
      allowed: true,
      requiredFreeBytes: 141.5 * GIB,
    });
    expect(
      diskAdmissionExposureForJobs(
        [{ totalCases: 78, completedCases: 0, requestPayload: null }],
        config,
      ).activeLocalReservedBytes,
    ).toBeCloseTo(24.375 * GIB, 4);
  });

  it("admits the observed eight-job FAST-URANS workload with measured headroom", () => {
    const exposure = diskAdmissionExposureForJobs(
      [12, 15, 6, 13, 18, 15, 22, 11].map((remainingCases) => ({
        totalCases: remainingCases,
        completedCases: 0,
        requestPayload: { uransFidelity: "precalc" },
      })),
      config,
      8,
    );
    const decision = evaluateDiskAdmission(
      { total_bytes: 492 * GIB, free_bytes: 252 * GIB, used_pct: 49 },
      exposure,
      config,
    );

    expect(exposure.activeLocalReservedBytes).toBe(168 * GIB);
    expect(decision).toMatchObject({
      allowed: true,
      reason: null,
      requiredFreeBytes: 188 * GIB,
    });
  });

  it("re-evaluates storage before every local refill submission", () => {
    const loopSource = readFileSync(
      new URL("../src/loop.ts", import.meta.url),
      "utf8",
    );
    const refillStart = loopSource.indexOf(
      "for (let admission = 0; admission < state.maxConcurrentJobs; admission += 1)",
    );
    const refillEnd = loopSource.indexOf(
      "  await markTickCompleted(db);",
      refillStart,
    );
    const refillLoop = loopSource.slice(refillStart, refillEnd);

    expect(refillStart).toBeGreaterThan(-1);
    expect(refillEnd).toBeGreaterThan(refillStart);
    expect(refillLoop).toContain(
      "diskAdmission = await refreshDiskAdmission(db, engine)",
    );
    expect(refillLoop.indexOf("refreshDiskAdmission")).toBeLessThan(
      refillLoop.indexOf("admitProgressiveCfdBatch"),
    );
    expect(refillLoop).toContain("if (!diskAdmission.allowed) break");
  });

  it("can measure the mounted media volume without waiting for the engine API", () => {
    expect(
      diskMeasurementFromStatfs({
        blocks: 1000,
        bfree: 400,
        bavail: 350,
        bsize: 4096,
      }),
    ).toEqual({
      total_bytes: 4_096_000,
      free_bytes: 1_433_600,
      used_pct: 65,
    });
  });
});
