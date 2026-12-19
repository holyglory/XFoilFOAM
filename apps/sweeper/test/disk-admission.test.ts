import type { DB } from "@aerodb/db";
import type { EngineClient } from "@aerodb/engine-client";
import { drizzle } from "drizzle-orm/pg-proxy";
import { PgDialect } from "drizzle-orm/pg-core";
import { readFileSync } from "node:fs";
import { afterEach, describe, expect, it, vi } from "vitest";

import {
  DEFAULT_DISK_IDLE_SLOT_RESERVE_BYTES,
  DEFAULT_DISK_JOB_RESERVE_BYTES,
  DEFAULT_DISK_MAX_USED_PCT,
  DEFAULT_DISK_MIN_FREE_BYTES,
  DISK_ADMISSION_WAIT_MS,
  configuredDiskCapacitySlots,
  diskAdmissionExposureForJobs,
  diskMeasurementFromStatfs,
  evaluateCandidateDiskAdmission,
  evaluateDiskAdmission,
  isDiskPressureEmergency,
  loadDiskAdmissionExposure,
  refreshDiskAdmission,
  refreshSubmissionDiskAdmission,
  remoteDiskCandidateAttempted,
  withRemoteDiskAdmissionPass,
  type CandidateDiskJob,
  type CandidateDiskScope,
  type LocalDiskJob,
} from "../src/disk-admission";
import { GLOBAL_ADMISSION_WAIT_MS, withGlobalAdmissionPermit } from "../src/submit-lifecycle";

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
        return query.startsWith('select "total_cases", "completed_cases", "admission_cpu_slots",')
          ? { rows: [[12, 0, 1, projectedPayload]] }
          : { rows: [[12, 0, projectedPayload, 1]] };
      });
      const exposure = await loadDiskAdmissionExposure(
        drizzle(read) as unknown as DB,
        config,
      );

      expect(read).toHaveBeenCalledTimes(3);
      const [queueQuery, queueParams] =
        read.mock.calls.find(([query]) => query.startsWith('select "total_cases", "completed_cases", "admission_cpu_slots",')) ?? [];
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

describe("guarded whole-job remote disk decision", () => {
  function candidate(
    id = "candidate",
    fidelity: "precalc" | "full" = "full",
    totalCases = 2,
  ): CandidateDiskJob {
    return {
      ...exactActiveJob(fidelity, totalCases, 0),
      id,
      status: "pending",
      engineState: null,
      engineJobId: null,
      reserved: false,
    };
  }

  const measured = (freeBytes: number, usedPct = 80) => ({
    total_bytes: 3_300 * GIB,
    free_bytes: freeBytes,
    used_pct: usedPct,
  });
  const scope = (
    queuedJobs: CandidateDiskJob[] = [candidate()],
    activeJobs: CandidateDiskJob[] = [],
  ): CandidateDiskScope => ({ queuedJobs, activeJobs, complete: true });

  it("keeps the fleet forecast intact while considering one complete job", () => {
    const queued = [candidate(), candidate("later", "full", 20)];
    const disk = measured(33 * GIB);
    const fleet = diskAdmissionExposureForJobs([], config, 40, queued);
    expect(evaluateDiskAdmission(disk, fleet, config).allowed).toBe(false);
    expect(fleet.idleLocalReservedBytes).toBeGreaterThan(12 * GIB);
    expect(evaluateCandidateDiskAdmission(disk, scope(queued), "candidate", config))
      .toMatchObject({ allowed: true, reason: null, requiredFreeBytes: 32 * GIB });
  });

  it.each([1, 4, 40])("reserves the entire job at %s CPU slots", (slots) => {
    const job = { ...candidate(), admissionCpuSlots: slots };
    expect(evaluateCandidateDiskAdmission(measured(32 * GIB + 1), scope([job]), job.id, config))
      .toMatchObject({ allowed: true, requiredFreeBytes: 32 * GIB });
    expect(evaluateCandidateDiskAdmission(measured(31 * GIB), scope([job]), job.id, config).allowed)
      .toBe(false);
  });

  it.each([
    { force: false, fallback: false, fidelity: "full", gib: 0.625 },
    { force: false, fallback: true, fidelity: "precalc", gib: 12 },
    { force: true, fallback: true, fidelity: "precalc", gib: 3 },
    { force: true, fallback: false, fidelity: "full", gib: 12 },
  ])("retains the exact engine fidelity allowance ($force/$fallback/$fidelity)", ({ force, fallback, fidelity, gib }) => {
    const job = candidate();
    const payload = job.requestPayload as { engineRequest: Record<string, unknown> };
    job.requestPayload = { engineRequest: { ...payload.engineRequest,
      solver: { force_transient: force, transient_fallback: fallback, urans_fidelity: fidelity },
    } };
    const required = (20 + gib) * GIB;
    expect(evaluateCandidateDiskAdmission(measured(required + 1), scope([job]), job.id, config))
      .toMatchObject({ allowed: true, requiredFreeBytes: required });
  });

  it("refuses invalid disk and arithmetic bounds", () => {
    for (const patch of [
      { total_bytes: 0 }, { total_bytes: NaN }, { free_bytes: Infinity },
      { free_bytes: -1 }, { free_bytes: 3_301 * GIB },
      { free_bytes: 0.5 }, { used_pct: NaN }, { used_pct: -1 },
    ]) expect(evaluateCandidateDiskAdmission({ ...measured(500 * GIB), ...patch }, scope(), "candidate", config).allowed).toBe(false);
    expect(evaluateCandidateDiskAdmission(measured(500 * GIB), scope(), "candidate", { ...config, fullCaseReserveBytes: Infinity }).allowed).toBe(false);
  });

  it("requires strictly more than the floor plus active growth and the whole candidate", () => {
    const active = { ...candidate("active", "precalc"), status: "running", engineJobId: "active", reserved: true };
    const required = (20 + 3 + 12) * GIB;
    for (const [free, allowed] of [[required - 1, false], [required, false], [required + 1, true]] as const) {
      expect(evaluateCandidateDiskAdmission(measured(free), scope([candidate()], [active]), "candidate", config))
        .toMatchObject({ allowed, requiredFreeBytes: required });
    }
  });

  it.each([95, 95.3, 98])("refuses %s percent even with ample absolute space", (used) => {
    expect(evaluateCandidateDiskAdmission(measured(500 * GIB, used), scope(), "candidate", config).allowed)
      .toBe(false);
  });

  it("allows zero starts for the supplied 07:51 snapshot, independently of its percentage failure", () => {
    const active = [
      { ...candidate("full", "full", 30), completedCases: 1, status: "running", engineJobId: "full", reserved: true },
      { ...candidate("fast", "precalc", 4), completedCases: 1, status: "running", engineJobId: "fast", reserved: true },
    ];
    expect(diskAdmissionExposureForJobs(active, config).activeLocalReservedBytes).toBe(178.5 * GIB);
    for (const usedPct of [95.3, 94]) {
      expect(evaluateCandidateDiskAdmission(measured(158 * GIB, usedPct), scope([candidate()], active), "candidate", config))
        .toMatchObject({ allowed: false, requiredFreeBytes: 210.5 * GIB });
    }
  });

  it("counts a committed submitting candidate once and never uses completed growth as its full-job reserve", () => {
    const job = { ...candidate(), engineState: "submitting", reserved: true };
    expect(evaluateCandidateDiskAdmission(measured(32 * GIB + 1), scope([], [job]), job.id, config))
      .toMatchObject({ allowed: true, requiredFreeBytes: 32 * GIB });
    expect(evaluateCandidateDiskAdmission(measured(100 * GIB), scope([], [{ ...job, completedCases: 1 }]), job.id, config).allowed)
      .toBe(false);
    expect(evaluateCandidateDiskAdmission(measured(100 * GIB), scope([job], [job]), job.id, config).allowed)
      .toBe(false);
  });

  it.each(["failed", "done", "cancelled"])("retains other %s work without physical stop proof", (status) => {
    const active = { ...candidate("other-owner"), status, engineJobId: "other-owner", reserved: true };
    expect(evaluateCandidateDiskAdmission(measured(40 * GIB), scope([candidate()], [active]), "candidate", config))
      .toMatchObject({ allowed: false, requiredFreeBytes: 44 * GIB });
  });

  it("keeps final packaging headroom after CPU ownership stops", () => {
    const stopped = { ...candidate("packaging"), status: "done", completedCases: 2, engineJobId: "packaging" };
    expect(evaluateCandidateDiskAdmission(measured(38 * GIB), scope([candidate()], [stopped]), "candidate", config))
      .toMatchObject({ allowed: false, requiredFreeBytes: 38 * GIB });
  });

  it.each([0, 2_048, 4_095])("refuses an unknown queued sibling at index %s", (index) => {
    const queued = Array.from({ length: 4_096 }, (_, i) => candidate(`queued-${i}`, "precalc", 1));
    queued[index] = { ...queued[index], requestPayload: null };
    expect(evaluateCandidateDiskAdmission(measured(2_000 * GIB), scope(queued), queued[index === 0 ? 1 : 0].id, config).allowed)
      .toBe(false);
  });

  it("refuses incomplete reads, overflow, duplicate identities and missing candidates", () => {
    const complete = scope();
    for (const changed of [
      { ...complete, complete: false },
      scope([candidate(), ...Array.from({ length: 4_096 }, (_, i) => candidate(`queued-${i}`))]),
      scope([candidate()], Array.from({ length: 4_097 }, (_, i) => ({ ...candidate(`active-${i}`), status: "running", engineJobId: `active-${i}`, reserved: true }))),
      scope([candidate(), candidate()]),
      scope([candidate("unrelated")]),
    ]) expect(evaluateCandidateDiskAdmission(measured(2_000 * GIB), changed, "candidate", config).allowed).toBe(false);
  });

  it("refuses unknown ownership anywhere in the local scope", () => {
    for (const patch of [
      { admissionCpuSlots: 0 }, { admissionCpuSlots: Number.NaN },
      { engineState: "submission_identity_conflict" }, { engineState: "submission_cancel_pending" },
      { engineJobId: "unexplained-engine-owner" }, { reserved: true },
    ]) {
      expect(evaluateCandidateDiskAdmission(measured(500 * GIB), scope([candidate(), { ...candidate("sibling"), ...patch }]), "candidate", config).allowed)
        .toBe(false);
    }
    const unknownActive = { ...candidate("active"), status: "running", reserved: true };
    expect(evaluateCandidateDiskAdmission(measured(500 * GIB), scope([candidate()], [unknownActive]), "candidate", config).allowed)
      .toBe(false);
  });

  it("preserves conflicting fidelity hints at their maximum", () => {
    const job = candidate("candidate", "precalc");
    job.requestPayload = { ...(job.requestPayload as object), uransFidelity: "full" };
    expect(evaluateCandidateDiskAdmission(measured(32 * GIB + 1), scope([job]), job.id, config))
      .toMatchObject({ allowed: true, requiredFreeBytes: 32 * GIB });
    expect(evaluateCandidateDiskAdmission(measured(24 * GIB), scope([job]), job.id, config).allowed).toBe(false);
  });

  it("refuses an engine request bound to a different stable execution id", () => {
    const job = candidate();
    const payload = job.requestPayload as { engineRequest: Record<string, unknown> };
    job.requestPayload = { engineRequest: { ...payload.engineRequest, execution_id: "different-job" } };
    expect(evaluateCandidateDiskAdmission(measured(500 * GIB), scope([job]), job.id, config).allowed).toBe(false);
    expect(evaluateCandidateDiskAdmission(measured(500 * GIB), scope([candidate("first"), job]), "first", config).allowed).toBe(false);
  });

  it("refuses malformed, over-cap, partial and continuation requests rather than discounting them", () => {
    const job = candidate();
    const request = (job.requestPayload as { engineRequest: Record<string, unknown> }).engineRequest;
    for (const patch of [
      { aoa: { angles: [0, 0] } }, { aoa: { angles: Array(2) } },
      { aoa: { angles: Array.from({ length: 1_025 }, (_, i) => i) } },
      { speeds: [] }, { speeds: [0] }, { chord_lengths: [Infinity] },
      { continue_from: { engine_job_id: "old", case_slug: "a0" } },
      { budget_override_s: 0 }, { corrective_tail_periods: 2 },
      { solver: { force_transient: "false", transient_fallback: false } },
    ]) {
      const changed = { ...job, requestPayload: { engineRequest: { ...request, ...patch } } };
      expect(evaluateCandidateDiskAdmission(measured(500 * GIB), scope([changed]), changed.id, config).allowed).toBe(false);
      expect(evaluateCandidateDiskAdmission(measured(500 * GIB), scope([candidate("first"), changed]), "first", config).allowed).toBe(false);
    }
    expect(evaluateCandidateDiskAdmission(measured(500 * GIB), scope([{ ...job, totalCases: 3 }]), job.id, config).allowed).toBe(false);
  });

  it("retains the exact request-array cap even when the complete oversized job would fit", () => {
    for (const [cases, allowed] of [[1_024, true], [1_025, false]] as const) {
      const job = candidate("candidate", "precalc", cases);
      const payload = job.requestPayload as { engineRequest: Record<string, unknown> };
      job.requestPayload = { engineRequest: { ...payload.engineRequest,
        aoa: { angles: Array.from({ length: cases }, (_, index) => index / 100) },
      } };
      expect(evaluateCandidateDiskAdmission(measured(2_000 * GIB, 40), scope([job]), job.id, config).allowed).toBe(allowed);
    }
  });
});

describe("fresh submission disk proof", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllEnvs();
  });

  const disk = { total_bytes: 330 * GIB, free_bytes: 33 * GIB, used_pct: 90 };

  function fixture() {
    for (const [name, value] of Object.entries({
      SWEEPER_DISK_MAX_USED_PCT: "95", SWEEPER_DISK_MIN_FREE_GIB: "20",
      SWEEPER_DISK_JOB_RESERVE_GIB: "40", SWEEPER_DISK_IDLE_SLOT_RESERVE_GIB: "30",
      SWEEPER_DISK_RANS_CASE_RESERVE_GIB: "0.3125", SWEEPER_DISK_PRECALC_CASE_RESERVE_GIB: "1.5",
      SWEEPER_DISK_FULL_CASE_RESERVE_GIB: "6",
    })) vi.stubEnv(name, value);
    const job: CandidateDiskJob = {
      ...exactActiveJob("full", 2, 0), id: "candidate", status: "pending",
      engineState: null, engineJobId: null, reserved: false,
    };
    const events: string[] = [];
    const read = vi.fn(async (query: string) => {
      events.push("exposure");
      if (query.includes('from "sweeper_state"')) return { rows: [[40, 0]] };
      expect(query).toContain('from "sim_jobs"');
      return query.startsWith('select "total_cases", "completed_cases", "admission_cpu_slots",')
        ? { rows: [[job.totalCases, 0, job.admissionCpuSlots, job.requestPayload]] }
        : { rows: [] };
    });
    const execute = vi.fn(async (_query: Parameters<PgDialect["sqlToQuery"]>[0]) => {
      events.push("scope");
      return [{ ...job, active: false }];
    });
    const db = new Proxy(drizzle(read), {
      get(target, key) { return key === "execute" ? execute : Reflect.get(target, key); },
    }) as unknown as DB;
    const maintenanceDisk = vi.fn(async () => {
      events.push("measurement");
      return disk;
    });
    const engine = { maintenanceDisk } as unknown as EngineClient;
    return { db, job, engine, maintenanceDisk, events, read, execute };
  }

  function boundedFixture(fail?: "jit" | "scope") {
    const f = fixture();
    const statements: string[] = [];
    const execute = vi.fn(async (query: Parameters<PgDialect["sqlToQuery"]>[0]) => {
      const statement = new PgDialect().sqlToQuery(query).sql;
      statements.push(statement);
      if ((fail === "jit" && statement === "SET LOCAL jit = off") ||
          (fail === "scope" && statement.includes("disk_reservations AS MATERIALIZED")))
        throw new Error("disk query unavailable");
      return statement.startsWith("SET LOCAL ") ? [] : f.execute(query);
    });
    const tx = new Proxy(f.db, {
      get(target, key) { return key === "execute" ? execute : Reflect.get(target, key); },
    });
    const transaction = vi.fn(async (work: (connection: DB) => Promise<unknown>) => work(tx));
    const persist = vi.fn(async () => undefined);
    const update = () => ({ set: () => ({ where: persist }) });
    const db = new Proxy(f.db, {
      get(target, key) {
        if (key === "transaction") return transaction;
        if (key === "update") return update;
        return Reflect.get(target, key);
      },
    });
    return { ...f, db, statements, transaction, persist };
  }

  it("disables JIT only on the bounded read transaction and retains both five-second limits", async () => {
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    const f = boundedFixture();
    f.maintenanceDisk.mockResolvedValueOnce({ total_bytes: 3_300 * GIB, free_bytes: 2_000 * GIB, used_pct: 40 });
    expect(await refreshDiskAdmission(f.db, f.engine)).toMatchObject({ allowed: true });
    expect(f.transaction).toHaveBeenCalledTimes(1);
    expect(f.statements.slice(0, 3)).toEqual([
      "SET LOCAL lock_timeout = '5s'", "SET LOCAL statement_timeout = '5s'", "SET LOCAL jit = off",
    ]);
    expect(f.statements).toHaveLength(4);
    expect(f.persist).toHaveBeenCalledTimes(1);
    expect(f.read).toHaveBeenCalledTimes(1);
  });

  it.each(["jit", "scope"] as const)("fails closed before probing disk if the bounded %s read fails", async fail => {
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    const f = boundedFixture(fail);
    expect(await refreshDiskAdmission(f.db, f.engine)).toMatchObject({
      allowed: false, freeBytes: null, requiredFreeBytes: null,
    });
    expect(f.maintenanceDisk).not.toHaveBeenCalled();
    expect(f.persist).toHaveBeenCalledTimes(1);
  });

  it("loads the complete scope and growth before sampling free bytes", async () => {
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    const f = fixture();
    expect(await refreshSubmissionDiskAdmission(f.db, f.engine, f.job.id)).toMatchObject({ allowed: true });
    expect(f.events).toContain("scope");
    expect(f.events).toContain("exposure");
    expect(f.events.at(-1)).toBe("measurement");
    expect(f.events.lastIndexOf("exposure")).toBeLessThan(f.events.indexOf("measurement"));
    expect(f.maintenanceDisk).toHaveBeenCalledTimes(1);
    // Both flags share one set: expanding the expensive reservation SQL in
    // SELECT and WHERE again caused production statement timeouts.
    const query = new PgDialect().sqlToQuery(f.execute.mock.calls[0][0]).sql;
    expect(query.match(/reservation_cfd_jobs AS MATERIALIZED/gu)).toHaveLength(1);
    expect(query.match(/FROM progressive_worker_reports report/gu)).toHaveLength(1);
    expect(query).toContain("disk_reservations AS MATERIALIZED");
    expect(query).toContain("LEFT JOIN disk_reservations disk_reservation");
    expect(f.read).toHaveBeenCalledTimes(1);
    expect(f.read.mock.calls[0][0]).toContain('from "sweeper_state"');
  });

  it("reuses only a complete scope and preserves the fleet queue predicate and packaging growth", async () => {
    const f = fixture();
    const packaging = {
      ...f.job, id: "packaging", status: "done", completedCases: 2,
      engineJobId: "packaging", reserved: false,
    };
    // A prior submission with no engine identity can still own packaging and
    // satisfy the ordinary queue predicate. Retain both existing allowances.
    const pendingPackaging = { ...f.job, id: "pending-packaging" };
    const ambiguous = { ...f.job, id: "ambiguous", engineState: "unknown" };
    const snapshot: CandidateDiskScope = {
      activeJobs: [packaging, pendingPackaging],
      queuedJobs: [f.job, ambiguous], complete: true,
    };
    const expected = diskAdmissionExposureForJobs(
      snapshot.activeJobs, config, 40, [pendingPackaging, f.job],
    );
    expect(await loadDiskAdmissionExposure(f.db, config, snapshot)).toEqual(expected);
    expect(expected.activeLocalReservedBytes).toBe(18 * GIB);
    expect(f.read).toHaveBeenCalledTimes(1);

    f.read.mockClear();
    await loadDiskAdmissionExposure(f.db, config, { ...snapshot, complete: false });
    expect(f.read).toHaveBeenCalledTimes(3);
  });

  it("retains the hub's fleet policy when only one job would fit", async () => {
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
    const f = fixture();
    expect(await refreshSubmissionDiskAdmission(f.db, f.engine, f.job.id)).toMatchObject({ allowed: false });
    expect(f.events).not.toContain("scope");
  });

  it("denies an incomplete exposure read before starting a disk probe", async () => {
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    const f = fixture();
    f.read.mockRejectedValueOnce(new Error("exposure query unavailable"));
    expect(await refreshSubmissionDiskAdmission(f.db, f.engine, f.job.id)).toMatchObject({ allowed: false });
    expect(f.maintenanceDisk).not.toHaveBeenCalled();
  });

  it("spends at most one whole-job decision in the remote fallback pass", async () => {
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    const f = fixture();
    await withRemoteDiskAdmissionPass(true, async () => {
      expect(remoteDiskCandidateAttempted()).toBe(false);
      expect(await refreshSubmissionDiskAdmission(f.db, f.engine, f.job.id)).toMatchObject({ allowed: true });
      expect(remoteDiskCandidateAttempted()).toBe(true);
      expect(await refreshSubmissionDiskAdmission(f.db, f.engine, f.job.id)).toMatchObject({ allowed: false });
    });
    expect(f.maintenanceDisk).toHaveBeenCalledTimes(1);
    expect(remoteDiskCandidateAttempted()).toBe(false);
  });

  it("does not silently turn an ordinary fleet pass into candidate starts", async () => {
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    const f = fixture();
    await withRemoteDiskAdmissionPass(false, async () => {
      expect(await refreshSubmissionDiskAdmission(f.db, f.engine, f.job.id)).toMatchObject({ allowed: false });
      expect(remoteDiskCandidateAttempted()).toBe(false);
    });
  });

  it("times out a slow probe, holds its ownership, and never authorizes its late result", async () => {
    vi.useFakeTimers();
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    const f = fixture();
    let release!: (value: typeof disk) => void;
    const slow = new Promise<typeof disk>(resolve => { release = resolve; });
    f.maintenanceDisk.mockImplementationOnce(() => slow);
    const first = refreshSubmissionDiskAdmission(f.db, f.engine, f.job.id);
    try {
      await vi.waitFor(() => expect(f.maintenanceDisk).toHaveBeenCalledTimes(1));
      await vi.advanceTimersByTimeAsync(DISK_ADMISSION_WAIT_MS + 1);
      const refused = await first;
      expect(refused).toMatchObject({ allowed: false });
      expect(refused.reason).toContain("timed out");
      const overlapping = await refreshSubmissionDiskAdmission(f.db, f.engine, f.job.id);
      expect(overlapping).toMatchObject({ allowed: false });
      expect(overlapping.reason).toContain("in flight");
      expect(f.maintenanceDisk).toHaveBeenCalledTimes(1);
      release(disk);
      await slow;
      expect(refused.allowed).toBe(false);
      // Only a new call after the old probe has actually settled can measure.
      expect(await refreshSubmissionDiskAdmission(f.db, f.engine, f.job.id)).toMatchObject({ allowed: true });
      expect(f.maintenanceDisk).toHaveBeenCalledTimes(2);
    } finally {
      release(disk);
      await first;
    }
  });

  it("expires queued permits without opening transactions and retains the turn until a late pooled transaction settles", async () => {
    vi.useFakeTimers();
    let release!: () => void;
    const barrier = new Promise<void>(resolve => { release = resolve; });
    let resumed: Promise<unknown> | undefined;
    const execute = vi.fn();
    const transaction = vi.fn((work: (connection: DB) => Promise<unknown>) => {
      resumed = barrier.then(() => work({ execute } as unknown as DB));
      return resumed;
    });
    const operation = vi.fn(async () => "unexpected engine acceptance");
    const pending = withGlobalAdmissionPermit(
      { transaction } as unknown as DB, "candidate", "local", {} as never, operation,
    );
    const queuedTransaction = vi.fn(async (work: (connection: DB) => Promise<unknown>) =>
      work({ execute: vi.fn(async () => []) } as unknown as DB));
    let expired: typeof pending | undefined;
    let successor: typeof pending | undefined;
    try {
      await vi.advanceTimersByTimeAsync(GLOBAL_ADMISSION_WAIT_MS + 1);
      expect(await pending).toMatchObject({ kind: "check_failed", error: expect.stringContaining("timed out") });
      expect(operation).not.toHaveBeenCalled();
      expired = withGlobalAdmissionPermit(
        { transaction: queuedTransaction } as unknown as DB, "expired", "local", {} as never, operation,
      );
      await vi.advanceTimersByTimeAsync(GLOBAL_ADMISSION_WAIT_MS - 1);
      expect(queuedTransaction).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(2);
      expect(await expired).toMatchObject({ kind: "check_failed", error: expect.stringContaining("timed out") });
      successor = withGlobalAdmissionPermit(
        { transaction: queuedTransaction } as unknown as DB, "successor", "local", {} as never, operation,
      );
      await vi.advanceTimersByTimeAsync(1);
      // The first caller already timed out, but still owns the pooled request.
      expect(queuedTransaction).not.toHaveBeenCalled();
      release();
      await resumed;
      expect(await successor).toMatchObject({ kind: "denied", error: "global scheduler admission state is unavailable" });
      expect(queuedTransaction).toHaveBeenCalledTimes(1);
      expect(transaction).toHaveBeenCalledTimes(1);
      expect(execute).not.toHaveBeenCalled();
      expect(operation).not.toHaveBeenCalled();
    } finally {
      release();
      await resumed;
      await Promise.allSettled([pending, expired, successor]);
    }
  });

  it.each([false, true])("releases a local turn only after failed commit settles (engine error: %s)", async engineFails => {
    let release!: () => void;
    const commit = new Promise<void>(resolve => { release = resolve; });
    let entered!: () => void;
    const engineEntered = new Promise<void>(resolve => { entered = resolve; });
    const execute = vi.fn().mockResolvedValueOnce([]).mockResolvedValueOnce([])
      .mockResolvedValueOnce([{ enabled: false, max_concurrent_jobs: 0, cpu_slots: 0 }])
      .mockResolvedValueOnce([{ admission_cpu_slots: 1, remote_solver_claim: false }])
      .mockResolvedValueOnce([{ active: false }]);
    const commitError = new Error("commit failed");
    const engineError = new Error("engine failed");
    const transaction = async (work: (connection: DB) => Promise<unknown>) => {
      await work({ execute } as unknown as DB);
      await commit;
      throw commitError;
    };
    const pending = withGlobalAdmissionPermit(
      { transaction } as unknown as DB, "first", "operator_canary", {} as never,
      async () => {
        entered();
        if (engineFails) throw engineError;
        return "accepted-engine-id";
      },
    );
    const nextTransaction = vi.fn(async (work: (connection: DB) => Promise<unknown>) =>
      work({ execute: vi.fn(async () => []) } as unknown as DB));
    let next: typeof pending | undefined;
    try {
      await engineEntered;
      next = withGlobalAdmissionPermit(
        { transaction: nextTransaction } as unknown as DB, "next", "local", {} as never, async () => "unreachable",
      );
      await Promise.resolve();
      expect(nextTransaction).not.toHaveBeenCalled();
      release();
      expect(await pending).toMatchObject(engineFails
        ? { kind: "operation_error", error: engineError }
        : { kind: "accepted_gate_commit_failed", value: "accepted-engine-id", error: expect.stringContaining("commit failed") });
      expect(await next).toMatchObject({ kind: "denied" });
      expect(nextTransaction).toHaveBeenCalledTimes(1);
    } finally {
      release();
      await Promise.allSettled([pending, next]);
    }
  });
});
