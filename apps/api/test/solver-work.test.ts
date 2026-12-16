import {
  FRAME_TRACK_PERIOD_EPSILON,
  URANS_BUDGET_STOP_MARKER,
  URANS_CONTINUATION_REQUIRED_MARKER,
  type Point,
} from "@aerodb/core";
import {
  airfoils,
  boundaryConditions,
  boundaryProfiles,
  categories,
  flowConditions,
  mediums,
  meshProfiles,
  outputProfiles,
  referenceGeometryProfiles,
  resultAttempts,
  resultClassifications,
  resultMediaRepairs,
  results,
  schedulingProfiles,
  simJobs,
  simUransRequests,
  simUransVerifyQueue,
  simulationPresets,
  solverProfiles,
  sweepDefinitions,
} from "@aerodb/db";
import { ensureSimulationPresetRevision } from "@aerodb/db/simulation-setup";
import { eq, inArray } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { db, sql as pgClient } from "../src/db";
import { buildServer } from "../src/server";
import {
  solverWorkStateForPoint,
  type SolverWorkPayload,
} from "../src/services/solver-work";

const PREFIX = `solver-work-${process.pid}-${Date.now().toString(36)}`;
const BUDGET_WARNING = `URANS integration ${URANS_BUDGET_STOP_MARKER}: retained 1.4 of 3 periods (budget); marched 0.21 s of 0.46 s`;
const CONTINUATION_WARNING = `URANS continuation ${URANS_CONTINUATION_REQUIRED_MARKER}: reached the 6-chunk in-run safety cap with restartable saved case state; URANS window not stationary (precalc established-oscillation test): cycle means trend upward monotonically`;

const points: Point[] = [
  { x: 1, y: 0 },
  { x: 0.5, y: 0.05 },
  { x: 0, y: 0 },
  { x: 0.5, y: -0.05 },
  { x: 1, y: 0 },
];

const cleanup = {
  verifyIds: [] as string[],
  requestIds: [] as string[],
  resultIds: [] as string[],
  jobIds: [] as string[],
  presetIds: [] as string[],
  bcIds: [] as string[],
  flowIds: [] as string[],
  referenceIds: [] as string[],
  boundaryIds: [] as string[],
  meshIds: [] as string[],
  solverIds: [] as string[],
  schedulingIds: [] as string[],
  outputIds: [] as string[],
  sweepIds: [] as string[],
  airfoilIds: [] as string[],
  categoryIds: [] as string[],
};

async function deleteIds<T extends { id: unknown }>(table: T, ids: string[]) {
  if (ids.length)
    await db
      .delete(table as never)
      .where(inArray((table as { id: never }).id, ids));
}

async function createCondition(
  suffix: string,
  reynolds: number,
  speedMps: number,
  chordM: number,
) {
  const [air] = await db
    .select()
    .from(mediums)
    .where(eq(mediums.slug, "air"))
    .limit(1);
  expect(air).toBeTruthy();
  const mach = air.speedOfSound ? speedMps / air.speedOfSound : null;

  const [bc] = await db
    .insert(boundaryConditions)
    .values({
      slug: `${PREFIX}-${suffix}-bc`,
      name: `${PREFIX} ${suffix} BC`,
      mediumId: air.id,
      reynolds,
      referenceChordM: chordM,
      temperatureK: air.refTemperatureK,
      pressurePa: air.refPressurePa,
      speedMps,
      density: air.density,
      dynamicViscosity: air.dynamicViscosity,
      kinematicViscosity: air.kinematicViscosity,
      mach,
      enabled: true,
    })
    .returning({ id: boundaryConditions.id });
  cleanup.bcIds.push(bc.id);

  const [flow] = await db
    .insert(flowConditions)
    .values({
      slug: `${PREFIX}-${suffix}-flow`,
      name: `${PREFIX} ${suffix} flow`,
      mediumId: air.id,
      temperatureK: air.refTemperatureK,
      pressurePa: air.refPressurePa,
      speedMps,
      density: air.density,
      dynamicViscosity: air.dynamicViscosity,
      kinematicViscosity: air.kinematicViscosity,
      mach,
    })
    .returning({ id: flowConditions.id });
  cleanup.flowIds.push(flow.id);

  const [reference] = await db
    .insert(referenceGeometryProfiles)
    .values({
      slug: `${PREFIX}-${suffix}-ref`,
      name: `${PREFIX} ${suffix} reference`,
      geometryType: "airfoil_2d",
      referenceLengthKind: "chord",
      referenceLengthM: chordM,
    })
    .returning({ id: referenceGeometryProfiles.id });
  cleanup.referenceIds.push(reference.id);

  const [boundary] = await db
    .insert(boundaryProfiles)
    .values({
      slug: `${PREFIX}-${suffix}-boundary`,
      name: `${PREFIX} ${suffix} boundary`,
    })
    .returning({
      id: boundaryProfiles.id,
    });
  const [mesh] = await db
    .insert(meshProfiles)
    .values({
      slug: `${PREFIX}-${suffix}-mesh`,
      name: `${PREFIX} ${suffix} mesh`,
    })
    .returning({ id: meshProfiles.id });
  const [solver] = await db
    .insert(solverProfiles)
    .values({
      slug: `${PREFIX}-${suffix}-solver`,
      name: `${PREFIX} ${suffix} solver`,
    })
    .returning({
      id: solverProfiles.id,
    });
  const [scheduling] = await db
    .insert(schedulingProfiles)
    .values({
      slug: `${PREFIX}-${suffix}-scheduling`,
      name: `${PREFIX} ${suffix} scheduling`,
    })
    .returning({ id: schedulingProfiles.id });
  const [output] = await db
    .insert(outputProfiles)
    .values({
      slug: `${PREFIX}-${suffix}-output`,
      name: `${PREFIX} ${suffix} output`,
    })
    .returning({
      id: outputProfiles.id,
    });
  const [sweep] = await db
    .insert(sweepDefinitions)
    .values({
      slug: `${PREFIX}-${suffix}-sweep`,
      name: `${PREFIX} ${suffix} sweep`,
      aoaStart: -2,
      aoaStop: 6,
      aoaStep: 1,
    })
    .returning({ id: sweepDefinitions.id });
  cleanup.boundaryIds.push(boundary.id);
  cleanup.meshIds.push(mesh.id);
  cleanup.solverIds.push(solver.id);
  cleanup.schedulingIds.push(scheduling.id);
  cleanup.outputIds.push(output.id);
  cleanup.sweepIds.push(sweep.id);

  const [preset] = await db
    .insert(simulationPresets)
    .values({
      slug: `${PREFIX}-${suffix}-preset`,
      name: `${PREFIX} ${suffix} preset`,
      flowConditionId: flow.id,
      referenceGeometryProfileId: reference.id,
      boundaryProfileId: boundary.id,
      meshProfileId: mesh.id,
      solverProfileId: solver.id,
      schedulingProfileId: scheduling.id,
      outputProfileId: output.id,
      sweepDefinitionId: sweep.id,
      legacyBoundaryConditionId: bc.id,
      enabled: true,
    })
    .returning({ id: simulationPresets.id });
  cleanup.presetIds.push(preset.id);

  const resolved = await ensureSimulationPresetRevision(db, preset.id);
  expect(resolved).toBeTruthy();
  return {
    bcId: bc.id,
    presetId: preset.id,
    revisionId: resolved!.revision.id,
    reynolds,
    speedMps,
    chordM,
    mach,
  };
}

describe("solverWorkStateForPoint", () => {
  it("pins the honest public taxonomy for every state", () => {
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "done",
        classificationState: "accepted",
        regime: "rans",
        fidelity: "rans",
      }),
    ).toBe("verified");
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "done",
        classificationState: "needs_urans",
        regime: "rans",
        fidelity: "rans",
      }),
    ).toBe("provisional");
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "running",
        classificationState: null,
        regime: "urans",
        fidelity: "urans_precalc",
      }),
    ).toBe("solving");
    expect(solverWorkStateForPoint({ resultId: null, status: null })).toBe(
      "queued",
    );
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "done",
        classificationState: "rejected",
        regime: "rans",
        fidelity: "rans",
        openRequest: true,
      }),
    ).toBe("ladder");
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "done",
        classificationState: "rejected",
        regime: "urans",
        fidelity: "urans_precalc",
        continuable: true,
      }),
    ).toBe("needs_time");
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "done",
        classificationState: "rejected",
        regime: "urans",
        fidelity: "urans_full",
      }),
    ).toBe("blocked");
    expect(
      solverWorkStateForPoint({
        resultId: "legacy-urans",
        status: "done",
        classificationState: "rejected",
        regime: "urans",
        fidelity: null,
      }),
    ).toBe("blocked");
    expect(
      solverWorkStateForPoint({
        resultId: "legacy-rans",
        status: "done",
        classificationState: "rejected",
        regime: null,
        fidelity: null,
        openRequest: true,
      }),
    ).toBe("ladder");
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "failed",
        regime: "urans",
        error: "mesh degenerate at leading edge",
      }),
    ).toBe("blocked");
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "failed",
        regime: "urans",
        fidelity: "urans_precalc",
        classificationState: "rejected",
        classificationReasons: ["missing-urans-video"],
        mediaRepairState: "retry_wait",
      }),
    ).toBe("ladder");
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "failed",
        regime: "urans",
        error: "second transient solver crash",
      }),
    ).toBe("blocked");
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "done",
        classificationState: "rejected",
        classificationReasons: ["missing-urans-video"],
        regime: "urans",
        fidelity: "urans_precalc",
      }),
    ).toBe("blocked");
    expect(
      solverWorkStateForPoint({
        resultId: "r",
        status: "done",
        classificationState: "superseded_by_urans",
        regime: "rans",
        fidelity: "rans",
      }),
    ).toBe("superseded");
  });

  it("MUST-CATCH: presents a failed aerodynamic RANS screen with an owned FAST request as a normal handoff", () => {
    expect(
      solverWorkStateForPoint({
        resultId: "failed-rans",
        status: "failed",
        classificationState: "rejected",
        classificationReasons: ["not-converged", "solver-stalled"],
        regime: "rans",
        fidelity: "rans",
        openRequest: true,
        error: "Steady RANS did not converge before the iteration cap.",
      }),
    ).toBe("ladder");
    expect(
      solverWorkStateForPoint({
        resultId: "failed-rans-obligation",
        status: "failed",
        classificationState: "rejected",
        classificationReasons: ["not-converged"],
        regime: "rans",
        fidelity: "rans",
        precalcObligationState: "pending",
      }),
    ).toBe("ladder");
  });

  it("keeps mesh, infrastructure, crash, and missing-handoff failures critical", () => {
    for (const error of [
      "deterministic mesh generation failed: degenerate leading edge",
      "engine unavailable: worker lost",
      "simpleFoam solver crash: segmentation fault",
    ]) {
      expect(
        solverWorkStateForPoint({
          resultId: `critical-${error}`,
          status: "failed",
          classificationState: "rejected",
          classificationReasons: ["not-converged"],
          regime: "rans",
          fidelity: "rans",
          openRequest: true,
          precalcObligationState: "pending",
          error,
        }),
      ).toBe("blocked");
    }

    expect(
      solverWorkStateForPoint({
        resultId: "orphaned-rans",
        status: "failed",
        classificationState: "rejected",
        classificationReasons: ["not-converged", "solver-stalled"],
        regime: "rans",
        fidelity: "rans",
        openRequest: false,
      }),
    ).toBe("blocked");
    expect(
      solverWorkStateForPoint({
        resultId: "exhausted-fast",
        status: "failed",
        classificationState: "rejected",
        regime: "urans",
        fidelity: "urans_precalc",
        precalcObligationState: "blocked",
      }),
    ).toBe("blocked");
  });

  it("keeps accepted rows with unrelated live continuation requests verified", () => {
    expect(
      solverWorkStateForPoint({
        resultId: "accepted",
        status: "done",
        classificationState: "accepted",
        regime: "urans",
        fidelity: "urans_full",
        openRequest: true,
      }),
    ).toBe("verified");
  });

  it("MUST-CATCH: never verifies completed RANS or URANS evidence without a known machine classification", () => {
    for (const row of [
      {
        resultId: "unclassified-rans",
        status: "done",
        classificationState: null,
        regime: "rans",
        fidelity: "rans",
      },
      {
        resultId: "unclassified-urans",
        status: "done",
        classificationState: null,
        regime: "urans",
        fidelity: "urans_precalc",
      },
      {
        resultId: "unknown-classification",
        status: "done",
        classificationState: "legacy_unknown_state",
        regime: "urans",
        fidelity: "urans_full",
      },
    ]) {
      expect(solverWorkStateForPoint(row)).toBe("blocked");
    }
  });

  it("never lets a legacy human waiver override the machine state", () => {
    expect(
      solverWorkStateForPoint({
        resultId: "legacy-waiver",
        status: "done",
        classificationState: "rejected",
        regime: "urans",
        fidelity: "urans_full",
        reviewVerdict: "waive",
      }),
    ).toBe("blocked");
    expect(
      solverWorkStateForPoint({
        resultId: "conservative-exclusion",
        status: "done",
        classificationState: "accepted",
        regime: "urans",
        fidelity: "urans_full",
        reviewVerdict: "exclude",
      }),
    ).toBe("excluded");
  });
});

describe("GET /api/airfoils/:slug/solver-work", () => {
  let app: Awaited<ReturnType<typeof buildServer>>;
  let slug = "";
  let revA = "";
  let revB = "";
  let jobA = "";

  beforeAll(async () => {
    app = await buildServer();
    const [cat] = await db
      .insert(categories)
      .values({
        slug: `${PREFIX}-cat`,
        name: `${PREFIX} category`,
        path: `${PREFIX}-cat`,
        depth: 0,
      })
      .returning({ id: categories.id });
    cleanup.categoryIds.push(cat.id);
    const [airfoil] = await db
      .insert(airfoils)
      .values({
        slug: `${PREFIX}-af`,
        name: `${PREFIX} airfoil`,
        categoryId: cat.id,
        points,
        isSymmetric: false,
      })
      .returning({ id: airfoils.id, slug: airfoils.slug });
    cleanup.airfoilIds.push(airfoil.id);
    slug = airfoil.slug;

    const conditionA = await createCondition("a", 853000, 25, 0.5);
    const conditionB = await createCondition("b", 420000, 18, 0.3);
    revA = conditionA.revisionId;
    revB = conditionB.revisionId;

    const [provisional] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: conditionA.bcId,
        simulationPresetRevisionId: revA,
        aoaDeg: 2,
        status: "done",
        source: "solved",
        regime: "urans",
        fidelity: "urans_precalc",
        reynolds: conditionA.reynolds,
        speed: conditionA.speedMps,
        chord: conditionA.chordM,
        mach: conditionA.mach,
        cl: 0.72,
        cd: 0.021,
        cm: -0.04,
        converged: true,
        unsteady: true,
        solvedAt: new Date(),
      })
      .returning();
    const [needsTime] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: conditionA.bcId,
        simulationPresetRevisionId: revA,
        aoaDeg: 3,
        status: "done",
        source: "solved",
        regime: "urans",
        fidelity: "urans_precalc",
        reynolds: conditionA.reynolds,
        speed: conditionA.speedMps,
        chord: conditionA.chordM,
        mach: conditionA.mach,
        cl: 0.8,
        cd: 0.03,
        cm: -0.05,
        converged: true,
        unsteady: true,
        qualityWarnings: [BUDGET_WARNING],
        engineJobId: `${PREFIX}-engine-budget`,
        engineCaseSlug: `${PREFIX}-case-budget`,
        solvedAt: new Date(),
      })
      .returning();
    const [needsContinuation] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: conditionA.bcId,
        simulationPresetRevisionId: revA,
        aoaDeg: 4,
        status: "done",
        source: "solved",
        regime: "urans",
        fidelity: "urans_precalc",
        reynolds: conditionA.reynolds,
        speed: conditionA.speedMps,
        chord: conditionA.chordM,
        mach: conditionA.mach,
        cl: 0.82,
        cd: 0.031,
        cm: -0.05,
        converged: true,
        unsteady: true,
        qualityWarnings: [CONTINUATION_WARNING],
        engineJobId: `${PREFIX}-engine-continuation`,
        engineCaseSlug: `${PREFIX}-case-continuation`,
        solvedAt: new Date(),
      })
      .returning();
    const [verifiedB] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: conditionB.bcId,
        simulationPresetRevisionId: revB,
        aoaDeg: 1,
        status: "done",
        source: "solved",
        regime: "rans",
        fidelity: "rans",
        reynolds: conditionB.reynolds,
        speed: conditionB.speedMps,
        chord: conditionB.chordM,
        mach: conditionB.mach,
        cl: 0.4,
        cd: 0.012,
        cm: -0.02,
        converged: true,
        solvedAt: new Date(),
      })
      .returning();
    const [unclassifiedRans] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: conditionA.bcId,
        simulationPresetRevisionId: revA,
        aoaDeg: 6,
        status: "done",
        source: "solved",
        regime: "rans",
        fidelity: "rans",
        reynolds: conditionA.reynolds,
        speed: conditionA.speedMps,
        chord: conditionA.chordM,
        mach: conditionA.mach,
        cl: 0.9,
        cd: 0.04,
        cm: -0.06,
        converged: true,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    const [unclassifiedUrans] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: conditionA.bcId,
        simulationPresetRevisionId: revA,
        aoaDeg: 7,
        status: "done",
        source: "solved",
        regime: "urans",
        fidelity: "urans_precalc",
        reynolds: conditionA.reynolds,
        speed: conditionA.speedMps,
        chord: conditionA.chordM,
        mach: conditionA.mach,
        cl: 0.95,
        cd: 0.045,
        cm: -0.065,
        converged: true,
        unsteady: true,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    cleanup.resultIds.push(
      provisional.id,
      needsTime.id,
      needsContinuation.id,
      verifiedB.id,
      unclassifiedRans.id,
      unclassifiedUrans.id,
    );

    await db.insert(resultClassifications).values([
      {
        resultId: provisional.id,
        airfoilId: airfoil.id,
        simulationPresetRevisionId: revA,
        aoaDeg: 2,
        regime: "urans",
        classifierVersion: "test",
        state: "accepted",
        reasons: [],
        confidence: 0.95,
      },
      {
        resultId: needsTime.id,
        airfoilId: airfoil.id,
        simulationPresetRevisionId: revA,
        aoaDeg: 3,
        regime: "urans",
        classifierVersion: "test",
        state: "rejected",
        reasons: ["insufficient-periods"],
        confidence: 0.9,
      },
      {
        resultId: needsContinuation.id,
        airfoilId: airfoil.id,
        simulationPresetRevisionId: revA,
        aoaDeg: 4,
        regime: "urans",
        classifierVersion: "test",
        state: "rejected",
        reasons: ["sparse-frame-track"],
        confidence: 0.9,
      },
      {
        resultId: verifiedB.id,
        airfoilId: airfoil.id,
        simulationPresetRevisionId: revB,
        aoaDeg: 1,
        regime: "rans",
        classifierVersion: "test",
        state: "accepted",
        reasons: [],
        confidence: 0.95,
      },
    ]);

    const exactRows = [provisional, needsTime, needsContinuation, verifiedB];
    const exactStates = new Map([
      [provisional.id, { state: "accepted" as const, reasons: [] }],
      [
        needsTime.id,
        { state: "rejected" as const, reasons: ["insufficient-periods"] },
      ],
      [
        needsContinuation.id,
        { state: "rejected" as const, reasons: ["sparse-frame-track"] },
      ],
      [verifiedB.id, { state: "accepted" as const, reasons: [] }],
    ]);
    const exactAttempts = await db
      .insert(resultAttempts)
      .values(
        exactRows.map((result) => ({
          resultId: result.id,
          airfoilId: result.airfoilId,
          bcId: result.bcId,
          simulationPresetRevisionId: result.simulationPresetRevisionId,
          aoaDeg: result.aoaDeg,
          status: result.status,
          source: result.source,
          regime: result.regime,
          validForPolar: exactStates.get(result.id)?.state === "accepted",
          cl: result.cl,
          cd: result.cd,
          cm: result.cm,
          clCd: result.clCd,
          converged: result.converged,
          unsteady: result.unsteady,
          qualityWarnings: result.qualityWarnings,
          engineJobId: result.engineJobId,
          engineCaseSlug: result.engineCaseSlug,
          evidencePayload: {
            fidelity: result.fidelity,
            frame_track: result.frameTrack,
          },
          solvedAt: result.solvedAt,
        })),
      )
      .returning({
        id: resultAttempts.id,
        resultId: resultAttempts.resultId,
        aoaDeg: resultAttempts.aoaDeg,
        regime: resultAttempts.regime,
      });
    for (const attempt of exactAttempts) {
      await db
        .update(results)
        .set({ currentResultAttemptId: attempt.id })
        .where(eq(results.id, attempt.resultId!));
    }
    await db.insert(resultClassifications).values(
      exactAttempts.map((attempt) => ({
        resultAttemptId: attempt.id,
        airfoilId: airfoil.id,
        simulationPresetRevisionId: exactRows.find(
          (result) => result.id === attempt.resultId,
        )!.simulationPresetRevisionId!,
        aoaDeg: attempt.aoaDeg,
        regime: attempt.regime,
        classifierVersion: "test",
        state: exactStates.get(attempt.resultId!)!.state,
        reasons: exactStates.get(attempt.resultId!)!.reasons,
        confidence: 0.95,
      })),
    );

    // Real read-model regression: the selected RANS attempt is durably failed,
    // while FAST URANS already owns the same point. This is a normal stage
    // transition, never a red/user-actionable solver failure.
    const [ransHandoff] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: conditionA.bcId,
        simulationPresetRevisionId: revA,
        aoaDeg: 8,
        status: "failed",
        source: "solved",
        regime: "rans",
        fidelity: "rans",
        reynolds: conditionA.reynolds,
        speed: conditionA.speedMps,
        chord: conditionA.chordM,
        mach: conditionA.mach,
        converged: false,
        error: "Steady RANS did not converge before the iteration cap.",
        solvedAt: new Date(),
      })
      .returning();
    cleanup.resultIds.push(ransHandoff.id);
    const [ransHandoffAttempt] = await db
      .insert(resultAttempts)
      .values({
        resultId: ransHandoff.id,
        airfoilId: airfoil.id,
        bcId: conditionA.bcId,
        simulationPresetRevisionId: revA,
        aoaDeg: 8,
        status: "failed",
        source: "solved",
        regime: "rans",
        validForPolar: false,
        converged: false,
        error: "Steady RANS did not converge before the iteration cap.",
        qualityWarnings: [
          "mesh quality warning: max non-orthogonality 78.7 deg (heuristic waived)",
          "solver-stalled",
        ],
        evidencePayload: { fidelity: "rans" },
        solvedAt: new Date(),
      })
      .returning({ id: resultAttempts.id });
    await db
      .update(results)
      .set({ currentResultAttemptId: ransHandoffAttempt.id })
      .where(eq(results.id, ransHandoff.id));
    await db.insert(resultClassifications).values({
      resultAttemptId: ransHandoffAttempt.id,
      airfoilId: airfoil.id,
      simulationPresetRevisionId: revA,
      aoaDeg: 8,
      regime: "rans",
      classifierVersion: "test",
      state: "rejected",
      reasons: ["not-converged", "solver-stalled"],
      confidence: 1,
    });
    const [fastRequest] = await db
      .insert(simUransRequests)
      .values({
        airfoilId: airfoil.id,
        revisionId: revA,
        aoaDeg: 8,
        fidelity: "precalc",
        state: "pending",
        requestedBy: `${PREFIX}-automatic-rans-handoff`,
      })
      .returning({ id: simUransRequests.id });
    cleanup.requestIds.push(fastRequest.id);

    // False-positive guard: an open FAST row must not hide a deterministic
    // mesh incident. That is a system-owned critical state, not a handoff.
    const [meshFailure] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: conditionA.bcId,
        simulationPresetRevisionId: revA,
        aoaDeg: 9,
        status: "failed",
        source: "solved",
        regime: "rans",
        fidelity: "rans",
        reynolds: conditionA.reynolds,
        speed: conditionA.speedMps,
        chord: conditionA.chordM,
        mach: conditionA.mach,
        converged: false,
        error: "Deterministic mesh generation failed: degenerate leading edge.",
        solvedAt: new Date(),
      })
      .returning();
    cleanup.resultIds.push(meshFailure.id);
    const [meshFailureAttempt] = await db
      .insert(resultAttempts)
      .values({
        resultId: meshFailure.id,
        airfoilId: airfoil.id,
        bcId: conditionA.bcId,
        simulationPresetRevisionId: revA,
        aoaDeg: 9,
        status: "failed",
        source: "solved",
        regime: "rans",
        validForPolar: false,
        converged: false,
        error: "Deterministic mesh generation failed: degenerate leading edge.",
        evidencePayload: { fidelity: "rans" },
        solvedAt: new Date(),
      })
      .returning({ id: resultAttempts.id });
    await db
      .update(results)
      .set({ currentResultAttemptId: meshFailureAttempt.id })
      .where(eq(results.id, meshFailure.id));
    await db.insert(resultClassifications).values({
      resultAttemptId: meshFailureAttempt.id,
      airfoilId: airfoil.id,
      simulationPresetRevisionId: revA,
      aoaDeg: 9,
      regime: "rans",
      classifierVersion: "test",
      state: "rejected",
      reasons: ["deterministic-mesh-failure"],
      confidence: 1,
    });
    const [invalidMeshFastRequest] = await db
      .insert(simUransRequests)
      .values({
        airfoilId: airfoil.id,
        revisionId: revA,
        aoaDeg: 9,
        fidelity: "precalc",
        state: "pending",
        requestedBy: `${PREFIX}-invalid-mesh-handoff`,
      })
      .returning({ id: simUransRequests.id });
    cleanup.requestIds.push(invalidMeshFastRequest.id);

    const [verify] = await db
      .insert(simUransVerifyQueue)
      .values({
        airfoilId: airfoil.id,
        revisionId: revA,
        aoaDeg: 2,
        state: "pending",
        precalcResultId: provisional.id,
        precalcResultAttemptId: exactAttempts.find(
          (attempt) => attempt.resultId === provisional.id,
        )!.id,
      })
      .returning({ id: simUransVerifyQueue.id });
    cleanup.verifyIds.push(verify.id);

    const [job] = await db
      .insert(simJobs)
      .values({
        airfoilId: airfoil.id,
        bcIds: [conditionA.bcId],
        simulationPresetRevisionId: revA,
        jobKind: "sweep",
        referenceChordM: conditionA.chordM,
        wave: 1,
        status: "running",
        totalCases: 3,
        completedCases: 1,
        engineJobId: `${PREFIX}-engine-a`,
        requestPayload: {
          aoas: [2, 3, 5],
          setupSnapshot: {
            preset: { name: `${PREFIX} setup A` },
            derived: { reynolds: conditionA.reynolds },
            flowState: { mach: conditionA.mach },
          },
          speedMap: [{ mach: conditionA.mach }],
        },
      })
      .returning({ id: simJobs.id });
    cleanup.jobIds.push(job.id);
    jobA = job.id;
  }, 60_000);

  afterAll(async () => {
    await deleteIds(simUransVerifyQueue, cleanup.verifyIds);
    await deleteIds(simUransRequests, cleanup.requestIds);
    if (cleanup.resultIds.length) {
      await db
        .update(results)
        .set({ currentResultAttemptId: null })
        .where(inArray(results.id, cleanup.resultIds));
      await db
        .delete(resultClassifications)
        .where(inArray(resultClassifications.resultId, cleanup.resultIds));
      await db.delete(results).where(inArray(results.id, cleanup.resultIds));
    }
    await deleteIds(simJobs, cleanup.jobIds);
    await deleteIds(simulationPresets, cleanup.presetIds);
    await deleteIds(boundaryConditions, cleanup.bcIds);
    await deleteIds(flowConditions, cleanup.flowIds);
    await deleteIds(referenceGeometryProfiles, cleanup.referenceIds);
    await deleteIds(boundaryProfiles, cleanup.boundaryIds);
    await deleteIds(meshProfiles, cleanup.meshIds);
    await deleteIds(solverProfiles, cleanup.solverIds);
    await deleteIds(schedulingProfiles, cleanup.schedulingIds);
    await deleteIds(outputProfiles, cleanup.outputIds);
    await deleteIds(sweepDefinitions, cleanup.sweepIds);
    await deleteIds(airfoils, cleanup.airfoilIds);
    await deleteIds(categories, cleanup.categoryIds);
    await app.close();
    await pgClient.end();
  });

  it("groups solver work by condition and preserves the legacy job row shape", async () => {
    const res = await app.inject({
      method: "GET",
      url: `/api/airfoils/${slug}/solver-work`,
    });
    expect(res.statusCode).toBe(200);
    const body = res.json() as {
      conditions: Array<{
        presetRevisionId: string;
        reynolds: number;
        mach: number | null;
        chordM: number | null;
        speedMps: number | null;
        attentionCount: number;
        points: Array<{
          aoaDeg: number;
          state: string;
          actions: string[];
          resultId: string | null;
          cl: number | null;
          cd: number | null;
          cm: number | null;
          gate: { name: string; detail: string } | null;
          gates: Array<{ name: string; detail: string; pass: boolean }>;
          plain: string;
          chain: Array<{ label: string; tone: string }>;
          reviewed: boolean;
        }>;
        jobs: unknown[];
      }>;
    };
    expect(new Set(body.conditions.map((c) => c.presetRevisionId))).toEqual(
      new Set([revA, revB]),
    );
    const conditionA = body.conditions.find(
      (c) => c.presetRevisionId === revA,
    )!;
    expect(conditionA.reynolds).toBeCloseTo(853000, -3); // fixture derives Re back from speed (852891)
    expect(conditionA.chordM).toBeCloseTo(0.5);
    expect(conditionA.speedMps).toBeCloseTo(25);
    expect(conditionA.attentionCount).toBe(5);
    const byAoa = new Map(conditionA.points.map((p) => [p.aoaDeg, p]));
    expect(byAoa.get(2)?.state).toBe("provisional");
    expect(byAoa.get(3)?.state).toBe("needs_time");
    expect(byAoa.get(3)?.actions).toEqual(["continue"]);
    expect(byAoa.get(3)?.gate).toMatchObject({
      name: "march-rate guard",
      detail: "retained 1.4 / 3 periods · marched 0.21 s of 0.46 s",
    });
    expect(byAoa.get(4)).toMatchObject({
      state: "needs_time",
      actions: ["continue"],
      gate: { name: "stationarity gate" },
    });
    expect(byAoa.get(4)?.plain).toContain("needs more same-case integration");
    expect(byAoa.get(4)?.plain).not.toContain("time budget");
    expect(byAoa.get(5)).toMatchObject({ state: "queued", resultId: null });
    expect(byAoa.get(8)).toMatchObject({
      state: "ladder",
      plain: "RANS → FAST URANS (automatic).",
      chain: [{ label: "RANS → FAST", tone: "ladder" }],
      actions: [],
    });
    expect(byAoa.get(8)?.plain).not.toMatch(
      /blocked|review|change (?:the )?setup/i,
    );
    expect(byAoa.get(9)).toMatchObject({
      state: "blocked",
      plain:
        "RANS evidence is unavailable because the mesh QA gate did not pass.",
      chain: [{ label: "RANS system issue", tone: "blocked" }],
      actions: [],
    });
    expect(byAoa.get(9)?.plain).not.toMatch(/review|change (?:the )?setup/i);
    for (const aoa of [6, 7]) {
      expect(byAoa.get(aoa)).toMatchObject({
        state: "blocked",
        actions: [],
        reviewed: false,
        cl: null,
        cd: null,
        cm: null,
        gate: {
          name: "quality gate",
          detail:
            "Automatic evidence classification is unavailable; this stored result is not used in the polar.",
        },
        plain:
          "Classification missing; excluded from the polar. Engineering action required.",
      });
      expect(byAoa.get(aoa)?.plain).not.toContain("verified");
      expect(byAoa.get(aoa)?.plain).not.toMatch(
        /review|change (?:the )?setup/i,
      );
      expect(byAoa.get(aoa)?.gates).toEqual([
        {
          name: "quality gate",
          detail:
            "Automatic evidence classification is unavailable; this stored result is not used in the polar.",
          pass: false,
        },
      ]);
    }

    const detail = await app.inject({
      method: "GET",
      url: `/api/airfoils/${slug}`,
    });
    expect(detail.statusCode).toBe(200);
    const legacyJob = (
      detail.json().simulationWorks as Array<{ id: string }>
    ).find((job) => job.id === jobA);
    expect(conditionA.jobs).toEqual([legacyJob]);
  });

  it("filters to one preset revision", async () => {
    const res = await app.inject({
      method: "GET",
      url: `/api/airfoils/${slug}/solver-work?revision=${revB}`,
    });
    expect(res.statusCode).toBe(200);
    const body = res.json() as {
      conditions: Array<{
        presetRevisionId: string;
        points: Array<{ state: string }>;
      }>;
    };
    expect(
      body.conditions.map((condition) => condition.presetRevisionId),
    ).toEqual([revB]);
    expect(body.conditions[0].points.map((point) => point.state)).toEqual([
      "verified",
    ]);
  });

  it("MUST-CATCH: reports only the selected attempt's media repair and preserves independent failures", async () => {
    const cases = [
      ...["pending", "running", "retry_wait", "blocked", "done"].map(
        (repairState) => ({
          repairState,
          selectedOwner: false,
          classification: "rejected" as const,
          expectedState: "blocked",
          expectedGate: "stationarity gate",
        }),
      ),
      ...["pending", "running", "retry_wait"].map((repairState) => ({
        repairState,
        selectedOwner: true,
        classification: "rejected" as const,
        expectedState: "ladder",
        expectedGate: "frame recorder",
      })),
      {
        repairState: "blocked",
        selectedOwner: true,
        classification: "rejected" as const,
        expectedState: "blocked",
        expectedGate: "frame recorder",
      },
      {
        repairState: "done",
        selectedOwner: true,
        classification: "rejected" as const,
        expectedState: "blocked",
        expectedGate: "stationarity gate",
      },
      {
        repairState: "done",
        selectedOwner: true,
        classification: null,
        expectedState: "blocked",
        expectedGate: "quality gate",
      },
      {
        repairState: "done",
        selectedOwner: true,
        classification: "accepted" as const,
        expectedState: "verified",
        expectedGate: null,
      },
    ];
    const [condition] = await db
      .select({ airfoilId: results.airfoilId, bcId: results.bcId })
      .from(results)
      .where(eq(results.simulationPresetRevisionId, revA))
      .limit(1);
    if (!condition) throw new Error("solver-work condition is missing");

    const fixtures = [];
    for (const [index, testCase] of cases.entries()) {
      const [result] = await db
        .insert(results)
        .values({
          ...condition,
          simulationPresetRevisionId: revA,
          aoaDeg: 100 + index,
          status: "done",
          source: "solved",
          regime: "urans",
          fidelity: "urans_full",
          cl: 0.8,
          cd: 0.03,
          converged: true,
          unsteady: true,
        })
        .returning();
      cleanup.resultIds.push(result.id);
      const attempts = await db
        .insert(resultAttempts)
        .values(
          ["urans_full", "urans_precalc"].map((fidelity, attemptIndex) => ({
            ...condition,
            resultId: result.id,
            simulationPresetRevisionId: revA,
            aoaDeg: result.aoaDeg,
            status: "done" as const,
            source: "solved" as const,
            regime: "urans" as const,
            // A stale eligibility flag must not stand in for the selected
            // generation's missing/rejected machine classification.
            validForPolar: true,
            cl: result.cl,
            cd: result.cd,
            evidencePayload: { fidelity },
            // The selected owner can precede a newer unselected attempt.
            createdAt: new Date(Date.UTC(2026, 0, attemptIndex + 1)),
          })),
        )
        .returning();
      const selected = attempts[0];
      const unselected = attempts[1];
      await db
        .update(results)
        .set({ currentResultAttemptId: selected.id })
        .where(eq(results.id, result.id));
      if (testCase.classification) {
        await db.insert(resultClassifications).values({
          resultAttemptId: selected.id,
          airfoilId: condition.airfoilId,
          simulationPresetRevisionId: revA,
          aoaDeg: result.aoaDeg,
          regime: "urans",
          classifierVersion: "test",
          state: testCase.classification,
          reasons:
            testCase.classification === "accepted" ? [] : ["non-stationary"],
        });
      }
      await db.insert(resultClassifications).values({
        resultAttemptId: unselected.id,
        airfoilId: condition.airfoilId,
        simulationPresetRevisionId: revA,
        aoaDeg: result.aoaDeg,
        regime: "urans",
        classifierVersion: "test",
        state: "accepted",
        reasons: [],
      });
      await db.insert(resultMediaRepairs).values({
        resultId: result.id,
        resultAttemptId: testCase.selectedOwner ? selected.id : unselected.id,
        state: testCase.repairState,
        evidenceSignature: `${PREFIX}-repair-${index}`,
        attemptCount: testCase.repairState === "blocked" ? 3 : 1,
        maxAttempts: 3,
        lastError:
          testCase.repairState === "blocked" ? "Stored field media is missing" : null,
      });
      fixtures.push({ result, selected, testCase });
    }
    const ids = fixtures.map(({ result }) => result.id);
    const beforeAttempts = await db
      .select().from(resultAttempts)
      .where(inArray(resultAttempts.resultId, ids))
      .orderBy(resultAttempts.id);
    const beforeRepairs = await db
      .select().from(resultMediaRepairs)
      .where(inArray(resultMediaRepairs.resultId, ids))
      .orderBy(resultMediaRepairs.id);
    const attemptIds = beforeAttempts.map((attempt) => attempt.id);
    const beforeClassifications = await db
      .select().from(resultClassifications)
      .where(inArray(resultClassifications.resultAttemptId, attemptIds))
      .orderBy(resultClassifications.id);

    const response = await app.inject({
      method: "GET",
      url: `/api/airfoils/${slug}/solver-work?revision=${revA}`,
    });
    expect(response.statusCode).toBe(200);
    const body = response.json() as SolverWorkPayload;
    const returned = body.conditions.find(
      (item) => item.presetRevisionId === revA,
    )!.points;
    for (const { result, testCase } of fixtures) {
      const point = returned.find((item) => item.resultId === result.id)!;
      expect(point).toBeDefined();
      expect(point.state).toBe(testCase.expectedState);
      expect(point.gate?.name ?? null).toBe(testCase.expectedGate);
      if (
        testCase.expectedState === "blocked" &&
        testCase.expectedGate === "stationarity gate"
      ) {
        expect(point.plain).toBe(
          "FINAL evidence is unavailable because the stationarity gate did not pass.",
        );
        expect(point.chain).toContainEqual({
          label: "FINAL unavailable", tone: "blocked",
        });
      }
      if (testCase.expectedGate !== "frame recorder") {
        expect(point.plain).not.toContain("media repair");
        if (!testCase.selectedOwner && testCase.repairState === "blocked") {
          expect(point.chain).toContainEqual({
            label: "FAST media unavailable (unselected attempt)", tone: "blocked",
          });
        } else if (!testCase.selectedOwner && testCase.repairState !== "done") {
          expect(point.chain).toContainEqual({
            label: "FAST repairing stored media (unselected attempt)", tone: "ladder",
          });
        } else {
          expect(point.chain).toContainEqual({
            label: "FAST accepted (unselected attempt)", tone: "ok",
          });
        }
      }
      if (testCase.classification !== "accepted") {
        expect(point.chain).not.toContainEqual({
          label: "FINAL accepted", tone: "ok",
        });
        expect(["verified", "provisional"]).not.toContain(point.state);
      }
    }
    expect(
      await db.select().from(resultAttempts)
        .where(inArray(resultAttempts.resultId, ids)).orderBy(resultAttempts.id),
    ).toEqual(beforeAttempts);
    expect(
      await db.select().from(resultMediaRepairs)
        .where(inArray(resultMediaRepairs.resultId, ids)).orderBy(resultMediaRepairs.id),
    ).toEqual(beforeRepairs);
    expect(
      await db.select().from(resultClassifications)
        .where(inArray(resultClassifications.resultAttemptId, attemptIds))
        .orderBy(resultClassifications.id),
    ).toEqual(beforeClassifications);
    expect(
      await db.select({ id: results.id, selected: results.currentResultAttemptId })
        .from(results).where(inArray(results.id, ids)).orderBy(results.id),
    ).toEqual(
      fixtures.map(({ result, selected }) => ({ id: result.id, selected: selected.id }))
        .sort((a, b) => a.id.localeCompare(b.id)),
    );
  });

  it("requires exact supersession proof rather than inferring recovery from another job's URANS attempt", async () => {
    const [condition] = await db
      .select({ airfoilId: results.airfoilId, bcId: results.bcId })
      .from(results)
      .where(eq(results.simulationPresetRevisionId, revA))
      .limit(1);
    if (!condition) throw new Error("solver-work condition is missing");
    const [otherJob] = await db
      .insert(simJobs)
      .values({
        airfoilId: condition.airfoilId,
        bcIds: [condition.bcId],
        simulationPresetRevisionId: revA,
        jobKind: "sweep",
        referenceChordM: 0.5,
        wave: 1,
        status: "done",
        totalCases: 2,
        completedCases: 2,
      })
      .returning();
    cleanup.jobIds.push(otherJob.id);

    for (const [index, proven] of [false, true].entries()) {
      const [result] = await db
        .insert(results)
        .values({
          ...condition,
          simulationPresetRevisionId: revA,
          aoaDeg: 120 + index,
          status: "done",
          source: "solved",
          cl: 0.8,
          cd: 0.03,
        })
        .returning();
      cleanup.resultIds.push(result.id);
      const attempts = await db
        .insert(resultAttempts)
        .values(
          ["rans", "urans_full"].map((fidelity, attemptIndex) => ({
            ...condition,
            resultId: result.id,
            simulationPresetRevisionId: revA,
            aoaDeg: result.aoaDeg,
            simJobId: attemptIndex === 0 ? jobA : otherJob.id,
            status: "done" as const,
            source: "solved" as const,
            regime: attemptIndex === 0 ? ("rans" as const) : ("urans" as const),
            validForPolar: attemptIndex === 1,
            cl: result.cl,
            cd: result.cd,
            converged: attemptIndex === 1,
            unsteady: attemptIndex === 1,
            evidencePayload: { fidelity },
            createdAt: new Date(Date.UTC(2026, 1, attemptIndex + 1)),
          })),
        )
        .returning();
      const rans = attempts[0];
      const urans = attempts[1];
      await db
        .update(results)
        .set({ currentResultAttemptId: proven ? urans.id : rans.id })
        .where(eq(results.id, result.id));
      await db.insert(resultClassifications).values({
        resultAttemptId: rans.id,
        airfoilId: condition.airfoilId,
        simulationPresetRevisionId: revA,
        aoaDeg: result.aoaDeg,
        regime: "rans",
        classifierVersion: "test",
        state: proven ? "superseded_by_urans" : "rejected",
        reasons: ["not-converged"],
        supersededByResultId: proven ? result.id : null,
      });
      if (proven) {
        await db.insert(resultClassifications).values({
          resultAttemptId: urans.id,
          airfoilId: condition.airfoilId,
          simulationPresetRevisionId: revA,
          aoaDeg: result.aoaDeg,
          regime: "urans",
          classifierVersion: "test",
          state: "accepted",
          reasons: [],
        });
      }
      const response = await app.inject({
        method: "GET",
        url: `/api/airfoils/${slug}/solver-work?revision=${revA}`,
      });
      expect(response.statusCode).toBe(200);
      const body = response.json() as SolverWorkPayload;
      const point = body.conditions
        .find((item) => item.presetRevisionId === revA)!
        .points.find((item) => item.resultId === result.id)!;
      expect(point.state).toBe(proven ? "verified" : "blocked");
      expect(point.chain).toEqual(
        proven
          ? [
              { label: "RANS superseded (unselected attempt)", tone: "neutral" },
              { label: "FINAL accepted", tone: "ok" },
            ]
          : [
              { label: "RANS system issue", tone: "blocked" },
              { label: "FINAL unavailable (unselected attempt)", tone: "blocked" },
            ],
      );
      expect(point.supersededBy).toBeNull();
      expect(
        await db.select({ id: resultAttempts.id }).from(resultAttempts)
          .where(eq(resultAttempts.resultId, result.id))
          .orderBy(resultAttempts.createdAt),
      ).toEqual(attempts.map(({ id }) => ({ id })));
    }
  });

  it("reports finite period floors consistently without waiving stationarity", async () => {
    const cases = (["urans_precalc", "urans_full", null] as const).flatMap(
      (fidelity) => {
        const minimum = fidelity === "urans_precalc" ? 3 : 5;
        const measurements: Array<{ periods: unknown; pass: boolean }> = [
          { periods: minimum, pass: true },
          { periods: minimum - FRAME_TRACK_PERIOD_EPSILON / 2, pass: true },
          { periods: minimum - FRAME_TRACK_PERIOD_EPSILON, pass: true },
          { periods: minimum - FRAME_TRACK_PERIOD_EPSILON * 2, pass: false },
          { periods: 2.999999999997886, pass: minimum === 3 },
        ];
        if (fidelity === "urans_precalc") {
          for (const periods of [null, "3", "5", true, {}, [], [3]]) {
            measurements.push({ periods, pass: false });
          }
        }
        return measurements.map((measurement) => ({
          ...measurement,
          fidelity,
          minimum,
        }));
      },
    );
    const [condition] = await db
      .select({ airfoilId: results.airfoilId, bcId: results.bcId })
      .from(results)
      .where(eq(results.simulationPresetRevisionId, revA))
      .limit(1);
    if (!condition) throw new Error("solver-work condition is missing");

    const stored = await db
      .insert(results)
      .values(
        cases.map((testCase, index) => ({
          ...condition,
          simulationPresetRevisionId: revA,
          aoaDeg: 30 + index,
          status: "done" as const,
          source: "solved" as const,
          regime: "urans" as const,
          fidelity: testCase.fidelity,
          cl: 0.8,
          cd: 0.03,
          cm: -0.05,
          converged: true,
          unsteady: true,
          solvedAt: new Date(),
        })),
      )
      .returning();
    cleanup.resultIds.push(...stored.map((result) => result.id));
    const attempts = await db
      .insert(resultAttempts)
      .values(
        stored.map((result, index) => ({
          resultId: result.id,
          airfoilId: result.airfoilId,
          bcId: result.bcId,
          simulationPresetRevisionId: revA,
          aoaDeg: result.aoaDeg,
          status: result.status,
          source: result.source,
          regime: result.regime,
          validForPolar: false,
          cl: result.cl,
          cd: result.cd,
          cm: result.cm,
          converged: true,
          unsteady: true,
          evidencePayload: {
            fidelity: cases[index].fidelity,
            frame_track: {
              stationary: false,
              periods_retained: cases[index].periods,
            },
          },
          solvedAt: result.solvedAt,
        })),
      )
      .returning();
    // Keep an independent rejection so period diagnostics cannot grant
    // eligibility, and a cached rejection cannot mask a bad period check.
    await db.insert(resultClassifications).values(
      attempts.map((attempt) => ({
        resultAttemptId: attempt.id,
        airfoilId: attempt.airfoilId,
        simulationPresetRevisionId: revA,
        aoaDeg: attempt.aoaDeg,
        regime: attempt.regime,
        classifierVersion: "test",
        state: "rejected" as const,
        reasons: ["non-stationary"],
        confidence: 0.95,
      })),
    );
    for (const attempt of attempts) {
      await db
        .update(results)
        .set({ currentResultAttemptId: attempt.id })
        .where(eq(results.id, attempt.resultId!));
    }

    const res = await app.inject({
      method: "GET",
      url: `/api/airfoils/${slug}/solver-work?revision=${revA}`,
    });
    expect(res.statusCode).toBe(200);
    const body = res.json() as SolverWorkPayload;
    const conditionPoints = body.conditions.find(
      (item) => item.presetRevisionId === revA,
    )!.points;
    for (const [index, result] of stored.entries()) {
      const testCase = cases[index];
      const point = conditionPoints.find((item) => item.resultId === result.id);
      expect(point).toBeDefined();
      expect(point!.gates.find((gate) => gate.name === "period detector")).toEqual({
        name: "period detector",
        detail:
          typeof testCase.periods === "number" && Number.isFinite(testCase.periods)
            ? `retained ${testCase.periods} / ${testCase.minimum} periods`
            : `retained periods unavailable; required ${testCase.minimum}`,
        pass: testCase.pass,
      });
      expect(point!.gates).toContainEqual(
        expect.objectContaining({ name: "stationarity gate", pass: false }),
      );
      expect(["verified", "provisional"]).not.toContain(point!.state);
    }
  });
});
