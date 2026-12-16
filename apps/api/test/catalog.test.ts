import { type Point } from "@aerodb/core";
import { createHash, randomUUID } from "node:crypto";
import {
  airfoils,
  boundaryConditions,
  boundaryProfiles,
  categories,
  flowConditions,
  forceHistory,
  mediums,
  meshProfiles,
  outputProfiles,
  polarFitSets,
  referenceGeometryProfiles,
  registeredRemoteSolvers,
  refreshPolarCacheForRevision,
  resultClassifications,
  resultMedia,
  results,
  simJobs,
  schedulingProfiles,
  simulationPresets,
  solverEvidenceArtifacts,
  solverProfiles,
  syncApiPermissions,
  syncApiSettings,
  syncSweepPromises,
  sweepDefinitions,
} from "@aerodb/db";
import { ensureSimulationPresetRevision } from "@aerodb/db/simulation-setup";
import { eq, inArray, sql as query } from "drizzle-orm";
import { afterAll, describe, expect, it } from "vitest";

import { db, sql } from "../src/db";
import { buildServer } from "../src/server";
import { assembleDetail } from "../src/services/detail";
import { listAirfoils } from "../src/services/catalog";
import { assembleSim } from "../src/services/sim";
import { createExactResultAttemptFixture } from "./exact-result-fixture";
import { createProgressiveReportFixture } from "./progressive-report-fixture";
import { verifyUnselectedFieldMedia } from "./unselected-field-media-fixture";

const cleanupResultIds = new Set<string>();
const cleanupClassificationIds = new Set<string>();
const cleanupFitSetIds = new Set<string>();
const cleanupPresetIds = new Set<string>();
const cleanupBoundaryConditionIds = new Set<string>();
const cleanupFlowConditionIds = new Set<string>();
const cleanupReferenceGeometryIds = new Set<string>();
const cleanupBoundaryProfileIds = new Set<string>();
const cleanupMeshProfileIds = new Set<string>();
const cleanupSolverProfileIds = new Set<string>();
const cleanupSchedulingProfileIds = new Set<string>();
const cleanupOutputProfileIds = new Set<string>();
const cleanupSweepDefinitionIds = new Set<string>();
const cleanupSimJobIds = new Set<string>();
const cleanupAirfoilIds = new Set<string>();
const cleanupCategoryIds = new Set<string>();
const cleanupSyncPromiseIds = new Set<string>();
const cleanupRegisteredSolverIds = new Set<string>();

const fixtureSha256 = (key: string) =>
  createHash("sha256").update(key).digest("hex");

const points: Point[] = [
  { x: 1, y: 0 },
  { x: 0.5, y: 0.05 },
  { x: 0, y: 0 },
  { x: 0.5, y: -0.05 },
  { x: 1, y: 0 },
];

async function createTestBoundaryCondition(
  unique: string,
  enabled = true,
  reynolds = 500000,
) {
  const [air] = await db
    .select()
    .from(mediums)
    .where(eq(mediums.slug, "air"))
    .limit(1);
  expect(air).toBeTruthy();
  const speed =
    Math.round(reynolds * air.kinematicViscosity * 1_000_000) / 1_000_000;
  const suffix = enabled ? "" : "-disabled";
  const [bc] = await db
    .insert(boundaryConditions)
    .values({
      slug: `${unique}-bc${suffix}`,
      name: `${unique} BC`,
      mediumId: air.id,
      reynolds,
      referenceChordM: 1,
      temperatureK: air.refTemperatureK,
      pressurePa: air.refPressurePa,
      speedMps: speed,
      density: air.density,
      dynamicViscosity: air.dynamicViscosity,
      kinematicViscosity: air.kinematicViscosity,
      mach: air.speedOfSound ? speed / air.speedOfSound : null,
      enabled,
    })
    .returning({
      id: boundaryConditions.id,
      mediumId: boundaryConditions.mediumId,
      reynolds: boundaryConditions.reynolds,
      speed: boundaryConditions.speedMps,
      chord: boundaryConditions.referenceChordM,
      mach: boundaryConditions.mach,
    });
  cleanupBoundaryConditionIds.add(bc.id);

  const [flow] = await db
    .insert(flowConditions)
    .values({
      slug: `${unique}-flow${suffix}`,
      name: `${unique} Flow`,
      mediumId: air.id,
      temperatureK: air.refTemperatureK,
      pressurePa: air.refPressurePa,
      speedMps: speed,
      density: air.density,
      dynamicViscosity: air.dynamicViscosity,
      kinematicViscosity: air.kinematicViscosity,
      mach: air.speedOfSound ? speed / air.speedOfSound : null,
    })
    .returning({ id: flowConditions.id });
  cleanupFlowConditionIds.add(flow.id);

  const [referenceGeometry] = await db
    .insert(referenceGeometryProfiles)
    .values({
      slug: `${unique}-reference-geometry${suffix}`,
      name: `${unique} Reference Geometry`,
      geometryType: "airfoil_2d",
      referenceLengthKind: "chord",
      referenceLengthM: 1,
    })
    .returning({ id: referenceGeometryProfiles.id });
  cleanupReferenceGeometryIds.add(referenceGeometry.id);

  const [boundary] = await db
    .insert(boundaryProfiles)
    .values({
      slug: `${unique}-boundary${suffix}`,
      name: `${unique} Boundary`,
      turbulenceIntensity: 0.001,
      viscosityRatio: 10,
    })
    .returning({ id: boundaryProfiles.id });
  cleanupBoundaryProfileIds.add(boundary.id);

  const [mesh] = await db
    .insert(meshProfiles)
    .values({ slug: `${unique}-mesh${suffix}`, name: `${unique} Mesh` })
    .returning({ id: meshProfiles.id });
  cleanupMeshProfileIds.add(mesh.id);

  const [solver] = await db
    .insert(solverProfiles)
    .values({ slug: `${unique}-solver${suffix}`, name: `${unique} Solver` })
    .returning({ id: solverProfiles.id });
  cleanupSolverProfileIds.add(solver.id);

  const [scheduling] = await db
    .insert(schedulingProfiles)
    .values({
      slug: `${unique}-scheduling${suffix}`,
      name: `${unique} Scheduling`,
    })
    .returning({ id: schedulingProfiles.id });
  cleanupSchedulingProfileIds.add(scheduling.id);

  const [output] = await db
    .insert(outputProfiles)
    .values({ slug: `${unique}-output${suffix}`, name: `${unique} Output` })
    .returning({ id: outputProfiles.id });
  cleanupOutputProfileIds.add(output.id);

  const [sweep] = await db
    .insert(sweepDefinitions)
    .values({
      slug: `${unique}-sweep${suffix}`,
      name: `${unique} Sweep`,
      aoaStart: -8,
      aoaStop: 20,
      aoaStep: 1,
    })
    .returning({ id: sweepDefinitions.id });
  cleanupSweepDefinitionIds.add(sweep.id);

  const [preset] = await db
    .insert(simulationPresets)
    .values({
      slug: `${unique}-preset${suffix}`,
      name: `${unique} Preset`,
      flowConditionId: flow.id,
      referenceGeometryProfileId: referenceGeometry.id,
      boundaryProfileId: boundary.id,
      meshProfileId: mesh.id,
      solverProfileId: solver.id,
      schedulingProfileId: scheduling.id,
      outputProfileId: output.id,
      sweepDefinitionId: sweep.id,
      legacyBoundaryConditionId: bc.id,
      enabled,
    })
    .returning({ id: simulationPresets.id });
  cleanupPresetIds.add(preset.id);

  const resolved = await ensureSimulationPresetRevision(db, preset.id);
  expect(resolved).toBeTruthy();
  expect(resolved!.snapshot.flowState.speedMps).toBe(speed);
  expect(resolved!.snapshot.referenceGeometry.referenceLengthM).toBe(1);
  expect(Math.abs(resolved!.snapshot.derived.reynolds - reynolds)).toBeLessThan(
    20,
  );
  expect(Math.abs(resolved!.revision.reynolds - reynolds)).toBeLessThan(20);
  expect(
    (resolved!.snapshot as unknown as { operating?: unknown }).operating,
  ).toBeUndefined();
  return {
    ...bc,
    presetId: preset.id,
    presetRevisionId: resolved!.revision.id,
  };
}

afterAll(async () => {
  if (cleanupSyncPromiseIds.size)
    await db
      .delete(syncSweepPromises)
      .where(inArray(syncSweepPromises.id, Array.from(cleanupSyncPromiseIds)));
  if (cleanupRegisteredSolverIds.size)
    await db
      .delete(registeredRemoteSolvers)
      .where(
        inArray(
          registeredRemoteSolvers.id,
          Array.from(cleanupRegisteredSolverIds),
        ),
      );
  if (cleanupFitSetIds.size)
    await db
      .delete(polarFitSets)
      .where(inArray(polarFitSets.id, Array.from(cleanupFitSetIds)));
  if (cleanupClassificationIds.size) {
    await db
      .delete(resultClassifications)
      .where(
        inArray(resultClassifications.id, Array.from(cleanupClassificationIds)),
      );
  }
  if (cleanupResultIds.size)
    await db
      .delete(results)
      .where(inArray(results.id, Array.from(cleanupResultIds)));
  if (cleanupSimJobIds.size)
    await db
      .delete(simJobs)
      .where(inArray(simJobs.id, Array.from(cleanupSimJobIds)));
  if (cleanupPresetIds.size) {
    await db
      .delete(simulationPresets)
      .where(inArray(simulationPresets.id, Array.from(cleanupPresetIds)));
  }
  if (cleanupBoundaryConditionIds.size) {
    await db
      .delete(boundaryConditions)
      .where(
        inArray(boundaryConditions.id, Array.from(cleanupBoundaryConditionIds)),
      );
  }
  if (cleanupFlowConditionIds.size) {
    await db
      .delete(flowConditions)
      .where(inArray(flowConditions.id, Array.from(cleanupFlowConditionIds)));
  }
  if (cleanupReferenceGeometryIds.size) {
    await db
      .delete(referenceGeometryProfiles)
      .where(
        inArray(
          referenceGeometryProfiles.id,
          Array.from(cleanupReferenceGeometryIds),
        ),
      );
  }
  if (cleanupBoundaryProfileIds.size) {
    await db
      .delete(boundaryProfiles)
      .where(
        inArray(boundaryProfiles.id, Array.from(cleanupBoundaryProfileIds)),
      );
  }
  if (cleanupMeshProfileIds.size) {
    await db
      .delete(meshProfiles)
      .where(inArray(meshProfiles.id, Array.from(cleanupMeshProfileIds)));
  }
  if (cleanupSolverProfileIds.size) {
    await db
      .delete(solverProfiles)
      .where(inArray(solverProfiles.id, Array.from(cleanupSolverProfileIds)));
  }
  if (cleanupSchedulingProfileIds.size) {
    await db
      .delete(schedulingProfiles)
      .where(
        inArray(schedulingProfiles.id, Array.from(cleanupSchedulingProfileIds)),
      );
  }
  if (cleanupOutputProfileIds.size) {
    await db
      .delete(outputProfiles)
      .where(inArray(outputProfiles.id, Array.from(cleanupOutputProfileIds)));
  }
  if (cleanupSweepDefinitionIds.size) {
    await db
      .delete(sweepDefinitions)
      .where(
        inArray(sweepDefinitions.id, Array.from(cleanupSweepDefinitionIds)),
      );
  }
  if (cleanupAirfoilIds.size)
    await db
      .delete(airfoils)
      .where(inArray(airfoils.id, Array.from(cleanupAirfoilIds)));
  if (cleanupCategoryIds.size)
    await db
      .delete(categories)
      .where(inArray(categories.id, Array.from(cleanupCategoryIds)));
  await sql.end();
});

describe("catalog solved-metric evidence", () => {
  it("gates sync API status and claims by enablement, secret, and permissions", async () => {
    const secret = `sync-api-test-${Date.now()}`;
    const sourceInstanceId = `sync-api-test-${process.pid}-${Date.now()}`;
    const standalone = await createTestBoundaryCondition(
      sourceInstanceId,
      true,
      537219,
    );
    await db.insert(syncApiSettings).values({ id: 1 }).onConflictDoNothing();
    const [savedSettings] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    const savedPermissions = await db.select().from(syncApiPermissions);
    const app = await buildServer();
    try {
      await db
        .update(syncApiSettings)
        .set({
          enabled: false,
          secret,
          defaultPromiseTtlHours: 24,
          updatedAt: new Date(),
        })
        .where(eq(syncApiSettings.id, 1));

      const disabled = await app.inject({
        method: "GET",
        url: "/api/sync/v1/status",
      });
      expect(disabled.statusCode).toBe(404);

      await db
        .update(syncApiSettings)
        .set({ enabled: true, secret, updatedAt: new Date() })
        .where(eq(syncApiSettings.id, 1));
      await db
        .insert(syncApiPermissions)
        .values({ dataType: "sweeps", canFetch: false, canPush: false })
        .onConflictDoUpdate({
          target: syncApiPermissions.dataType,
          set: { canFetch: false, canPush: false, updatedAt: new Date() },
        });

      const unauthorized = await app.inject({
        method: "GET",
        url: "/api/sync/v1/status",
      });
      expect(unauthorized.statusCode).toBe(401);

      const forbiddenClaim = await app.inject({
        method: "POST",
        url: "/api/sync/v1/sweeps/claim",
        headers: { "x-xfoilfoam-sync-secret": secret },
        payload: { limit: 1, sourceInstanceId },
      });
      expect(forbiddenClaim.statusCode).toBe(403);

      await db
        .insert(syncApiPermissions)
        .values({ dataType: "sweeps", canFetch: true, canPush: false })
        .onConflictDoUpdate({
          target: syncApiPermissions.dataType,
          set: { canFetch: true, canPush: false, updatedAt: new Date() },
        });

      const status = await app.inject({
        method: "GET",
        url: "/api/sync/v1/status",
        headers: { authorization: `Bearer ${secret}` },
      });
      expect(status.statusCode).toBe(200);
      expect(status.json()).toMatchObject({
        ok: true,
        defaultPromiseTtlHours: 24,
      });

      const register = await app.inject({
        method: "POST",
        url: "/api/sync/v1/solvers/register",
        headers: { "x-xfoilfoam-sync-secret": secret },
        payload: {
          instanceId: `${sourceInstanceId}-solver`,
          instanceName: "sync api test solver",
          publicEndpoint: "http://solver.test/api/sync/v1",
          cpuCapacity: 4,
          cpuBudget: 2,
          buildVersion: "test-build",
          metadata: {
            engine: { family: "openfoam", version: "2606" },
          },
        },
      });
      expect(register.statusCode).toBe(200);
      const registered = register.json() as {
        authToken: string;
        solver: {
          id: string;
          instanceId: string;
          cpuBudget: number;
          maxActivePolarPromises: number;
          status: string;
        };
      };
      cleanupRegisteredSolverIds.add(registered.solver.id);
      expect(registered.solver).toMatchObject({
        instanceId: `${sourceInstanceId}-solver`,
        cpuBudget: 2,
        maxActivePolarPromises: 1,
        status: "idle",
      });
      expect(registered.authToken).toMatch(/^[A-Za-z0-9_-]{40,}$/);

      const sharedSecretHeartbeat = await app.inject({
        method: "POST",
        url: `/api/sync/v1/solvers/${registered.solver.id}/heartbeat`,
        headers: { "x-xfoilfoam-sync-secret": secret },
        payload: { status: "idle" },
      });
      expect(sharedSecretHeartbeat.statusCode).toBe(401);

      const sharedSecretRotation = await app.inject({
        method: "POST",
        url: "/api/sync/v1/solvers/register",
        headers: { "x-xfoilfoam-sync-secret": secret },
        payload: {
          instanceId: `${sourceInstanceId}-solver`,
          instanceName: "sync api test solver",
          cpuCapacity: 4,
          cpuBudget: 2,
        },
      });
      expect(sharedSecretRotation.statusCode).toBe(401);

      const heartbeat = await app.inject({
        method: "POST",
        url: `/api/sync/v1/solvers/${registered.solver.id}/heartbeat`,
        headers: { "x-xfoilfoam-solver-token": registered.authToken },
        payload: {
          status: "solving",
          activePromiseCount: 1,
          activeAoaCount: 36,
          cpuBudget: 2,
          solvedCount: 17,
          pushedCount: 12,
          health: {
            schemaVersion: 1,
            sampledAt: new Date().toISOString(),
            cpu: {
              load1: 1.5,
              load5: 1.25,
              load15: 1,
              availableCpus: 4,
              loadPct: 37.5,
            },
            memory: {
              totalBytes: 8_000,
              freeBytes: 3_000,
              usedBytes: 5_000,
              usedPct: 62.5,
            },
            storage: {
              usedPct: 81,
              freeBytes: 2_000,
              requiredFreeBytes: 1_000,
              admissionBlocked: true,
              reason: "capacity safeguard",
              checkedAt: new Date().toISOString(),
            },
            execution: {
              activeJobs: 1,
              reservedCpuSlots: 1,
              capacityCpuSlots: 2,
              activeAoaCount: 36,
            },
          },
        },
      });
      expect(heartbeat.statusCode).toBe(200);
      expect(heartbeat.json()).toMatchObject({
        ok: true,
        solver: {
          status: "solving",
          activePromiseCount: 1,
          activeAoaCount: 36,
          solvedCount: 17,
          pushedCount: 12,
        },
      });
      expect(JSON.stringify(heartbeat.json())).not.toContain("authTokenHash");
      const [heartbeatRow] = await db
        .select({ metadata: registeredRemoteSolvers.metadata })
        .from(registeredRemoteSolvers)
        .where(eq(registeredRemoteSolvers.id, registered.solver.id))
        .limit(1);
      expect(heartbeatRow?.metadata).toMatchObject({
        engine: { family: "openfoam", version: "2606" },
        health: {
          schemaVersion: 1,
          cpu: { availableCpus: 4, loadPct: 37.5 },
          storage: { admissionBlocked: true },
          execution: { activeJobs: 1, reservedCpuSlots: 1 },
        },
      });

      const adminSync = await app.inject({
        method: "GET",
        url: "/api/admin/sync",
      });
      expect(adminSync.statusCode).toBe(200);
      expect(adminSync.json()).toMatchObject({
        evidenceTransfers: {
          byState: expect.any(Object),
          bytesByState: expect.any(Object),
        },
      });

      const progress = await app.inject({
        method: "POST",
        url: `/api/sync/v1/solvers/${registered.solver.id}/progress`,
        headers: { "x-xfoilfoam-solver-token": registered.authToken },
        payload: {
          status: "pushing",
          solvedCountDelta: 2,
          pushedCountDelta: 1,
        },
      });
      expect(progress.statusCode).toBe(200);
      expect(progress.json()).toMatchObject({
        ok: true,
        solver: { status: "pushing", solvedCount: 19, pushedCount: 13 },
      });

      const claim = await app.inject({
        method: "POST",
        url: "/api/sync/v1/sweeps/claim",
        headers: { "x-xfoilfoam-solver-token": registered.authToken },
        payload: {
          limit: 1,
          solverId: registered.solver.id,
          sourceInstanceId,
          sourceInstanceName: "sync api test",
        },
      });
      expect(claim.statusCode).toBe(200);
      const body = claim.json() as {
        promise: null | {
          id: string;
          aoas: number[];
          expiresAt: string;
          airfoil: { id: string };
          setupRevision: { id: string };
        };
      };
      expect(body.promise).not.toBeNull();
      expect(body.promise?.setupRevision.id).toBe(standalone.presetRevisionId);
      if (body.promise) {
        expect(body.promise.aoas.length).toBe(1);
        cleanupSyncPromiseIds.add(body.promise.id);
      }

      // A lease cap is authoritative hub state, not heartbeat telemetry: a
      // second claim is rejected while the first polar promise remains active.
      const cappedClaim = await app.inject({
        method: "POST",
        url: "/api/sync/v1/sweeps/claim",
        headers: { "x-xfoilfoam-solver-token": registered.authToken },
        payload: {
          limit: 1,
          solverId: registered.solver.id,
          sourceInstanceId,
          sourceInstanceName: "sync api test",
        },
      });
      expect(cappedClaim.statusCode).toBe(200);
      expect(cappedClaim.json()).toMatchObject({
        promise: null,
        admission: { state: "at_cap", active: 1, cap: 1 },
      });

      if (body.promise) {
        const fixture = await createProgressiveReportFixture({
          solverId: registered.solver.id,
          promiseId: body.promise.id,
          airfoilId: body.promise.airfoil.id,
          revisionId: body.promise.setupRevision.id,
          bcId: standalone.id,
          alpha: body.promise.aoas[0],
        });
        const reportUrl = `/api/sync/v1/progressive-executions/${fixture.executionId}/reports`;
        const reportPayload = {
          promiseId: body.promise.id,
          report: fixture.report,
        };
        const reportHeaders = {
          "x-xfoilfoam-solver-token": registered.authToken,
        };
        try {
          const assignmentsUrl = "/api/sync/v1/progressive-executions";
          const assignmentUrl = `${assignmentsUrl}/${fixture.executionId}`;
          const startPayload = {
            contentSignature: fixture.envelope.contentSignature,
          };
          expect(
            (
              await app.inject({
                method: "POST",
                url: `${assignmentUrl}/start`,
                payload: startPayload,
              })
            ).statusCode,
          ).toBe(401);
          expect(
            (
              await app.inject({
                method: "POST",
                url: `${assignmentUrl}/start`,
                headers: { "x-xfoilfoam-sync-secret": secret },
                payload: startPayload,
              })
            ).statusCode,
          ).toBe(401);
          expect(
            (
              await app.inject({
                method: "POST",
                url: `${assignmentUrl}/start`,
                headers: reportHeaders,
                payload: { ...startPayload, unknown: true },
              })
            ).statusCode,
          ).toBe(400);
          expect(
            (
              await app.inject({
                method: "POST",
                url: `${assignmentUrl}/start`,
                headers: reportHeaders,
                payload: { contentSignature: "0".repeat(64) },
              })
            ).statusCode,
          ).toBe(409);
          const obsoleteStart = await app.inject({
            method: "POST",
            url: `${assignmentUrl}/start`,
            headers: reportHeaders,
            payload: startPayload,
          });
          expect(obsoleteStart.statusCode).toBe(409);
          expect(obsoleteStart.json().decision.kind).toBe("stop");
          for (const url of [
            assignmentsUrl,
            assignmentUrl,
            `${assignmentUrl}/control`,
          ]) {
            expect((await app.inject({ method: "GET", url })).statusCode).toBe(
              401,
            );
            expect(
              (
                await app.inject({
                  method: "GET",
                  url,
                  headers: { "x-xfoilfoam-sync-secret": secret },
                })
              ).statusCode,
            ).toBe(401);
          }
          const control = await app.inject({
            method: "GET",
            url: `${assignmentUrl}/control`,
            headers: reportHeaders,
          });
          expect(control.statusCode).toBe(200);
          expect(control.json()).toEqual({
            executionId: fixture.executionId,
            contentSignature: fixture.envelope.contentSignature,
            continuation: { kind: "stop", reason: expect.any(String) },
          });
          const [storedDispatch] = await db.execute(query`
            SELECT date_trunc('milliseconds',created_at) AS created_at
            FROM progressive_remote_dispatches WHERE sim_job_id=${fixture.executionId}::uuid
          `);
          const createdAt = new Date(storedDispatch.created_at as string | Date).toISOString();
          const cycleBefore = Date.now();
          const assignments = await app.inject({
            method: "GET",
            url: assignmentsUrl,
            headers: reportHeaders,
          });
          const cycleAfter = Date.now();
          expect(assignments.statusCode).toBe(200);
          const assignmentPage = assignments.json();
          const cycleStartedAt = assignmentPage.cycleStartedAt;
          expect(new Date(cycleStartedAt).toISOString()).toBe(cycleStartedAt);
          expect(Date.parse(cycleStartedAt)).toBeGreaterThanOrEqual(cycleBefore);
          expect(Date.parse(cycleStartedAt)).toBeLessThanOrEqual(cycleAfter);
          expect(Date.parse(createdAt)).toBeLessThanOrEqual(Date.parse(cycleStartedAt));
          expect(assignmentPage).toEqual({
            items: [
              {
                executionId: fixture.executionId,
                promiseId: body.promise.id,
                contentSignature: fixture.envelope.contentSignature,
                cpuSlots: 1,
                createdAt,
              },
            ],
            nextCursor: null,
            nextCreatedAt: null,
            cycleStartedAt,
          });
          expect(
            (
              await app.inject({
                method: "GET",
                url: `${assignmentsUrl}?limit=51`,
                headers: reportHeaders,
              })
            ).statusCode,
          ).toBe(400);
          expect(
            (
              await app.inject({
                method: "GET",
                url: `${assignmentsUrl}?solverId=${randomUUID()}`,
                headers: reportHeaders,
              })
            ).statusCode,
          ).toBe(400);
          expect(
            (
              await app.inject({
                method: "GET",
                url: `${assignmentsUrl}/${randomUUID()}`,
                headers: reportHeaders,
              })
            ).statusCode,
          ).toBe(404);
          const after = new URLSearchParams({ after: fixture.executionId, afterCreatedAt: createdAt, beforeCreatedAt: cycleStartedAt });
          const exhaustedPage = await app.inject({ method: "GET", url: `${assignmentsUrl}?${after}`, headers: reportHeaders });
          expect(exhaustedPage.statusCode).toBe(200);
          expect(exhaustedPage.json()).toEqual({ items: [], nextCursor: null, nextCreatedAt: null, cycleStartedAt });
          const assignment = await app.inject({
            method: "GET",
            url: assignmentUrl,
            headers: reportHeaders,
          });
          expect(assignment.statusCode).toBe(200);
          expect(assignment.json().assignment).toMatchObject({
            envelope: fixture.envelope,
            executionStopped: false,
            receivedSequence: 0,
            job: { status: "pending", engineState: null },
            promise: {
              id: body.promise.id,
              status: "active",
              expired: false,
              setupRevision: { id: body.promise.setupRevision.id },
              aoas: [body.promise.aoas[0]],
            },
          });
          await db
            .update(syncApiPermissions)
            .set({ canFetch: false })
            .where(eq(syncApiPermissions.dataType, "sweeps"));
          for (const url of [assignmentsUrl, assignmentUrl])
            expect(
              (await app.inject({ method: "GET", url, headers: reportHeaders }))
                .statusCode,
            ).toBe(403);
          await db
            .update(syncApiPermissions)
            .set({ canFetch: true })
            .where(eq(syncApiPermissions.dataType, "sweeps"));
          expect(
            (
              await app.inject({
                method: "POST",
                url: reportUrl,
                payload: reportPayload,
              })
            ).statusCode,
          ).toBe(401);
          expect(
            (
              await app.inject({
                method: "POST",
                url: reportUrl,
                headers: { "x-xfoilfoam-sync-secret": secret },
                payload: reportPayload,
              })
            ).statusCode,
          ).toBe(401);
          await db
            .insert(syncApiPermissions)
            .values({ dataType: "polars", canPush: false })
            .onConflictDoUpdate({
              target: syncApiPermissions.dataType,
              set: { canPush: false },
            });
          expect(
            (
              await app.inject({
                method: "POST",
                url: reportUrl,
                headers: reportHeaders,
                payload: reportPayload,
              })
            ).statusCode,
          ).toBe(403);
          await db
            .update(syncApiPermissions)
            .set({ canPush: true })
            .where(eq(syncApiPermissions.dataType, "polars"));
          expect(
            (
              await app.inject({
                method: "POST",
                url: reportUrl,
                headers: reportHeaders,
                payload: { ...reportPayload, promiseId: randomUUID() },
              })
            ).statusCode,
          ).toBe(403);
          expect(
            (
              await app.inject({
                method: "POST",
                url: reportUrl,
                headers: reportHeaders,
                payload: { ...reportPayload, unknown: true },
              })
            ).statusCode,
          ).toBe(400);
          const received = await app.inject({
            method: "POST",
            url: reportUrl,
            headers: reportHeaders,
            payload: reportPayload,
          });
          expect(received.statusCode).toBe(200);
          expect(received.json()).toMatchObject({
            received: true,
            receipt: {
              executionId: fixture.executionId,
              sequence: 1,
              replayed: false,
            },
          });
          const replay = await app.inject({
            method: "POST",
            url: reportUrl,
            headers: reportHeaders,
            payload: reportPayload,
          });
          expect(replay.statusCode).toBe(200);
          expect(replay.json().receipt).toMatchObject({
            ...received.json().receipt,
            replayed: true,
          });
          const changed = await app.inject({
            method: "POST",
            url: reportUrl,
            headers: reportHeaders,
            payload: {
              ...reportPayload,
              report: {
                ...fixture.report,
                status: {
                  ...fixture.report.status,
                  message: "changed immutable report",
                },
              },
            },
          });
          expect(changed.statusCode).toBe(409);
          const persisted = await db.execute(query`SELECT public.resolve_progressive_report(to_jsonb(stored.*)) AS report
            FROM progressive_remote_reports stored WHERE sim_job_id=${fixture.executionId}::uuid`);
          expect(persisted).toHaveLength(1);
          expect(persisted[0].report).toEqual(fixture.report);
          const afterReport = await app.inject({
            method: "GET",
            url: assignmentUrl,
            headers: reportHeaders,
          });
          expect(afterReport.json().assignment.receivedSequence).toBe(1);
          await db
            .update(syncSweepPromises)
            .set({ expiresAt: new Date(Date.now() - 1000) })
            .where(eq(syncSweepPromises.id, body.promise.id));
          const expired = await app.inject({
            method: "GET",
            url: assignmentUrl,
            headers: reportHeaders,
          });
          expect(expired.json().assignment).toMatchObject({
            envelope: fixture.envelope,
            executionStopped: false,
            promise: { expired: true },
          });
          expect(
            (
              await app.inject({
                method: "GET",
                url: assignmentsUrl,
                headers: reportHeaders,
              })
            ).json().items,
          ).toHaveLength(0);
          await db
            .update(syncSweepPromises)
            .set({ expiresAt: new Date(Date.now() + 3600000) })
            .where(eq(syncSweepPromises.id, body.promise.id));
          const renewedAssignments = await app.inject({ method: "GET", url: assignmentsUrl, headers: reportHeaders });
          expect(renewedAssignments.statusCode).toBe(200);
          expect(renewedAssignments.json().items).toEqual(assignmentPage.items);
          const [unchanged] = await db
            .select()
            .from(simJobs)
            .where(eq(simJobs.id, fixture.executionId));
          expect(unchanged.status).toBe("pending");
          expect(unchanged.engineJobId).toBeNull();
          expect(unchanged.completedCases).toBe(0);
        } finally {
          await fixture.cleanup();
        }
        const terminalCancel = await app.inject({
          method: "POST",
          url: `/api/sync/v1/sweeps/${body.promise.id}/cancel`,
          headers: { "x-xfoilfoam-solver-token": registered.authToken },
          payload: {
            disposition: "terminal_local_state",
            reason:
              "the exact claimed cell exhausted its bounded physical solver attempts",
          },
        });
        expect(terminalCancel.statusCode).toBe(200);

        const [cancelledPromise] = await db
          .select({ responsePayload: syncSweepPromises.responsePayload })
          .from(syncSweepPromises)
          .where(eq(syncSweepPromises.id, body.promise.id))
          .limit(1);
        expect(cancelledPromise?.responsePayload).toMatchObject({
          remoteCancellation: {
            disposition: "terminal_local_state",
            reason:
              "the exact claimed cell exhausted its bounded physical solver attempts",
          },
        });

        const nextClaim = await app.inject({
          method: "POST",
          url: "/api/sync/v1/sweeps/claim",
          headers: { "x-xfoilfoam-solver-token": registered.authToken },
          payload: {
            limit: 1,
            solverId: registered.solver.id,
            sourceInstanceId,
            sourceInstanceName: "sync api test",
          },
        });
        expect(nextClaim.statusCode).toBe(200);
        const nextBody = nextClaim.json() as typeof body;
        expect(nextBody.promise).not.toBeNull();
        cleanupSyncPromiseIds.add(nextBody.promise!.id);
        expect({
          airfoilId: nextBody.promise!.airfoil.id,
          revisionId: nextBody.promise!.setupRevision.id,
          aoaDeg: nextBody.promise!.aoas[0],
        }).not.toEqual({
          airfoilId: body.promise.airfoil.id,
          revisionId: body.promise.setupRevision.id,
          aoaDeg: body.promise.aoas[0],
        });
      }
    } finally {
      await db
        .delete(syncSweepPromises)
        .where(eq(syncSweepPromises.sourceInstanceId, sourceInstanceId));
      if (savedSettings) {
        await db
          .update(syncApiSettings)
          .set({
            enabled: savedSettings.enabled,
            secret: savedSettings.secret,
            instanceName: savedSettings.instanceName,
            publicEndpointOverride: savedSettings.publicEndpointOverride,
            defaultPromiseTtlHours: savedSettings.defaultPromiseTtlHours,
            updatedAt: new Date(),
          })
          .where(eq(syncApiSettings.id, 1));
      }
      for (const permission of savedPermissions) {
        await db
          .insert(syncApiPermissions)
          .values(permission)
          .onConflictDoUpdate({
            target: syncApiPermissions.dataType,
            set: {
              canFetch: permission.canFetch,
              canPush: permission.canPush,
              updatedAt: new Date(),
            },
          });
      }
      await app.close();
    }
  }, 60000);

  it("does not expose seeded reference L/D as solved Browse metrics", async () => {
    const unique = `catalog-evidence-${Date.now()}`;
    const bc = await createTestBoundaryCondition(unique);

    const [cat] = await db
      .insert(categories)
      .values({
        slug: unique,
        name: "Catalog Evidence Test",
        path: unique,
        depth: 0,
        sortOrder: 999,
      })
      .returning({ id: categories.id });
    cleanupCategoryIds.add(cat.id);

    const [airfoil] = await db
      .insert(airfoils)
      .values({
        slug: unique,
        name: `${unique} Airfoil`,
        categoryId: cat.id,
        source: "test",
        points,
        thicknessPct: 12,
        camberPct: 2,
        refLdmax: null,
        refClmax: null,
        refCdmin: null,
        refMetricsSource: "queued",
        tags: [],
      })
      .returning({ id: airfoils.id });
    cleanupAirfoilIds.add(airfoil.id);

    // These points model one continuous marched RANS sweep. Attempt
    // classification is deliberately scoped to its producing job, so the
    // low-AoA failure below must share that exact job with the otherwise-valid
    // points for the whole sweep to become provisional.
    const engineJobId = `${unique}-rans-sweep`;
    const [ransSweepJob] = await db
      .insert(simJobs)
      .values({
        engineJobId,
        airfoilId: airfoil.id,
        bcIds: [bc.id],
        simulationPresetRevisionId: bc.presetRevisionId,
        jobKind: "sweep",
        referenceChordM: bc.chord,
        wave: 1,
        status: "done",
        totalCases: 4,
        completedCases: 4,
        finishedAt: new Date(),
      })
      .returning({ id: simJobs.id });
    cleanupSimJobIds.add(ransSweepJob.id);

    let [summary] = await listAirfoils({
      q: `${unique} Airfoil`,
      sort: "ldmax",
      dir: "desc",
    });
    expect(summary.ldmax).toBeNull();
    expect(summary.clmax).toBeNull();
    expect(summary.cdmin).toBeNull();
    expect(summary.polarCount).toBe(0);
    expect(summary.metricsSource).toBe("queued");

    const validRansRows = await db
      .insert(results)
      .values(
        [2, 4, 6].map((aoa, i) => ({
          airfoilId: airfoil.id,
          bcId: bc.id,
          simulationPresetRevisionId: bc.presetRevisionId,
          aoaDeg: aoa,
          status: "done" as const,
          source: "solved" as const,
          regime: "rans" as const,
          simJobId: ransSweepJob.id,
          engineJobId,
          engineCaseSlug: `aoa-${aoa}`,
          cl: 0.4 + i * 0.2,
          cd: 0.02 - i * 0.002,
          cm: -0.02,
          clCd: (0.4 + i * 0.2) / (0.02 - i * 0.002),
          converged: true,
          solvedAt: new Date(),
        })),
      )
      .returning({ id: results.id });
    validRansRows.forEach((row) => cleanupResultIds.add(row.id));
    for (const row of validRansRows) {
      await createExactResultAttemptFixture(db, row.id, {
        publication: "selected-eligible",
      });
    }

    [summary] = await listAirfoils({
      q: `${unique} Airfoil`,
      sort: "ldmax",
      dir: "desc",
    });
    expect(summary.ldmax).toBeNull();
    expect(summary.polarCount).toBe(0);
    expect(summary.metricsSource).toBe("queued");

    const refreshed = await refreshPolarCacheForRevision(
      db,
      airfoil.id,
      bc.presetRevisionId,
    );
    if (refreshed.fitSetId) cleanupFitSetIds.add(refreshed.fitSetId);
    const cachedClassifications = await db
      .select({ id: resultClassifications.id })
      .from(resultClassifications)
      .where(eq(resultClassifications.airfoilId, airfoil.id));
    cachedClassifications.forEach((row) =>
      cleanupClassificationIds.add(row.id),
    );

    [summary] = await listAirfoils({
      q: `${unique} Airfoil`,
      sort: "ldmax",
      dir: "desc",
    });
    expect(summary.ldmax).not.toBeNull();
    expect(summary.clmax).not.toBeNull();
    expect(summary.cdmin).not.toBeNull();
    expect(summary.polarCount).toBe(3);
    expect(summary.metricsSource).toBe("solved");
    expect(summary.fitStatus).toBe("final");
    let detail = await assembleDetail(unique);
    let detailPoints = detail?.polars.flatMap((p) => p.points) ?? [];
    expect(detailPoints).toHaveLength(3);
    expect(detail?.polars[0].fit?.status).toBe("final");
    expect(detail?.reList).toEqual([bc.reynolds]);

    const disabledBc = await createTestBoundaryCondition(
      `${unique}-disabled`,
      false,
      500000,
    );
    const [disabledResult] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: disabledBc.id,
        simulationPresetRevisionId: disabledBc.presetRevisionId,
        aoaDeg: 2,
        status: "done",
        source: "solved",
        regime: "rans",
        cl: 9.99,
        cd: 0.01,
        cm: -0.02,
        clCd: 999,
        converged: true,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    cleanupResultIds.add(disabledResult.id);

    [summary] = await listAirfoils({
      q: `${unique} Airfoil`,
      sort: "ldmax",
      dir: "desc",
    });
    expect(summary.ldmax).not.toBeNull();
    expect(summary.polarCount).toBe(3);
    detail = await assembleDetail(unique);
    detailPoints = detail?.polars.flatMap((p) => p.points) ?? [];
    expect(detailPoints).toHaveLength(3);
    expect(detail?.reList).toEqual([bc.reynolds]);

    const [invalidResult] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: bc.id,
        simulationPresetRevisionId: bc.presetRevisionId,
        aoaDeg: 3,
        status: "done",
        source: "solved",
        regime: "rans",
        simJobId: ransSweepJob.id,
        engineJobId,
        engineCaseSlug: "aoa-3",
        cl: 0.9,
        cd: 0.012,
        cm: -0.02,
        clCd: 75,
        converged: false,
        stalled: true,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    cleanupResultIds.add(invalidResult.id);
    // Legacy current generation: it was selected under the old gate and the
    // current classifier now rejects it. Fresh ingestion must not publish a
    // rejected child, but this repair state still drives low-AoA demotion.
    await createExactResultAttemptFixture(db, invalidResult.id, {
      publication: "legacy-selected-reclassified",
    });

    const refreshedAfterLowAoaFailure = await refreshPolarCacheForRevision(
      db,
      airfoil.id,
      bc.presetRevisionId,
    );
    if (refreshedAfterLowAoaFailure.fitSetId)
      cleanupFitSetIds.add(refreshedAfterLowAoaFailure.fitSetId);
    [summary] = await listAirfoils({
      q: `${unique} Airfoil`,
      sort: "ldmax",
      dir: "desc",
    });
    expect(summary.polarCount).toBe(3);
    expect(summary.fitStatus).toBe("provisional");
    detail = await assembleDetail(unique);
    expect(detail?.polars[0].fit?.status).toBe("provisional");

    const [uransReplacement] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: bc.id,
        simulationPresetRevisionId: bc.presetRevisionId,
        aoaDeg: 5,
        status: "done",
        source: "solved",
        regime: "urans",
        cl: 0.75,
        cd: 0.03,
        cm: -0.02,
        clCd: 25,
        unsteady: true,
        converged: true,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    cleanupResultIds.add(uransReplacement.id);
    await db.insert(forceHistory).values({
      resultId: uransReplacement.id,
      t: [0, 1],
      cl: [0.73, 0.77],
      cd: [0.029, 0.031],
      cm: [-0.02, -0.02],
      clMean: 0.75,
      clRms: 0.02,
      cdMean: 0.03,
      cdRms: 0.001,
      strouhal: 0.5,
      sheddingFreqHz: 1,
      sampleCount: 141,
    });
    await db.insert(resultMedia).values({
      resultId: uransReplacement.id,
      kind: "video",
      role: "instantaneous",
      field: "velocity_magnitude",
      storageKey: "jobs/test/cases/urans/images/velocity_magnitude.mp4",
      mimeType: "video/mp4",
      frameCount: 141,
      durationS: 7,
      sha256: "1".repeat(64),
      byteSize: 4096,
    });
    await createExactResultAttemptFixture(db, uransReplacement.id, {
      publication: "selected-eligible",
    });

    const refreshedAfterUrans = await refreshPolarCacheForRevision(
      db,
      airfoil.id,
      bc.presetRevisionId,
    );
    if (refreshedAfterUrans.fitSetId)
      cleanupFitSetIds.add(refreshedAfterUrans.fitSetId);
    [summary] = await listAirfoils({
      q: `${unique} Airfoil`,
      sort: "ldmax",
      dir: "desc",
    });
    expect(summary.ldmax).not.toBeNull();
    expect(summary.clmax).not.toBeNull();
    expect(summary.cdmin).not.toBeNull();
    // 3 needs_urans RANS points + the ACCEPTED URANS replacement (it ships
    // real force history + instantaneous video, so the evidence gate passes —
    // the earlier expectation of 3 relied on a correlated-subquery bug that
    // made hasForceHistory/hasVideo permanently false for result rows).
    expect(summary.polarCount).toBe(4);
    expect(summary.metricsSource).toBe("solved");
    expect(summary.fitStatus).toBe("provisional");
    detail = await assembleDetail(unique);
    detailPoints = detail?.polars.flatMap((p) => p.points) ?? [];
    expect(detailPoints.length).toBeGreaterThan(0);
    expect(detail?.polars[0].fit?.status).toBe("provisional");
  }, 15000);
});

describe("simulation media evidence", () => {
  it("opens solved-point evidence by result id and dynamic preset Reynolds", async () => {
    const unique = `sim-dynamic-re-${Date.now()}`;
    const dynamicRe = 1_985_174;
    const bc = await createTestBoundaryCondition(unique, true, dynamicRe);

    const [cat] = await db
      .insert(categories)
      .values({
        slug: unique,
        name: "Dynamic Re Sim Test",
        path: unique,
        depth: 0,
        sortOrder: 999,
      })
      .returning({ id: categories.id });
    cleanupCategoryIds.add(cat.id);

    const [airfoil] = await db
      .insert(airfoils)
      .values({
        slug: unique,
        name: `${unique} Airfoil`,
        categoryId: cat.id,
        source: "test",
        points,
        thicknessPct: 8,
        camberPct: 2,
        tags: [],
      })
      .returning({ id: airfoils.id });
    cleanupAirfoilIds.add(airfoil.id);

    const [result] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: bc.id,
        simulationPresetRevisionId: bc.presetRevisionId,
        aoaDeg: 7,
        status: "done",
        source: "solved",
        regime: "rans",
        reynolds: dynamicRe,
        speed: bc.speed,
        chord: bc.chord,
        mach: 0.1,
        cl: 0.86,
        cd: 0.017,
        cm: -0.02,
        clCd: 50.59,
        converged: true,
        stalled: false,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    cleanupResultIds.add(result.id);
    await createExactResultAttemptFixture(db, result.id, {
      publication: "selected-eligible",
    });
    const dynamicRefresh = await refreshPolarCacheForRevision(
      db,
      airfoil.id,
      bc.presetRevisionId,
    );
    if (dynamicRefresh.fitSetId) cleanupFitSetIds.add(dynamicRefresh.fitSetId);

    const [job] = await db
      .insert(simJobs)
      .values({
        airfoilId: airfoil.id,
        bcIds: [bc.id],
        simulationPresetRevisionId: bc.presetRevisionId,
        referenceChordM: bc.chord,
        wave: 2,
        status: "running",
        totalCases: 2,
        completedCases: 0,
        requestPayload: {
          aoas: [19, 20],
          retryMode: "invalid-rans-points",
          setupSnapshot: {
            preset: { name: `${unique} Preset` },
            derived: { reynolds: dynamicRe },
            flowState: { mach: 0.1 },
          },
        },
      })
      .returning({ id: simJobs.id });
    cleanupSimJobIds.add(job.id);

    const detail = await assembleDetail(unique);
    const polar = detail?.polars.find((p) => Math.abs(p.re - dynamicRe) < 20);
    expect(polar?.points).toHaveLength(1);
    expect(polar?.points[0].resultId).toBe(result.id);
    expect(detail?.reList).toEqual([dynamicRe]);
    expect(detail?.mach).toBeCloseTo(bc.mach ?? 0);
    expect(
      detail?.simulationWorks.find((work) => work.id === job.id),
    ).toMatchObject({
      kind: "urans-retry",
      status: "running",
      retryMode: "invalid-rans-points",
      aoas: [19, 20],
      totalCases: 2,
    });

    const simByDynamicRe = await assembleSim(unique, dynamicRe, 7);
    expect(simByDynamicRe?.status).toBe("solved");
    expect(simByDynamicRe?.re).toBe(dynamicRe);
    expect(simByDynamicRe?.alpha).toBe(7);

    const simByResultId = await assembleSim(
      unique,
      undefined,
      undefined,
      result.id,
    );
    expect(simByResultId?.status).toBe("solved");
    expect(simByResultId?.re).toBe(dynamicRe);
    expect(simByResultId?.cl).toBeCloseTo(0.86);
  });

  it("uses URANS video for the live field and leaves static-only evidence readable", async () => {
    const unique = `sim-media-${Date.now()}`;
    const bc = await createTestBoundaryCondition(unique, true, 100000);

    const [cat] = await db
      .insert(categories)
      .values({
        slug: unique,
        name: "Sim Media Test",
        path: unique,
        depth: 0,
        sortOrder: 999,
      })
      .returning({ id: categories.id });
    cleanupCategoryIds.add(cat.id);

    const [airfoil] = await db
      .insert(airfoils)
      .values({
        slug: unique,
        name: `${unique} Airfoil`,
        categoryId: cat.id,
        source: "test",
        points,
        thicknessPct: 12,
        camberPct: 0,
        tags: [],
      })
      .returning({ id: airfoils.id });
    cleanupAirfoilIds.add(airfoil.id);

    const st = 0.5;
    const period = bc.chord / (st * bc.speed);
    const [animated] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: bc.id,
        simulationPresetRevisionId: bc.presetRevisionId,
        aoaDeg: 20,
        status: "done",
        source: "solved",
        regime: "urans",
        reynolds: bc.reynolds,
        speed: bc.speed,
        chord: bc.chord,
        cl: 0.7,
        cd: 0.3,
        cm: -0.1,
        clCd: 2.333,
        clStd: 0.04,
        cdStd: 0.01,
        unsteady: true,
        converged: true,
        strouhal: st,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    cleanupResultIds.add(animated.id);

    await db.insert(forceHistory).values({
      resultId: animated.id,
      t: [0, 7 * period],
      cl: [0.68, 0.72],
      cd: [0.29, 0.31],
      cm: [-0.1, -0.1],
      clMean: 0.7,
      clRms: 0.04,
      cdMean: 0.3,
      cdRms: 0.01,
      strouhal: st,
      sheddingFreqHz: (st * bc.speed) / bc.chord,
      sampleCount: 141,
    });
    const animatedMedia = await db.insert(resultMedia).values([
      {
        resultId: animated.id,
        kind: "image",
        role: "instantaneous",
        field: "velocity_magnitude",
        storageKey: "jobs/test/cases/a/images/velocity_magnitude.png",
        mimeType: "image/png",
        sha256: fixtureSha256(
          "jobs/test/cases/a/images/velocity_magnitude.png",
        ),
        byteSize: 2048,
      },
      {
        resultId: animated.id,
        kind: "image",
        role: "mean",
        field: "velocity_magnitude",
        storageKey: "jobs/test/cases/a/images/velocity_magnitude_mean.png",
        mimeType: "image/png",
        sha256: fixtureSha256(
          "jobs/test/cases/a/images/velocity_magnitude_mean.png",
        ),
        byteSize: 2048,
      },
      {
        resultId: animated.id,
        kind: "video",
        role: "instantaneous",
        field: "velocity_magnitude",
        storageKey: "jobs/test/cases/a/images/velocity_magnitude.mp4",
        mimeType: "video/mp4",
        frameCount: 141,
        durationS: 7,
        sha256: fixtureSha256(
          "jobs/test/cases/a/images/velocity_magnitude.mp4",
        ),
        byteSize: 8192,
      },
    ]).returning();
    const animatedAttemptId = await createExactResultAttemptFixture(db, animated.id, {
      publication: "selected-eligible",
    });
    const animatedRefresh = await refreshPolarCacheForRevision(
      db,
      airfoil.id,
      bc.presetRevisionId,
    );
    if (animatedRefresh.fitSetId)
      cleanupFitSetIds.add(animatedRefresh.fitSetId);

    const sim = await assembleSim(unique, bc.reynolds, 20);
    expect(sim?.media?.velocity_magnitude?.kind).toBe("video");
    const video = animatedMedia.find(row => row.kind === "video")!;
    const mean = animatedMedia.find(row => row.role === "mean")!;
    expect(sim?.media?.velocity_magnitude?.url).toBe(`/api/result-media/${video.id}`);
    expect(sim?.media?.velocity_magnitude?.meanUrl).toBe(`/api/result-media/${mean.id}`);
    await verifyUnselectedFieldMedia(db, {
      slug: unique,
      resultId: animated.id,
      attemptId: animatedAttemptId,
    });

    const [staticOnly] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: bc.id,
        simulationPresetRevisionId: bc.presetRevisionId,
        aoaDeg: 21,
        status: "done",
        source: "solved",
        regime: "rans",
        reynolds: bc.reynolds,
        speed: bc.speed,
        chord: bc.chord,
        cl: 0.7,
        cd: 0.3,
        cm: -0.1,
        clCd: 2.333,
        unsteady: false,
        converged: true,
        strouhal: st,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    cleanupResultIds.add(staticOnly.id);
    await db.insert(resultMedia).values({
      resultId: staticOnly.id,
      kind: "image",
      role: "instantaneous",
      field: "velocity_magnitude",
      storageKey: "jobs/test/cases/b/images/velocity_magnitude.png",
      mimeType: "image/png",
      sha256: fixtureSha256("jobs/test/cases/b/images/velocity_magnitude.png"),
      byteSize: 2048,
    });
    await createExactResultAttemptFixture(db, staticOnly.id, {
      publication: "selected-eligible",
    });
    const staticRefresh = await refreshPolarCacheForRevision(
      db,
      airfoil.id,
      bc.presetRevisionId,
    );
    if (staticRefresh.fitSetId) cleanupFitSetIds.add(staticRefresh.fitSetId);

    const staticSim = await assembleSim(unique, bc.reynolds, 21);
    expect(staticSim?.status).toBe("solved");
    expect(staticSim?.media?.velocity_magnitude?.kind).toBe("image");
    const [stillDone] = await db
      .select()
      .from(results)
      .where(eq(results.id, staticOnly.id))
      .limit(1);
    expect(stillDone.status).toBe("done");
    expect(stillDone.error).toBeNull();

    // Frame-track contract exposure (task #24): a legacy result row without
    // frame_track ships frameTrack: null — absence stays absence.
    expect(staticSim?.frameTrack).toBeNull();
  });

  it("exposes the URANS frame track with per-frame /api/media image URLs (frame-track contract)", async () => {
    const unique = `sim-frametrack-${Date.now()}`;
    const bc = await createTestBoundaryCondition(unique, true, 120000);

    const [cat] = await db
      .insert(categories)
      .values({
        slug: unique,
        name: "Frame Track Test",
        path: unique,
        depth: 0,
        sortOrder: 999,
      })
      .returning({ id: categories.id });
    cleanupCategoryIds.add(cat.id);
    const [airfoil] = await db
      .insert(airfoils)
      .values({
        slug: unique,
        name: `${unique} Airfoil`,
        categoryId: cat.id,
        source: "test",
        points,
        thicknessPct: 12,
        camberPct: 0,
        tags: [],
      })
      .returning({ id: airfoils.id });
    cleanupAirfoilIds.add(airfoil.id);

    // Verbatim engine contract shape, exactly as sweeper ingest persists it.
    const frameTrack = {
      period_s: 0.137,
      periods_retained: 6,
      stationary: true,
      drift_frac: 0.012,
      window: { t_start: 10.21, t_end: 11.03 },
      stats: {
        cl: { mean: 1.12, std: 0.18, min: 0.83, max: 1.41 },
        cd: { mean: 0.21, std: 0.03, min: 0.16, max: 0.27 },
        cm: { mean: -0.06, std: 0.01, min: -0.09, max: -0.03 },
      },
      fields: ["vorticity", "velocity_magnitude"],
      frames: [
        { i: 0, t: 10.76, cl: 1.1, cd: 0.21, cm: -0.06 },
        { i: 1, t: 10.77, cl: 1.19, cd: 0.22, cm: -0.07 },
      ],
      image_pattern: "frames/{field}/f{i04}.png",
    };
    const [tracked] = await db
      .insert(results)
      .values({
        airfoilId: airfoil.id,
        bcId: bc.id,
        simulationPresetRevisionId: bc.presetRevisionId,
        aoaDeg: 18,
        status: "done",
        source: "solved",
        regime: "urans",
        reynolds: bc.reynolds,
        speed: bc.speed,
        chord: bc.chord,
        cl: 1.12,
        cd: 0.21,
        cm: -0.06,
        clCd: 5.33,
        unsteady: true,
        converged: true,
        strouhal: 0.5,
        frameTrack,
        engineJobId: "ft-job",
        engineCaseSlug: "ft-case",
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    cleanupResultIds.add(tracked.id);

    await db.insert(forceHistory).values({
      resultId: tracked.id,
      t: [10.21, 11.03],
      cl: [1.1, 1.19],
      cd: [0.21, 0.22],
      cm: [-0.06, -0.07],
      clMean: 1.12,
      clRms: 0.18,
      cdMean: 0.21,
      cdRms: 0.03,
      sampleCount: 120,
    });
    await db.insert(resultMedia).values({
      resultId: tracked.id,
      kind: "video",
      role: "instantaneous",
      field: "velocity_magnitude",
      storageKey: "jobs/ft-job/cases/ft-case/velocity_magnitude.mp4",
      mimeType: "video/mp4",
      frameCount: 120,
      sha256: fixtureSha256("jobs/ft-job/cases/ft-case/velocity_magnitude.mp4"),
      byteSize: 8192,
    });

    // Frame PNGs registered by the ingest evidence sweep (kind frame_image).
    // Frame 1's velocity_magnitude PNG is deliberately MISSING: its URL must
    // be absent from the payload, never invented.
    const frameArtifacts = [
      { field: "vorticity", index: 0 },
      { field: "vorticity", index: 1 },
      { field: "velocity_magnitude", index: 0 },
    ];
    await db.insert(solverEvidenceArtifacts).values(
      frameArtifacts.map(({ field, index }) => ({
        resultId: tracked.id,
        airfoilId: airfoil.id,
        engineJobId: "ft-job",
        engineCaseSlug: "ft-case",
        aoaDeg: 18,
        kind: "frame_image" as const,
        field,
        role: "instantaneous",
        storageKey: `jobs/ft-job/cases/ft-case/frames/${field}/f${String(index).padStart(4, "0")}.png`,
        mimeType: "image/png",
        sha256: fixtureSha256(`frame:${field}:${index}`),
        byteSize: 1000 + index,
        metadata: { frameIndex: index },
      })),
    );
    const trackedAttemptId = await createExactResultAttemptFixture(
      db,
      tracked.id,
      {
        publication: "selected-eligible",
      },
    );
    await db.insert(solverEvidenceArtifacts).values([
      ...Array.from({ length: 250 }, (_, index) => ({
        resultId: tracked.id,
        resultAttemptId: trackedAttemptId,
        airfoilId: airfoil.id,
        engineJobId: "ft-job",
        engineCaseSlug: "ft-case",
        aoaDeg: 18,
        kind: "time_directory" as const,
        storageKey: `jobs/ft-job/cases/ft-case/evidence/time/${index}/U`,
        mimeType: "application/octet-stream",
        sha256: fixtureSha256(`time-directory:${index}`),
        byteSize: 2048 + index,
        metadata: { timeIndex: index },
      })),
      {
        resultId: tracked.id,
        resultAttemptId: trackedAttemptId,
        airfoilId: airfoil.id,
        engineJobId: "ft-job",
        engineCaseSlug: "ft-case",
        aoaDeg: 18,
        kind: "log" as const,
        storageKey: "jobs/ft-job/cases/ft-case/evidence/log.solver",
        mimeType: "text/plain",
        sha256: fixtureSha256("bounded-detail-log"),
        byteSize: 4096,
        metadata: { role: "solver-log" },
      },
    ]);
    const trackedRefresh = await refreshPolarCacheForRevision(
      db,
      airfoil.id,
      bc.presetRevisionId,
    );
    if (trackedRefresh.fitSetId) cleanupFitSetIds.add(trackedRefresh.fitSetId);

    const sim = await assembleSim(unique, bc.reynolds, 18);
    expect(sim?.frameTrack).toBeTruthy();
    expect(sim?.frameTrack?.periodsRetained).toBe(6);
    expect(sim?.frameTrack?.stationary).toBe(true);
    expect(sim?.frameTrack?.periodS).toBeCloseTo(0.137);
    expect(sim?.frameTrack?.window).toEqual({ tStart: 10.21, tEnd: 11.03 });
    expect(sim?.frameTrack?.stats.cl.mean).toBeCloseTo(1.12);
    expect(sim?.frameTrack?.fields).toEqual([
      "vorticity",
      "velocity_magnitude",
    ]);
    expect(sim?.frameTrack?.frames).toHaveLength(2);
    expect(sim?.frameTrack?.frames[0]).toMatchObject({ i: 0, cl: 1.1 });
    expect(sim?.frameTrack?.frames[0].imageUrls).toEqual({
      vorticity:
        "/api/media/jobs/ft-job/cases/ft-case/frames/vorticity/f0000.png",
      velocity_magnitude:
        "/api/media/jobs/ft-job/cases/ft-case/frames/velocity_magnitude/f0000.png",
    });
    // Missing PNG evidence → missing URL (honest absence).
    expect(sim?.frameTrack?.frames[1].imageUrls).toEqual({
      vorticity:
        "/api/media/jobs/ft-job/cases/ft-case/frames/vorticity/f0001.png",
    });
    // Frame PNGs stay OUT of the generic evidence panel list (payload bound).
    expect(
      sim?.evidenceArtifacts?.some(
        (artifact) => artifact.kind === "frame_image",
      ),
    ).toBe(false);
    expect(
      sim?.evidenceArtifacts?.some(
        (artifact) => artifact.kind === "time_directory",
      ),
    ).toBe(false);
    expect(
      sim?.evidenceArtifacts?.some((artifact) => artifact.kind === "log"),
    ).toBe(true);
    expect(sim?.evidenceArtifacts?.length).toBeLessThan(20);
  });
});

describe("geometry-metric sorts keep NULL-metric rows last", () => {
  // Prod repro 2026-07-09: GET /api/airfoils?sort=thickness&dir=desc returned
  // 21 metric-less campaign-artifact rows (thicknessPct serialized as 0)
  // BEFORE "FX 79-W-660A" (66.39%) — postgres DESC defaults to NULLS FIRST,
  // and the DTO coalesced NULL metrics to a fake 0.
  it("puts real metric values first in both directions and serializes missing metrics as null", async () => {
    const unique = `nullsort-${Date.now().toString(36)}`;
    const [cat] = await db
      .insert(categories)
      .values({
        slug: unique,
        name: "Null Metric Sort Test",
        path: unique,
        depth: 0,
        sortOrder: 999,
      })
      .returning({ id: categories.id });
    cleanupCategoryIds.add(cat.id);

    const mk = async (suffix: string, vals: Record<string, unknown>) => {
      const [row] = await db
        .insert(airfoils)
        .values({
          slug: `${unique}-${suffix}`,
          name: `${unique} ${suffix}`,
          categoryId: cat.id,
          source: "test",
          points,
          refMetricsSource: "queued",
          tags: [],
          ...vals,
        })
        .returning({ id: airfoils.id });
      cleanupAirfoilIds.add(row.id);
    };
    // the repro shape: an artifact airfoil with NO computed geometry metrics
    await mk("artifact", {
      thicknessPct: null,
      camberPct: null,
      areaProfile: null,
    });
    await mk("thick", {
      thicknessPct: 66.39,
      camberPct: 1.2,
      areaProfile: 0.21,
    });
    await mk("thin", { thicknessPct: 12, camberPct: 4.4, areaProfile: 0.07 });

    const suffixes = (rows: Array<{ name: string }>) =>
      rows.map((r) => r.name.split(" ")[1]);

    const desc = await listAirfoils({
      q: unique,
      sort: "thickness",
      dir: "desc",
    });
    expect(suffixes(desc)).toEqual(["thick", "thin", "artifact"]);
    // DTO honesty: a missing metric is null, never a fake 0 (camber 0.0 is a
    // REAL value on symmetric airfoils and must stay distinguishable).
    expect(desc[2].thicknessPct).toBeNull();
    expect(desc[2].camberPct).toBeNull();
    expect(desc[2].areaProfile).toBeNull();
    expect(desc[0].thicknessPct).toBeCloseTo(66.39);

    const ascOrder = await listAirfoils({
      q: unique,
      sort: "thickness",
      dir: "asc",
    });
    expect(suffixes(ascOrder)).toEqual(["thin", "thick", "artifact"]);

    const camberDesc = await listAirfoils({
      q: unique,
      sort: "camber",
      dir: "desc",
    });
    expect(suffixes(camberDesc)).toEqual(["thin", "thick", "artifact"]);

    const areaAsc = await listAirfoils({ q: unique, sort: "area", dir: "asc" });
    expect(suffixes(areaAsc)).toEqual(["thin", "thick", "artifact"]);

    // HTTP path — the exact reported repro URL shape.
    const app = await buildServer();
    try {
      const res = await app.inject({
        method: "GET",
        url: `/api/airfoils?q=${unique}&sort=thickness&dir=desc`,
      });
      expect(res.statusCode).toBe(200);
      const items = res.json().items as Array<{
        name: string;
        thicknessPct: number | null;
      }>;
      expect(suffixes(items)).toEqual(["thick", "thin", "artifact"]);
      expect(items[2].thicknessPct).toBeNull();
    } finally {
      await app.close();
    }
  });
});
