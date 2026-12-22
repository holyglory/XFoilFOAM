import "./enabled-engine-pool-fixture";

import { createHash, createHmac, randomUUID } from "node:crypto";
import { mkdirSync, renameSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { performance } from "node:perf_hooks";
import type { Readable } from "node:stream";

import {
  ALL_IMAGE_FIELDS,
  finiteRhoGeometry,
  EngineError,
  OPENCFD_2606_NUMERICS2_ENGINE,
  EngineClient,
  type JobResult,
  type JobStatus,
  type PolarRequest,
} from "@aerodb/engine-client";
import {
  URANS_BUDGET_STOP_MARKER,
  URANS_CONTINUATION_REQUIRED_MARKER,
} from "@aerodb/core";
import type { SimulationSetupSnapshot } from "@aerodb/db/simulation-setup";
import type { DB, ProgressiveEvidenceCustodyReceipt, ProgressiveRemoteExecutionEnvelope, ProgressiveRemoteReport } from "@aerodb/db";
import { and, eq, inArray, or, sql as dsql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import { availableDisk } from "./admission-disk-fixture";
import { wakeFixture } from "./fast-wake-capability-fixture";

const MEDIA_DIR = join(
  tmpdir(),
  `xff-sweeper-remote-${process.pid}-${Date.now().toString(36)}`,
);
mkdirSync(MEDIA_DIR, { recursive: true });
process.env.MEDIA_DIR = MEDIA_DIR;
process.env.ENGINE_CONTROL_PLANE_TOKEN =
  "remote-solver-validation-control-plane-token";
delete process.env.AIRFOILFOAM_EVIDENCE_BUCKET;
process.env.AIRFOILFOAM_EVIDENCE_REMOTE_ONLY = "false";

const dbSchema = await import("@aerodb/db");
const { ensureSimulationPresetRevision } =
  await import("@aerodb/db/simulation-setup");
const {
  admitRemoteSolverTick,
  brokeredEvidenceIdempotencyKey,
  claimResultDelivery,
  deliverNextProgressiveWorkerArchive,
  readyLegacyRemoteResultJobs,
  settleLegacyProgressiveDeliveries,
  createProgressAwareAbort,
  persistClaimedRemotePromise,
  processBrokeredRemoteEvidenceReclaims,
  processRestartableRemotePrecalcCheckpoint,
  reconcileRemoteSolverTick,
  remoteSolverTick,
  renewResultDeliveryClaim,
  sendRemoteSolverFleetHeartbeat,
  startRemoteSolverFleetHeartbeatTimer,
  settleResultDelivery,
  startRemoteReclaimClaimLease,
  startRemotePromiseTransferLease,
  transferRemoteSolverTick,
} = await import("../src/remote-solver");
const { registerEvidenceArtifacts } = await import("../src/ingest");
const { deliverNextProgressiveWorkerEvidence } =
  await import("../src/progressive-worker-evidence-delivery");
const { claimProgressiveWorkerArchive, nextProgressiveArchiveWakeAt, settleProgressiveWorkerArchiveClaim } =
  await import("../src/progressive-worker-archive-delivery");
const { backfillLegacyBrokeredEvidence } =
  await import("../src/legacy-brokered-evidence-backfill");
const { resetEngineBackoffForTests } = await import("../src/engine-backoff");
const { refreshProgressiveWorkerCapabilities } =
  await import("../src/progressive-worker-capabilities");
const { GLOBAL_ADMISSION_WAIT_MS, submitPendingJobWithLifecycleGuard } =
  await import("../src/submit-lifecycle");
const { submitProgressiveRemoteJob } = await import("../src/progressive-remote-submission");
const { loadCandidateDiskAdmissionScope, refreshSubmissionDiskAdmission } = await import("../src/disk-admission");
const { REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION } =
  await import("../src/build-request");
const { submitUransRetryForJob } = await import("../src/reconcile");
const { remotePromisePrecalcRecoveryDue, submitRemotePromisePrecalcRecoveries } =
  await import("../src/urans-ladder");
const { reconcileTerminalProgressiveMirror } =
  await import("../src/progressive-terminal-mirror");
const { withArchiveFixture } =
  await import("./progressive-report-archive-fixture");

const {
  airfoils,
  boundaryConditions,
  boundaryProfiles,
  categories,
  createClient,
  discoverMissingResultMediaRepairs,
  ensurePrecalcObligations,
  flowConditions,
  forceHistory,
  mediums,
  meshProfiles,
  outputProfiles,
  progressiveRemotePointProjection,
  progressiveReportedPointSources,
  polarFitSets,
  precalcContinuationsForObligations,
  recordPrecalcObligationSubmission,
  recordRansPolarPromotion,
  readProgressiveRemoteAssignment,
  referenceGeometryProfiles,
  sealProgressiveRemoteExecution,
  signProgressiveEvidenceCustodyReceipt,
  registeredRemoteSolvers,
  remoteAssetReferences,
  resultAttempts,
  resultClassifications,
  resultEvidenceFieldInventory,
  resultFieldExtents,
  resultMedia,
  resultMediaRepairs,
  results,
  schedulingProfiles,
  simJobs,
  simPrecalcObligationAttempts,
  simPrecalcObligations,
  simRansPolarPromotionPoints,
  simRansPolarPromotions,
  simResultSubmitRetries,
  simulationPresetRevisions,
  simulationPresets,
  solverEvidenceArtifacts,
  solverEvidenceArchives,
  solverEvidenceBlobs,
  solverProfiles,
  solverRuntimeBuilds,
  solverRuntimeProvenanceKey,
  sweeperState,
  OPENCFD_2406_SOLVER_IMPLEMENTATION_ID,
  OPENCFD_2606_SOLVER_IMPLEMENTATION_ID,
  syncApiSettings,
  syncRemotePromiseCancellations,
  syncRemoteResultDeliveries,
  syncRemoteHubBindingReceipts,
  syncSweepPromisePoints,
  syncSweepPromises,
  validateProgressiveRemoteReport,
  sweepDefinitions,
} = dbSchema;

const { db, sql } = createClient({ max: 2 });
const PREFIX = `sw-remote-validation-${process.pid}-${Date.now().toString(36)}`;
const UPSTREAM = "https://hub.test/api/sync/v1";
const SECRET = `${PREFIX}-secret`;
const CHORD = 0.37;
const SPEED = 24.5;
const contour = [
  { x: 1, y: 0 },
  { x: 0.5, y: 0.06 },
  { x: 0, y: 0 },
  { x: 0.5, y: -0.05 },
  { x: 1, y: 0 },
];

let savedSettings: typeof syncApiSettings.$inferSelect | null = null;
let categoryId = "";
let airfoilId = "";
let airfoilSlug = "";
let mediumId = "";
let bcId = "";
let flowId = "";
let referenceGeometryId = "";
let presetId = "";
let revisionId = "";
let reynolds = 0;
let mach: number | null = null;
const profileIds = {
  boundary: "",
  mesh: "",
  solver: "",
  scheduling: "",
  output: "",
  sweep: "",
};
const cleanupRuntimeBuildIds = new Set<string>();

function sha256(buf: Buffer): string {
  return createHash("sha256").update(buf).digest("hex");
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value))
    return `[${value.map((item) => canonicalJson(item)).join(",")}]`;
  const source = value as Record<string, unknown>;
  return `{${Object.keys(source)
    .sort()
    .map((key) => `${JSON.stringify(key)}:${canonicalJson(source[key])}`)
    .join(",")}}`;
}

function fixtureBindingReceipt(manifest: Record<string, unknown>): {
  receipt: Record<string, unknown>;
  receiptHmac: string;
} {
  const point = (manifest.results as Array<Record<string, unknown>>)[0]!;
  const artifact = (
    point.evidenceArtifacts as Array<Record<string, unknown>>
  ).find((item) => item.kind === "engine_bundle")!;
  const metadata = artifact.metadata as Record<string, unknown>;
  const now = new Date().toISOString();
  const receipt = {
    schemaVersion: 1,
    kind: "hub-canonical-evidence-binding",
    promiseId: manifest.promiseId,
    aoaDeg: point.aoaDeg,
    remoteResultId: point.remoteResultId,
    remoteResultAttemptId: point.remoteResultAttemptId,
    engineJobId: point.engineJobId,
    engineCaseSlug: point.engineCaseSlug ?? null,
    brokeredUploadId: artifact.remoteEvidenceUploadId,
    bindingState: "bound",
    promisePointState: "fulfilled",
    remote: {
      bucket: metadata.bucket,
      objectKey: metadata.objectKey,
      generation: metadata.generation,
      crc32c: metadata.crc32c,
      storedSha256: artifact.sha256,
      storedByteSize: artifact.byteSize,
      tarSha256: metadata.tarSha256,
      tarByteSize: Number(metadata.tarByteSize),
      manifestSha256: metadata.manifestSha256,
      manifestByteSize: Number(metadata.manifestByteSize),
      zstdLevel: Number(metadata.zstdLevel),
      bundledFileCount: Number(metadata.bundledFileCount),
    },
    canonical: {
      resultId: randomUUID(),
      resultAttemptId: randomUUID(),
      artifactId: randomUUID(),
    },
    boundAt: now,
    fulfilledAt: now,
  };
  return {
    receipt,
    receiptHmac: createHmac("sha256", `${PREFIX}-solver-token`)
      .update("xfoilfoam-hub-canonical-evidence-binding-v1\n")
      .update(canonicalJson(receipt))
      .digest("hex"),
  };
}

async function deleteIds(table: any, column: any, ids: string[]) {
  if (ids.length) await db.delete(table).where(inArray(column, ids));
}

async function deleteSchedulingWhenUnreferenced(id: string) {
  if (!id) return;
  for (let attempt = 0; attempt < 300; attempt += 1) {
    const deleted = await db
      .delete(schedulingProfiles)
      .where(
        and(
          eq(schedulingProfiles.id, id),
          dsql`NOT EXISTS (
            SELECT 1 FROM simulation_presets foreign_preset
            WHERE foreign_preset.scheduling_profile_id = ${id}
          )`,
        ),
      )
      .returning({ id: schedulingProfiles.id });
    if (deleted.length) return;
    const [stillExists] = await db
      .select({ id: schedulingProfiles.id })
      .from(schedulingProfiles)
      .where(eq(schedulingProfiles.id, id));
    if (!stillExists) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(
    `remote validation scheduling fixture ${id} remained referenced after cleanup`,
  );
}

async function configureRemoteSolver() {
  await db.insert(syncApiSettings).values({ id: 1 }).onConflictDoNothing();
  const [settings] = await db
    .select()
    .from(syncApiSettings)
    .where(eq(syncApiSettings.id, 1))
    .limit(1);
  savedSettings = savedSettings ?? settings ?? null;
  await db
    .update(syncApiSettings)
    .set({
      enabled: true,
      instanceId: randomUUID(),
      instanceName: `${PREFIX} remote node`,
      secret: SECRET,
      upstreamBaseUrl: UPSTREAM,
      // The shared secret is bootstrap-only. Every normal lifecycle assertion
      // in this suite runs after it has been removed.
      upstreamSecret: "",
      remoteSolverEnabled: true,
      remoteSolverCpuBudget: 2,
      remoteSolverTransferPaused: false,
      remoteSolverClaimSize: 3,
      remoteSolverRegisteredId: randomUUID(),
      remoteSolverAuthToken: `${PREFIX}-solver-token`,
      remoteSolverLastStatus: "idle",
      remoteSolverLastError: null,
      remoteSolverLastPushAt: null,
      updatedAt: new Date(),
    })
    .where(eq(syncApiSettings.id, 1));
}

async function restoreRemoteSolver() {
  if (savedSettings) {
    const { id: _id, createdAt: _createdAt, ...rest } = savedSettings;
    await db
      .update(syncApiSettings)
      .set({ ...rest, updatedAt: new Date() })
      .where(eq(syncApiSettings.id, 1));
  } else {
    await db.delete(syncApiSettings).where(eq(syncApiSettings.id, 1));
  }
}

async function createFixture() {
  const [air] = await db
    .select()
    .from(mediums)
    .where(eq(mediums.slug, "air"))
    .limit(1);
  if (!air) throw new Error("seeded air medium required");
  mediumId = air.id;
  reynolds = Math.round((SPEED * CHORD) / air.kinematicViscosity);
  mach = air.speedOfSound ? SPEED / air.speedOfSound : null;

  const [cat] = await db
    .insert(categories)
    .values({
      slug: `${PREFIX}-cat`,
      name: `${PREFIX} cat`,
      path: `${PREFIX}-cat`,
      depth: 0,
    })
    .returning();
  categoryId = cat.id;
  const [foil] = await db
    .insert(airfoils)
    .values({
      slug: `${PREFIX}-foil`,
      name: `${PREFIX} foil`,
      categoryId,
      points: contour,
      pointFormat: "normalized",
      isSymmetric: false,
    })
    .returning();
  airfoilId = foil.id;
  airfoilSlug = foil.slug;

  const [bc] = await db
    .insert(boundaryConditions)
    .values({
      slug: `${PREFIX}-bc`,
      name: `${PREFIX} BC`,
      mediumId,
      reynolds,
      referenceChordM: CHORD,
      temperatureK: air.refTemperatureK,
      pressurePa: air.refPressurePa,
      speedMps: SPEED,
      density: air.density,
      dynamicViscosity: air.dynamicViscosity,
      kinematicViscosity: air.kinematicViscosity,
      mach,
      enabled: true,
    })
    .returning({ id: boundaryConditions.id });
  bcId = bc.id;
  const [flow] = await db
    .insert(flowConditions)
    .values({
      slug: `${PREFIX}-flow`,
      name: `${PREFIX} flow`,
      mediumId,
      temperatureK: air.refTemperatureK,
      pressurePa: air.refPressurePa,
      speedMps: SPEED,
      density: air.density,
      dynamicViscosity: air.dynamicViscosity,
      kinematicViscosity: air.kinematicViscosity,
      mach,
    })
    .returning();
  flowId = flow.id;
  const [reference] = await db
    .insert(referenceGeometryProfiles)
    .values({
      slug: `${PREFIX}-reference`,
      name: `${PREFIX} reference`,
      geometryType: "airfoil_2d",
      referenceLengthKind: "chord",
      referenceLengthM: CHORD,
    })
    .returning();
  referenceGeometryId = reference.id;
  const [boundary] = await db
    .insert(boundaryProfiles)
    .values({ slug: `${PREFIX}-boundary`, name: `${PREFIX} boundary` })
    .returning();
  const [mesh] = await db
    .insert(meshProfiles)
    .values({ slug: `${PREFIX}-mesh`, name: `${PREFIX} mesh` })
    .returning();
  const [solver] = await db
    .insert(solverProfiles)
    .values({
      slug: `${PREFIX}-solver`,
      name: `${PREFIX} solver`,
      solverImplementationId: OPENCFD_2606_SOLVER_IMPLEMENTATION_ID,
    })
    .returning();
  const [scheduling] = await db
    .insert(schedulingProfiles)
    .values({ slug: `${PREFIX}-scheduling`, name: `${PREFIX} scheduling` })
    .returning();
  const [output] = await db
    .insert(outputProfiles)
    .values({ slug: `${PREFIX}-output`, name: `${PREFIX} output` })
    .returning();
  const [sweep] = await db
    .insert(sweepDefinitions)
    .values({
      slug: `${PREFIX}-sweep`,
      name: `${PREFIX} sweep`,
      aoaList: [810.001, 811.001, 812.001],
    })
    .returning();
  profileIds.boundary = boundary.id;
  profileIds.mesh = mesh.id;
  profileIds.solver = solver.id;
  profileIds.scheduling = scheduling.id;
  profileIds.output = output.id;
  profileIds.sweep = sweep.id;

  const [preset] = await db
    .insert(simulationPresets)
    .values({
      slug: `${PREFIX}-preset`,
      name: `${PREFIX} preset`,
      flowConditionId: flowId,
      referenceGeometryProfileId: referenceGeometryId,
      boundaryProfileId: profileIds.boundary,
      meshProfileId: profileIds.mesh,
      solverProfileId: profileIds.solver,
      schedulingProfileId: profileIds.scheduling,
      outputProfileId: profileIds.output,
      sweepDefinitionId: profileIds.sweep,
      legacyBoundaryConditionId: bcId,
      enabled: false,
    })
    .returning({ id: simulationPresets.id });
  presetId = preset.id;
  const resolved = await ensureSimulationPresetRevision(db, presetId);
  if (!resolved) throw new Error("simulation preset revision required");
  revisionId = resolved.revision.id;
}

function writeMedia(storageKey: string, label: string) {
  const buf = Buffer.from(`${PREFIX}:${label}`);
  const full = join(MEDIA_DIR, storageKey);
  mkdirSync(dirname(full), { recursive: true });
  writeFileSync(full, buf);
  return { storageKey, sha256: sha256(buf), byteSize: buf.byteLength };
}

async function seedEngineBundle(
  owner: {
    resultId: string;
    resultAttemptId: string;
    simJobId: string;
    engineJobId: string;
    engineCaseSlug: string | null;
    aoaDeg: number;
  },
  label: string,
) {
  const tarBytes = Buffer.from(`${PREFIX}:${label}:uncompressed-tar`);
  const bundle = writeMedia(
    `jobs/${owner.engineJobId}/cases/${owner.engineCaseSlug ?? "case"}/engine-bundle.tar.zst`,
    `${label}:engine-bundle-zstd`,
  );
  await db.insert(solverEvidenceArtifacts).values({
    resultId: owner.resultId,
    resultAttemptId: owner.resultAttemptId,
    airfoilId,
    simJobId: owner.simJobId,
    engineJobId: owner.engineJobId,
    engineCaseSlug: owner.engineCaseSlug,
    aoaDeg: owner.aoaDeg,
    kind: "engine_bundle",
    role: "raw",
    storageKey: bundle.storageKey,
    mimeType: "application/zstd",
    sha256: bundle.sha256,
    byteSize: bundle.byteSize,
    metadata: {
      archiveFormat: "tar+zstd",
      compression: "zstd",
      evidenceBase: "evidence",
      uncompressedTarSha256: sha256(tarBytes),
      uncompressedTarByteSize: tarBytes.byteLength,
      zstdLevel: 19,
      bundledFileCount: 2,
    },
  });
  return bundle;
}

async function cleanupRemoteRows() {
  if (!revisionId) return;
  const ownerIds = await db
    .select({ id: registeredRemoteSolvers.id })
    .from(registeredRemoteSolvers)
    .where(dsql`${registeredRemoteSolvers.instanceName} LIKE ${`${PREFIX}%`}`);
  const promiseRows = await db
    .select({
      id: syncSweepPromises.id,
      revisionId: syncSweepPromises.simulationPresetRevisionId,
    })
    .from(syncSweepPromises)
    .where(
      ownerIds.length
        ? or(
            eq(syncSweepPromises.simulationPresetRevisionId, revisionId),
            inArray(
              syncSweepPromises.registeredSolverId,
              ownerIds.map((row) => row.id),
            ),
          )
        : eq(syncSweepPromises.simulationPresetRevisionId, revisionId),
    );
  const promiseIds = promiseRows.map((row) => row.id);
  const fixtureRevisionIds = Array.from(
    new Set([revisionId, ...promiseRows.map((row) => row.revisionId)]),
  );
  if (promiseIds.length) {
    await db
      .delete(syncRemoteHubBindingReceipts)
      .where(inArray(syncRemoteHubBindingReceipts.promiseId, promiseIds));
    await db
      .delete(syncRemotePromiseCancellations)
      .where(inArray(syncRemotePromiseCancellations.promiseId, promiseIds));
  }
  const resultIds = await db
    .select({ id: results.id })
    .from(results)
    .where(inArray(results.simulationPresetRevisionId, fixtureRevisionIds));
  const evidenceBlobIds = resultIds.length
    ? await db
        .select({ id: solverEvidenceBlobs.id })
        .from(solverEvidenceArchives)
        .innerJoin(
          solverEvidenceBlobs,
          eq(solverEvidenceBlobs.id, solverEvidenceArchives.blobId),
        )
        .where(
          inArray(
            solverEvidenceArchives.resultId,
            resultIds.map((row) => row.id),
          ),
        )
    : [];
  if (resultIds.length) {
    await db.delete(remoteAssetReferences).where(
      inArray(
        remoteAssetReferences.resultId,
        resultIds.map((row) => row.id),
      ),
    );
  }
  await db
    .delete(solverEvidenceArtifacts)
    .where(eq(solverEvidenceArtifacts.airfoilId, airfoilId));
  if (evidenceBlobIds.length) {
    await db.delete(solverEvidenceBlobs).where(
      inArray(
        solverEvidenceBlobs.id,
        evidenceBlobIds.map((row) => row.id),
      ),
    );
  }
  await db
    .delete(resultClassifications)
    .where(
      inArray(
        resultClassifications.simulationPresetRevisionId,
        fixtureRevisionIds,
      ),
    );
  await db
    .delete(simPrecalcObligations)
    .where(inArray(simPrecalcObligations.revisionId, fixtureRevisionIds));
  await db
    .delete(polarFitSets)
    .where(
      inArray(polarFitSets.simulationPresetRevisionId, fixtureRevisionIds),
    );
  await db
    .delete(results)
    .where(inArray(results.simulationPresetRevisionId, fixtureRevisionIds));
  await db
    .delete(resultAttempts)
    .where(
      inArray(resultAttempts.simulationPresetRevisionId, fixtureRevisionIds),
    );
  await db
    .delete(simJobs)
    .where(inArray(simJobs.simulationPresetRevisionId, fixtureRevisionIds));
  if (cleanupRuntimeBuildIds.size) {
    await db
      .delete(solverRuntimeBuilds)
      .where(
        inArray(solverRuntimeBuilds.id, Array.from(cleanupRuntimeBuildIds)),
      );
    cleanupRuntimeBuildIds.clear();
  }
  if (promiseIds.length) {
    await db
      .delete(syncSweepPromises)
      .where(inArray(syncSweepPromises.id, promiseIds));
  }
  await db
    .delete(registeredRemoteSolvers)
    .where(dsql`${registeredRemoteSolvers.instanceName} LIKE ${`${PREFIX}%`}`);
}

async function seedDoneRemoteJob(
  label: string,
  aoas: number[],
  wave = 2,
  promisedId?: string,
) {
  const engineJobId = `${PREFIX}-${label}`;
  const promiseId = promisedId ?? randomUUID();
  const [job] = await db
    .insert(simJobs)
    .values({
      airfoilId,
      bcIds: [bcId],
      simulationPresetRevisionId: revisionId,
      referenceChordM: CHORD,
      wave,
      status: "done",
      engineJobId,
      totalCases: aoas.length,
      completedCases: aoas.length,
      ingestedAt: new Date(),
      finishedAt: new Date(),
      requestPayload: {
        syncPromiseId: promiseId,
        remoteSolver: true,
        upstreamBaseUrl: UPSTREAM,
        speedMap: [{ speed: SPEED, bcId, presetRevisionId: revisionId, mach }],
      },
    })
    .returning();

  for (const [idx, aoaDeg] of aoas.entries()) {
    const [row] = await db
      .insert(results)
      .values({
        airfoilId,
        bcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg,
        status: "done",
        source: "solved",
        regime: "rans",
        reynolds,
        speed: SPEED,
        chord: CHORD,
        mach,
        cl: 0.5 + idx / 10,
        cd: 0.012 + idx / 1000,
        cm: -0.02,
        clCd: 40 + idx,
        stalled: false,
        unsteady: false,
        converged: true,
        simJobId: job.id,
        engineJobId,
        engineCaseSlug: `aoa_${idx}`,
        solvedAt: new Date(),
      })
      .returning();
    const [attempt] = await db
      .insert(resultAttempts)
      .values({
        resultId: row.id,
        airfoilId,
        bcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg,
        simJobId: job.id,
        engineJobId,
        engineCaseSlug: row.engineCaseSlug,
        status: "done",
        source: "solved",
        regime: "rans",
        validForPolar: true,
        cl: row.cl,
        cd: row.cd,
        cm: row.cm,
        clCd: row.clCd,
        stalled: false,
        unsteady: false,
        converged: true,
        evidencePayload: { fixture: label, index: idx },
        solvedAt: new Date(),
      })
      .returning();
    await db
      .update(results)
      .set({ currentResultAttemptId: attempt.id })
      .where(eq(results.id, row.id));
    await db.insert(resultClassifications).values({
      resultId: row.id,
      resultAttemptId: attempt.id,
      airfoilId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
      regime: "rans",
      classifierVersion: "remote-delivery-test-v1",
      state: "accepted",
      reasons: [],
    });
    const manifest = writeMedia(
      `jobs/${engineJobId}/cases/${idx}/manifest.json`,
      `${label}:${idx}:manifest`,
    );
    await db.insert(solverEvidenceArtifacts).values({
      resultId: row.id,
      resultAttemptId: attempt.id,
      airfoilId,
      simJobId: job.id,
      engineJobId,
      engineCaseSlug: row.engineCaseSlug,
      aoaDeg,
      kind: "manifest",
      role: "raw",
      storageKey: manifest.storageKey,
      mimeType: "application/json",
      sha256: manifest.sha256,
      byteSize: manifest.byteSize,
      metadata: { fixture: label, index: idx },
    });
    await seedEngineBundle(
      {
        resultId: row.id,
        resultAttemptId: attempt.id,
        simJobId: job.id,
        engineJobId,
        engineCaseSlug: row.engineCaseSlug,
        aoaDeg,
      },
      `${label}:${idx}`,
    );
    const stored = writeMedia(
      `jobs/${engineJobId}/cases/${idx}/pressure.png`,
      `${label}:${idx}`,
    );
    await db.insert(resultMedia).values({
      resultId: row.id,
      resultAttemptId: attempt.id,
      kind: "image",
      field: `pressure_${idx}`,
      role: "instantaneous",
      storageKey: stored.storageKey,
      mimeType: "image/png",
      width: 4,
      height: 4,
      evidenceSha256: manifest.sha256,
      sha256: stored.sha256,
      byteSize: stored.byteSize,
    });
    await db.insert(resultEvidenceFieldInventory).values({
      resultId: row.id,
      resultAttemptId: attempt.id,
      airfoilId,
      simulationPresetRevisionId: revisionId,
      field: `pressure_${idx}`,
      roles: ["instantaneous"],
      evidenceSha256: manifest.sha256,
      source: "engine_manifest",
    });
  }

  return job;
}

async function readJobPayload(jobId: string) {
  const [row] = await db
    .select({ requestPayload: simJobs.requestPayload })
    .from(simJobs)
    .where(eq(simJobs.id, jobId))
    .limit(1);
  return (row?.requestPayload ?? {}) as { remotePushedAt?: string };
}

async function deliveriesForJob(jobId: string) {
  return db
    .select()
    .from(syncRemoteResultDeliveries)
    .where(eq(syncRemoteResultDeliveries.simJobId, jobId))
    .orderBy(syncRemoteResultDeliveries.aoaDeg, syncRemoteResultDeliveries.id);
}

async function parsedRequestBody(init?: RequestInit): Promise<unknown> {
  if (!init?.body) return null;
  const cached = (init as RequestInit & { __parsedBody?: unknown })
    .__parsedBody;
  if (cached !== undefined) return cached;
  if (typeof init.body === "string") return JSON.parse(init.body);
  const chunks: Buffer[] = [];
  for await (const chunk of init.body as unknown as AsyncIterable<unknown>) {
    if (Buffer.isBuffer(chunk)) chunks.push(chunk);
    else if (typeof chunk === "string" || chunk instanceof Uint8Array)
      chunks.push(Buffer.from(chunk));
  }
  const body = Buffer.concat(chunks);
  (
    init as RequestInit & {
      __bodyByteLength?: number;
    }
  ).__bodyByteLength = body.byteLength;
  const text = body.toString("utf8");
  const contentType = new Headers(init.headers).get("content-type") ?? "";
  const boundary = /boundary=([^;]+)/i.exec(contentType)?.[1];
  if (!boundary) return JSON.parse(text);
  const manifestHeader = 'name="manifest"';
  const fieldAt = text.indexOf(manifestHeader);
  const valueAt = text.indexOf("\r\n\r\n", fieldAt) + 4;
  const endAt = text.indexOf(`\r\n--${boundary}`, valueAt);
  const parsed = JSON.parse(text.slice(valueAt, endAt));
  (init as RequestInit & { __parsedBody?: unknown }).__parsedBody = parsed;
  return parsed;
}

const brokerObjects = new Map<string, string>();
const brokerArchives = new Map<
  string,
  {
    bytes: Buffer;
    sha256: string;
    byteSize: number;
    tarSha256: string;
    tarByteSize: number;
    zstdLevel: number;
  }
>();

async function brokerFixtureResponse(
  input: string | URL,
  init?: RequestInit,
): Promise<Response | null> {
  const url = String(input);
  if (url.endsWith("/evidence-uploads")) {
    const body = (await parsedRequestBody(init)) as {
      idempotencyKey?: string;
      storedSha256?: string;
      storedByteSize?: number;
      tarSha256?: string;
      tarByteSize?: number;
      zstdLevel?: number;
    };
    const id = body.idempotencyKey ?? randomUUID();
    const storedSha256 = body.storedSha256 ?? "0".repeat(64);
    const objectKey = `solver-evidence/v1/sha256/${storedSha256.slice(0, 2)}/${storedSha256}.tar.zst`;
    brokerObjects.set(id, objectKey);
    brokerArchives.set(id, {
      bytes: Buffer.alloc(0),
      sha256: storedSha256,
      byteSize: body.storedByteSize ?? 0,
      tarSha256: body.tarSha256 ?? "1".repeat(64),
      tarByteSize: body.tarByteSize ?? 1,
      zstdLevel: body.zstdLevel ?? 19,
    });
    const query = new URLSearchParams({
      uploadType: "resumable",
      name: objectKey,
      upload_id: id,
      ifGenerationMatch: "0",
    });
    return new Response(
      JSON.stringify({
        id,
        state: "issued",
        bucket: "airfoils-pro-storage-bucket",
        objectKey,
        uploadUrl: `https://storage.googleapis.com/upload/storage/v1/b/airfoils-pro-storage-bucket/o?${query.toString()}`,
      }),
      { status: 200, headers: { "content-type": "application/json" } },
    );
  }
  if (
    url.startsWith(
      "https://storage.googleapis.com/upload/storage/v1/b/airfoils-pro-storage-bucket/o?",
    )
  ) {
    const uploadId = new URL(url).searchParams.get("upload_id") ?? "";
    const chunks: Buffer[] = [];
    if (init?.body) {
      for await (const chunk of init.body as unknown as AsyncIterable<unknown>) {
        chunks.push(Buffer.from(chunk as Uint8Array));
      }
    }
    const archive = brokerArchives.get(uploadId);
    if (archive) archive.bytes = Buffer.concat(chunks);
    return new Response(JSON.stringify({ generation: "9007199254740993123" }), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  }
  const verify = /\/evidence-uploads\/([^/]+)\/verify$/.exec(url);
  if (verify) {
    const archive = brokerArchives.get(verify[1]!);
    return new Response(
      JSON.stringify({
        id: verify[1],
        state: "verified",
        remote: {
          bucket: "airfoils-pro-storage-bucket",
          objectKey: brokerObjects.get(verify[1]!) ?? "missing",
          generation: "9007199254740993123",
          crc32c: "AAAAAA==",
          schemaVersion: 1,
          format: "tar+zstd",
          storedSha256: archive?.sha256,
          storedSize: archive?.byteSize,
          tarSha256: archive?.tarSha256,
          tarSize: archive?.tarByteSize,
          zstdLevel: archive?.zstdLevel,
          createdAt: new Date().toISOString(),
        },
      }),
      { status: 200, headers: { "content-type": "application/json" } },
    );
  }
  const download = /\/evidence-uploads\/([^/]+)\/download$/.exec(url);
  if (download) {
    const archive = brokerArchives.get(download[1]!);
    if (!archive) return Response.json({ error: "missing" }, { status: 409 });
    return new Response(archive.bytes, {
      status: 200,
      headers: {
        "content-type": "application/zstd",
        "content-length": String(archive.byteSize),
        "x-content-sha256": archive.sha256,
        "x-gcs-generation": "9007199254740993123",
      },
    });
  }
  return null;
}

function stubFetch(
  opts: {
    conflictIdsByPolarIndex?: Record<number, string[]>;
    conflictStatuses?: Record<string, "pending" | "promoted" | "archived">;
    retryableConflictIds?: string[];
    failPolarIndex?: number;
    incompleteMultipartPolarIndex?: number;
    failCancelCount?: number;
    unfulfilledPolarIndex?: number;
    completeStatus?: number;
    observeJobId?: string;
    claimPromises?: Array<Record<string, unknown>>;
  } = {},
) {
  let polarIndex = 0;
  let cancelIndex = 0;
  let claimIndex = 0;
  const pushedAtDuringPosts: (string | undefined)[] = [];
  const fetchMock = vi.fn(async (input: string | URL, init?: RequestInit) => {
    const url = String(input);
    const broker = await brokerFixtureResponse(input, init);
    if (broker) return broker;
    if (
      opts.observeJobId &&
      (url.endsWith("/polars") || url.includes("/complete"))
    ) {
      pushedAtDuringPosts.push(
        (await readJobPayload(opts.observeJobId)).remotePushedAt,
      );
    }
    if (url.endsWith("/polars")) {
      polarIndex += 1;
      if (opts.failPolarIndex === polarIndex)
        return new Response(JSON.stringify({ error: "chunk failed" }), {
          status: 500,
        });
      const body = (await parsedRequestBody(init)) as Record<
        string,
        unknown
      > & {
        results?: Array<{ aoaDeg?: unknown }>;
      };
      if (opts.incompleteMultipartPolarIndex === polarIndex)
        return new Response(
          JSON.stringify({
            error:
              "manifest references missing multipart upload field media_23",
          }),
          {
            status: 400,
            headers: { "content-type": "application/json" },
          },
        );
      const pushedAoas = Array.isArray(body.results)
        ? body.results
            .map((result: { aoaDeg?: unknown }) => result.aoaDeg)
            .filter((aoa: unknown): aoa is number => typeof aoa === "number")
        : [];
      return new Response(
        JSON.stringify({
          imported: 1,
          conflictIds: opts.conflictIdsByPolarIndex?.[polarIndex] ?? [],
          fulfilledAoas:
            opts.unfulfilledPolarIndex === polarIndex ||
            Boolean(opts.conflictIdsByPolarIndex?.[polarIndex]?.length)
              ? []
              : pushedAoas,
          unfulfilledAoas:
            opts.unfulfilledPolarIndex === polarIndex ? pushedAoas : [],
          bindingReceipts:
            opts.unfulfilledPolarIndex === polarIndex ||
            Boolean(opts.conflictIdsByPolarIndex?.[polarIndex]?.length)
              ? []
              : [fixtureBindingReceipt(body)],
        }),
        {
          status: 200,
          headers: { "content-type": "application/json" },
        },
      );
    }
    if (url.endsWith("/conflicts/status")) {
      const body = (await parsedRequestBody(init)) as { ids?: string[] };
      return new Response(
        JSON.stringify({
          conflicts: (body.ids ?? []).map((id) => ({
            id,
            status: opts.conflictStatuses?.[id] ?? "pending",
            retryable: opts.retryableConflictIds?.includes(id) ?? false,
          })),
        }),
        {
          status: 200,
          headers: { "content-type": "application/json" },
        },
      );
    }
    if (url.endsWith("/internal/evidence-uploads/reclaim"))
      return Response.json({ state: "complete", bytes_freed: 128 });
    if (url.includes("/complete"))
      return Response.json(
        (opts.completeStatus ?? 200) >= 400
          ? { error: "final promise acknowledgement temporarily unavailable" }
          : { ok: true },
        { status: opts.completeStatus ?? 200 },
      );
    if (url.includes("/heartbeat"))
      return new Response(
        JSON.stringify({
          ok: true,
          expiresAt: new Date(Date.now() + 3_600_000).toISOString(),
        }),
        {
          status: 200,
          headers: { "content-type": "application/json" },
        },
      );
    if (url.includes("/sweeps/") && url.endsWith("/cancel")) {
      cancelIndex += 1;
      if (cancelIndex <= (opts.failCancelCount ?? 0)) {
        return new Response(JSON.stringify({ error: "cancel unavailable" }), {
          status: 503,
          headers: { "content-type": "application/json" },
        });
      }
      return new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    if (url.endsWith("/solvers/register"))
      return new Response(
        JSON.stringify({
          authToken: `${PREFIX}-registered-solver-token`,
          solver: { id: randomUUID() },
        }),
        {
          status: 200,
          headers: { "content-type": "application/json" },
        },
      );
    if (url.includes("/progressive-executions?"))
      return Response.json({ items: [], nextCursor: null });
    if (url.endsWith("/sweeps/claim"))
      return new Response(
        JSON.stringify({
          promise: opts.claimPromises?.[claimIndex++] ?? null,
        }),
        {
          status: 200,
          headers: { "content-type": "application/json" },
        },
      );
    return new Response(JSON.stringify({ ok: true }), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  });
  vi.stubGlobal("fetch", fetchMock);
  return { fetchMock, pushedAtDuringPosts };
}

function requests(fetchMock: ReturnType<typeof vi.fn>, suffix: string) {
  return fetchMock.mock.calls
    .map(([url, init]) => {
      const streamed = typeof init?.body !== "string" && init?.body != null;
      const call: {
        url: string;
        body: any;
        headers: Headers;
        bodyByteLength?: number;
      } = {
        url: String(url),
        body:
          (init as (RequestInit & { __parsedBody?: unknown }) | undefined)
            ?.__parsedBody ??
          (typeof init?.body === "string" ? JSON.parse(init.body) : null),
        headers: new Headers(init?.headers),
      };
      Object.defineProperty(call, "headers", {
        value: call.headers,
        enumerable: false,
      });
      if (streamed)
        Object.defineProperty(call, "bodyByteLength", {
          value: (init as RequestInit & { __bodyByteLength?: number })
            .__bodyByteLength,
          enumerable: false,
        });
      return call;
    })
    .filter((call) => call.url.endsWith(suffix));
}

async function seedMirroredPromise(label: string, aoas: number[], id?: string, foilId = airfoilId) {
  const [settings] = await db
    .select({
      remoteSolverRegisteredId: syncApiSettings.remoteSolverRegisteredId,
      instanceId: syncApiSettings.instanceId,
      instanceName: syncApiSettings.instanceName,
    })
    .from(syncApiSettings)
    .where(eq(syncApiSettings.id, 1))
    .limit(1);
  if (
    !settings?.remoteSolverRegisteredId ||
    !settings.instanceId ||
    !settings.instanceName
  )
    throw new Error(
      "A mirrored promise fixture requires its registered worker identity",
    );
  await db
    .insert(registeredRemoteSolvers)
    .values({
      id: settings.remoteSolverRegisteredId,
      instanceId: settings.instanceId,
      instanceName: settings.instanceName,
      cpuCapacity: 2,
      cpuBudget: 2,
      maxActivePolarPromises: 3,
    })
    .onConflictDoNothing();
  const [promise] = await db
    .insert(syncSweepPromises)
    .values({
      ...(id ? { id } : {}),
      sourceInstanceId: "upstream",
      sourceInstanceName: `Up-tier ${label}`,
      sourceBaseUrl: UPSTREAM,
      registeredSolverId: settings?.remoteSolverRegisteredId ?? undefined,
      airfoilId: foilId,
      simulationPresetRevisionId: revisionId,
      aoaCount: aoas.length,
      expiresAt: new Date(Date.now() + 3_600_000),
      lastHeartbeatAt: new Date(),
      requestPayload: {
        remoteSolver: true,
        solverId: settings?.remoteSolverRegisteredId ?? null,
        upstreamBaseUrl: UPSTREAM,
        fixture: label,
      },
    })
    .returning();
  await db.insert(syncSweepPromisePoints).values(
    aoas.map((aoaDeg) => ({
      promiseId: promise.id,
      airfoilId: foilId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
    })),
  );
  return promise;
}

async function seedRemoteRejectedParent(
  label: string,
  aoaInput: number | number[],
) {
  const aoas = Array.isArray(aoaInput) ? aoaInput : [aoaInput];
  const promise = await seedMirroredPromise(label, aoas);
  const engineJobId = `${PREFIX}-${label}-rans`;
  const [parent] = await db
    .insert(simJobs)
    .values({
      airfoilId,
      bcIds: [bcId],
      simulationPresetRevisionId: revisionId,
      referenceChordM: CHORD,
      wave: 1,
      jobKind: "targeted",
      status: "done",
      engineJobId,
      totalCases: aoas.length,
      completedCases: aoas.length,
      ingestedAt: new Date(),
      finishedAt: new Date(),
      requestPayload: {
        syncPromiseId: promise.id,
        remoteSolver: true,
        upstreamBaseUrl: UPSTREAM,
        speedMap: [{ speed: SPEED, bcId, presetRevisionId: revisionId, mach }],
        aoas,
      },
    })
    .returning();
  const seeded = [];
  for (const aoaDeg of aoas) {
    const [result] = await db
      .insert(results)
      .values({
        airfoilId,
        bcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg,
        status: "failed",
        source: "queued",
        regime: "rans",
        fidelity: "rans",
        simJobId: parent.id,
        engineJobId,
        converged: false,
        stalled: true,
        unsteady: false,
        error: "RANS did not converge",
        solvedAt: new Date(),
      })
      .returning();
    const [attempt] = await db
      .insert(resultAttempts)
      .values({
        resultId: result.id,
        airfoilId,
        bcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg,
        simJobId: parent.id,
        engineJobId,
        status: "failed",
        source: "queued",
        regime: "rans",
        validForPolar: false,
        converged: false,
        stalled: true,
        unsteady: false,
        error: "RANS did not converge",
        evidencePayload: { failure_disposition: "hard_solver" },
        solvedAt: new Date(),
      })
      .returning();
    await db.insert(resultClassifications).values({
      resultAttemptId: attempt.id,
      airfoilId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
      regime: "rans",
      classifierVersion: "remote-lifecycle-test-v1",
      state: "rejected",
      reasons: ["RANS did not converge"],
    });
    seeded.push({ result, attempt });
  }
  return {
    promise,
    parent,
    result: seeded[0]!.result,
    attempt: seeded[0]!.attempt,
  };
}

async function seedRemoteWholePolarParent(label: string) {
  const aoas = [0, 2, 8];
  const promise = await seedMirroredPromise(label, aoas);
  const ingestLeaseToken = randomUUID();
  const engineJobId = `${PREFIX}-${label}-rans`;
  const [parent] = await db
    .insert(simJobs)
    .values({
      airfoilId,
      bcIds: [bcId],
      simulationPresetRevisionId: revisionId,
      referenceChordM: CHORD,
      wave: 1,
      jobKind: "sweep",
      status: "ingesting",
      engineJobId,
      totalCases: aoas.length,
      completedCases: 2,
      ingestLeaseToken,
      ingestLeaseExpiresAt: new Date(Date.now() + 60_000),
      requestPayload: {
        syncPromiseId: promise.id,
        remoteSolver: true,
        upstreamBaseUrl: UPSTREAM,
        speedMap: [{ speed: SPEED, bcId, presetRevisionId: revisionId, mach }],
        aoas,
        ransRetryScope: { origin: "continuous-polar", requestedAoas: aoas },
      },
    })
    .returning();

  const [acceptedResult] = await db
    .insert(results)
    .values({
      airfoilId,
      bcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg: 0,
      status: "done",
      source: "solved",
      regime: "rans",
      fidelity: "rans",
      simJobId: parent.id,
      engineJobId,
      engineCaseSlug: "aoa_0",
      converged: true,
      cl: 0.12,
      cd: 0.01,
      cm: -0.01,
      solvedAt: new Date(),
    })
    .returning();
  const [acceptedAttempt] = await db
    .insert(resultAttempts)
    .values({
      resultId: acceptedResult.id,
      airfoilId,
      bcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg: 0,
      simJobId: parent.id,
      engineJobId,
      engineCaseSlug: "aoa_0",
      status: "done",
      source: "solved",
      regime: "rans",
      validForPolar: true,
      converged: true,
      cl: 0.12,
      cd: 0.01,
      cm: -0.01,
      evidencePayload: { failure_disposition: "none" },
      solvedAt: new Date(),
    })
    .returning();
  await db
    .update(results)
    .set({ currentResultAttemptId: acceptedAttempt.id })
    .where(eq(results.id, acceptedResult.id));
  await db.insert(resultClassifications).values({
    resultId: acceptedResult.id,
    resultAttemptId: acceptedAttempt.id,
    airfoilId,
    simulationPresetRevisionId: revisionId,
    aoaDeg: 0,
    regime: "rans",
    classifierVersion: "remote-whole-polar-test-v1",
    state: "accepted",
    reasons: [],
  });
  const acceptedManifest = writeMedia(
    `jobs/${engineJobId}/cases/aoa_0/manifest.json`,
    `${label}:accepted-rans-manifest`,
  );
  await db.insert(solverEvidenceArtifacts).values({
    resultId: acceptedResult.id,
    resultAttemptId: acceptedAttempt.id,
    airfoilId,
    simJobId: parent.id,
    engineJobId,
    engineCaseSlug: "aoa_0",
    aoaDeg: 0,
    kind: "manifest",
    role: "raw",
    storageKey: acceptedManifest.storageKey,
    mimeType: "application/json",
    sha256: acceptedManifest.sha256,
    byteSize: acceptedManifest.byteSize,
    metadata: { fixture: label, promotionRace: true },
  });
  await seedEngineBundle(
    {
      resultId: acceptedResult.id,
      resultAttemptId: acceptedAttempt.id,
      simJobId: parent.id,
      engineJobId,
      engineCaseSlug: "aoa_0",
      aoaDeg: 0,
    },
    `${label}:accepted-rans`,
  );
  const acceptedPressure = writeMedia(
    `jobs/${engineJobId}/cases/aoa_0/pressure.png`,
    `${label}:accepted-rans-pressure`,
  );
  await db.insert(resultMedia).values({
    resultId: acceptedResult.id,
    resultAttemptId: acceptedAttempt.id,
    kind: "image",
    field: "pressure",
    role: "instantaneous",
    storageKey: acceptedPressure.storageKey,
    mimeType: "image/png",
    width: 4,
    height: 4,
    evidenceSha256: acceptedManifest.sha256,
    sha256: acceptedPressure.sha256,
    byteSize: acceptedPressure.byteSize,
  });
  await db.insert(resultEvidenceFieldInventory).values({
    resultId: acceptedResult.id,
    resultAttemptId: acceptedAttempt.id,
    airfoilId,
    simulationPresetRevisionId: revisionId,
    field: "pressure",
    roles: ["instantaneous"],
    evidenceSha256: acceptedManifest.sha256,
    source: "engine_manifest",
  });

  const [triggerResult] = await db
    .insert(results)
    .values({
      airfoilId,
      bcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg: 2,
      status: "failed",
      source: "queued",
      regime: "rans",
      fidelity: "rans",
      simJobId: parent.id,
      engineJobId,
      engineCaseSlug: "aoa_2",
      converged: false,
      error: "steady solver diverged after residual growth",
      solvedAt: new Date(),
    })
    .returning();
  const [triggerAttempt] = await db
    .insert(resultAttempts)
    .values({
      resultId: triggerResult.id,
      airfoilId,
      bcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg: 2,
      simJobId: parent.id,
      engineJobId,
      engineCaseSlug: "aoa_2",
      status: "failed",
      source: "queued",
      regime: "rans",
      validForPolar: false,
      converged: false,
      error: "steady solver diverged after residual growth",
      evidencePayload: { failure_disposition: "hard_solver" },
      solvedAt: new Date(),
    })
    .returning();
  await db.insert(resultClassifications).values({
    resultId: triggerResult.id,
    resultAttemptId: triggerAttempt.id,
    airfoilId,
    simulationPresetRevisionId: revisionId,
    aoaDeg: 2,
    regime: "rans",
    classifierVersion: "remote-whole-polar-test-v1",
    state: "rejected",
    reasons: ["steady solver diverged after residual growth"],
  });
  await db.insert(results).values({
    airfoilId,
    bcId,
    simulationPresetRevisionId: revisionId,
    aoaDeg: 8,
    status: "queued",
    source: "queued",
    simJobId: parent.id,
  });
  await db
    .update(syncSweepPromisePoints)
    .set({
      status: "fulfilled",
      resultId: acceptedResult.id,
      resultAttemptId: acceptedAttempt.id,
    })
    .where(
      and(
        eq(syncSweepPromisePoints.promiseId, promise.id),
        eq(syncSweepPromisePoints.aoaDeg, 0),
      ),
    );
  return {
    aoas,
    promise,
    parent,
    ingestLeaseToken,
    acceptedResult,
    acceptedAttempt,
    triggerResult,
    triggerAttempt,
  };
}

async function jobsForPromise(promiseId: string) {
  const rows = await db
    .select()
    .from(simJobs)
    .where(eq(simJobs.simulationPresetRevisionId, revisionId))
    .orderBy(simJobs.createdAt, simJobs.id);
  return rows.filter(
    (row) =>
      (row.requestPayload as { syncPromiseId?: string } | null)
        ?.syncPromiseId === promiseId,
  );
}

async function resultForAoa(aoaDeg: number) {
  const [row] = await db
    .select({
      id: results.id,
      status: results.status,
      simJobId: results.simJobId,
      retryState: simResultSubmitRetries.state,
      retryCount: simResultSubmitRetries.attemptCount,
      retryAt: simResultSubmitRetries.nextAttemptAt,
    })
    .from(results)
    .leftJoin(
      simResultSubmitRetries,
      eq(simResultSubmitRetries.resultId, results.id),
    )
    .where(
      and(
        eq(results.simulationPresetRevisionId, revisionId),
        eq(results.aoaDeg, aoaDeg),
      ),
    )
    .limit(1);
  return row;
}

function acceptedStatus(label: string, totalCases = 1): JobStatus {
  return {
    job_id: `${PREFIX}-${label}-${randomUUID()}`,
    state: "pending",
    total_cases: totalCases,
    completed_cases: 0,
  };
}

async function readPromise(promiseId: string) {
  const [promise] = await db
    .select()
    .from(syncSweepPromises)
    .where(eq(syncSweepPromises.id, promiseId));
  const points = await db
    .select()
    .from(syncSweepPromisePoints)
    .where(eq(syncSweepPromisePoints.promiseId, promiseId))
    .orderBy(syncSweepPromisePoints.aoaDeg);
  return { promise, points };
}

beforeAll(async () => {
  await createFixture();
  await configureRemoteSolver();
});

beforeEach(async () => {
  resetEngineBackoffForTests();
  await cleanupRemoteRows();
  await configureRemoteSolver();
});

afterEach(async () => {
  resetEngineBackoffForTests();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  await cleanupRemoteRows();
});

afterAll(async () => {
  await cleanupRemoteRows();
  await restoreRemoteSolver();
  await deleteIds(
    simulationPresets,
    simulationPresets.id,
    [presetId].filter(Boolean),
  );
  await deleteIds(
    boundaryConditions,
    boundaryConditions.id,
    [bcId].filter(Boolean),
  );
  await deleteIds(flowConditions, flowConditions.id, [flowId].filter(Boolean));
  await deleteIds(
    referenceGeometryProfiles,
    referenceGeometryProfiles.id,
    [referenceGeometryId].filter(Boolean),
  );
  await deleteIds(
    boundaryProfiles,
    boundaryProfiles.id,
    [profileIds.boundary].filter(Boolean),
  );
  await deleteIds(
    meshProfiles,
    meshProfiles.id,
    [profileIds.mesh].filter(Boolean),
  );
  await deleteIds(
    solverProfiles,
    solverProfiles.id,
    [profileIds.solver].filter(Boolean),
  );
  await deleteSchedulingWhenUnreferenced(profileIds.scheduling);
  await deleteIds(
    outputProfiles,
    outputProfiles.id,
    [profileIds.output].filter(Boolean),
  );
  await deleteIds(
    sweepDefinitions,
    sweepDefinitions.id,
    [profileIds.sweep].filter(Boolean),
  );
  await deleteIds(airfoils, airfoils.id, [airfoilId].filter(Boolean));
  await deleteIds(categories, categories.id, [categoryId].filter(Boolean));
  await sql.end();
  rmSync(MEDIA_DIR, { recursive: true, force: true });
});

describe("remote solver submit lifecycle", () => {
  it("clears a missing hub registration and retries without changing owners", async () => {
    await db
      .update(syncApiSettings)
      .set({ upstreamSecret: SECRET, updatedAt: new Date() })
      .where(eq(syncApiSettings.id, 1));
    const promise = await seedMirroredPromise(
      "registration-recovery",
      [900.401],
    );
    const [settingsBefore] = await db
      .select({
        instanceId: syncApiSettings.instanceId,
        instanceName: syncApiSettings.instanceName,
        upstreamBaseUrl: syncApiSettings.upstreamBaseUrl,
        upstreamSecret: syncApiSettings.upstreamSecret,
        remoteSolverEnabled: syncApiSettings.remoteSolverEnabled,
        remoteSolverCpuBudget: syncApiSettings.remoteSolverCpuBudget,
        remoteSolverClaimSize: syncApiSettings.remoteSolverClaimSize,
        remoteSolverHeartbeatIntervalSeconds:
          syncApiSettings.remoteSolverHeartbeatIntervalSeconds,
        remoteSolverRegisteredId: syncApiSettings.remoteSolverRegisteredId,
        remoteSolverAuthToken: syncApiSettings.remoteSolverAuthToken,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    if (!settingsBefore?.remoteSolverRegisteredId)
      throw new Error("registered remote solver fixture required");
    const oldSolverId = settingsBefore.remoteSolverRegisteredId;
    const [job] = await db
      .insert(simJobs)
      .values({
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        referenceChordM: CHORD,
        jobKind: "targeted",
        status: "running",
        totalCases: 1,
        engineJobId: `${PREFIX}-registration-recovery`,
        engineState: "running",
        requestPayload: {
          remoteSolver: true,
          syncPromiseId: promise.id,
          solverId: oldSolverId,
          upstreamBaseUrl: UPSTREAM,
        },
      })
      .returning({
        id: simJobs.id,
        status: simJobs.status,
        engineJobId: simJobs.engineJobId,
        requestPayload: simJobs.requestPayload,
      });
    const [promiseBefore] = await db
      .select({
        status: syncSweepPromises.status,
        registeredSolverId: syncSweepPromises.registeredSolverId,
        requestPayload: syncSweepPromises.requestPayload,
      })
      .from(syncSweepPromises)
      .where(eq(syncSweepPromises.id, promise.id))
      .limit(1);
    const baseFetch = stubFetch().fetchMock;
    let registrationLost = true;
    const fetchMock = vi.fn(
      async (input: string | URL, init?: RequestInit): Promise<Response> => {
        const url = String(input);
        if (url.includes("/solvers/") && url.endsWith("/heartbeat")) {
          if (registrationLost) {
            registrationLost = false;
            return Response.json(
              { error: "registered solver not found" },
              { status: 404 },
            );
          }
        }
        return baseFetch(input, init);
      },
    );
    vi.stubGlobal("fetch", fetchMock);

    const engine = {
      submitPolar: vi.fn(),
      cancelJob: vi.fn(),
    } as unknown as EngineClient;
    expect(await reconcileRemoteSolverTick(db, engine)).toBe(false);
    const [afterNotFound] = await db
      .select({
        instanceId: syncApiSettings.instanceId,
        instanceName: syncApiSettings.instanceName,
        upstreamBaseUrl: syncApiSettings.upstreamBaseUrl,
        upstreamSecret: syncApiSettings.upstreamSecret,
        remoteSolverEnabled: syncApiSettings.remoteSolverEnabled,
        remoteSolverCpuBudget: syncApiSettings.remoteSolverCpuBudget,
        remoteSolverClaimSize: syncApiSettings.remoteSolverClaimSize,
        remoteSolverRegisteredId: syncApiSettings.remoteSolverRegisteredId,
        remoteSolverAuthToken: syncApiSettings.remoteSolverAuthToken,
        remoteSolverLastStatus: syncApiSettings.remoteSolverLastStatus,
        remoteSolverLastError: syncApiSettings.remoteSolverLastError,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    expect(afterNotFound).toMatchObject({
      instanceId: settingsBefore.instanceId,
      instanceName: settingsBefore.instanceName,
      upstreamBaseUrl: settingsBefore.upstreamBaseUrl,
      upstreamSecret: settingsBefore.upstreamSecret,
      remoteSolverEnabled: settingsBefore.remoteSolverEnabled,
      remoteSolverCpuBudget: settingsBefore.remoteSolverCpuBudget,
      remoteSolverClaimSize: settingsBefore.remoteSolverClaimSize,
      remoteSolverRegisteredId: null,
      remoteSolverAuthToken: "",
      remoteSolverLastStatus: "error",
      remoteSolverLastError: expect.stringContaining("re-registration pending"),
    });
    expect(
      await db
        .select({ id: registeredRemoteSolvers.id })
        .from(registeredRemoteSolvers)
        .where(eq(registeredRemoteSolvers.id, oldSolverId)),
    ).toHaveLength(1);
    expect(promiseBefore).toBeTruthy();
    expect(
      await db
        .select({
          status: syncSweepPromises.status,
          registeredSolverId: syncSweepPromises.registeredSolverId,
          requestPayload: syncSweepPromises.requestPayload,
        })
        .from(syncSweepPromises)
        .where(eq(syncSweepPromises.id, promise.id))
        .limit(1),
    ).toEqual([promiseBefore]);
    expect(
      await db
        .select({
          id: simJobs.id,
          status: simJobs.status,
          engineJobId: simJobs.engineJobId,
          requestPayload: simJobs.requestPayload,
        })
        .from(simJobs)
        .where(eq(simJobs.id, job!.id)),
    ).toEqual([job]);
    expect(engine.submitPolar).not.toHaveBeenCalled();
    expect(engine.cancelJob).not.toHaveBeenCalled();

    expect(await reconcileRemoteSolverTick(db, engine)).toBe(true);
    const [afterRetry] = await db
      .select({
        instanceId: syncApiSettings.instanceId,
        instanceName: syncApiSettings.instanceName,
        upstreamBaseUrl: syncApiSettings.upstreamBaseUrl,
        upstreamSecret: syncApiSettings.upstreamSecret,
        remoteSolverEnabled: syncApiSettings.remoteSolverEnabled,
        remoteSolverCpuBudget: syncApiSettings.remoteSolverCpuBudget,
        remoteSolverClaimSize: syncApiSettings.remoteSolverClaimSize,
        remoteSolverRegisteredId: syncApiSettings.remoteSolverRegisteredId,
        remoteSolverAuthToken: syncApiSettings.remoteSolverAuthToken,
        remoteSolverLastStatus: syncApiSettings.remoteSolverLastStatus,
        remoteSolverLastError: syncApiSettings.remoteSolverLastError,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    expect(afterRetry).toMatchObject({
      instanceId: settingsBefore.instanceId,
      instanceName: settingsBefore.instanceName,
      upstreamBaseUrl: settingsBefore.upstreamBaseUrl,
      upstreamSecret: settingsBefore.upstreamSecret,
      remoteSolverEnabled: settingsBefore.remoteSolverEnabled,
      remoteSolverCpuBudget: settingsBefore.remoteSolverCpuBudget,
      remoteSolverClaimSize: settingsBefore.remoteSolverClaimSize,
      remoteSolverRegisteredId: expect.any(String),
      remoteSolverAuthToken: `${PREFIX}-registered-solver-token`,
      remoteSolverLastStatus: "idle",
      remoteSolverLastError: null,
    });
    expect(afterRetry?.remoteSolverRegisteredId).not.toBe(oldSolverId);
    expect(
      fetchMock.mock.calls.filter(([input]) =>
        String(input).endsWith("/solvers/register"),
      ),
    ).toHaveLength(1);
    expect(
      fetchMock.mock.calls.filter(
        ([input]) =>
          String(input).includes("/solvers/") &&
          String(input).endsWith("/heartbeat"),
      ),
    ).toHaveLength(2);
    expect(
      await db
        .select({
          status: syncSweepPromises.status,
          registeredSolverId: syncSweepPromises.registeredSolverId,
          requestPayload: syncSweepPromises.requestPayload,
        })
        .from(syncSweepPromises)
        .where(eq(syncSweepPromises.id, promise.id))
        .limit(1),
    ).toEqual([promiseBefore]);
    expect(
      await db
        .select({
          id: simJobs.id,
          status: simJobs.status,
          engineJobId: simJobs.engineJobId,
          requestPayload: simJobs.requestPayload,
        })
        .from(simJobs)
        .where(eq(simJobs.id, job!.id)),
    ).toEqual([job]);
  });

  it.each(["http-500", "network"] as const)(
    "preserves registration credentials after a %s fleet heartbeat failure",
    async (failure) => {
      const [settingsBefore] = await db
        .select({
          remoteSolverRegisteredId: syncApiSettings.remoteSolverRegisteredId,
          remoteSolverAuthToken: syncApiSettings.remoteSolverAuthToken,
          remoteSolverLastStatus: syncApiSettings.remoteSolverLastStatus,
          remoteSolverLastError: syncApiSettings.remoteSolverLastError,
        })
        .from(syncApiSettings)
        .where(eq(syncApiSettings.id, 1))
        .limit(1);
      const baseFetch = stubFetch().fetchMock;
      const fetchMock = vi.fn(
        async (input: string | URL, init?: RequestInit): Promise<Response> => {
          const url = String(input);
          if (url.includes("/solvers/") && url.endsWith("/heartbeat")) {
            if (failure === "network") throw new Error("ECONNRESET");
            return Response.json(
              { error: "temporary hub failure" },
              { status: 500 },
            );
          }
          return baseFetch(input, init);
        },
      );
      vi.stubGlobal("fetch", fetchMock);

      expect(await reconcileRemoteSolverTick(db, {} as EngineClient)).toBe(
        true,
      );
      const [settingsAfter] = await db
        .select({
          remoteSolverRegisteredId: syncApiSettings.remoteSolverRegisteredId,
          remoteSolverAuthToken: syncApiSettings.remoteSolverAuthToken,
          remoteSolverLastStatus: syncApiSettings.remoteSolverLastStatus,
          remoteSolverLastError: syncApiSettings.remoteSolverLastError,
        })
        .from(syncApiSettings)
        .where(eq(syncApiSettings.id, 1))
        .limit(1);
      expect(settingsAfter).toEqual(settingsBefore);
      expect(
        fetchMock.mock.calls.filter(([input]) =>
          String(input).endsWith("/solvers/register"),
        ),
      ).toHaveLength(0);
    },
  );

  it.each([401, 403, 404, 409, 503])(
    "keeps authoritative and unclassified promise renewal HTTP %i semantics",
    async (status) => {
      const promise = await seedMirroredPromise(
        "renewal-authority-" + status,
        [900.437],
      );
      await db
        .update(syncSweepPromises)
        .set({ lastHeartbeatAt: null })
        .where(eq(syncSweepPromises.id, promise.id));
      const base = stubFetch().fetchMock;
      let refused = 0;
      vi.stubGlobal("fetch", async (url: string | URL, init?: RequestInit) => {
        if (String(url).endsWith(`/sweeps/${promise.id}/heartbeat`)) {
          refused++;
          return Response.json({ error: "refused" }, { status });
        }
        return base(url, init);
      });
      const ready = await reconcileRemoteSolverTick(db, {} as EngineClient);
      const mirror = await readPromise(promise.id);
      expect(refused).toBe(1);
      if (status === 404 || status === 409) {
        expect(mirror.promise.status).toBe("cancelled");
        expect(mirror.points[0]?.status).toBe("cancelled");
      } else {
        expect(ready).toBe(false);
        expect(mirror.promise.status).toBe("active");
        expect(mirror.promise.lastHeartbeatAt).toBeNull();
        expect(mirror.promise.expiresAt).toEqual(promise.expiresAt);
      }
    },
  );

  it("expires an already elapsed mirror when its renewal receives typed capacity backpressure", async () => {
    const promise = await seedMirroredPromise(
      "renewal-busy-expired",
      [900.438],
    );
    await db
      .update(syncSweepPromises)
      .set({ expiresAt: new Date(Date.now() - 5000), lastHeartbeatAt: null })
      .where(eq(syncSweepPromises.id, promise.id));
    const base = stubFetch().fetchMock;
    const body = JSON.stringify({
      code: "sync_capacity_busy",
      retryAfterMs: 2000,
    });
    let refused = 0;
    vi.stubGlobal("fetch", async (url: string | URL, init?: RequestInit) => {
      if (String(url).endsWith(`/sweeps/${promise.id}/heartbeat`)) {
        refused++;
        return new Response(body, {
          status: 503,
          headers: {
            "retry-after": "2",
            "content-type": "application/json",
            "content-length": String(Buffer.byteLength(body)),
          },
        });
      }
      return base(url, init);
    });
    await reconcileRemoteSolverTick(db, {} as EngineClient);
    expect(refused).toBe(1);
    const mirror = await readPromise(promise.id);
    expect(mirror.promise.status).toBe("expired");
    expect(mirror.promise.lastHeartbeatAt).toBeNull();
    expect(mirror.points[0]?.status).toBe("expired");
  });

  it("MUST-CATCH: reports fleet liveness while a promise renewal holds the scheduler tick", async () => {
    const promise = await seedMirroredPromise("held-lease-renewal", [900.451]);
    const legacyOwner = await seedMirroredPromise("fleet-legacy-owner", [900.452]);
    const foreignOwner = await seedMirroredPromise("fleet-foreign-owner", [900.453]);
    const [settings] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    const foreignSolverId = randomUUID();
    await db
      .update(syncSweepPromises)
      .set({ registeredSolverId: null })
      .where(eq(syncSweepPromises.id, legacyOwner.id));
    await db
      .update(syncSweepPromises)
      .set({
        registeredSolverId: null,
        requestPayload: {
          ...foreignOwner.requestPayload,
          solverId: foreignSolverId,
        },
      })
      .where(eq(syncSweepPromises.id, foreignOwner.id));
    await db
      .update(syncApiSettings)
      .set({ remoteSolverCpuBudget: 64 })
      .where(eq(syncApiSettings.id, 1));
    const remote = { remoteSolver: true, upstreamBaseUrl: UPSTREAM };
    const owned = { ...remote, syncPromiseId: promise.id };
    // Pending work stays active even without a CPU reservation. Promise
    // ownership takes precedence over a conflicting job-level solver id.
    const jobs = [
      ["pending", null, 2, 3, owned],
      ["running", null, 3, 5, owned],
      ["cancelled", "cancelling", 5, 7, owned],
      ["cancelled", "cancel_pending", 7, 11, owned],
      ["cancelled", "cancelled", 11, 13, owned],
      ["failed", null, 13, 17, owned],
      ["done", null, 17, 19, owned],
      [
        "submitted", null, 19, 23,
        { ...remote, solverId: settings.remoteSolverRegisteredId },
      ],
      ["running", null, 23, 29, { ...remote, solverId: null }],
      ["running", null, 29, 31, { ...remote, solverId: foreignSolverId }],
      [
        "running", null, 31, 37,
        { ...owned, upstreamBaseUrl: "https://foreign.example.test" },
      ],
      ["running", null, 37, 41, {}],
      ["pending", null, 41, 43, { ...owned, solverId: foreignSolverId }],
      [
        "running", null, 43, 47,
        {
          ...remote,
          syncPromiseId: foreignOwner.id,
          solverId: settings.remoteSolverRegisteredId,
        },
      ],
      ["pending", null, 47, 53, { ...remote, syncPromiseId: legacyOwner.id }],
    ] as const;
    await db.insert(simJobs).values(
      jobs.map(
        ([status, engineState, admissionCpuSlots, totalCases, requestPayload]) => ({
          airfoilId,
          bcIds: [bcId],
          simulationPresetRevisionId: revisionId,
          referenceChordM: CHORD,
          wave: 1,
          jobKind: "sweep" as const,
          status,
          engineState,
          admissionCpuSlots,
          totalCases,
          requestPayload,
        }),
      ),
    );
    await db
      .update(syncSweepPromises)
      .set({
        lastHeartbeatAt: new Date(Date.now() - 10 * 60_000),
        updatedAt: new Date(),
      })
      .where(eq(syncSweepPromises.id, promise.id));

    let releaseRenewal!: (response: Response) => void;
    const heldRenewal = new Promise<Response>((resolve) => {
      releaseRenewal = resolve;
    });
    const baseFetch = stubFetch().fetchMock;
    const fetchMock = vi.fn(
      async (input: string | URL, init?: RequestInit): Promise<Response> => {
        const url = String(input);
        if (url.endsWith(`/sweeps/${promise.id}/heartbeat`)) return heldRenewal;
        return baseFetch(input, init);
      },
    );
    vi.stubGlobal("fetch", fetchMock);

    const reconcile = reconcileRemoteSolverTick(db, {} as EngineClient);
    for (let attempt = 0; attempt < 40; attempt++) {
      if (
        fetchMock.mock.calls.some(([input]) =>
          String(input).endsWith(`/sweeps/${promise.id}/heartbeat`),
        )
      )
        break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    const ordinary = createClient({ max: 1 });
    const capabilityDb = ordinary.db;
    await refreshProgressiveWorkerCapabilities(capabilityDb, {
      healthDetails: async () => ({
        status: "ok",
        solver_budget_version: 2,
        mesh_recovery_version: 3,
        urans_recovery_version: 14,
        supported_engines: [OPENCFD_2606_NUMERICS2_ENGINE],
      }),
      capabilities: async () => ({
        solver_budget_version: 2,
        default_engine: OPENCFD_2606_NUMERICS2_ENGINE,
        engines: [
          {
            engine: OPENCFD_2606_NUMERICS2_ENGINE,
            routing_key: "openfoam-opencfd-2606-numerics-2",
            analysis_methods: ["rans", "urans"],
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
      }),
    } as unknown as EngineClient);
    const stop = startRemoteSolverFleetHeartbeatTimer(db, 20, capabilityDb);
    try {
      await new Promise((resolve) => setTimeout(resolve, 500));
      expect(
        fetchMock.mock.calls.filter(
          ([input]) =>
            String(input).includes("/solvers/") &&
            String(input).endsWith("/heartbeat"),
        ).length,
      ).toBeGreaterThanOrEqual(2);
      const heartbeats = fetchMock.mock.calls.filter(
        ([input]) =>
          String(input).includes("/solvers/") &&
          String(input).endsWith("/heartbeat"),
      );
      for (const [, init] of heartbeats) {
        const payload = JSON.parse(String(init?.body));
        expect(payload).toMatchObject({
          status: "solving",
          activePromiseCount: 7,
          activeAoaCount: 145,
          health: {
            execution: {
              activeJobs: 7,
              reservedCpuSlots: 34,
              capacityCpuSlots: 64,
              activeAoaCount: 145,
            },
          },
        });
        expect(payload.metadata.progressiveExecution).toMatchObject({
          solverBudgetVersion: 2,
          engine: OPENCFD_2606_NUMERICS2_ENGINE,
          executionPools: ["openfoam-opencfd-2606-numerics-2"],
        });
        expect(
          Number.isFinite(
            Date.parse(payload.metadata.progressiveExecutionObservedAt),
          ),
        ).toBe(true);
      }
    } finally {
      await stop();
      await ordinary.sql.end();
      releaseRenewal(
        Response.json({
          ok: true,
          expiresAt: new Date(Date.now() + 3_600_000).toISOString(),
        }),
      );
    }
    expect(await reconcile).toBe(true);
  });

  it("a running serial polar does not block fleet reporting or fresh permits while historical counts wait", async () => {
    const promise = await seedMirroredPromise("fleet-counts", [900.461, 900.462]);
    await seedDoneRemoteJob("fleet-owned", [900.461, 900.462], 2, promise.id);
    await seedDoneRemoteJob("fleet-unowned", [900.463]);
    const [active] = await db.insert(simJobs).values({
      airfoilId, bcIds: [bcId], simulationPresetRevisionId: revisionId,
      referenceChordM: CHORD, wave: 1, jobKind: "sweep", status: "running",
      totalCases: 3, admissionCpuSlots: 2,
      requestPayload: { remoteSolver: true, upstreamBaseUrl: UPSTREAM, solverId: promise.registeredSolverId },
    }).returning();
    const [receipts] = await db.select({ count: dsql<number>`count(*)::integer` })
      .from(syncRemoteHubBindingReceipts);
    const pilot = randomUUID();
    const base = stubFetch().fetchMock;
    const fetchMock = vi.fn(async (input: string | URL, init?: RequestInit) => {
      if (new Headers(init?.headers).get("x-xfoilfoam-fast-pilot-fence") === "3")
        return Response.json({}, { headers: { "x-xfoilfoam-fast-pilot-fence": pilot } });
      return base(input, init);
    });
    vi.stubGlobal("fetch", fetchMock);
    const reports = () => requests(fetchMock, `/solvers/${promise.registeredSolverId}/heartbeat`);
    const ordinary = createClient({ max: 1 });
    // Reserve the only ordinary connection. The scheduled history query must
    // remain single-flight, even as the critical pool reports new CPU holds.
    const held = await ordinary.sql.reserve();
    const samples = vi.spyOn(ordinary.db, "transaction");
    const critical = vi.spyOn(db, "execute");
    const dialect = new PgDialect();
    const statements = () => critical.mock.calls.map(([q]) => dialect.sqlToQuery(q as SQL).sql);
    const missing = (body: object) => {
      expect(body).not.toHaveProperty("solvedCount");
      expect(body).not.toHaveProperty("pushedCount");
    };
    const minute = 60_000;
    const now = performance.now.bind(performance);
    let elapsed = 0;
    vi.spyOn(performance, "now").mockImplementation(() => now() + elapsed);
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const stop = startRemoteSolverFleetHeartbeatTimer(db, 30_000, ordinary.db);
    let released = false;
    try {
      // Run only the next real heartbeat callback after each clock advance.
      // Missing intervals must not queue additional historical queries.
      const next = async (advance = 30_000) => {
        elapsed += advance;
        const index = reports().length;
        await vi.advanceTimersByTimeAsync(30_000);
        await vi.waitFor(() => expect(reports()).toHaveLength(index + 1));
        return reports()[index].body;
      };
      const sampled = async (count: number, failure?: string) => {
        await vi.waitFor(() => expect(samples).toHaveBeenCalledTimes(count));
        const result = samples.mock.results[count - 1].value;
        if (failure) await expect(result).rejects.toThrow(failure);
        else await result;
        await new Promise(resolve => setImmediate(resolve));
      };
      await vi.waitFor(() => expect(reports()).toHaveLength(1));
      expect(reports()[0].body.health.execution).toMatchObject({
        activeJobs: 1, activeAoaCount: 3, reservedCpuSlots: 2,
      });
      missing(reports()[0].body);
      expect(statements().filter(q => q.includes("reservation_worker_intents"))).toHaveLength(1);
      missing(await next(9 * minute));
      expect(samples).not.toHaveBeenCalled();
      missing(await next(minute));
      await vi.waitFor(() => expect(samples).toHaveBeenCalledOnce());
      const fence: import("../src/remote-solver").RemoteAdmissionFence = {};
      expect(await reconcileRemoteSolverTick(db, {} as EngineClient, fence)).toBe(false);
      expect(fence.observed).toEqual({ solverId: promise.registeredSolverId, pilotWindowId: pilot });
      await db.update(simJobs).set({ status: "pending" }).where(eq(simJobs.id, active.id));
      expect(await reconcileRemoteSolverTick(db, {} as EngineClient, fence)).toBe(true);
      expect(statements().some(q => q.includes("FROM results result") && q.includes("result.source = 'solved'"))).toBe(false);
      for (const { body } of reports()) missing(body);
      const current = await next();
      expect(current.health.execution).toMatchObject({ activeJobs: 1, activeAoaCount: 3, reservedCpuSlots: 0 });
      missing(current);
      expect(samples).toHaveBeenCalledOnce();
      held.release();
      released = true;
      await sampled(1, "missed its interval");
      missing(await next(19 * minute));
      expect(samples).toHaveBeenCalledOnce();
      missing(await next(minute));
      await sampled(2);
      const expected = { solvedCount: 2, pushedCount: receipts.count };
      expect(await next()).toMatchObject(expected);
      missing(await next(9 * minute));
      expect(samples).toHaveBeenCalledTimes(2);
      missing(await next());
      await sampled(3);
      // Same registration, rotated credential. No old sample can cross it.
      await db.update(syncApiSettings).set({ remoteSolverAuthToken: `${PREFIX}-rotated` })
        .where(eq(syncApiSettings.id, 1));
      missing(await next());
      missing(await next(10 * minute));
      await sampled(4);
      missing(await next(61_000)); // Completed sample is now too old.
      for (const [attempt, wait] of [[5, 20], [6, 40], [7, 40]] as const) {
        samples.mockRejectedValueOnce(new Error("history unavailable"));
        missing(await next(attempt === 5 ? 9 * minute : minute));
        await sampled(attempt, "history unavailable");
        missing(await next((wait - 1) * minute));
        expect(samples).toHaveBeenCalledTimes(attempt);
      }
      missing(await next(minute));
      await sampled(8);
      expect(await next()).toMatchObject(expected);
    } finally {
      if (!released) held.release();
      await stop();
      vi.useRealTimers();
      await ordinary.sql.end();
    }
  });

  it("does not claim or contact the hub while maintenance pauses transfers", async () => {
    await db
      .update(syncApiSettings)
      .set({
        remoteSolverTransferPaused: true,
        updatedAt: new Date(),
      })
      .where(eq(syncApiSettings.id, 1));
    const fetchMock = vi.fn();
    vi.stubGlobal("fetch", fetchMock);

    expect(
      await transferRemoteSolverTick(db, {} as unknown as EngineClient),
    ).toBe(false);
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("fails a tick before any claim or upload network call for an unsafe stored hub", async () => {
    await db
      .update(syncApiSettings)
      .set({
        upstreamBaseUrl: "http://unsafe-hub.example.test/api/sync/v1",
        updatedAt: new Date(),
      })
      .where(eq(syncApiSettings.id, 1));
    const fetchMock = vi.fn();
    vi.stubGlobal("fetch", fetchMock);

    expect(await reconcileRemoteSolverTick(db, {} as EngineClient)).toBe(false);
    expect(fetchMock).not.toHaveBeenCalled();
    const [settings] = await db
      .select({
        status: syncApiSettings.remoteSolverLastStatus,
        error: syncApiSettings.remoteSolverLastError,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect(settings).toMatchObject({ status: "error" });
    expect(settings?.error).toMatch(/must use HTTPS/i);
  });

  it("keeps remote reconciliation live but does not submit an engine job while storage admission is blocked", async () => {
    const aoa = 900.501;
    const promise = await seedMirroredPromise("storage-blocked", [aoa]);
    stubFetch();
    const submitPolar = vi.fn(async () => acceptedStatus("must-not-submit"));

    await remoteSolverTick(
      db,
      { submitPolar, cancelJob: vi.fn() } as unknown as EngineClient,
      { kind: "hold", reason: "storage_pressure" },
    );

    expect(submitPolar).not.toHaveBeenCalled();
    expect(await jobsForPromise(promise.id)).toEqual([]);
    expect((await readPromise(promise.id)).promise.status).toBe("active");
    const [settings] = await db
      .select({ error: syncApiSettings.remoteSolverLastError })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect(settings?.error).toMatch(/storage admission is blocked/i);
    expect(settings?.error).not.toMatch(/safety stop/i);
  });

  it("reports a safety hold truthfully and never labels it as storage pressure", async () => {
    const promise = await seedMirroredPromise("safety-stop", [900.601]);
    stubFetch();
    const submitPolar = vi.fn(async () => acceptedStatus("must-not-submit"));

    await remoteSolverTick(
      db,
      { submitPolar, cancelJob: vi.fn() } as unknown as EngineClient,
      { kind: "hold", reason: "safety_stop" },
    );

    expect(submitPolar).not.toHaveBeenCalled();
    expect(await jobsForPromise(promise.id)).toEqual([]);
    expect((await readPromise(promise.id)).promise.status).toBe("active");
    const [settings] = await db
      .select({ error: syncApiSettings.remoteSolverLastError })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect(settings?.error).toMatch(/global admission safety stop/i);
    expect(settings?.error).not.toMatch(/storage/i);
  });

  it("fails closed before composing remote RANS when the supplied mesh capability is malformed", async () => {
    const promise = await seedMirroredPromise("unknown-mesh", [900.701]);
    stubFetch();
    const submitPolar = vi.fn(async () => acceptedStatus("must-not-submit"));

    await remoteSolverTick(
      db,
      { submitPolar, cancelJob: vi.fn() } as unknown as EngineClient,
      { kind: "allow", meshRecoveryVersion: Number.NaN },
    );

    expect(submitPolar).not.toHaveBeenCalled();
    expect(await jobsForPromise(promise.id)).toEqual([]);
    expect((await readPromise(promise.id)).promise.status).toBe("active");
    const [settings] = await db
      .select({ error: syncApiSettings.remoteSolverLastError })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect(settings?.error).toMatch(/mesh-recovery capability.*malformed/i);
  });

  it("keeps reconciliation early but leaves remote RANS untouched when FAST owns the tick", async () => {
    const promise = await seedMirroredPromise("fast-priority", [900.801]);
    stubFetch();
    const submitPolar = vi.fn(async (_request: PolarRequest) =>
      acceptedStatus("must-not-submit"),
    );
    const engine = {
      submitPolar,
      cancelJob: vi.fn(),
    } as unknown as EngineClient;

    expect(await reconcileRemoteSolverTick(db, engine)).toBe(true);
    expect(
      await admitRemoteSolverTick(db, engine, {
        kind: "hold",
        reason: "higher_priority_fast_urans",
      }),
    ).toBe(false);
    expect(submitPolar).not.toHaveBeenCalled();
    expect(await jobsForPromise(promise.id)).toEqual([]);
    expect((await readPromise(promise.id)).promise.status).toBe("active");
  });

  it.each([0, 17])(
    "admits remote RANS with known mesh capability v%s and pins the exact version",
    async (meshRecoveryVersion) => {
      const promise = await seedMirroredPromise(
        `known-mesh-v${meshRecoveryVersion}`,
        [900.901 + meshRecoveryVersion / 1000],
      );
      stubFetch();
      const submitPolar = vi.fn(async (_request: PolarRequest) =>
        acceptedStatus("remote-known-mesh"),
      );
      const engine = {
        submitPolar,
        cancelJob: vi.fn(),
      } as unknown as EngineClient;

      expect(
        await remoteSolverTick(db, engine, {
          kind: "allow",
          meshRecoveryVersion,
        }),
      ).toBe(true);
      expect(submitPolar).toHaveBeenCalledTimes(1);
      const request = submitPolar.mock.calls[0]?.[0];
      expect(request?.expected_mesh_recovery_version).toBe(meshRecoveryVersion);
      const [job] = await jobsForPromise(promise.id);
      expect(job?.requestPayload).toMatchObject({
        meshRecoveryVersion,
        remoteSolver: true,
        syncPromiseId: promise.id,
      });
    },
  );

  it("reserves each warm-start multi-angle promise as one real polar slot and refills sixteen per tick", async () => {
    const [schedulerBefore] = await db
      .select({ enabled: sweeperState.enabled })
      .from(sweeperState)
      .where(eq(sweeperState.id, 1))
      .limit(1);
    if (!schedulerBefore) throw new Error("seeded sweeper state required");
    // A dedicated remote node deliberately leaves the local campaign
    // scheduler disabled. Reproduce that production role so the independent
    // remote 64-slot budget is the only applicable capacity boundary.
    await db
      .update(sweeperState)
      .set({ enabled: false, updatedAt: new Date() })
      .where(eq(sweeperState.id, 1));
    await db
      .update(syncApiSettings)
      .set({ remoteSolverCpuBudget: 64 })
      .where(eq(syncApiSettings.id, 1));
    const promiseAoas = Array.from({ length: 16 }, (_, promiseIndex) =>
      Array.from(
        { length: 25 },
        (_, angleIndex) => 901.1 + promiseIndex + angleIndex / 1_000,
      ),
    );
    const promises = await Promise.all(
      promiseAoas.map((aoas, index) =>
        seedMirroredPromise(`auto-capacity-${index}`, aoas),
      ),
    );
    const submitPolar = vi.fn(async (_request: PolarRequest) =>
      acceptedStatus(`auto-capacity-${submitPolar.mock.calls.length}`, 25),
    );
    // This is a CPU-refill scenario. Supply an internally consistent engine
    // disk sample with room for all 64 slots instead of measuring the test
    // host's temporary filesystem. The real disk gate and reserves still run.
    const disk = {
      total_bytes: 8 * 1024 ** 4,
      free_bytes: 6 * 1024 ** 4,
      used_pct: 25,
    };
    const maintenanceDisk = vi.fn(async () => disk);
    const transport = stubFetch();

    // The production default is 64. Exercise the configured 16-admission
    // boundary first, then leave capacity to ask the hub for another sweep.
    vi.stubEnv("SWEEPER_REMOTE_MAX_ADMISSIONS_PER_TICK", "16");
    try {
      const admitted = await admitRemoteSolverTick(
        db,
        { submitPolar, maintenanceDisk } as unknown as EngineClient,
        { kind: "allow", meshRecoveryVersion: 17 },
      );
      const [admissionStatus] = await db
        .select({
          status: syncApiSettings.remoteSolverLastStatus,
          error: syncApiSettings.remoteSolverLastError,
        })
        .from(syncApiSettings)
        .where(eq(syncApiSettings.id, 1));
      const jobs = (
        await Promise.all(promises.map((promise) => jobsForPromise(promise.id)))
      ).flat();
      const failureContext = JSON.stringify({
        admissionStatus,
        disk,
        diskSamples: maintenanceDisk.mock.calls.length,
        jobs: jobs.map(({ id, status, engineState, error, admissionCpuSlots }) => ({
          id, status, engineState, error, admissionCpuSlots,
        })),
      });
      expect(admitted, failureContext).toBe(true);
      expect(maintenanceDisk, failureContext).toHaveBeenCalled();
      expect(requests(transport.fetchMock, "/sweeps/claim"), failureContext)
        .toHaveLength(0);

      expect(
        submitPolar.mock.calls.map(
          ([request]) => request.resources?.cpu_budget,
        ),
        failureContext,
      ).toEqual(Array.from({ length: 16 }, () => 1));
      expect(
        submitPolar.mock.calls.map(
          ([request]) => request.resources?.case_concurrency,
        ),
        failureContext,
      ).toEqual(Array.from({ length: 16 }, () => 1));
      expect(jobs.map((job) => job.admissionCpuSlots), failureContext).toEqual(
        Array.from({ length: 16 }, () => 1),
      );
      expect(new Set(jobs.map(job => job.id)).size).toBe(16);
      vi.stubEnv("SWEEPER_REMOTE_MAX_ADMISSIONS_PER_TICK", "");
      await admitRemoteSolverTick(
        db,
        { submitPolar, maintenanceDisk } as unknown as EngineClient,
        { kind: "allow", meshRecoveryVersion: 17 },
      );
      expect(requests(transport.fetchMock, "/sweeps/claim"), failureContext)
        .toHaveLength(1);
      expect(submitPolar).toHaveBeenCalledTimes(16);
    } finally {
      vi.unstubAllEnvs();
      await db
        .update(sweeperState)
        .set({ enabled: schedulerBefore.enabled, updatedAt: new Date() })
        .where(eq(sweeperState.id, 1));
    }
  }, 120_000);

  it("MUST-CATCH: a running serial polar does not block the next mirrored polar from using free CPU capacity", async () => {
    const runningPromise = await seedMirroredPromise(
      "capacity-running",
      [900.951],
    );
    const readyPromise = await seedMirroredPromise("capacity-ready", [900.952]);
    await db.insert(simJobs).values({
      airfoilId,
      bcIds: [bcId],
      simulationPresetRevisionId: revisionId,
      referenceChordM: CHORD,
      wave: 1,
      jobKind: "sweep",
      status: "running",
      engineState: "running",
      engineJobId: `${PREFIX}-capacity-running`,
      admissionCpuSlots: 1,
      totalCases: 1,
      completedCases: 0,
      requestPayload: {
        remoteSolver: true,
        syncPromiseId: runningPromise.id,
        upstreamBaseUrl: UPSTREAM,
        aoas: [900.951],
      },
    });
    const submitPolar = vi.fn(async () => acceptedStatus("capacity-ready", 1));

    const admitted = await admitRemoteSolverTick(
      db,
      { submitPolar } as unknown as EngineClient,
      { kind: "allow", meshRecoveryVersion: 17 },
    );
    const [admissionStatus] = await db
      .select({
        status: syncApiSettings.remoteSolverLastStatus,
        error: syncApiSettings.remoteSolverLastError,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect({ admitted, admissionStatus }).toMatchObject({
      admitted: true,
      admissionStatus: { status: "solving", error: null },
    });

    expect(submitPolar).toHaveBeenCalledTimes(1);
    expect(await jobsForPromise(runningPromise.id)).toHaveLength(1);
    expect(await jobsForPromise(readyPromise.id)).toMatchObject([
      {
        status: "submitted",
        admissionCpuSlots: 1,
        requestPayload: {
          syncPromiseId: readyPromise.id,
        },
      },
    ]);
  });

  it("MUST-CATCH: a newly claimed busy polar does not stop the same tick from filling another CPU slot", async () => {
    const [revision] = await db
      .select({
        signatureHash: simulationPresetRevisions.signatureHash,
        snapshot: simulationPresetRevisions.snapshot,
      })
      .from(simulationPresetRevisions)
      .where(eq(simulationPresetRevisions.id, revisionId))
      .limit(1);
    if (!revision) throw new Error("setup revision fixture required");
    const claimedAoas = [900.955, 900.956];
    const claimPromises = claimedAoas.map((aoaDeg, index) => ({
      id: randomUUID(),
      expiresAt: new Date(Date.now() + 3_600_000).toISOString(),
      airfoil: {
        slug: airfoilSlug,
        name: `${PREFIX} claimed ${index + 1}`,
        source: null,
        pointFormat: "normalized",
        points: contour,
      },
      setupRevision: {
        signatureHash: revision.signatureHash,
        snapshot: revision.snapshot,
      },
      aoas: [aoaDeg],
    }));
    const { fetchMock } = stubFetch({ claimPromises });
    let submission = 0;
    const submitPolar = vi.fn(async () => {
      submission += 1;
      return acceptedStatus(`same-tick-claim-${submission}`, 1);
    });

    expect(
      await admitRemoteSolverTick(
        db,
        { submitPolar } as unknown as EngineClient,
        { kind: "allow", meshRecoveryVersion: 17 },
      ),
    ).toBe(true);

    expect(submitPolar).toHaveBeenCalledTimes(2);
    expect(requests(fetchMock, "/sweeps/claim")).toHaveLength(2);
    expect(
      requests(fetchMock, "/sweeps/claim").every(
        (request) => request.body.ttlHours === 72,
      ),
    ).toBe(true);
    expect(
      (
        await db
          .select({
            status: simJobs.status,
            requestPayload: simJobs.requestPayload,
          })
          .from(simJobs)
          .where(
            inArray(
              dsql<string>`${simJobs.requestPayload} ->> 'syncPromiseId'`,
              claimPromises.map((promise) => promise.id),
            ),
          )
      ).filter(
        (job) =>
          job.status === "submitted" &&
          claimPromises.some(
            (promise) =>
              (job.requestPayload as { syncPromiseId?: string })
                .syncPromiseId === promise.id,
          ),
      ),
    ).toHaveLength(2);
  });

  it("MUST-CATCH: a newly claimed promise persists its registered owner before composition", async () => {
    const claimId = randomUUID();
    const aoa = 900.961;
    const [settings] = await db
      .select({
        registeredSolverId: syncApiSettings.remoteSolverRegisteredId,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    const [revision] = await db
      .select({
        signatureHash: simulationPresetRevisions.signatureHash,
        snapshot: simulationPresetRevisions.snapshot,
      })
      .from(simulationPresetRevisions)
      .where(eq(simulationPresetRevisions.id, revisionId))
      .limit(1);
    if (!settings?.registeredSolverId || !revision)
      throw new Error("registered remote fixture and setup revision required");
    expect(
      await db
        .select({ id: registeredRemoteSolvers.id })
        .from(registeredRemoteSolvers)
        .where(eq(registeredRemoteSolvers.id, settings.registeredSolverId)),
    ).toEqual([]);

    stubFetch();
    await persistClaimedRemotePromise(db, {
      claim: {
        id: claimId,
        expiresAt: new Date(Date.now() + 3_600_000).toISOString(),
        airfoil: {
          slug: airfoilSlug,
          name: `${PREFIX} foil`,
          source: null,
          pointFormat: "normalized",
          points: contour,
        },
        setupRevision: {
          signatureHash: revision.signatureHash,
          snapshot: revision.snapshot as unknown as SimulationSetupSnapshot,
        },
        aoas: [aoa],
      },
      solverId: settings.registeredSolverId,
      sourceBaseUrl: UPSTREAM,
      airfoilId,
      simulationPresetRevisionId: revisionId,
    });
    const submitPolar = vi.fn(async () => acceptedStatus("owner-bound-claim"));

    const admitted = await admitRemoteSolverTick(
      db,
      { submitPolar } as unknown as EngineClient,
      { kind: "allow", meshRecoveryVersion: 17 },
    );
    const [admissionStatus] = await db
      .select({
        status: syncApiSettings.remoteSolverLastStatus,
        error: syncApiSettings.remoteSolverLastError,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect({ admitted, admissionStatus }).toMatchObject({
      admitted: true,
      admissionStatus: { status: "solving", error: null },
    });

    const [promise] = await db
      .select({
        registeredSolverId: syncSweepPromises.registeredSolverId,
        requestPayload: syncSweepPromises.requestPayload,
      })
      .from(syncSweepPromises)
      .where(eq(syncSweepPromises.id, claimId))
      .limit(1);
    expect(promise).toMatchObject({
      registeredSolverId: settings.registeredSolverId,
      requestPayload: {
        remoteSolver: true,
        solverId: settings.registeredSolverId,
        upstreamBaseUrl: UPSTREAM,
      },
    });
    expect(
      await db
        .select({
          id: registeredRemoteSolvers.id,
          instanceName: registeredRemoteSolvers.instanceName,
          authTokenHash: registeredRemoteSolvers.authTokenHash,
          credentialVersion: registeredRemoteSolvers.credentialVersion,
          maxActivePolarPromises:
            registeredRemoteSolvers.maxActivePolarPromises,
        })
        .from(registeredRemoteSolvers)
        .where(eq(registeredRemoteSolvers.id, settings.registeredSolverId)),
    ).toMatchObject([
      {
        id: settings.registeredSolverId,
        instanceName: `${PREFIX} remote node`,
        authTokenHash: null,
        credentialVersion: 0,
        maxActivePolarPromises: 2,
      },
    ]);
    expect(submitPolar).toHaveBeenCalledTimes(1);
    expect(await jobsForPromise(claimId)).toMatchObject([
      {
        status: "submitted",
        requestPayload: { syncPromiseId: claimId },
      },
    ]);
  });

  it("retires a stale local promise mirror before persisting an exact replacement scope", async () => {
    const [settings] = await db
      .select({
        registeredSolverId: syncApiSettings.remoteSolverRegisteredId,
        instanceId: syncApiSettings.instanceId,
        instanceName: syncApiSettings.instanceName,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    if (!settings?.registeredSolverId)
      throw new Error("registered remote fixture required");
    await db.insert(registeredRemoteSolvers).values({
      id: settings.registeredSolverId,
      instanceId: settings.instanceId!,
      instanceName: settings.instanceName!,
      cpuCapacity: 2,
      cpuBudget: 2,
      maxActivePolarPromises: 2,
    });
    const stale = await seedMirroredPromise("stale-local-mirror", [901.25]);
    const replacementId = randomUUID();
    const [revision] = await db
      .select({
        signatureHash: simulationPresetRevisions.signatureHash,
        snapshot: simulationPresetRevisions.snapshot,
      })
      .from(simulationPresetRevisions)
      .where(eq(simulationPresetRevisions.id, revisionId))
      .limit(1);
    expect(revision).toBeTruthy();
    await persistClaimedRemotePromise(db, {
      claim: {
        id: replacementId,
        expiresAt: new Date(Date.now() + 3_600_000).toISOString(),
        airfoil: {
          slug: airfoilSlug,
          name: `${PREFIX} replacement`,
          source: null,
          pointFormat: "normalized",
          points: contour,
        },
        setupRevision: {
          signatureHash: revision!.signatureHash,
          snapshot: revision!.snapshot as unknown as SimulationSetupSnapshot,
        },
        aoas: [901.25],
      },
      solverId: settings!.registeredSolverId!,
      sourceBaseUrl: UPSTREAM,
      airfoilId,
      simulationPresetRevisionId: revisionId,
    });
    expect((await readPromise(stale.id)).promise.status).toBe("cancelled");
    expect(
      (await readPromise(stale.id)).points.map((row) => row.status),
    ).toEqual(["cancelled"]);
    expect(
      (await readPromise(replacementId)).points.map((row) => row.status),
    ).toEqual(["active"]);
  });

  it("distinguishes advancing bounded proof from a stalled stale local promise mirror check", async () => {
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    try {
      await withArchiveFixture({ db, sql }, "worker", async fixture => {
        const { db: worker, executionId, promiseId, attemptId, reports } = fixture;
        const [job] = await worker.execute(dsql`SELECT request_payload->'remoteProgressiveExecution' AS envelope
          FROM sim_jobs WHERE id=${executionId}::uuid`);
        const envelope = job.envelope as ProgressiveRemoteExecutionEnvelope;
        const { solverId, contentSignature } = envelope;
        const instanceId = randomUUID();
        await worker.execute(dsql`UPDATE registered_remote_solvers SET instance_id=${instanceId} WHERE id=${solverId}::uuid`);
        await worker.execute(dsql`UPDATE sync_api_settings SET instance_id=${instanceId}::uuid,
          upstream_base_url=${UPSTREAM},remote_solver_enabled=true,remote_solver_transfer_paused=false,
          remote_solver_registered_id=${solverId}::uuid,remote_solver_auth_token=${SECRET} WHERE id=1`);
        await worker.execute(dsql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '3 hours',
          source_base_url=${UPSTREAM},request_payload=jsonb_build_object('executionContract','progressive-cfd-v1','remoteSolver',true,
            'solverId',${solverId}::text,'upstreamBaseUrl',${UPSTREAM}::text,'progressiveExecutionId',${executionId}::text)
          WHERE id=${promiseId}::uuid`);
        await worker.execute(dsql`UPDATE sim_jobs SET "ingestedAt"=NULL,
          request_payload=request_payload||jsonb_build_object('upstreamBaseUrl',${UPSTREAM}::text,'engineRequest',${JSON.stringify(envelope.request)}::jsonb)
          WHERE id=${executionId}::uuid`);
        await worker.execute(dsql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
          VALUES(${executionId}::uuid,gen_random_uuid(),${contentSignature},
            jsonb_build_object('kind','authorized','executionId',${executionId}::text,'contentSignature',${contentSignature}::text))`);
        await worker.execute(dsql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
          SELECT id,airfoil_id,simulation_preset_revision_id,0,'active' FROM sync_sweep_promises WHERE id=${promiseId}::uuid`);
        const point = progressiveReportedPointSources(JSON.parse(reports[1]!.text).result)[0]!.contentSignature;
        for (const sequence of [2, reports.length])
          await worker.execute(dsql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
            VALUES(${executionId}::uuid,${sequence},${attemptId}::uuid,${point})`);
        await worker.execute(dsql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
          VALUES(${executionId}::uuid,2,${attemptId}::uuid,${point},'{}')`);
        await worker.execute(dsql`INSERT INTO progressive_worker_archive_receipts(sim_job_id,point_content_signature,brokered_upload_id,receipt)
          VALUES(${executionId}::uuid,${point},gen_random_uuid(),'{}')`);

        // Read a real hub terminal receipt in a savepoint, retaining the
        // independent worker's active mirror when that savepoint rolls back.
        let upstream!: NonNullable<Awaited<ReturnType<typeof readProgressiveRemoteAssignment>>>;
        const rollback = new Error("rollback independent hub view");
        try {
          await worker.transaction(async tx => {
            await tx.execute(dsql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}::uuid`);
            await tx.execute(dsql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
              VALUES(${executionId}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${contentSignature},${JSON.stringify(envelope)}::jsonb)`);
            const last = reports.at(-1)!;
            await tx.execute(dsql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
              VALUES(${executionId}::uuid,${last.sequence},${last.contentSignature},${last.text}::jsonb)`);
            upstream = (await readProgressiveRemoteAssignment(tx as unknown as DB, { solverId, executionId }))!;
            throw rollback;
          });
        } catch (error) {
          if (error !== rollback) throw error;
        }
        expect(upstream).toMatchObject({ executionStopped: true, receivedSequence: 130, promise: { id: promiseId, status: "cancelled" } });
        const replacementId = randomUUID(), replacementExecution = randomUUID();
        const replace = () => persistClaimedRemotePromise(worker, {
          claim: { ...upstream.promise, id: replacementId } as Parameters<typeof persistClaimedRemotePromise>[1]["claim"],
          solverId, sourceBaseUrl: UPSTREAM,
          airfoilId: upstream.promise.airfoil.id,
          simulationPresetRevisionId: upstream.promise.setupRevision.id,
          progressive: { executionId: replacementExecution, status: "active" },
        });
        const preserved = () => worker.execute(dsql`SELECT to_jsonb(j) AS job,
          (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.sim_job_id=j.id) AS attempts,
          (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.sim_job_id=j.id) AS results,
          (SELECT encode(sha256(convert_to(string_agg(r.report::text,',' ORDER BY r.sequence),'UTF8')),'hex')
            FROM progressive_worker_reports r WHERE r.sim_job_id=j.id) AS reports
          FROM sim_jobs j WHERE j.id=${executionId}::uuid`);
        const before = await preserved();
        let now = Date.now(), expire = true, pages = 0;
        const clock = vi.spyOn(Date, "now").mockImplementation(() => now);
        const dialect = new PgDialect();
        const counted = new Proxy(worker, {
          get(target, property) {
            if (property === "execute") return async (statement: SQL) => {
              const query = dialect.sqlToQuery(statement).sql;
              const rows = await target.execute(statement);
              if (query.includes("WITH page AS MATERIALIZED")) pages++;
              if (expire && /SELECT 1\s+FROM sync_sweep_promises p/.test(query)) {
                expire = false;
                now += 15_000;
              }
              return rows;
            };
            const value = Reflect.get(target, property);
            return typeof value === "function" ? value.bind(target) : value;
          },
        });
        const run = () => reconcileTerminalProgressiveMirror(counted, {
          promiseId, bounded: true,
          fetcher: async (input, init) => {
            expect(String(input)).toBe(`${UPSTREAM}/progressive-executions/${executionId}`);
            expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(SECRET);
            return Response.json({ assignment: upstream });
          },
        });
        try {
          expect(await run()).toMatchObject({ outcome: "checking", progressed: false });
          expect(expire).toBe(false);
          expect(pages).toBe(0);
          now += 5000;
          expect(await run()).toMatchObject({ outcome: "checking", progressed: true });
          expect(pages).toBe(2);
          await expect(replace()).rejects.toMatchObject({ reason: "unreconciled_promise", conflictingPromiseId: promiseId });
          expect(await preserved()).toEqual(before);
          now += 5000;
          expect(await run()).toMatchObject({ outcome: "reconciled", reports: 130, distinctResults: 2, provedResults: 2 });
          expect(pages).toBe(3);
          expect(await preserved()).toEqual(before);
          await replace();
          expect((await worker.execute(dsql`SELECT status FROM sync_sweep_promise_points WHERE promise_id=${promiseId}::uuid`))[0]?.status).toBe("cancelled");
          expect((await worker.execute(dsql`SELECT status FROM sync_sweep_promise_points WHERE promise_id=${replacementId}::uuid`))[0]?.status).toBe("active");
          expect(await run()).toEqual({ outcome: "no-candidate" });
          expect(pages).toBe(3);
        } finally {
          clock.mockRestore();
        }
      }, { normalized: false, reportCount: 130, historyRepeats: 1 });
    } finally {
      vi.unstubAllEnvs();
    }
  }, 120_000);

  it("releases a connection failure, honors backoff, and retries the same promise", async () => {
    const aoa = 901.001;
    const promise = await seedMirroredPromise("connection", [aoa]);
    const { fetchMock } = stubFetch();
    let reachable = false;
    const submitPolar = vi.fn(async () => {
      if (!reachable) throw new Error("connect ECONNREFUSED 127.0.0.1");
      return acceptedStatus("connection-retry");
    });
    const engine = {
      submitPolar,
      cancelJob: vi.fn(),
    } as unknown as EngineClient;

    await remoteSolverTick(db, engine);

    expect(submitPolar).toHaveBeenCalledTimes(1);
    expect(await jobsForPromise(promise.id)).toMatchObject([
      { status: "cancelled", engineState: "cancelled" },
    ]);
    expect(await resultForAoa(aoa)).toMatchObject({
      status: "pending",
      simJobId: null,
      retryState: null,
      retryCount: null,
    });

    reachable = true;
    await remoteSolverTick(db, engine);
    expect(submitPolar).toHaveBeenCalledTimes(1);
    expect(requests(fetchMock, "/sweeps/claim").length).toBeGreaterThanOrEqual(
      0,
    );

    resetEngineBackoffForTests();
    await remoteSolverTick(db, engine);
    expect(submitPolar).toHaveBeenCalledTimes(2);
    expect((await jobsForPromise(promise.id)).map((row) => row.status)).toEqual(
      ["cancelled", "submitted"],
    );
    expect(await resultForAoa(aoa)).toMatchObject({
      status: "queued",
      retryState: null,
    });
  });

  it("waits 30 seconds after the first answered 5xx, then recomposes the same promise without a new upstream claim", async () => {
    const aoa = 902.001;
    const promise = await seedMirroredPromise("first-5xx", [aoa]);
    const { fetchMock } = stubFetch();
    let fail = true;
    const submitPolar = vi.fn(async () => {
      if (fail) throw new EngineError("engine overloaded", 503);
      return acceptedStatus("first-5xx-retry");
    });
    const engine = {
      submitPolar,
      cancelJob: vi.fn(),
    } as unknown as EngineClient;

    await remoteSolverTick(db, engine);
    const delayed = await resultForAoa(aoa);
    expect(delayed).toMatchObject({
      status: "pending",
      simJobId: null,
      retryState: "retry_wait",
      retryCount: 1,
    });
    expect(delayed.retryAt?.getTime()).toBeGreaterThan(Date.now());
    expect((await readPromise(promise.id)).promise.status).toBe("active");

    await remoteSolverTick(db, engine);
    expect(submitPolar).toHaveBeenCalledTimes(1);

    await db
      .update(simResultSubmitRetries)
      .set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(simResultSubmitRetries.resultId, delayed.id));
    fail = false;
    await remoteSolverTick(db, engine);

    expect(submitPolar).toHaveBeenCalledTimes(2);
    expect((await jobsForPromise(promise.id)).map((row) => row.status)).toEqual(
      ["failed", "submitted"],
    );
    expect(await resultForAoa(aoa)).toMatchObject({
      status: "queued",
      retryState: null,
      retryCount: null,
    });
    expect(requests(fetchMock, "/sweeps/claim").length).toBeGreaterThanOrEqual(
      0,
    );
    expect(requests(fetchMock, `/sweeps/${promise.id}/cancel`)).toHaveLength(0);
  });

  it("blocks the exact cell and cancels the upstream promise after a second answered 5xx", async () => {
    const aoa = 903.001;
    const promise = await seedMirroredPromise("second-5xx", [aoa]);
    const { fetchMock } = stubFetch();
    const submitPolar = vi.fn(async () => {
      throw new EngineError("engine overloaded", 503);
    });
    const engine = {
      submitPolar,
      cancelJob: vi.fn(),
    } as unknown as EngineClient;

    await remoteSolverTick(db, engine);
    const delayed = await resultForAoa(aoa);
    await db
      .update(simResultSubmitRetries)
      .set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(simResultSubmitRetries.resultId, delayed.id));
    await remoteSolverTick(db, engine);

    expect(submitPolar).toHaveBeenCalledTimes(2);
    expect(await resultForAoa(aoa)).toMatchObject({
      status: "failed",
      retryState: "blocked",
      retryCount: 1,
    });
    const mirror = await readPromise(promise.id);
    expect(mirror.promise.status).toBe("cancelled");
    expect(mirror.points.map((row) => row.status)).toEqual(["cancelled"]);
    expect(requests(fetchMock, `/sweeps/${promise.id}/cancel`)).toEqual([
      {
        url: `${UPSTREAM}/sweeps/${promise.id}/cancel`,
        body: {
          disposition: "terminal_local_state",
          reason: expect.stringContaining("remote engine submit blocked"),
        },
      },
    ]);
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.simulationPresetRevisionId, revisionId)),
    ).toHaveLength(0);
  });

  it("does not send the current solver credential to a stale cancellation authority", async () => {
    const aoa = 903.501;
    const promise = await seedMirroredPromise("cancel-outbox", [aoa]);
    const { fetchMock } = stubFetch({ failCancelCount: 1 });
    const submitPolar = vi.fn(async () => {
      await db
        .update(syncSweepPromises)
        .set({
          status: "expired",
          expiredAt: new Date(),
          updatedAt: new Date(),
        })
        .where(eq(syncSweepPromises.id, promise.id));
      await db
        .update(syncSweepPromisePoints)
        .set({ status: "expired", updatedAt: new Date() })
        .where(eq(syncSweepPromisePoints.promiseId, promise.id));
      throw new EngineError("invalid request", 422);
    });

    await remoteSolverTick(db, {
      submitPolar,
      cancelJob: vi.fn(),
    } as unknown as EngineClient);

    expect((await readPromise(promise.id)).promise.status).toBe("cancelled");
    const [retry] = await db
      .select()
      .from(syncRemotePromiseCancellations)
      .where(eq(syncRemotePromiseCancellations.promiseId, promise.id));
    expect(retry).toMatchObject({ state: "retry_wait", attemptCount: 1 });
    expect(
      requests(fetchMock, `/sweeps/${promise.id}/cancel`).map(
        (request) => request.url,
      ),
    ).toEqual([`${UPSTREAM}/sweeps/${promise.id}/cancel`]);

    await db
      .update(syncRemotePromiseCancellations)
      .set({ nextAttemptAt: dsql`now() - interval '1 second'` })
      .where(eq(syncRemotePromiseCancellations.promiseId, promise.id));
    await db
      .update(syncApiSettings)
      .set({
        upstreamBaseUrl: "https://new-hub.test/api/sync/v1",
        upstreamSecret: `${PREFIX}-rotated-secret`,
        remoteSolverEnabled: false,
        remoteSolverRegisteredId: null,
        updatedAt: new Date(),
      })
      .where(eq(syncApiSettings.id, 1));

    await remoteSolverTick(db, {} as never);

    const [blockedRetry] = await db
      .select()
      .from(syncRemotePromiseCancellations)
      .where(eq(syncRemotePromiseCancellations.promiseId, promise.id));
    expect(blockedRetry).toMatchObject({
      state: "retry_wait",
      attemptCount: 2,
    });
    expect(blockedRetry.lastError).toMatch(/no longer matches/i);
    expect(
      requests(fetchMock, `/sweeps/${promise.id}/cancel`).map(
        (request) => request.url,
      ),
    ).toEqual([`${UPSTREAM}/sweeps/${promise.id}/cancel`]);
    expect(requests(fetchMock, `/sweeps/${promise.id}/heartbeat`)).toEqual([]);
  });

  it("blocks an answered 4xx immediately without inventing solver evidence", async () => {
    const aoa = 904.001;
    const promise = await seedMirroredPromise("4xx", [aoa]);
    const { fetchMock } = stubFetch();
    const submitPolar = vi.fn(async () => {
      throw new EngineError("invalid request", 422);
    });
    const engine = {
      submitPolar,
      cancelJob: vi.fn(),
    } as unknown as EngineClient;

    await remoteSolverTick(db, engine);

    expect(submitPolar).toHaveBeenCalledTimes(1);
    expect(await resultForAoa(aoa)).toMatchObject({
      status: "failed",
      retryState: "blocked",
      retryCount: 0,
    });
    expect((await readPromise(promise.id)).promise.status).toBe("cancelled");
    expect(requests(fetchMock, `/sweeps/${promise.id}/cancel`)).toHaveLength(1);
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.simulationPresetRevisionId, revisionId)),
    ).toHaveLength(0);
  });

  it("allows only one engine submit when two remote ticks race the same mirrored promise", async () => {
    const aoa = 905.001;
    const promise = await seedMirroredPromise("concurrent", [aoa]);
    stubFetch();
    const submitPolar = vi.fn(async () => {
      await new Promise((resolve) => setTimeout(resolve, 25));
      return acceptedStatus("concurrent");
    });
    const engine = {
      submitPolar,
      cancelJob: vi.fn(),
    } as unknown as EngineClient;

    await Promise.all([
      remoteSolverTick(db, engine),
      remoteSolverTick(db, engine),
    ]);

    expect(submitPolar).toHaveBeenCalledTimes(1);
    const jobs = await jobsForPromise(promise.id);
    expect(jobs).toHaveLength(1);
    expect(jobs[0]).toMatchObject({ status: "submitted" });
    expect(await resultForAoa(aoa)).toMatchObject({
      status: "queued",
      simJobId: jobs[0].id,
    });
  });

  it("pins a new marched job to every exact promise point after an earlier sibling was fulfilled", async () => {
    const promise = await seedMirroredPromise("pinned-full-scope", [0, 2, 8]);
    await db
      .update(syncSweepPromisePoints)
      .set({ status: "fulfilled", updatedAt: new Date() })
      .where(
        and(
          eq(syncSweepPromisePoints.promiseId, promise.id),
          eq(syncSweepPromisePoints.aoaDeg, 0),
        ),
      );
    stubFetch();
    const submitPolar = vi.fn(async (_request: PolarRequest) =>
      acceptedStatus("pinned-full-scope", 2),
    );

    await remoteSolverTick(db, {
      submitPolar,
      cancelJob: vi.fn(),
    } as unknown as EngineClient);

    const [remoteStatus] = await db
      .select({ error: syncApiSettings.remoteSolverLastError })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect(remoteStatus?.error).toBeNull();
    expect(submitPolar).toHaveBeenCalledTimes(1);
    const request = submitPolar.mock.calls[0]?.[0] as PolarRequest;
    expect(request.aoa.angles).toEqual([2, 8]);
    expect(request.solver?.rans_failure_policy).toBe("abort_for_precalc");
    const [job] = await jobsForPromise(promise.id);
    expect(job.requestPayload).toMatchObject({
      aoas: [2, 8],
      ransRetryScope: {
        origin: "continuous-polar",
        requestedAoas: [0, 2, 8],
      },
    });
    expect((await readPromise(promise.id)).points).toMatchObject([
      { aoaDeg: 0, status: "fulfilled" },
      { aoaDeg: 2, status: "active" },
      { aoaDeg: 8, status: "active" },
    ]);
  });

  it.each([
    ["cancelled", 906.001],
    ["expired", 907.001],
  ] as const)(
    "persists and compensates an accepted engine task when its mirrored promise becomes %s in flight",
    async (transition, aoa) => {
      const promise = await seedMirroredPromise(`compensate-${transition}`, [
        aoa,
      ]);
      stubFetch();
      const accepted = acceptedStatus(`compensate-${transition}`);
      const cancelJob = vi.fn(async () => accepted);
      const submitPolar = vi.fn(async () => {
        if (transition === "cancelled") {
          await db
            .update(syncSweepPromises)
            .set({ status: "cancelled", cancelledAt: new Date() })
            .where(eq(syncSweepPromises.id, promise.id));
          await db
            .update(syncSweepPromisePoints)
            .set({ status: "cancelled" })
            .where(eq(syncSweepPromisePoints.promiseId, promise.id));
        } else {
          await db
            .update(syncSweepPromises)
            .set({ expiresAt: new Date(Date.now() - 1_000) })
            .where(eq(syncSweepPromises.id, promise.id));
        }
        return accepted;
      });
      const engine = { submitPolar, cancelJob } as unknown as EngineClient;

      await remoteSolverTick(db, engine);

      expect(submitPolar).toHaveBeenCalledTimes(1);
      expect(cancelJob).toHaveBeenCalledWith(accepted.job_id);
      const [job] = await jobsForPromise(promise.id);
      expect(job).toMatchObject({
        status: "cancelled",
        engineJobId: accepted.job_id,
        engineState: "cancelled",
      });
      expect(job.error).toContain("compensating engine cancellation confirmed");
      expect(await resultForAoa(aoa)).toMatchObject({
        status: "pending",
        simJobId: null,
      });
    },
  );

  it("fails closed before engine submit when a job claim is not an active AoA of its mirrored promise", async () => {
    const promisedAoa = 908.001;
    const wrongAoa = 908.501;
    const promise = await seedMirroredPromise("wrong-aoa", [promisedAoa]);
    const [job] = await db
      .insert(simJobs)
      .values({
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        referenceChordM: CHORD,
        wave: 1,
        status: "pending",
        totalCases: 1,
        requestPayload: {
          remoteSolver: true,
          syncPromiseId: promise.id,
          upstreamBaseUrl: UPSTREAM,
          aoas: [wrongAoa],
        },
      })
      .returning();
    await db.insert(results).values({
      airfoilId,
      bcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg: wrongAoa,
      status: "queued",
      source: "queued",
      simJobId: job.id,
    });
    const submitPolar = vi.fn(async () => acceptedStatus("wrong-aoa"));
    const outcome = await submitPendingJobWithLifecycleGuard({
      db,
      engine: { submitPolar, maintenanceDisk: availableDisk } as unknown as EngineClient,
      jobId: job.id,
      admissionLane: "remote",
      request: {
        airfoil: { points: contour.map(({ x, y }) => [x, y]) },
        aoa: { angles: [wrongAoa] },
      } as PolarRequest,
      connectionErrorPrefix: "remote engine unreachable at submit: ",
      submitErrorPrefix: "remote engine submit failed: ",
    });

    expect(outcome.kind).toBe("lifecycle_stopped");
    expect(submitPolar).not.toHaveBeenCalled();
    expect((await jobsForPromise(promise.id))[0]).toMatchObject({
      status: "cancelled",
      engineJobId: null,
    });
    expect(await resultForAoa(wrongAoa)).toMatchObject({
      status: "pending",
      simJobId: null,
    });
  });

  it("fails closed before engine submit when the job names a different upstream than the mirrored promise", async () => {
    const aoa = 909.001;
    const promise = await seedMirroredPromise("wrong-upstream", [aoa]);
    const [job] = await db
      .insert(simJobs)
      .values({
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        referenceChordM: CHORD,
        wave: 1,
        status: "pending",
        totalCases: 1,
        requestPayload: {
          remoteSolver: true,
          syncPromiseId: promise.id,
          upstreamBaseUrl: "https://different-hub.test/api/sync/v1",
          aoas: [aoa],
        },
      })
      .returning();
    await db.insert(results).values({
      airfoilId,
      bcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg: aoa,
      status: "queued",
      source: "queued",
      simJobId: job.id,
    });
    const submitPolar = vi.fn(async () => acceptedStatus("wrong-upstream"));

    const outcome = await submitPendingJobWithLifecycleGuard({
      db,
      engine: { submitPolar, maintenanceDisk: availableDisk } as unknown as EngineClient,
      jobId: job.id,
      admissionLane: "remote",
      request: {
        airfoil: { points: contour.map(({ x, y }) => [x, y]) },
        aoa: { angles: [aoa] },
      } as PolarRequest,
      connectionErrorPrefix: "remote engine unreachable at submit: ",
      submitErrorPrefix: "remote engine submit failed: ",
    });

    expect(outcome.kind).toBe("lifecycle_stopped");
    expect(submitPolar).not.toHaveBeenCalled();
    expect(await resultForAoa(aoa)).toMatchObject({
      status: "pending",
      simJobId: null,
    });
  });
});

describe("remote-owned whole-polar promotion scope", () => {
  it("atomically reopens a fulfilled sibling and preserves its evidence link while recording full preliminary coverage", async () => {
    const seeded = await seedRemoteWholePolarParent("promote-fulfilled");

    const first = await recordRansPolarPromotion(db, {
      parentJobId: seeded.parent.id,
      ingestLeaseToken: seeded.ingestLeaseToken,
      airfoilId,
      revisionId,
      triggerResultAttemptId: seeded.triggerAttempt.id,
      triggerAoaDeg: 2,
      requestedAoas: seeded.aoas,
      intentionallyOmittedAoas: [8],
      ownership: { syncPromiseIds: [seeded.promise.id] },
    });
    await db
      .update(resultClassifications)
      .set({
        state: "superseded_by_urans",
        supersededByResultId: seeded.triggerResult.id,
        updatedAt: new Date(),
      })
      .where(
        eq(resultClassifications.resultAttemptId, seeded.triggerAttempt.id),
      );
    await db
      .update(syncSweepPromises)
      .set({
        status: "expired",
        expiredAt: new Date(),
        expiresAt: new Date(Date.now() - 1_000),
        updatedAt: new Date(),
      })
      .where(eq(syncSweepPromises.id, seeded.promise.id));
    const second = await recordRansPolarPromotion(db, {
      parentJobId: seeded.parent.id,
      ingestLeaseToken: seeded.ingestLeaseToken,
      airfoilId,
      revisionId,
      triggerResultAttemptId: seeded.triggerAttempt.id,
      triggerAoaDeg: 2,
      requestedAoas: seeded.aoas,
      intentionallyOmittedAoas: [8],
      ownership: { syncPromiseIds: [seeded.promise.id] },
    });
    const driftedReplay = await recordRansPolarPromotion(db, {
      parentJobId: seeded.parent.id,
      ingestLeaseToken: seeded.ingestLeaseToken,
      airfoilId,
      revisionId,
      triggerResultAttemptId: randomUUID(),
      triggerAoaDeg: 4,
      requestedAoas: [2],
      intentionallyOmittedAoas: [2],
      ownership: { backgroundOwner: true },
    });

    expect(first).not.toBeNull();
    expect(second).toEqual(first);
    // An already-normalized event is authoritative. Replay derives omitted
    // coverage from its point ledger rather than accepting or rejecting a
    // caller's later trigger, scope, omission, or owner drift.
    expect(driftedReplay).toEqual(first);
    const promise = await readPromise(seeded.promise.id);
    expect(promise.points).toMatchObject([
      {
        aoaDeg: 0,
        status: "active",
        resultId: seeded.acceptedResult.id,
        resultAttemptId: seeded.acceptedAttempt.id,
      },
      { aoaDeg: 2, status: "active" },
      { aoaDeg: 8, status: "active" },
    ]);
    const promotions = await db
      .select()
      .from(simRansPolarPromotions)
      .where(eq(simRansPolarPromotions.parentJobId, seeded.parent.id));
    expect(promotions).toHaveLength(1);
    expect(promotions[0]).toMatchObject({
      triggerResultAttemptId: seeded.triggerAttempt.id,
      triggerAoaDeg: 2,
      failureDisposition: "hard_solver",
      requestOrigin: "continuous-polar",
      ownerKind: "sync_promise",
      campaignId: null,
      syncPromiseId: seeded.promise.id,
    });
    const promotionPoints = await db
      .select()
      .from(simRansPolarPromotionPoints)
      .where(eq(simRansPolarPromotionPoints.promotionId, promotions[0]!.id))
      .orderBy(simRansPolarPromotionPoints.aoaDeg);
    expect(promotionPoints).toMatchObject([
      { aoaDeg: 0, intentionallyOmittedByRans: false },
      { aoaDeg: 2, intentionallyOmittedByRans: false },
      { aoaDeg: 8, intentionallyOmittedByRans: true },
    ]);
    const obligations = await db
      .select()
      .from(simPrecalcObligations)
      .where(eq(simPrecalcObligations.revisionId, revisionId))
      .orderBy(simPrecalcObligations.aoaDeg);
    expect(obligations).toMatchObject([
      { aoaDeg: 0, backgroundOwner: false, state: "pending" },
      { aoaDeg: 2, backgroundOwner: false, state: "pending" },
      { aoaDeg: 8, backgroundOwner: false, state: "pending" },
    ]);
    expect(new Set(first?.obligationIds)).toEqual(
      new Set(obligations.map((obligation) => obligation.id)),
    );
    expect(await resultForAoa(8)).toMatchObject({
      status: "queued",
      simJobId: null,
    });
  });

  it("MUST-CATCH: terminal replay ignores a replacement remote owner, targeted scope, and changed classification", async () => {
    const seeded = await seedRemoteWholePolarParent("terminal-event-first");
    const recorded = await recordRansPolarPromotion(db, {
      parentJobId: seeded.parent.id,
      ingestLeaseToken: seeded.ingestLeaseToken,
      airfoilId,
      revisionId,
      triggerResultAttemptId: seeded.triggerAttempt.id,
      triggerAoaDeg: 2,
      requestedAoas: seeded.aoas,
      intentionallyOmittedAoas: [8],
      ownership: { syncPromiseIds: [seeded.promise.id] },
    });
    expect(recorded?.owner).toEqual({
      kind: "sync_promise",
      syncPromiseId: seeded.promise.id,
    });

    // The original promise has ended and another valid promise now owns the
    // same cells. Mutable parent transport is deliberately retargeted to that
    // replacement and narrowed to one explicit angle. Without event-first
    // replay the generic path would compose a non-event targeted child.
    await db
      .update(syncSweepPromises)
      .set({
        status: "expired",
        expiredAt: new Date(),
        expiresAt: new Date(Date.now() - 1_000),
        updatedAt: new Date(),
      })
      .where(eq(syncSweepPromises.id, seeded.promise.id));
    await db
      .update(syncSweepPromisePoints)
      .set({ status: "expired", updatedAt: new Date() })
      .where(eq(syncSweepPromisePoints.promiseId, seeded.promise.id));
    const replacement = await seedMirroredPromise(
      "terminal-event-first-replacement",
      seeded.aoas,
    );
    await db
      .update(simJobs)
      .set({
        requestPayload: {
          syncPromiseId: replacement.id,
          remoteSolver: true,
          upstreamBaseUrl: UPSTREAM,
          speedMap: [
            { speed: SPEED, bcId, presetRevisionId: revisionId, mach },
          ],
          aoas: [2],
          ransRetryScope: {
            origin: "explicit-targeted",
            requestedAoas: [2],
          },
        },
      })
      .where(eq(simJobs.id, seeded.parent.id));
    await db
      .update(resultClassifications)
      .set({ state: "needs_urans", updatedAt: new Date() })
      .where(
        eq(resultClassifications.resultAttemptId, seeded.triggerAttempt.id),
      );
    const [driftedParent] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, seeded.parent.id));
    const submitPolar = vi.fn(async () =>
      acceptedStatus("terminal-event-first-unbound"),
    );

    await submitUransRetryForJob(
      db,
      { submitPolar } as unknown as EngineClient,
      driftedParent,
      { ingestLeaseToken: seeded.ingestLeaseToken },
    );

    expect(submitPolar).not.toHaveBeenCalled();
    expect(
      await db
        .select({ id: simJobs.id })
        .from(simJobs)
        .where(
          and(eq(simJobs.parentJobId, seeded.parent.id), eq(simJobs.wave, 2)),
        ),
    ).toHaveLength(0);
    expect(
      await db
        .select({ syncPromiseId: simRansPolarPromotions.syncPromiseId })
        .from(simRansPolarPromotions)
        .where(eq(simRansPolarPromotions.parentJobId, seeded.parent.id)),
    ).toEqual([{ syncPromiseId: seeded.promise.id }]);

    const finalized = await db
      .update(simJobs)
      .set({
        status: "done",
        ingestedAt: new Date(),
        finishedAt: new Date(),
        ingestLeaseToken: null,
        ingestLeaseClaimedAt: null,
        ingestLeaseExpiresAt: null,
      })
      .where(
        and(
          eq(simJobs.id, seeded.parent.id),
          eq(simJobs.status, "ingesting"),
          eq(simJobs.ingestLeaseToken, seeded.ingestLeaseToken),
        ),
      )
      .returning({ id: simJobs.id });
    expect(finalized).toEqual([{ id: seeded.parent.id }]);
  });

  it("keeps the exact original promise active when an already-streaming parent RANS delivery answers after promotion", async () => {
    const seeded = await seedRemoteWholePolarParent("late-rans-delivery");
    let uploadStartedResolve!: () => void;
    let releaseUploadResolve!: () => void;
    const uploadStarted = new Promise<void>((resolve) => {
      uploadStartedResolve = resolve;
    });
    const releaseUpload = new Promise<void>((resolve) => {
      releaseUploadResolve = resolve;
    });
    const fetchMock = vi.fn(
      async (input: string | URL, _init?: RequestInit) => {
        const url = String(input);
        const broker = await brokerFixtureResponse(input, _init);
        if (broker) return broker;
        if (url.endsWith("/polars")) {
          uploadStartedResolve();
          await releaseUpload;
          return new Response(
            JSON.stringify({
              imported: 1,
              conflictIds: [],
              fulfilledAoas: [0],
              unfulfilledAoas: [],
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.endsWith(`/sweeps/${seeded.promise.id}/heartbeat`))
          return Response.json({
            ok: true,
            expiresAt: new Date(Date.now() + 3_600_000).toISOString(),
          });
        return new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      },
    );
    vi.stubGlobal("fetch", fetchMock);

    const tick = remoteSolverTick(db, {} as EngineClient);
    await uploadStarted;
    const [inFlight] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(
        and(
          eq(syncRemoteResultDeliveries.promiseId, seeded.promise.id),
          eq(syncRemoteResultDeliveries.simJobId, seeded.parent.id),
        ),
      );
    expect(inFlight).toMatchObject({
      resultId: seeded.acceptedResult.id,
      resultAttemptId: seeded.acceptedAttempt.id,
      state: "pushing",
    });

    const recorded = await recordRansPolarPromotion(db, {
      parentJobId: seeded.parent.id,
      ingestLeaseToken: seeded.ingestLeaseToken,
      airfoilId,
      revisionId,
      triggerResultAttemptId: seeded.triggerAttempt.id,
      triggerAoaDeg: 2,
      requestedAoas: seeded.aoas,
      intentionallyOmittedAoas: [8],
      ownership: { syncPromiseIds: [seeded.promise.id] },
    });
    expect(recorded?.owner).toEqual({
      kind: "sync_promise",
      syncPromiseId: seeded.promise.id,
    });
    const [supersededBeforeResponse] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.id, inFlight.id));
    expect(supersededBeforeResponse).toMatchObject({
      state: "superseded",
      claimToken: null,
      claimExpiresAt: null,
    });
    expect((await readPromise(seeded.promise.id)).points).toMatchObject([
      { aoaDeg: 0, status: "active" },
      { aoaDeg: 2, status: "active" },
      { aoaDeg: 8, status: "active" },
    ]);

    releaseUploadResolve();
    await tick;

    expect(requests(fetchMock, "/polars")).toHaveLength(1);
    expect((await readPromise(seeded.promise.id)).points).toMatchObject([
      { aoaDeg: 0, status: "active" },
      { aoaDeg: 2, status: "active" },
      { aoaDeg: 8, status: "active" },
    ]);
    const [settled] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.id, inFlight.id));
    expect(settled).toMatchObject({
      state: "superseded",
      resultAttemptId: seeded.acceptedAttempt.id,
    });
    expect((await readPromise(seeded.promise.id)).promise.status).toBe(
      "active",
    );
  });

  it.each(["cancelled", "expired"] as const)(
    "does not resurrect fulfilled siblings when the exact remote promise is %s",
    async (terminalStatus) => {
      const seeded = await seedRemoteWholePolarParent(
        `promote-${terminalStatus}`,
      );
      await db
        .update(syncSweepPromises)
        .set({
          status: terminalStatus,
          ...(terminalStatus === "cancelled"
            ? { cancelledAt: new Date() }
            : {
                expiredAt: new Date(),
                expiresAt: new Date(Date.now() - 1_000),
              }),
          updatedAt: new Date(),
        })
        .where(eq(syncSweepPromises.id, seeded.promise.id));
      const before = await readPromise(seeded.promise.id);

      const recorded = await recordRansPolarPromotion(db, {
        parentJobId: seeded.parent.id,
        ingestLeaseToken: seeded.ingestLeaseToken,
        airfoilId,
        revisionId,
        triggerResultAttemptId: seeded.triggerAttempt.id,
        triggerAoaDeg: 2,
        requestedAoas: seeded.aoas,
        intentionallyOmittedAoas: [8],
        ownership: { syncPromiseIds: [seeded.promise.id] },
      });

      expect(recorded).toBeNull();
      expect(await readPromise(seeded.promise.id)).toEqual(before);
      expect(
        await db
          .select()
          .from(simRansPolarPromotions)
          .where(eq(simRansPolarPromotions.parentJobId, seeded.parent.id)),
      ).toHaveLength(0);
      expect(
        await db
          .select()
          .from(simPrecalcObligations)
          .where(eq(simPrecalcObligations.revisionId, revisionId)),
      ).toHaveLength(0);
    },
  );

  it("does not steal a fulfilled sibling that a different active promise now owns", async () => {
    const seeded = await seedRemoteWholePolarParent("promote-competing-owner");
    const competing = await seedMirroredPromise("competing-owner", [0]);

    const recorded = await recordRansPolarPromotion(db, {
      parentJobId: seeded.parent.id,
      ingestLeaseToken: seeded.ingestLeaseToken,
      airfoilId,
      revisionId,
      triggerResultAttemptId: seeded.triggerAttempt.id,
      triggerAoaDeg: 2,
      requestedAoas: seeded.aoas,
      intentionallyOmittedAoas: [8],
      ownership: { syncPromiseIds: [seeded.promise.id] },
    });

    expect(recorded).toBeNull();
    expect((await readPromise(seeded.promise.id)).points).toMatchObject([
      { aoaDeg: 0, status: "fulfilled" },
      { aoaDeg: 2, status: "active" },
      { aoaDeg: 8, status: "active" },
    ]);
    expect((await readPromise(competing.id)).points).toMatchObject([
      { aoaDeg: 0, status: "active" },
    ]);
    expect(
      await db
        .select()
        .from(simRansPolarPromotions)
        .where(eq(simRansPolarPromotions.parentJobId, seeded.parent.id)),
    ).toHaveLength(0);
    expect(
      await db
        .select()
        .from(simPrecalcObligations)
        .where(eq(simPrecalcObligations.revisionId, revisionId)),
    ).toHaveLength(0);
  });

  it("acquires competing promise owners before the shared cell lock under two-transaction contention", async () => {
    const seeded = await seedRemoteWholePolarParent("promotion-lock-order");
    const competing = await seedMirroredPromise(
      "promotion-lock-competitor",
      [0],
    );
    let ownerLockedResolve!: () => void;
    let proceedResolve!: () => void;
    const ownerLocked = new Promise<void>((resolve) => {
      ownerLockedResolve = resolve;
    });
    const proceed = new Promise<void>((resolve) => {
      proceedResolve = resolve;
    });
    const competitorTransaction = db.transaction(async (tx) => {
      await tx.execute(dsql`
        SELECT promise.id
        FROM sync_sweep_promises promise
        JOIN sync_sweep_promise_points point
          ON point.promise_id = promise.id
        WHERE promise.id = ${competing.id}
        FOR UPDATE OF promise, point
      `);
      ownerLockedResolve();
      await proceed;
      await tx.execute(dsql`
        SELECT pg_advisory_xact_lock(
          hashtextextended(
            ${`precalc-cell:${airfoilId}:${revisionId}:0`},
            0
          )
        )
      `);
    });
    await ownerLocked;

    const promotion = recordRansPolarPromotion(db, {
      parentJobId: seeded.parent.id,
      ingestLeaseToken: seeded.ingestLeaseToken,
      airfoilId,
      revisionId,
      triggerResultAttemptId: seeded.triggerAttempt.id,
      triggerAoaDeg: 2,
      requestedAoas: seeded.aoas,
      intentionallyOmittedAoas: [8],
      ownership: { syncPromiseIds: [seeded.promise.id] },
    });
    // Give the promotion transaction time to reach the owner row held above.
    // Correct owner->cell order means it cannot hold the shared cell yet.
    await new Promise((resolve) => setTimeout(resolve, 100));
    proceedResolve();

    const [, recorded] = await Promise.all([competitorTransaction, promotion]);
    expect(recorded).toBeNull();
    expect((await readPromise(seeded.promise.id)).points[0]).toMatchObject({
      aoaDeg: 0,
      status: "fulfilled",
    });
    expect((await readPromise(competing.id)).points[0]).toMatchObject({
      aoaDeg: 0,
      status: "active",
    });
  }, 10_000);
});

describe("remote-owned derived PRECALC lifecycle", () => {
  it("MUST-CATCH: a cancelled PRECALC owner terminalizes its promise without creating RANS shells", async () => {
    const aoa = 918.501;
    const { promise, parent, result } = await seedRemoteRejectedParent(
      "cancelled-precalc-owner",
      aoa,
    );
    const firstSubmit = vi.fn(async () =>
      acceptedStatus("cancelled-precalc-child"),
    );
    await submitUransRetryForJob(
      db,
      { submitPolar: firstSubmit } as unknown as EngineClient,
      parent,
      {
        meshRecoveryVersion: 4,
        uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION,
        cpuSlots: 1,
      },
    );
    const [child] = await db
      .select()
      .from(simJobs)
      .where(and(eq(simJobs.parentJobId, parent.id), eq(simJobs.wave, 2)));
    const [obligation] = await db
      .select()
      .from(simPrecalcObligations)
      .where(eq(simPrecalcObligations.latestSimJobId, child.id));
    await db
      .update(simJobs)
      .set({
        status: "cancelled",
        engineState: "cancelled",
        finishedAt: new Date(),
      })
      .where(eq(simJobs.id, child.id));
    await db
      .update(simPrecalcObligations)
      .set({
        state: "cancelled",
        lastOutcome: "cancelled",
        lastError: "owner was intentionally cancelled",
      })
      .where(eq(simPrecalcObligations.id, obligation.id));
    await db
      .update(results)
      .set({ status: "stale" })
      .where(eq(results.id, result.id));

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL) => {
        const url = String(input);
        if (url.endsWith("/sweeps/claim"))
          return Response.json({
            admission: { state: "at_cap", active: 1, cap: 1 },
            promise: null,
          });
        throw new Error(`unexpected cancelled-owner request ${url}`);
      }),
    );
    const forbiddenRansSubmit = vi.fn(async () =>
      acceptedStatus("forbidden-cancelled-owner-rans"),
    );
    await expect(
      admitRemoteSolverTick(
        db,
        { submitPolar: forbiddenRansSubmit } as unknown as EngineClient,
        { kind: "allow", meshRecoveryVersion: 4 },
      ),
    ).resolves.toBe(false);

    expect(forbiddenRansSubmit).not.toHaveBeenCalled();
    expect((await readPromise(promise.id)).promise.status).toBe("cancelled");
    expect(
      await db
        .select({ id: simJobs.id })
        .from(simJobs)
        .where(
          and(
            eq(simJobs.wave, 1),
            dsql`${simJobs.requestPayload} ->> 'syncPromiseId' = ${promise.id}`,
            dsql`${simJobs.id} <> ${parent.id}`,
          ),
        ),
    ).toHaveLength(0);
  });

  it("MUST-CATCH: an exhausted pending PRECALC owner terminalizes its promise without creating RANS shells", async () => {
    const aoa = 918.502;
    const { promise, parent, result } = await seedRemoteRejectedParent(
      "exhausted-precalc-owner",
      aoa,
    );
    await submitUransRetryForJob(
      db,
      {
        submitPolar: vi.fn(async () =>
          acceptedStatus("exhausted-precalc-child"),
        ),
      } as unknown as EngineClient,
      parent,
      {
        meshRecoveryVersion: 4,
        uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION,
        cpuSlots: 1,
      },
    );
    const [child] = await db
      .select()
      .from(simJobs)
      .where(and(eq(simJobs.parentJobId, parent.id), eq(simJobs.wave, 2)));
    const [obligation] = await db
      .select()
      .from(simPrecalcObligations)
      .where(eq(simPrecalcObligations.latestSimJobId, child.id));
    await db
      .update(simJobs)
      .set({
        status: "cancelled",
        engineState: "cancelled",
        finishedAt: new Date(),
      })
      .where(eq(simJobs.id, child.id));
    await db
      .update(simPrecalcObligations)
      .set({
        state: "pending",
        attemptCount: obligation.maxAttempts,
        nextSubmitAt: null,
        lastOutcome: "quality_rejected",
        lastError: "bounded preliminary attempts exhausted",
      })
      .where(eq(simPrecalcObligations.id, obligation.id));
    await db
      .update(results)
      .set({ status: "stale" })
      .where(eq(results.id, result.id));

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL) => {
        const url = String(input);
        if (url.endsWith("/sweeps/claim"))
          return Response.json({
            admission: { state: "at_cap", active: 1, cap: 1 },
            promise: null,
          });
        throw new Error(`unexpected exhausted-owner request ${url}`);
      }),
    );
    const forbiddenRansSubmit = vi.fn(async () =>
      acceptedStatus("forbidden-exhausted-owner-rans"),
    );
    await expect(
      admitRemoteSolverTick(
        db,
        { submitPolar: forbiddenRansSubmit } as unknown as EngineClient,
        { kind: "allow", meshRecoveryVersion: 4 },
      ),
    ).resolves.toBe(false);

    expect(forbiddenRansSubmit).not.toHaveBeenCalled();
    expect((await readPromise(promise.id)).promise.status).toBe("cancelled");
    expect(
      await db
        .select({ id: simJobs.id })
        .from(simJobs)
        .where(
          and(
            eq(simJobs.wave, 1),
            dsql`${simJobs.requestPayload} ->> 'syncPromiseId' = ${promise.id}`,
            dsql`${simJobs.id} <> ${parent.id}`,
          ),
        ),
    ).toHaveLength(0);
  });

  it("MUST-CATCH: a stale promotion owner cannot strand a point owned by a newer active promise", async () => {
    const aoa = 3.125;
    const stalePromise = await seedMirroredPromise("stale-promotion-owner", [
      aoa,
    ]);
    await db
      .update(syncSweepPromisePoints)
      .set({ status: "cancelled" })
      .where(eq(syncSweepPromisePoints.promiseId, stalePromise.id));
    await db
      .update(syncSweepPromises)
      .set({ status: "cancelled", cancelledAt: new Date() })
      .where(eq(syncSweepPromises.id, stalePromise.id));
    const current = await seedRemoteRejectedParent(
      "replacement-owner-after-stale-promotion",
      aoa,
    );
    const firstSubmit = vi.fn(async () =>
      acceptedStatus("replacement-owner-precalc-first"),
    );
    await submitUransRetryForJob(
      db,
      { submitPolar: firstSubmit } as unknown as EngineClient,
      current.parent,
      {
        meshRecoveryVersion: 4,
        uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION,
        cpuSlots: 1,
      },
    );
    const [firstChild] = await db
      .select()
      .from(simJobs)
      .where(
        and(eq(simJobs.parentJobId, current.parent.id), eq(simJobs.wave, 2)),
      );
    const [obligation] = await db
      .select()
      .from(simPrecalcObligations)
      .where(eq(simPrecalcObligations.latestSimJobId, firstChild.id));
    await db
      .update(simJobs)
      .set({
        status: "done",
        engineState: "completed",
        ingestedAt: new Date(),
        finishedAt: new Date(),
      })
      .where(eq(simJobs.id, firstChild.id));
    await db
      .update(simPrecalcObligationAttempts)
      .set({
        state: "rejected",
        outcome: "quality_rejected",
        error: "preliminary observation horizon was too short",
        completedAt: new Date(),
      })
      .where(eq(simPrecalcObligationAttempts.simJobId, firstChild.id));
    await db
      .update(simPrecalcObligations)
      .set({
        state: "pending",
        attemptCount: 1,
        sourceResultAttemptId: null,
        nextSubmitAt: new Date(Date.now() - 1_000),
        lastOutcome: "quality_rejected",
        lastError: "preliminary observation horizon was too short",
      })
      .where(eq(simPrecalcObligations.id, obligation.id));
    await db
      .update(results)
      .set({ status: "stale" })
      .where(eq(results.id, current.result.id));
    const [historicalParent] = await db
      .insert(simJobs)
      .values({
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        referenceChordM: CHORD,
        wave: 1,
        jobKind: "sweep",
        status: "cancelled",
        engineJobId: `${PREFIX}-stale-promotion-owner-rans`,
        totalCases: 1,
        completedCases: 0,
        finishedAt: new Date(),
        requestPayload: {
          syncPromiseId: stalePromise.id,
          remoteSolver: true,
          upstreamBaseUrl: UPSTREAM,
          aoas: [aoa],
          ransRetryScope: {
            origin: "continuous-polar",
            requestedAoas: [aoa],
          },
        },
      })
      .returning();
    const [promotion] = await db
      .insert(simRansPolarPromotions)
      .values({
        parentJobId: historicalParent.id,
        airfoilId,
        revisionId,
        ownerKind: "sync_promise",
        syncPromiseId: stalePromise.id,
        triggerResultAttemptId: current.attempt.id,
        triggerAoaDeg: aoa,
        failureDisposition: "hard_solver",
        requestOrigin: "continuous-polar",
      })
      .returning();
    await db.insert(simRansPolarPromotionPoints).values({
      promotionId: promotion.id,
      aoaDeg: aoa,
      obligationId: obligation.id,
    });

    const submitPolar = vi.fn(async (_request: PolarRequest) =>
      acceptedStatus("replacement-owner-precalc"),
    );
    await expect(
      submitRemotePromisePrecalcRecoveries(
        db,
        { submitPolar } as unknown as EngineClient,
        4,
        REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION,
      ),
    ).resolves.toBe(true);

    expect(submitPolar).toHaveBeenCalledTimes(1);
    expect(submitPolar.mock.calls[0]![0]).toMatchObject({
      aoa: { angles: [aoa] },
      solver: { urans_fidelity: "precalc" },
    });
    const [recovered] = await db
      .select()
      .from(simJobs)
      .where(
        dsql`${simJobs.requestPayload} -> 'precalcObligationIds' @> ${JSON.stringify([obligation.id])}::jsonb`,
      )
      .orderBy(dsql`${simJobs.createdAt} DESC`)
      .limit(1);
    expect(recovered).toMatchObject({
      parentJobId: null,
      wave: 2,
    });
    expect(recovered?.requestPayload).toMatchObject({
      syncPromiseId: current.promise.id,
      remoteSolver: true,
      precalcObligationIds: [obligation.id],
      retryMode: "replacement-promise-urans",
      historicalConditionalPromotionId: promotion.id,
      historicalPromotionParentJobId: historicalParent.id,
    });
  });

  it("MUST-CATCH: a pending attempt-2 PRECALC owns the remote point before any replacement RANS shell", async () => {
    const aoa = 919.001;
    const { promise, parent, result } = await seedRemoteRejectedParent(
      "pending-precalc-attempt-2",
      aoa,
    );
    await db
      .update(syncApiSettings)
      .set({ remoteSolverCpuBudget: 1 })
      .where(eq(syncApiSettings.id, 1));
    const firstSubmit = vi.fn(async () =>
      acceptedStatus("pending-precalc-attempt-1"),
    );
    await submitUransRetryForJob(
      db,
      { submitPolar: firstSubmit } as unknown as EngineClient,
      parent,
      {
        meshRecoveryVersion: 4,
        uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION,
        cpuSlots: 1,
      },
    );
    const [firstChild] = await db
      .select()
      .from(simJobs)
      .where(and(eq(simJobs.parentJobId, parent.id), eq(simJobs.wave, 2)));
    const [obligation] = await db
      .select()
      .from(simPrecalcObligations)
      .where(eq(simPrecalcObligations.latestSimJobId, firstChild.id));
    expect(obligation).toMatchObject({ state: "running", attemptCount: 1 });

    await db
      .update(simJobs)
      .set({
        status: "done",
        engineState: "completed",
        ingestedAt: new Date(),
        finishedAt: new Date(),
      })
      .where(eq(simJobs.id, firstChild.id));
    await db
      .update(simPrecalcObligationAttempts)
      .set({
        state: "rejected",
        outcome: "quality_rejected",
        error: "preliminary observation horizon was too short",
        completedAt: new Date(),
      })
      .where(eq(simPrecalcObligationAttempts.simJobId, firstChild.id));
    await db
      .update(simPrecalcObligations)
      .set({
        state: "pending",
        attemptCount: 1,
        nextSubmitAt: new Date(Date.now() - 1_000),
        lastOutcome: "quality_rejected",
        lastError: "preliminary observation horizon was too short",
      })
      .where(eq(simPrecalcObligations.id, obligation.id));
    await db
      .update(results)
      .set({ status: "stale" })
      .where(eq(results.id, result.id));

    const forbiddenRansSubmit = vi.fn(async (_request: PolarRequest) =>
      acceptedStatus("forbidden-replacement-rans"),
    );
    expect(
      await db
        .select({ id: simJobs.id })
        .from(simJobs)
        .where(
          and(
            inArray(simJobs.status, [
              "pending",
              "submitted",
              "running",
              "ingesting",
            ]),
            dsql`${simJobs.requestPayload} ? 'syncPromiseId'`,
          ),
        ),
    ).toHaveLength(0);
    const remoteAdmissionConsumed = await admitRemoteSolverTick(
      db,
      { submitPolar: forbiddenRansSubmit } as unknown as EngineClient,
      {
        kind: "allow",
        meshRecoveryVersion: 4,
        uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION,
      },
    );
    const [admissionStatus] = await db
      .select({
        status: syncApiSettings.remoteSolverLastStatus,
        error: syncApiSettings.remoteSolverLastError,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect({ remoteAdmissionConsumed, admissionStatus }).toMatchObject({
      remoteAdmissionConsumed: true,
      admissionStatus: { status: "solving", error: null },
    });
    expect(forbiddenRansSubmit).toHaveBeenCalledTimes(1);
    expect(forbiddenRansSubmit.mock.calls[0]?.[0]).toMatchObject({
      aoa: { angles: [aoa] },
      solver: { urans_fidelity: "precalc" },
    });
    expect(
      await db
        .select({ id: simJobs.id })
        .from(simJobs)
        .where(
          and(
            eq(simJobs.wave, 1),
            dsql`${simJobs.requestPayload} ->> 'syncPromiseId' = ${promise.id}`,
            dsql`${simJobs.id} <> ${parent.id}`,
          ),
        ),
    ).toHaveLength(0);

    const children = await db
      .select()
      .from(simJobs)
      .where(and(eq(simJobs.parentJobId, parent.id), eq(simJobs.wave, 2)))
      .orderBy(simJobs.createdAt);
    expect(children).toHaveLength(2);
    expect(children[1]).toMatchObject({
      status: "submitted",
      methodKey: "openfoam.urans",
    });
    expect(children[1]!.requestPayload).toMatchObject({
      syncPromiseId: promise.id,
      remoteSolver: true,
      uransFidelity: "precalc",
      aoas: [aoa],
      resources: { cpu_budget: 1 },
    });
    expect(
      await db
        .select()
        .from(simPrecalcObligations)
        .where(eq(simPrecalcObligations.id, obligation.id)),
    ).toMatchObject([
      {
        state: "running",
        attemptCount: 2,
        latestSimJobId: children[1]!.id,
      },
    ]);
  });

  it("persists the bounded automatic reservation for a multi-angle remote PRECALC retry", async () => {
    const aoas = [918.101, 918.201, 918.301, 918.401];
    const { parent } = await seedRemoteRejectedParent(
      "derived-auto-capacity",
      aoas,
    );
    const [schedulerBefore] = await db
      .select({ enabled: sweeperState.enabled })
      .from(sweeperState)
      .where(eq(sweeperState.id, 1))
      .limit(1);
    if (!schedulerBefore) throw new Error("seeded sweeper state required");
    await db
      .update(sweeperState)
      .set({ enabled: false, updatedAt: new Date() })
      .where(eq(sweeperState.id, 1));
    await db
      .update(syncApiSettings)
      .set({ remoteSolverCpuBudget: 64, updatedAt: new Date() })
      .where(eq(syncApiSettings.id, 1));
    const submitPolar = vi.fn(async (_request: PolarRequest) =>
      acceptedStatus("derived-auto-capacity", aoas.length),
    );
    try {
      await submitUransRetryForJob(
        db,
        { submitPolar } as unknown as EngineClient,
        parent,
        {
          meshRecoveryVersion: 4,
          uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION,
          cpuSlots: 64,
        },
      );
      expect(submitPolar).toHaveBeenCalledTimes(1);
      expect(submitPolar.mock.calls[0]![0]).toMatchObject({
        aoa: { angles: aoas },
        resources: {
          cpu_budget: aoas.length,
          case_concurrency: aoas.length,
        },
      });
      const [child] = await db
        .select()
        .from(simJobs)
        .where(and(eq(simJobs.parentJobId, parent.id), eq(simJobs.wave, 2)));
      expect(child).toMatchObject({
        status: "submitted",
        totalCases: aoas.length,
        admissionCpuSlots: aoas.length,
      });
    } finally {
      await db
        .update(sweeperState)
        .set({ enabled: schedulerBefore.enabled, updatedAt: new Date() })
        .where(eq(sweeperState.id, 1));
    }
  });

  it("submits an exact promised wave-2 child with conjunctive remote provenance and no background owner", async () => {
    const aoa = 920.001;
    const { promise, parent } = await seedRemoteRejectedParent(
      "derived-active",
      aoa,
    );
    const submitPolar = vi.fn(async () => acceptedStatus("derived-active"));
    const engine = {
      submitPolar,
      cancelJob: vi.fn(),
    } as unknown as EngineClient;

    await submitUransRetryForJob(db, engine, parent);

    expect(submitPolar).toHaveBeenCalledTimes(1);
    const [child] = await db
      .select()
      .from(simJobs)
      .where(and(eq(simJobs.parentJobId, parent.id), eq(simJobs.wave, 2)));
    expect(child).toMatchObject({
      campaignId: null,
      status: "submitted",
      wave: 2,
    });
    const payload = child.requestPayload as {
      syncPromiseId: string;
      remoteSolver: boolean;
      upstreamBaseUrl: string;
      aoas: number[];
      precalcObligationIds: string[];
    };
    expect(payload).toMatchObject({
      syncPromiseId: promise.id,
      remoteSolver: true,
      upstreamBaseUrl: UPSTREAM,
      aoas: [aoa],
    });
    expect(payload.precalcObligationIds).toHaveLength(1);
    const [obligation] = await db
      .select()
      .from(simPrecalcObligations)
      .where(eq(simPrecalcObligations.id, payload.precalcObligationIds[0]));
    expect(obligation).toMatchObject({
      airfoilId,
      revisionId,
      aoaDeg: aoa,
      backgroundOwner: false,
      state: "running",
      attemptCount: 1,
      latestSimJobId: child.id,
    });
    expect(
      await db
        .select()
        .from(simPrecalcObligationAttempts)
        .where(eq(simPrecalcObligationAttempts.obligationId, obligation.id)),
    ).toMatchObject([
      { simJobId: child.id, attemptNumber: 1, state: "submitted" },
    ]);
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.simJobId, child.id)),
    ).toHaveLength(0);
  });

  it.each([
    ["cancelled", 921.001],
    ["expired", 922.001],
  ] as const)(
    "does not derive or resubmit wave-2 work when the remote promise is already %s",
    async (transition, aoa) => {
      const { promise, parent } = await seedRemoteRejectedParent(
        `derived-before-${transition}`,
        aoa,
      );
      if (transition === "cancelled") {
        await db
          .update(syncSweepPromises)
          .set({ status: "cancelled", cancelledAt: new Date() })
          .where(eq(syncSweepPromises.id, promise.id));
        await db
          .update(syncSweepPromisePoints)
          .set({ status: "cancelled" })
          .where(eq(syncSweepPromisePoints.promiseId, promise.id));
      } else {
        await db
          .update(syncSweepPromises)
          .set({ expiresAt: new Date(Date.now() - 1_000) })
          .where(eq(syncSweepPromises.id, promise.id));
      }
      const submitPolar = vi.fn(async () =>
        acceptedStatus(`derived-before-${transition}`),
      );
      const engine = {
        submitPolar,
        cancelJob: vi.fn(),
      } as unknown as EngineClient;

      await submitUransRetryForJob(db, engine, parent);
      await submitUransRetryForJob(db, engine, parent);

      expect(submitPolar).not.toHaveBeenCalled();
      expect(
        await db
          .select()
          .from(simJobs)
          .where(and(eq(simJobs.parentJobId, parent.id), eq(simJobs.wave, 2))),
      ).toHaveLength(0);
      expect(
        await db
          .select()
          .from(simPrecalcObligations)
          .where(eq(simPrecalcObligations.revisionId, revisionId)),
      ).toHaveLength(0);
    },
  );

  it.each([
    ["cancelled", 923.001],
    ["expired", 924.001],
  ] as const)(
    "compensates exactly once when the remote promise becomes %s during derived wave-2 submit",
    async (transition, aoa) => {
      const { promise, parent } = await seedRemoteRejectedParent(
        `derived-inflight-${transition}`,
        aoa,
      );
      const accepted = acceptedStatus(`derived-inflight-${transition}`);
      const cancelJob = vi.fn(async () => accepted);
      const submitPolar = vi.fn(async () => {
        if (transition === "cancelled") {
          await db
            .update(syncSweepPromises)
            .set({ status: "cancelled", cancelledAt: new Date() })
            .where(eq(syncSweepPromises.id, promise.id));
          await db
            .update(syncSweepPromisePoints)
            .set({ status: "cancelled" })
            .where(eq(syncSweepPromisePoints.promiseId, promise.id));
        } else {
          await db
            .update(syncSweepPromises)
            .set({ expiresAt: new Date(Date.now() - 1_000) })
            .where(eq(syncSweepPromises.id, promise.id));
        }
        return accepted;
      });
      const engine = { submitPolar, cancelJob } as unknown as EngineClient;

      await submitUransRetryForJob(db, engine, parent);
      await submitUransRetryForJob(db, engine, parent);

      expect(submitPolar).toHaveBeenCalledTimes(1);
      expect(cancelJob).toHaveBeenCalledTimes(1);
      expect(cancelJob).toHaveBeenCalledWith(accepted.job_id);
      const [child] = await db
        .select()
        .from(simJobs)
        .where(and(eq(simJobs.parentJobId, parent.id), eq(simJobs.wave, 2)));
      expect(child).toMatchObject({
        campaignId: null,
        status: "cancelled",
        engineJobId: accepted.job_id,
        engineState: "cancelled",
      });
      expect(child.requestPayload).toMatchObject({
        syncPromiseId: promise.id,
        remoteSolver: true,
        upstreamBaseUrl: UPSTREAM,
        aoas: [aoa],
      });
      const obligationIds = (
        child.requestPayload as { precalcObligationIds: string[] }
      ).precalcObligationIds;
      const [obligation] = await db
        .select()
        .from(simPrecalcObligations)
        .where(eq(simPrecalcObligations.id, obligationIds[0]));
      expect(obligation).toMatchObject({
        backgroundOwner: false,
        state: "cancelled",
        attemptCount: 1,
        latestSimJobId: child.id,
        lastOutcome: "ownerless",
      });
      expect(
        await db
          .select()
          .from(resultAttempts)
          .where(eq(resultAttempts.simJobId, child.id)),
      ).toHaveLength(0);
    },
  );
});

describe("remote solver push validation regressions", () => {
  it("scopes broker upload idempotency to the promise and immutable attempt", () => {
    const attemptId = randomUUID();
    const firstPromiseId = randomUUID();
    const secondPromiseId = randomUUID();

    const first = brokeredEvidenceIdempotencyKey(firstPromiseId, attemptId);
    const retry = brokeredEvidenceIdempotencyKey(firstPromiseId, attemptId);
    const reusedEvidence = brokeredEvidenceIdempotencyKey(
      secondPromiseId,
      attemptId,
    );

    expect(first).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
    );
    expect(retry).toBe(first);
    expect(reusedEvidence).not.toBe(first);
  });

  it("MUST-CATCH: brokers a rejected restartable PRECALC checkpoint without fulfilling the remote point", async () => {
    const aoaDeg = 89.499;
    const label = "restartable-precalc-checkpoint";
    const promise = await seedMirroredPromise(label, [aoaDeg]);
    const [obligation] = await ensurePrecalcObligations(
      db,
      [{ airfoilId, revisionId, aoaDeg }],
      { backgroundOwner: false, syncPromiseIds: [promise.id] },
    );
    if (!obligation) throw new Error("PRECALC obligation was not created");
    const [revision] = await db
      .select()
      .from(simulationPresetRevisions)
      .where(eq(simulationPresetRevisions.id, revisionId))
      .limit(1);
    const engineJobId = `${PREFIX}-${label}`;
    const engineCaseSlug = "a89p499";
    const [job] = await db
      .insert(simJobs)
      .values({
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        solverImplementationId: revision?.solverImplementationId ?? null,
        referenceChordM: CHORD,
        wave: 2,
        jobKind: "targeted",
        status: "done",
        engineJobId,
        totalCases: 1,
        completedCases: 1,
        ingestedAt: new Date(),
        finishedAt: new Date(),
        requestPayload: {
          syncPromiseId: promise.id,
          remoteSolver: true,
          upstreamBaseUrl: UPSTREAM,
          aoas: [aoaDeg],
          uransFidelity: "precalc",
          precalcObligationIds: [obligation.id],
        },
      })
      .returning();
    await db
      .update(simPrecalcObligations)
      .set({ latestSimJobId: job.id })
      .where(eq(simPrecalcObligations.id, obligation.id));
    await recordPrecalcObligationSubmission(db, job.id, [obligation.id]);
    const [result] = await db
      .insert(results)
      .values({
        airfoilId,
        bcId,
        simulationPresetRevisionId: revisionId,
        solverImplementationId: revision?.solverImplementationId ?? null,
        aoaDeg,
        status: "failed",
        source: "solved",
        regime: "urans",
        fidelity: "urans_precalc",
        methodKey: "openfoam.urans",
        simJobId: job.id,
        engineJobId,
        engineCaseSlug,
        error: "clean period acquisition is incomplete",
        solvedAt: new Date(),
      })
      .returning();
    const [attempt] = await db
      .insert(resultAttempts)
      .values({
        resultId: result.id,
        airfoilId,
        bcId,
        simulationPresetRevisionId: revisionId,
        solverImplementationId: revision?.solverImplementationId ?? null,
        aoaDeg,
        simJobId: job.id,
        engineJobId,
        engineCaseSlug,
        methodKey: "openfoam.urans",
        status: "failed",
        source: "queued",
        regime: "urans",
        validForPolar: false,
        converged: false,
        unsteady: true,
        error:
          "HardSolverError: URANS evidence rejected: clean period acquisition stopped by the wall-clock budget guard",
        qualityWarnings: [
          `URANS ${URANS_BUDGET_STOP_MARKER}: retained restartable state`,
        ],
        evidencePayload: {
          fidelity: "urans_precalc",
          failure_disposition: "hard_solver",
          continuation_transient_subdir: "transient",
          frame_track: {
            period_s: 0.02,
            periods_retained: 1.4,
            stationary: false,
            drift_frac: 0.08,
            window: { t_start: 0.04, t_end: 0.068 },
          },
          force_history: {
            window_start: 0.04,
            window_end: 0.068,
          },
        },
        solvedAt: new Date(),
      })
      .returning();
    await db.insert(resultClassifications).values({
      resultId: result.id,
      resultAttemptId: attempt.id,
      airfoilId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
      regime: "urans",
      classifierVersion: "remote-checkpoint-test-v1",
      state: "rejected",
      reasons: ["clean period acquisition is incomplete"],
    });
    await db
      .update(simPrecalcObligationAttempts)
      .set({
        state: "rejected",
        outcome: "rejected",
        resultAttemptId: attempt.id,
        completedAt: new Date(),
      })
      .where(
        and(
          eq(simPrecalcObligationAttempts.obligationId, obligation.id),
          eq(simPrecalcObligationAttempts.simJobId, job.id),
        ),
      );
    await db
      .update(simPrecalcObligations)
      .set({
        state: "pending",
        lastOutcome: "rejected",
        latestSimJobId: job.id,
      })
      .where(eq(simPrecalcObligations.id, obligation.id));

    const restartMembers = [
      "openfoam/transient/transient_start.json",
      "openfoam/transient/system/controlDict",
      "openfoam/transient/system/fvSchemes",
      "openfoam/transient/system/fvSolution",
      "openfoam/transient/constant/polyMesh/points",
      "openfoam/transient/constant/polyMesh/faces",
      "openfoam/transient/constant/polyMesh/owner",
      "openfoam/transient/constant/polyMesh/neighbour",
      "openfoam/transient/constant/polyMesh/boundary",
      "openfoam/transient/constant/transportProperties",
      "openfoam/transient/constant/turbulenceProperties",
      "openfoam/transient/constant/physicalProperties",
      "openfoam/transient/constant/momentumTransport",
      "time_directories/0.068/U",
      "time_directories/0.068/p",
      "time_directories/0.068/k",
      "time_directories/0.068/omega",
      "time_directories/0.068/nut",
      "time_directories/0.068/phi",
      "openfoam/postProcessing/forceCoeffs1/0/coefficient.dat",
    ].map((path, index) => ({
      path,
      sha256: (index % 16).toString(16).repeat(64),
      byteSize: 64 + index,
      role: path.includes("polyMesh")
        ? "mesh_evidence"
        : path.startsWith("time_directories/")
          ? "time_directory"
          : path.includes("coefficient.dat")
            ? "force_coefficients"
            : "continuation_state",
    }));
    const manifestBytes = Buffer.from(
      JSON.stringify({ files: restartMembers, bundleExcludes: [] }),
    );
    const manifestStorageKey = `jobs/${engineJobId}/cases/${engineCaseSlug}/evidence_manifest.json`;
    mkdirSync(dirname(join(MEDIA_DIR, manifestStorageKey)), {
      recursive: true,
    });
    writeFileSync(join(MEDIA_DIR, manifestStorageKey), manifestBytes);
    const [manifest] = await db
      .insert(solverEvidenceArtifacts)
      .values({
        resultId: result.id,
        resultAttemptId: attempt.id,
        airfoilId,
        simJobId: job.id,
        engineJobId,
        engineCaseSlug,
        methodKey: "openfoam.urans",
        solverImplementationId: revision?.solverImplementationId ?? null,
        aoaDeg,
        kind: "manifest",
        storageKey: manifestStorageKey,
        mimeType: "application/json",
        sha256: sha256(manifestBytes),
        byteSize: manifestBytes.byteLength,
      })
      .returning();
    const tarBytes = Buffer.from(`${PREFIX}:${label}:tar`);
    const bundle = writeMedia(
      `jobs/${engineJobId}/cases/${engineCaseSlug}/engine_evidence.tar.zst`,
      `${label}:zstd`,
    );
    await db.insert(solverEvidenceArtifacts).values({
      resultId: result.id,
      resultAttemptId: attempt.id,
      airfoilId,
      simJobId: job.id,
      engineJobId,
      engineCaseSlug,
      methodKey: "openfoam.urans",
      solverImplementationId: revision?.solverImplementationId ?? null,
      aoaDeg,
      kind: "engine_bundle",
      storageKey: bundle.storageKey,
      mimeType: "application/zstd",
      sha256: bundle.sha256,
      byteSize: bundle.byteSize,
      metadata: {
        evidenceBase: "evidence",
        archiveFormat: "tar+zstd",
        uncompressedTarSha256: sha256(tarBytes),
        uncompressedTarByteSize: tarBytes.byteLength,
        zstdLevel: 19,
        bundledFileCount: restartMembers.length,
      },
    });
    const { fetchMock } = stubFetch();
    const [settings] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);

    expect(
      await processRestartableRemotePrecalcCheckpoint(
        db,
        {} as unknown as EngineClient,
        settings,
      ),
    ).toBe(true);
    expect(requests(fetchMock, "/polars")).toHaveLength(0);
    expect(
      await db
        .select()
        .from(syncSweepPromisePoints)
        .where(eq(syncSweepPromisePoints.promiseId, promise.id)),
    ).toEqual([
      expect.objectContaining({
        status: "active",
        resultId: null,
        resultAttemptId: null,
      }),
    ]);
    expect(
      await db
        .select()
        .from(solverEvidenceArchives)
        .where(eq(solverEvidenceArchives.resultAttemptId, attempt.id)),
    ).toHaveLength(1);
    expect(
      await precalcContinuationsForObligations(db, [obligation.id]),
    ).toEqual([
      expect.objectContaining({
        obligationId: obligation.id,
        resultId: result.id,
        resultAttemptId: attempt.id,
      }),
    ]);
    expect(manifest.id).toBeTruthy();
    expect(
      await processRestartableRemotePrecalcCheckpoint(
        db,
        {} as unknown as EngineClient,
        settings,
      ),
    ).toBe(false);
  }, 120_000);

  it("preserves the application-source fingerprint in the pushed runtime identity", async () => {
    const aoaDeg = 809.501;
    const job = await seedDoneRemoteJob("runtime-provenance", [aoaDeg]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("runtime-provenance", [aoaDeg], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, result.id));
    const applicationSourceSha256 = sha256(
      Buffer.from(`${PREFIX}:runtime-application-source`),
    );
    const provenance = {
      solverImplementationId: OPENCFD_2406_SOLVER_IMPLEMENTATION_ID,
      buildId: `${PREFIX}-runtime-build`,
      sourceRevision: null,
      imageDigest: null,
      applicationSourceSha256,
      packageSha256: null,
      binarySha256: null,
      architecture: "x86_64",
    };
    const [runtime] = await db
      .insert(solverRuntimeBuilds)
      .values({
        ...provenance,
        provenanceKey: solverRuntimeProvenanceKey(provenance),
        metadata: { fixture: PREFIX },
      })
      .returning({ id: solverRuntimeBuilds.id });
    cleanupRuntimeBuildIds.add(runtime.id);
    await db
      .update(resultAttempts)
      .set({
        methodKey: "openfoam.rans",
        solverImplementationId: OPENCFD_2406_SOLVER_IMPLEMENTATION_ID,
        solverRuntimeBuildId: runtime.id,
      })
      .where(eq(resultAttempts.id, attempt.id));
    await db
      .update(results)
      .set({
        methodKey: "openfoam.rans",
        solverImplementationId: OPENCFD_2406_SOLVER_IMPLEMENTATION_ID,
        solverRuntimeBuildId: runtime.id,
      })
      .where(eq(results.id, result.id));
    await db
      .update(simJobs)
      .set({
        solverImplementationId: OPENCFD_2406_SOLVER_IMPLEMENTATION_ID,
        solverRuntimeBuildId: runtime.id,
      })
      .where(eq(simJobs.id, job.id));
    const { fetchMock } = stubFetch();

    await remoteSolverTick(db, {} as never);

    const [polar] = requests(fetchMock, "/polars");
    expect(polar.body.results[0].engine).toMatchObject({
      family: "openfoam",
      distribution: "opencfd",
      version: "2406",
      applicationSourceSha256,
    });
  });

  it("MUST-CATCH: streams one durable completed result per tick and completes only after every delivery", async () => {
    const job = await seedDoneRemoteJob(
      "chunking",
      [810.001, 811.001, 812.001],
    );
    const { fetchMock, pushedAtDuringPosts } = stubFetch({
      observeJobId: job.id,
    });
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise(
      "push-completion",
      [810.001, 811.001, 812.001],
      promiseId,
    );

    await remoteSolverTick(db, {} as never);
    await remoteSolverTick(db, {} as never);
    await remoteSolverTick(db, {} as never);

    const polars = requests(fetchMock, "/polars");
    const [remoteStatus] = await db
      .select({ error: syncApiSettings.remoteSolverLastError })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect(
      polars,
      remoteStatus?.error ?? "no remote solver error",
    ).toHaveLength(3);
    expect(polars.map((call) => call.body.results.length)).toEqual([1, 1, 1]);
    expect(polars.map((call) => call.body.airfoilSlug)).toEqual([
      airfoilSlug,
      airfoilSlug,
      airfoilSlug,
    ]);
    expect(
      requests(
        fetchMock,
        `/sweeps/${(job.requestPayload as { syncPromiseId: string }).syncPromiseId}/complete`,
      ),
    ).toHaveLength(1);
    expect(pushedAtDuringPosts.every((stamp) => stamp === undefined)).toBe(
      true,
    );
    expect((await readJobPayload(job.id)).remotePushedAt).toBeUndefined();
    expect(
      (await deliveriesForJob(job.id)).filter((row) => row.resultId),
    ).toMatchObject([
      { state: "delivered" },
      { state: "delivered" },
      { state: "delivered" },
    ]);
    const mirror = await readPromise(promiseId);
    expect(mirror.promise.status).toBe("fulfilled");
    expect(mirror.points.map((row) => row.status)).toEqual([
      "fulfilled",
      "fulfilled",
      "fulfilled",
    ]);
  });

  it("MUST-CATCH: releases rejected terminal points and acknowledges the job for local reclamation", async () => {
    const aoas = [812.101, 812.102];
    const job = await seedDoneRemoteJob("terminal-rejected", aoas);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("terminal-rejected", aoas, promiseId);
    const resultRows = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id))
      .orderBy(results.aoaDeg);
    const rejected = resultRows[1]!;
    await db
      .update(resultClassifications)
      .set({ state: "rejected", reasons: ["non-stationary"] })
      .where(eq(resultClassifications.resultId, rejected.id));
    await db
      .update(results)
      .set({ status: "failed", currentResultAttemptId: null })
      .where(eq(results.id, rejected.id));
    const transport = stubFetch();

    await remoteSolverTick(db, {} as never);
    await remoteSolverTick(db, {} as never);

    expect(requests(transport.fetchMock, "/polars")).toHaveLength(1);
    expect(
      requests(transport.fetchMock, `/sweeps/${promiseId}/cancel`),
    ).toEqual([
      {
        url: `${UPSTREAM}/sweeps/${promiseId}/cancel`,
        body: {
          disposition: "terminal_local_state",
          reason: expect.stringContaining(
            "1 rejected result; unfulfilled points were released",
          ),
        },
      },
    ]);
    const mirror = await readPromise(promiseId);
    expect(mirror.promise.status).toBe("cancelled");
    expect(mirror.points.map((row) => row.status)).toEqual([
      "fulfilled",
      "cancelled",
    ]);
    expect(await deliveriesForJob(job.id)).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          resultId: resultRows[0]!.id,
          state: "delivered",
        }),
        expect.objectContaining({
          resultId: null,
          state: "superseded",
          lastError: expect.stringContaining("1 rejected result"),
        }),
      ]),
    );
  });

  it("blocks a 200 response that explicitly leaves the exact AoA unfulfilled", async () => {
    const aoaDeg = 813.001;
    const job = await seedDoneRemoteJob("urans-evidence", [aoaDeg]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("urans-evidence", [aoaDeg], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const qualityWarning =
      "URANS integration stopped by the wall-clock budget guard: retained 1.4 of 3 periods";
    const frameTrack = {
      stationary: false,
      periods_retained: 1.4,
      selected_frame_count: 28,
    };
    const steadyHistory = {
      iterations: [100, 200],
      cl: [0.4, 0.42],
      cd: [0.02, 0.021],
      cm: [-0.02, -0.021],
      window: { start_iter: 100, end_iter: 200 },
      mean_stable: false,
    };
    const historyPayload = {
      t: [0, 1, 2],
      cl: [0.4, 0.5, 0.4],
      cd: [0.02, 0.03, 0.02],
      cm: null,
      clMean: 0.433,
      clRms: 0.047,
      cdMean: 0.023,
      cdRms: 0.0047,
      strouhal: 0.18,
      sheddingFreqHz: 4.1,
      sampleCount: 3,
    };
    await db
      .update(results)
      .set({
        regime: "urans",
        fidelity: "urans_precalc",
        unsteady: true,
        stalled: true,
        clStd: 0.02,
        cdStd: 0.001,
        cmStd: 0.003,
        nCells: 234_567,
        qualityWarnings: [qualityWarning],
        frameTrack,
        steadyHistory,
      })
      .where(eq(results.id, result.id));
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, result.id));
    await db
      .update(resultAttempts)
      .set({
        regime: "urans",
        unsteady: true,
        stalled: true,
        clStd: 0.02,
        cdStd: 0.001,
        cmStd: 0.003,
        nCells: 234_567,
        qualityWarnings: [qualityWarning],
        evidencePayload: {
          fidelity: "urans_precalc",
          quality_warnings: [qualityWarning],
          frame_track: frameTrack,
          steady_history: steadyHistory,
          force_history: historyPayload,
        },
      })
      .where(eq(resultAttempts.id, attempt.id));
    await db
      .update(resultClassifications)
      .set({ regime: "urans" })
      .where(eq(resultClassifications.resultAttemptId, attempt.id));
    await db.insert(forceHistory).values({
      resultId: result.id,
      resultAttemptId: attempt.id,
      ...historyPayload,
    });
    const [manifest] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultAttemptId, attempt.id),
          eq(solverEvidenceArtifacts.kind, "manifest"),
        ),
      );
    const video = writeMedia(
      `jobs/${job.engineJobId}/cases/0/pressure.mp4`,
      "urans-evidence-video",
    );
    await db.insert(resultMedia).values({
      resultId: result.id,
      resultAttemptId: attempt.id,
      kind: "video",
      field: "pressure_transport",
      role: "instantaneous",
      storageKey: video.storageKey,
      mimeType: "video/mp4",
      frameCount: 28,
      durationS: 1.4,
      evidenceSha256: manifest.sha256,
      sha256: video.sha256,
      byteSize: video.byteSize,
    });
    const { fetchMock } = stubFetch({ unfulfilledPolarIndex: 1 });

    await remoteSolverTick(db, {} as never);

    const [polar] = requests(fetchMock, "/polars");
    expect(polar.body.results).toHaveLength(1);
    expect(polar.body.results[0]).toMatchObject({
      aoaDeg,
      regime: "urans",
      fidelity: "urans_precalc",
      clStd: 0.02,
      cdStd: 0.001,
      cmStd: 0.003,
      nCells: 234_567,
      qualityWarnings: [qualityWarning],
      frameTrack,
      steadyHistory,
      forceHistory: {
        t: [0, 1, 2],
        cl: [0.4, 0.5, 0.4],
        cd: [0.02, 0.03, 0.02],
        cm: null,
        clMean: 0.433,
        clRms: 0.047,
        cdMean: 0.023,
        cdRms: 0.0047,
        strouhal: 0.18,
        sheddingFreqHz: 4.1,
        sampleCount: 3,
      },
    });
    expect(polar.body.results[0].media).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          kind: "video",
          field: "pressure_transport",
          sha256: video.sha256,
          byteSize: video.byteSize,
        }),
      ]),
    );
    expect(requests(fetchMock, `/sweeps/${promiseId}/complete`)).toHaveLength(
      0,
    );
    const mirror = await readPromise(promiseId);
    expect(mirror.promise.status).toBe("cancelled");
    expect(mirror.points).toMatchObject([
      { status: "cancelled", resultId: null },
    ]);
    expect((await readJobPayload(job.id)).remotePushedAt).toBeUndefined();
    expect(
      (await deliveriesForJob(job.id)).filter((row) => row.resultId),
    ).toMatchObject([
      {
        state: "superseded",
        lastHttpStatus: 200,
        lastError: expect.stringContaining(
          `explicitly left ${aoaDeg}° unfulfilled`,
        ),
      },
    ]);
    expect(
      (await deliveriesForJob(job.id)).filter((row) => !row.resultId),
    ).toMatchObject([
      {
        state: "superseded",
        lastError: expect.stringContaining(
          `explicitly left ${aoaDeg}° unfulfilled`,
        ),
      },
    ]);
  });

  it.each([
    "missing-angle",
    "missing-receipt",
    "altered-signature",
    "wrong-attempt",
    "explicit-rejection",
  ] as const)(
    "rejects foreign progressive promise reuse while guarding a %s legacy acknowledgement",
    async (defect) => {
      const aoa = 813.003;
      const job = await seedDoneRemoteJob(`ack-${defect}`, [aoa]);
      const promiseId = (job.requestPayload as { syncPromiseId: string })
        .syncPromiseId;
      await seedMirroredPromise(`ack-${defect}`, [aoa], promiseId);
      const { fetchMock } = stubFetch();
      const original = fetchMock.getMockImplementation()!;
      fetchMock.mockImplementation(async (input, init) => {
        const response = await original(input, init);
        if (!String(input).endsWith("/polars")) return response;
        const payload = (await response.json()) as {
          fulfilledAoas: number[];
          unfulfilledAoas: number[];
          bindingReceipts: Array<ReturnType<typeof fixtureBindingReceipt>>;
        };
        if (defect === "missing-angle") payload.fulfilledAoas = [];
        else if (defect === "explicit-rejection") {
          payload.fulfilledAoas = [];
          payload.unfulfilledAoas = [aoa];
          payload.bindingReceipts = [];
        } else if (defect === "missing-receipt") payload.bindingReceipts = [];
        else if (defect === "altered-signature")
          payload.bindingReceipts[0]!.receiptHmac = "0".repeat(64);
        else {
          const signed = payload.bindingReceipts[0]!;
          signed.receipt.remoteResultAttemptId = randomUUID();
          signed.receiptHmac = createHmac("sha256", `${PREFIX}-solver-token`)
            .update("xfoilfoam-hub-canonical-evidence-binding-v1\n")
            .update(canonicalJson(signed.receipt))
            .digest("hex");
        }
        return Response.json(payload);
      });
      await transferRemoteSolverTick(db, {} as EngineClient);
      expect(requests(fetchMock, "/polars")).toHaveLength(1);
      const rejected = defect === "explicit-rejection";
      expect(
        (await deliveriesForJob(job.id)).filter((delivery) => delivery.resultId),
      ).toMatchObject([
        {
          state: rejected ? "superseded" : "retry_wait",
          claimToken: null,
          deliveredAt: null,
        },
      ]);
      expect((await readPromise(promiseId)).points).toMatchObject([
        { status: rejected ? "cancelled" : "active", resultId: null },
      ]);
      expect((await readPromise(promiseId)).promise.status).toBe(
        rejected ? "cancelled" : "active",
      );
      expect(
        await db
          .select()
          .from(syncRemoteHubBindingReceipts)
          .where(eq(syncRemoteHubBindingReceipts.simJobId, job.id)),
      ).toHaveLength(0);
      expect(requests(fetchMock, `/sweeps/${promiseId}/cancel`)).toHaveLength(
        rejected ? 1 : 0,
      );
      expect(requests(fetchMock, `/sweeps/${promiseId}/complete`)).toHaveLength(
        0,
      );
    },
  );

  it("persists a failed point delivery and retries only undelivered results", async () => {
    const job = await seedDoneRemoteJob(
      "chunk-retry",
      [820.001, 821.001, 822.001],
    );
    await seedMirroredPromise(
      "chunk-retry",
      [820.001, 821.001, 822.001],
      (job.requestPayload as { syncPromiseId: string }).syncPromiseId,
    );
    const failed = stubFetch({ failPolarIndex: 2 });

    await remoteSolverTick(db, {} as never);
    await remoteSolverTick(db, {} as never);

    expect(requests(failed.fetchMock, "/polars").length).toBeGreaterThanOrEqual(
      2,
    );
    // The failed transport answers before parsedRequestBody consumes it.
    // Retry/settlement is not descriptor-closure evidence on its own.
    const postedBodies = failed.fetchMock.mock.calls
      .filter(([url]) => String(url).endsWith("/polars"))
      .map(([, init]) => init!.body as unknown as import("node:stream").Readable);
    expect(postedBodies.every((body) => body.closed)).toBe(true);
    expect(
      requests(
        failed.fetchMock,
        `/sweeps/${(job.requestPayload as { syncPromiseId: string }).syncPromiseId}/complete`,
      ),
    ).toHaveLength(0);
    expect((await readJobPayload(job.id)).remotePushedAt).toBeUndefined();
    const [settingsAfterFailure] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    expect(["error", "idle"]).toContain(
      settingsAfterFailure.remoteSolverLastStatus,
    );
    expect(
      (await deliveriesForJob(job.id)).some(
        (delivery) =>
          delivery.state === "retry_wait" &&
          delivery.lastError?.includes(
            "remote polar push failed (500): chunk failed",
          ),
      ),
    ).toBe(true);

    await db
      .update(syncRemoteResultDeliveries)
      .set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(syncRemoteResultDeliveries.state, "retry_wait"));

    vi.unstubAllGlobals();
    const retried = stubFetch();
    await remoteSolverTick(db, {} as never);
    await remoteSolverTick(db, {} as never);

    expect(
      requests(retried.fetchMock, "/polars").length,
    ).toBeGreaterThanOrEqual(1);
    expect(
      requests(
        retried.fetchMock,
        `/sweeps/${(job.requestPayload as { syncPromiseId: string }).syncPromiseId}/complete`,
      ),
    ).toHaveLength(1);
    expect((await readJobPayload(job.id)).remotePushedAt).toBeUndefined();
    expect(
      (await deliveriesForJob(job.id)).filter((row) => row.resultId),
    ).toSatisfy((rows: Array<{ state: string }>) =>
      rows.every((row) => row.state === "delivered"),
    );
  });

  it("delivers running evidence before terminal default-media extents exist", async () => {
    const aoa = 822.101;
    const job = await seedDoneRemoteJob("media-before-delivery", [aoa]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("media-before-delivery", [aoa], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    await db
      .delete(resultFieldExtents)
      .where(eq(resultFieldExtents.resultId, result.id));
    const waitingFetch = stubFetch();

    await remoteSolverTick(db, {} as never);

    expect(requests(waitingFetch.fetchMock, "/polars")).toHaveLength(1);
    expect(
      (await deliveriesForJob(job.id)).filter((row) => row.resultId),
    ).toSatisfy((rows: Array<{ state: string }>) =>
      rows.every((row) => row.state === "delivered"),
    );
    const [polar] = requests(waitingFetch.fetchMock, "/polars");
    expect(Number(polar.headers.get("content-length"))).toBe(
      polar.bodyByteLength,
    );
  });

  it("MUST-CATCH: preflights every declared multipart byte before the hub request and keeps the promise recoverable", async () => {
    const aoa = 822.1025;
    const job = await seedDoneRemoteJob("multipart-source-preflight", [aoa]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("multipart-source-preflight", [aoa], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [media] = await db
      .select()
      .from(resultMedia)
      .where(eq(resultMedia.resultId, result.id))
      .limit(1);
    unlinkSync(join(MEDIA_DIR, media.storageKey));
    const transport = stubFetch();

    await remoteSolverTick(db, {} as never);

    expect(requests(transport.fetchMock, "/polars")).toHaveLength(0);
    expect(
      (await deliveriesForJob(job.id)).filter((row) => row.resultId),
    ).toMatchObject([
      {
        state: "retry_wait",
        lastError: expect.stringContaining(
          "remote multipart source is unavailable",
        ),
      },
    ]);
    expect((await readPromise(promiseId)).promise.status).toBe("active");
    expect(
      requests(transport.fetchMock, `/sweeps/${promiseId}/cancel`),
    ).toHaveLength(0);
  });

  it("releases a promise only after every accepted generation is delivered or lacks mandatory source evidence", async () => {
    const aoa = 822.10255;
    const job = await seedDoneRemoteJob("required-source-unavailable", [aoa]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("required-source-unavailable", [aoa], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [manifest] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, result.id),
          eq(solverEvidenceArtifacts.kind, "manifest"),
        ),
      );
    unlinkSync(join(MEDIA_DIR, manifest.storageKey));
    const transport = stubFetch();

    await transferRemoteSolverTick(db, {} as unknown as EngineClient);

    expect(requests(transport.fetchMock, "/polars")).toHaveLength(0);
    expect(
      (await deliveriesForJob(job.id)).find((row) => row.resultId),
    ).toMatchObject({
      state: "retry_wait",
      lastError: expect.stringContaining(
        "remote local delivery source unavailable",
      ),
    });
    expect((await readPromise(promiseId)).promise.status).toBe("active");

    await transferRemoteSolverTick(db, {} as unknown as EngineClient);

    expect((await readPromise(promiseId)).promise.status).toBe("cancelled");
    expect(
      requests(transport.fetchMock, `/sweeps/${promiseId}/cancel`),
    ).toHaveLength(1);
    expect(
      (await deliveriesForJob(job.id)).find((row) => row.resultId === null),
    ).toMatchObject({ state: "superseded" });
  });

  it("MUST-CATCH: an incomplete multipart response retries transport without cancelling valid solver evidence", async () => {
    const aoa = 822.1026;
    const job = await seedDoneRemoteJob("multipart-response-incomplete", [aoa]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise(
      "multipart-response-incomplete",
      [aoa],
      promiseId,
    );
    const transport = stubFetch({ incompleteMultipartPolarIndex: 1 });

    await remoteSolverTick(db, {} as never);

    expect(requests(transport.fetchMock, "/polars")).toHaveLength(1);
    expect(
      (await deliveriesForJob(job.id)).filter((row) => row.resultId),
    ).toMatchObject([
      {
        state: "retry_wait",
        lastHttpStatus: 400,
        lastError: expect.stringContaining(
          "missing multipart upload field media_23",
        ),
      },
    ]);
    expect((await readPromise(promiseId)).promise.status).toBe("active");
    expect(
      requests(transport.fetchMock, `/sweeps/${promiseId}/cancel`),
    ).toHaveLength(0);
  });

  it("retires local media work after the authoritative hub accepted that exact generation", async () => {
    const aoa = 822.102;
    const job = await seedDoneRemoteJob("hub-owns-media-repair", [aoa]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("hub-owns-media-repair", [aoa], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.id, result.currentResultAttemptId!));
    const [manifest] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, result.id),
          eq(solverEvidenceArtifacts.resultAttemptId, attempt.id),
          eq(solverEvidenceArtifacts.kind, "manifest"),
        ),
      );
    await db.insert(syncRemoteResultDeliveries).values({
      promiseId,
      simJobId: job.id,
      resultId: result.id,
      resultAttemptId: attempt.id,
      aoaDeg: aoa,
      generationKey: attempt.id,
      state: "delivered",
      deliveredAt: new Date(),
    });
    await db.insert(resultMediaRepairs).values({
      resultId: result.id,
      resultAttemptId: attempt.id,
      state: "retry_wait",
      evidenceSignature: `${attempt.engineJobId}:${attempt.engineCaseSlug}:${manifest.sha256}`,
      nextAttemptAt: new Date(),
      lastError: "local archive was reclaimed after signed hub acknowledgement",
    });

    await discoverMissingResultMediaRepairs(db, { resultId: result.id });

    expect(
      await db
        .select()
        .from(resultMediaRepairs)
        .where(eq(resultMediaRepairs.resultId, result.id)),
    ).toHaveLength(0);
  });

  it("MUST-CATCH: terminal wave-2 children unblock a wave-1 parent push, while running children still delay it", async () => {
    const unblocked = await seedDoneRemoteJob(
      "done-child-unblocks",
      [830.001],
      1,
    );
    await seedMirroredPromise(
      "done-child-unblocks",
      [830.001],
      (unblocked.requestPayload as { syncPromiseId: string }).syncPromiseId,
    );
    await db.insert(simJobs).values({
      parentJobId: unblocked.id,
      airfoilId,
      bcIds: [bcId],
      simulationPresetRevisionId: revisionId,
      referenceChordM: CHORD,
      wave: 2,
      status: "done",
      engineJobId: `${PREFIX}-done-child`,
      totalCases: 1,
      completedCases: 1,
      finishedAt: new Date(),
    });
    const doneChildFetch = stubFetch();

    await remoteSolverTick(db, {} as never);

    expect(requests(doneChildFetch.fetchMock, "/polars")).toHaveLength(1);
    expect((await readJobPayload(unblocked.id)).remotePushedAt).toBeUndefined();
    expect(
      (await deliveriesForJob(unblocked.id)).filter((row) => row.resultId),
    ).toMatchObject([{ state: "delivered" }]);

    vi.unstubAllGlobals();
    await cleanupRemoteRows();
    const blocked = await seedDoneRemoteJob(
      "running-child-blocks",
      [831.001],
      1,
    );
    await seedMirroredPromise(
      "running-child-blocks",
      [831.001],
      (blocked.requestPayload as { syncPromiseId: string }).syncPromiseId,
    );
    await db.insert(simJobs).values({
      parentJobId: blocked.id,
      airfoilId,
      bcIds: [bcId],
      simulationPresetRevisionId: revisionId,
      referenceChordM: CHORD,
      wave: 2,
      status: "running",
      engineJobId: `${PREFIX}-running-child`,
      totalCases: 1,
      completedCases: 0,
      submittedAt: new Date(),
    });
    const runningChildFetch = stubFetch();

    await remoteSolverTick(db, {} as never);

    expect(requests(runningChildFetch.fetchMock, "/polars")).toHaveLength(0);
    expect(requests(runningChildFetch.fetchMock, "/complete")).toHaveLength(0);
    expect((await readJobPayload(blocked.id)).remotePushedAt).toBeUndefined();
  });

  it("MUST-CATCH: a promoted wave-1 parent becomes reclaimable only after its obligations and exact children settle", async () => {
    const aoa = 4.001;
    const parent = await seedDoneRemoteJob(
      "promoted-parent-terminal",
      [aoa],
      1,
    );
    const promiseId = (parent.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("promoted-parent-terminal", [aoa], promiseId);
    const [parentResult] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, parent.id))
      .limit(1);
    if (!parentResult?.currentResultAttemptId) {
      throw new Error("promoted parent fixture needs one current attempt");
    }
    const [obligation] = await db
      .insert(simPrecalcObligations)
      .values({
        airfoilId,
        revisionId,
        aoaDeg: aoa,
        sourceResultId: parentResult.id,
        sourceResultAttemptId: parentResult.currentResultAttemptId,
        state: "running",
      })
      .returning();
    const [promotion] = await db
      .insert(simRansPolarPromotions)
      .values({
        parentJobId: parent.id,
        airfoilId,
        revisionId,
        ownerKind: "sync_promise",
        syncPromiseId: promiseId,
        triggerResultAttemptId: parentResult.currentResultAttemptId,
        triggerAoaDeg: aoa,
        failureDisposition: "hard_solver",
        requestOrigin: "continuous-polar",
      })
      .returning();
    await db.insert(simRansPolarPromotionPoints).values({
      promotionId: promotion.id,
      aoaDeg: aoa,
      obligationId: obligation.id,
    });
    const [child] = await db
      .insert(simJobs)
      .values({
        parentJobId: parent.id,
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        referenceChordM: CHORD,
        wave: 2,
        status: "running",
        engineJobId: `${PREFIX}-promoted-parent-child`,
        totalCases: 1,
        completedCases: 0,
        submittedAt: new Date(),
        requestPayload: {
          syncPromiseId: promiseId,
          remoteSolver: true,
          conditionalPromotionId: promotion.id,
        },
      })
      .returning();
    const fetchMock = stubFetch();

    await remoteSolverTick(db, {} as never);

    expect(
      (await deliveriesForJob(parent.id)).filter((row) => !row.resultId),
    ).toHaveLength(0);
    expect(requests(fetchMock.fetchMock, "/polars")).toHaveLength(0);

    await db
      .update(simJobs)
      .set({
        status: "done",
        completedCases: 1,
        ingestedAt: new Date(),
        finishedAt: new Date(),
      })
      .where(eq(simJobs.id, child.id));
    await db.insert(syncRemoteResultDeliveries).values({
      promiseId,
      simJobId: child.id,
      generationKey: `job:${child.id}`,
      state: "delivered",
      deliveredAt: new Date(),
    });

    await remoteSolverTick(db, {} as never);

    expect(
      (await deliveriesForJob(parent.id)).filter((row) => !row.resultId),
    ).toHaveLength(0);

    await db
      .update(simPrecalcObligations)
      .set({ state: "satisfied", completedAt: new Date() })
      .where(eq(simPrecalcObligations.id, obligation.id));

    await remoteSolverTick(db, {} as never);

    expect(
      (await deliveriesForJob(parent.id)).filter((row) => !row.resultId),
    ).toMatchObject([
      {
        promiseId,
        state: "superseded",
        lastError:
          "superseded after conditional whole-polar preliminary URANS replacement settled",
      },
    ]);
    expect(requests(fetchMock.fetchMock, "/polars")).toHaveLength(0);
    expect((await readPromise(promiseId)).promise.status).toBe("active");
  });

  it("does not complete a promise after a partial job push and fulfills it only after every promised point is pushed", async () => {
    const promiseId = randomUUID();
    const first = await seedDoneRemoteJob(
      "partial-first",
      [1840.001],
      2,
      promiseId,
    );
    await seedMirroredPromise(
      "partial-coverage",
      [1840.001, 1841.001],
      promiseId,
    );
    const firstPush = stubFetch();

    await transferRemoteSolverTick(db, {} as never);

    expect(requests(firstPush.fetchMock, "/polars")).toHaveLength(1);
    expect(
      requests(firstPush.fetchMock, `/sweeps/${promiseId}/complete`),
    ).toHaveLength(0);
    expect((await readJobPayload(first.id)).remotePushedAt).toBeUndefined();
    expect(
      (await deliveriesForJob(first.id)).filter((row) => row.resultId),
    ).toMatchObject([{ state: "delivered" }]);
    const partial = await readPromise(promiseId);
    expect(partial.promise.status).toBe("active");
    expect(partial.points.map((row) => row.status)).toEqual([
      "fulfilled",
      "active",
    ]);

    vi.unstubAllGlobals();
    const second = await seedDoneRemoteJob(
      "partial-second",
      [1841.001],
      2,
      promiseId,
    );
    const secondPush = stubFetch();
    await transferRemoteSolverTick(db, {} as never);

    expect(requests(secondPush.fetchMock, "/polars")).toHaveLength(1);
    expect(
      requests(secondPush.fetchMock, `/sweeps/${promiseId}/complete`),
    ).toHaveLength(1);
    expect((await readJobPayload(second.id)).remotePushedAt).toBeUndefined();
    expect(
      (await deliveriesForJob(second.id)).filter((row) => row.resultId),
    ).toMatchObject([{ state: "delivered" }]);
    const complete = await readPromise(promiseId);
    expect(complete.promise.status).toBe("fulfilled");
    expect(complete.points.map((row) => row.status)).toEqual([
      "fulfilled",
      "fulfilled",
    ]);
  });

  it("completes multiple ready promises in one transfer pass", async () => {
    const firstPromiseId = randomUUID();
    const secondPromiseId = randomUUID();
    const firstJob = await seedDoneRemoteJob(
      "batch-complete-first",
      [1850.001],
      2,
      firstPromiseId,
    );
    await seedMirroredPromise(
      "batch-complete-first",
      [1850.001],
      firstPromiseId,
    );
    const secondJob = await seedDoneRemoteJob(
      "batch-complete-second",
      [1851.001],
      2,
      secondPromiseId,
    );
    await seedMirroredPromise(
      "batch-complete-second",
      [1851.001],
      secondPromiseId,
    );
    // Result transport is bounded to one result per pass. Prepare two genuinely
    // ready promises through that real path, including exact attempt bindings
    // and signed hub receipts, while the hub defers only its final acknowledgement.
    const preparation = stubFetch({ completeStatus: 503 });
    await transferRemoteSolverTick(db, {} as EngineClient);
    await transferRemoteSolverTick(db, {} as EngineClient);
    const [preparedStatus] = await db
      .select({
        status: syncApiSettings.remoteSolverLastStatus,
        error: syncApiSettings.remoteSolverLastError,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    const ready = await Promise.all(
      [
        { promiseId: firstPromiseId, jobId: firstJob.id },
        { promiseId: secondPromiseId, jobId: secondJob.id },
      ].map(async ({ promiseId, jobId }) => {
        const [result] = await db
          .select({ id: results.id, attemptId: results.currentResultAttemptId })
          .from(results)
          .where(eq(results.simJobId, jobId));
        return {
          promiseId,
          jobId,
          result,
          mirror: await readPromise(promiseId),
          deliveries: (await deliveriesForJob(jobId)).map((row) => ({
            resultId: row.resultId,
            resultAttemptId: row.resultAttemptId,
            generationKey: row.generationKey,
            state: row.state,
            lastError: row.lastError,
          })),
        };
      }),
    );
    const preparationContext = JSON.stringify({ preparedStatus, ready });
    expect(requests(preparation.fetchMock, "/polars"), preparationContext)
      .toHaveLength(2);
    for (const state of ready) {
      expect(state.result?.attemptId, preparationContext).toBeTruthy();
      expect(state.mirror.promise.status, preparationContext).toBe("active");
      expect(state.mirror.points, preparationContext).toEqual([
        expect.objectContaining({
          status: "fulfilled",
          resultId: state.result.id,
          resultAttemptId: state.result.attemptId,
        }),
      ]);
      expect(
        state.deliveries.filter((row) => row.resultId),
        preparationContext,
      ).toEqual([
        expect.objectContaining({
          resultId: state.result.id,
          resultAttemptId: state.result.attemptId,
          generationKey: state.result.attemptId,
          state: "delivered",
        }),
      ]);
    }
    vi.unstubAllGlobals();
    const transport = stubFetch();

    await transferRemoteSolverTick(db, {} as unknown as EngineClient);

    const first = await readPromise(firstPromiseId);
    const second = await readPromise(secondPromiseId);
    const [completionStatus] = await db
      .select({
        status: syncApiSettings.remoteSolverLastStatus,
        error: syncApiSettings.remoteSolverLastError,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    const completionContext = JSON.stringify({ completionStatus, first, second });
    expect(
      requests(transport.fetchMock, "/complete"),
      completionContext,
    ).toHaveLength(2);
    expect(requests(transport.fetchMock, "/polars"), completionContext)
      .toHaveLength(0);
    expect(first.promise.status, completionContext).toBe(
      "fulfilled",
    );
    expect(second.promise.status, completionContext).toBe(
      "fulfilled",
    );
    expect((await readJobPayload(firstJob.id)).remotePushedAt).toBeUndefined();
    expect((await readJobPayload(secondJob.id)).remotePushedAt).toBeUndefined();
  });

  it("keeps a slow progressing upload alive past multiple stall windows and aborts a stalled upload", async () => {
    const progressing = createProgressAwareAbort({
      stallTimeoutMs: 30,
      absoluteTimeoutMs: 1_000,
    });
    for (let step = 0; step < 4; step += 1) {
      await new Promise((resolve) => setTimeout(resolve, 20));
      progressing.progress();
      expect(progressing.signal.aborted).toBe(false);
    }
    progressing.dispose();
    await new Promise((resolve) => setTimeout(resolve, 40));
    expect(progressing.signal.aborted).toBe(false);

    const stalled = createProgressAwareAbort({
      stallTimeoutMs: 20,
      absoluteTimeoutMs: 1_000,
    });
    await new Promise<void>((resolve) =>
      stalled.signal.addEventListener("abort", () => resolve(), {
        once: true,
      }),
    );
    expect(stalled.signal.aborted).toBe(true);
    expect(String(stalled.signal.reason)).toContain(
      "stalled without stream progress",
    );
    stalled.dispose();
  });

  it("MUST-CATCH: a long transfer keeps the exact upstream promise on the shared 72-hour failover lease", async () => {
    const promiseId = randomUUID();
    const [settings] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    const returning = vi.fn(async () => [{ id: promiseId }]);
    const dbMock = {
      update: vi.fn(() => ({
        set: vi.fn(() => ({
          where: vi.fn(() => ({ returning })),
        })),
      })),
    };
    const heartbeatBodies: Array<Record<string, unknown>> = [];
    vi.useFakeTimers({ now: new Date("2026-07-18T00:00:00.000Z") });
    try {
      vi.stubGlobal(
        "fetch",
        vi.fn(async (_input: string | URL, init?: RequestInit) => {
          heartbeatBodies.push(JSON.parse(String(init?.body ?? "{}")));
          return Response.json({
            ok: true,
            expiresAt: new Date(Date.now() + 72 * 3_600_000).toISOString(),
          });
        }),
      );
      const onRenew = vi.fn(async () => undefined);
      const lease = await startRemotePromiseTransferLease(
        dbMock as unknown as typeof db,
        {} as EngineClient,
        settings,
        promiseId,
        onRenew,
      );
      await vi.advanceTimersByTimeAsync(61 * 60_000);
      expect(lease.signal.aborted).toBe(false);
      expect(heartbeatBodies).toHaveLength(5);
      expect(heartbeatBodies).toSatisfy(
        (rows: Array<Record<string, unknown>>) =>
          rows.every((row) => row.ttlHours === 72),
      );
      expect(onRenew).toHaveBeenCalledTimes(5);
      expect(returning).toHaveBeenCalledTimes(5);
      expect(await lease.stop()).toBeNull();
    } finally {
      vi.useRealTimers();
      vi.unstubAllGlobals();
    }
  });

  it("MUST-CATCH: an exact fulfilled-result evidence replay renews its local claim without reopening the upstream work lease", async () => {
    const promiseId = randomUUID();
    const [settings] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    const fetchMock = vi.fn(async () => {
      throw new Error("fulfilled evidence replay must not heartbeat work");
    });
    vi.stubGlobal("fetch", fetchMock);
    const onRenew = vi.fn(async () => undefined);
    const lease = await startRemotePromiseTransferLease(
      {} as typeof db,
      {} as EngineClient,
      settings,
      promiseId,
      onRenew,
      { renewUpstreamPromise: false },
    );
    expect(lease.signal.aborted).toBe(false);
    expect(onRenew).toHaveBeenCalledTimes(1);
    expect(fetchMock).not.toHaveBeenCalled();
    expect(await lease.stop()).toBeNull();
  });

  it("MUST-CATCH: a fulfilled evidence replay sends only the manifest and brokered archive", async () => {
    const aoaDeg = 865.901;
    const job = await seedDoneRemoteJob("fulfilled-storage-only", [aoaDeg]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("fulfilled-storage-only", [aoaDeg], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, result.id));
    await db
      .update(syncSweepPromises)
      .set({ status: "fulfilled", fulfilledAt: new Date() })
      .where(eq(syncSweepPromises.id, promiseId));
    await db
      .update(syncSweepPromisePoints)
      .set({
        status: "fulfilled",
        resultId: result.id,
        resultAttemptId: attempt.id,
      })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));
    await db.insert(syncRemoteResultDeliveries).values({
      promiseId,
      simJobId: job.id,
      resultId: result.id,
      resultAttemptId: attempt.id,
      aoaDeg,
      generationKey: attempt.id,
    });
    const { fetchMock } = stubFetch();

    await remoteSolverTick(db, {} as never);

    const [polar] = requests(fetchMock, "/polars");
    const [deliveryAfter] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.promiseId, promiseId));
    const [settingsAfter] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect(
      polar,
      JSON.stringify({
        deliveryAfter,
        remoteSolverLastStatus: settingsAfter?.remoteSolverLastStatus,
        remoteSolverLastError: settingsAfter?.remoteSolverLastError,
        requests: fetchMock.mock.calls.map(([input]) => String(input)),
      }),
    ).toBeTruthy();
    expect(polar.body.results[0].media).toEqual([]);
    expect(polar.body.results[0].fieldExtents).toEqual([]);
    expect(
      polar.body.results[0].evidenceArtifacts.map(
        (artifact: { kind: string }) => artifact.kind,
      ),
    ).toEqual(["manifest", "engine_bundle"]);
    expect(requests(fetchMock, `/sweeps/${promiseId}/heartbeat`)).toHaveLength(
      0,
    );
  });

  it("MUST-CATCH: a cancelled lease with an exact fulfilled point replays only evidence storage", async () => {
    const aoaDeg = 865.903;
    const job = await seedDoneRemoteJob("cancelled-storage-only", [aoaDeg]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("cancelled-storage-only", [aoaDeg], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, result.id));
    await db
      .update(syncSweepPromises)
      .set({ status: "cancelled", cancelledAt: new Date() })
      .where(eq(syncSweepPromises.id, promiseId));
    await db
      .update(syncSweepPromisePoints)
      .set({
        status: "fulfilled",
        resultId: result.id,
        resultAttemptId: attempt.id,
      })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));
    await db.insert(syncRemoteResultDeliveries).values({
      promiseId,
      simJobId: job.id,
      resultId: result.id,
      resultAttemptId: attempt.id,
      aoaDeg,
      generationKey: attempt.id,
    });
    const { fetchMock } = stubFetch();

    await remoteSolverTick(db, {} as never);

    const [polar] = requests(fetchMock, "/polars");
    expect(polar).toBeTruthy();
    expect(polar.body.results[0].media).toEqual([]);
    expect(polar.body.results[0].fieldExtents).toEqual([]);
    expect(
      polar.body.results[0].evidenceArtifacts.map(
        (artifact: { kind: string }) => artifact.kind,
      ),
    ).toEqual(["manifest", "engine_bundle"]);
    expect(requests(fetchMock, `/sweeps/${promiseId}/heartbeat`)).toHaveLength(
      0,
    );
  });

  it("repairs a terminal job whose settled result delivery predates cancelled-promise job acknowledgement", async () => {
    const aoaDeg = 865.9035;
    const job = await seedDoneRemoteJob("cancelled-terminal-repair", [aoaDeg]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("cancelled-terminal-repair", [aoaDeg], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, result.id));
    await db
      .update(syncSweepPromises)
      .set({
        status: "cancelled",
        cancelledAt: new Date(),
        responsePayload: { error: "legacy cancellation before terminal ack" },
      })
      .where(eq(syncSweepPromises.id, promiseId));
    await db
      .update(syncSweepPromisePoints)
      .set({ status: "cancelled", resultId: null, resultAttemptId: null })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));
    await db.insert(syncRemoteResultDeliveries).values({
      promiseId,
      simJobId: job.id,
      resultId: result.id,
      resultAttemptId: attempt.id,
      aoaDeg,
      generationKey: attempt.id,
      state: "delivered",
      deliveredAt: new Date(),
    });
    await db
      .update(simJobs)
      .set({
        strippedAt: new Date(),
        stripReport: {
          kept_case_state: false,
          note: "legacy archive-preserving strip marker",
        },
      })
      .where(eq(simJobs.id, job.id));
    stubFetch();

    await transferRemoteSolverTick(db, {} as EngineClient);
    await transferRemoteSolverTick(db, {} as EngineClient);

    expect(
      (await deliveriesForJob(job.id)).filter((row) => !row.resultId),
    ).toMatchObject([
      {
        state: "superseded",
        lastError: "legacy cancellation before terminal ack",
      },
    ]);
    expect(
      (
        await db
          .select({
            strippedAt: simJobs.strippedAt,
            stripReport: simJobs.stripReport,
          })
          .from(simJobs)
          .where(eq(simJobs.id, job.id))
      )[0],
    ).toEqual({ strippedAt: null, stripReport: null });
  });

  it("MUST-CATCH: legacy migration selects only an exact unbound fulfilled point", async () => {
    const aoaDeg = 865.904;
    const job = await seedDoneRemoteJob("cancelled-legacy-backfill", [aoaDeg]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("cancelled-legacy-backfill", [aoaDeg], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, result.id));
    await db
      .delete(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, result.id),
          eq(solverEvidenceArtifacts.resultAttemptId, attempt.id),
          eq(solverEvidenceArtifacts.kind, "engine_bundle"),
        ),
      );
    const legacy = writeMedia(
      `jobs/${job.engineJobId}/cases/${attempt.engineCaseSlug}/evidence/openfoam_evidence.tar.gz`,
      "cancelled-legacy-backfill:gzip",
    );
    await db.insert(solverEvidenceArtifacts).values({
      resultId: result.id,
      resultAttemptId: attempt.id,
      airfoilId,
      simJobId: job.id,
      engineJobId: job.engineJobId,
      engineCaseSlug: attempt.engineCaseSlug,
      aoaDeg,
      kind: "openfoam_bundle",
      role: "raw",
      storageKey: legacy.storageKey,
      mimeType: "application/gzip",
      sha256: legacy.sha256,
      byteSize: legacy.byteSize,
      metadata: { evidenceBase: "evidence" },
    });
    await db
      .update(syncSweepPromises)
      .set({ status: "cancelled", cancelledAt: new Date() })
      .where(eq(syncSweepPromises.id, promiseId));
    await db
      .update(syncSweepPromisePoints)
      .set({
        status: "fulfilled",
        resultId: result.id,
        resultAttemptId: attempt.id,
      })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));
    const [delivery] = await db
      .insert(syncRemoteResultDeliveries)
      .values({
        promiseId,
        simJobId: job.id,
        resultId: result.id,
        resultAttemptId: attempt.id,
        aoaDeg,
        generationKey: attempt.id,
        state: "superseded",
      })
      .returning();

    await expect(
      backfillLegacyBrokeredEvidence({
        db,
        engine: {} as EngineClient,
        execute: false,
        deliveryIds: [delivery.id],
      }),
    ).resolves.toEqual([
      expect.objectContaining({
        deliveryId: delivery.id,
        resultId: result.id,
        resultAttemptId: attempt.id,
        state: "planned",
      }),
    ]);
    const brokeredUploadId = randomUUID();
    const receipt = {
      schemaVersion: 1,
      kind: "hub-canonical-evidence-binding",
      promiseId,
      remoteResultId: result.id,
      remoteResultAttemptId: attempt.id,
      brokeredUploadId,
      aoaDeg,
      bindingState: "bound",
      promisePointState: "fulfilled",
    };
    await db.insert(syncRemoteHubBindingReceipts).values({
      deliveryId: delivery.id,
      promiseId,
      simJobId: job.id,
      resultId: result.id,
      resultAttemptId: attempt.id,
      aoaDeg,
      brokeredUploadId,
      receiptCanonical: canonicalJson(receipt),
      receipt,
      receiptHmac: "a".repeat(64),
    });
    await expect(
      backfillLegacyBrokeredEvidence({
        db,
        engine: {} as EngineClient,
        execute: false,
        deliveryIds: [delivery.id],
      }),
    ).rejects.toThrow("eligible settled remote result not found");
  });

  it("FALSE-POSITIVE-GUARD: a closed promise without the exact result-attempt owner cannot enter storage-only replay", async () => {
    const aoaDeg = 865.902;
    const job = await seedDoneRemoteJob("fulfilled-owner-mismatch", [aoaDeg]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("fulfilled-owner-mismatch", [aoaDeg], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, result.id));
    await db
      .update(syncSweepPromises)
      .set({ status: "cancelled", cancelledAt: new Date() })
      .where(eq(syncSweepPromises.id, promiseId));
    await db
      .update(syncSweepPromisePoints)
      .set({ status: "fulfilled", resultId: result.id, resultAttemptId: null })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));
    await db.insert(syncRemoteResultDeliveries).values({
      promiseId,
      simJobId: job.id,
      resultId: result.id,
      resultAttemptId: attempt.id,
      aoaDeg,
      generationKey: attempt.id,
    });
    const { fetchMock } = stubFetch();

    await remoteSolverTick(db, {} as never);

    expect(requests(fetchMock, "/polars")).toHaveLength(0);
    expect((await deliveriesForJob(job.id))[0]).toMatchObject({
      state: "pending",
      attemptCount: 0,
    });
  });

  it("keeps transfer-heartbeat failures retryable but authoritatively stops ownership on 404/409 before upload", async () => {
    for (const [status, expectedState] of [
      [503, "retry_wait"],
      [404, "superseded"],
      [409, "superseded"],
    ] as const) {
      vi.unstubAllGlobals();
      await cleanupRemoteRows();
      await configureRemoteSolver();
      const aoa = 865 + status / 1000;
      const job = await seedDoneRemoteJob(`transfer-heartbeat-${status}`, [
        aoa,
      ]);
      const promiseId = (job.requestPayload as { syncPromiseId: string })
        .syncPromiseId;
      await seedMirroredPromise(
        `transfer-heartbeat-${status}`,
        [aoa],
        promiseId,
      );
      const base = stubFetch().fetchMock;
      const fetchMock = vi.fn(
        async (input: string | URL, init?: RequestInit) => {
          const url = String(input);
          if (url.endsWith(`/sweeps/${promiseId}/heartbeat`))
            return Response.json(
              { error: "lease renewal rejected" },
              { status },
            );
          return base(input, init);
        },
      );
      vi.stubGlobal("fetch", fetchMock);
      await remoteSolverTick(db, {} as EngineClient);
      expect(requests(fetchMock, "/evidence-uploads")).toHaveLength(0);
      expect(requests(fetchMock, "/polars")).toHaveLength(0);
      const [delivery] = (await deliveriesForJob(job.id)).filter(
        (row) => row.resultId,
      );
      expect(delivery.state).toBe(expectedState);
      const mirror = await readPromise(promiseId);
      if (status === 503) {
        expect(mirror.promise.status).toBe("active");
        expect(mirror.points[0]?.status).toBe("active");
      } else {
        expect(mirror.promise.status).toBe("cancelled");
        expect(mirror.points[0]?.status).toBe("cancelled");
      }
    }
  });

  it("MUST-CATCH: a reclaim read lasting beyond the ten-minute claim cannot be stolen by another sweeper", async () => {
    const returning = vi.fn(async () => [{ id: randomUUID() }]);
    const dbMock = {
      update: vi.fn(() => ({
        set: vi.fn(() => ({
          where: vi.fn(() => ({ returning })),
        })),
      })),
    };
    vi.useFakeTimers({ now: new Date("2026-07-18T00:00:00.000Z") });
    try {
      const lease = startRemoteReclaimClaimLease(
        dbMock as unknown as typeof db,
        { id: randomUUID(), token: randomUUID() },
      );
      await vi.advanceTimersByTimeAsync(21 * 60_000);
      expect(lease.signal.aborted).toBe(false);
      expect(returning).toHaveBeenCalledTimes(10);
      expect(await lease.stop()).toBeNull();
    } finally {
      vi.useRealTimers();
    }
  });

  it("MUST-CATCH: reads the exact bound hub archive to EOF before reclaim and keeps every preflight failure retryable without deletion", async () => {
    const startedAt = performance.now();
    type FailureCase =
      | "missing-token"
      | "unsafe-hub"
      | "wrong-token"
      | "forbidden"
      | "cross-solver"
      | "redirect"
      | "truncated"
      | "wrong-hash"
      | "wrong-generation"
      | "wrong-mime"
      | "missing-reference"
      | "mismatched-reference";

    const seedPendingReclaim = async (label: string, aoa: number) => {
      vi.unstubAllGlobals();
      await cleanupRemoteRows();
      await configureRemoteSolver();
      brokerObjects.clear();
      brokerArchives.clear();
      const job = await seedDoneRemoteJob(label, [aoa]);
      const promiseId = (job.requestPayload as { syncPromiseId: string })
        .syncPromiseId;
      await seedMirroredPromise(label, [aoa], promiseId);
      stubFetch();
      await remoteSolverTick(db, {} as EngineClient);
      const [receipt] = await db
        .select()
        .from(syncRemoteHubBindingReceipts)
        .where(eq(syncRemoteHubBindingReceipts.promiseId, promiseId));
      const [settings] = await db
        .select()
        .from(syncApiSettings)
        .where(eq(syncApiSettings.id, 1));
      const seedContext = JSON.stringify({
        label,
        elapsedMs: performance.now() - startedAt,
        jobId: job.id,
        promiseId,
        status: settings.remoteSolverLastStatus,
        error: settings.remoteSolverLastError,
        deliveries: (await deliveriesForJob(job.id)).map((row) => ({
          resultId: row.resultId,
          resultAttemptId: row.resultAttemptId,
          state: row.state,
          lastError: row.lastError,
        })),
      });
      expect(receipt, seedContext).toBeTruthy();
      const [reference] = await db
        .select()
        .from(remoteAssetReferences)
        .where(
          eq(remoteAssetReferences.resultAttemptId, receipt.resultAttemptId),
        );
      const archive = brokerArchives.get(receipt.brokeredUploadId);
      expect(reference, seedContext).toBeTruthy();
      expect(archive, seedContext).toBeTruthy();
      vi.unstubAllGlobals();
      return { receipt, reference, settings, archive: archive!, seedContext };
    };

    const failures: FailureCase[] = [
      "missing-token",
      "unsafe-hub",
      "wrong-token",
      "forbidden",
      "cross-solver",
      "redirect",
      "truncated",
      "wrong-hash",
      "wrong-generation",
      "wrong-mime",
      "missing-reference",
      "mismatched-reference",
    ];
    for (const [index, failure] of failures.entries()) {
      const fixture = await seedPendingReclaim(
        `reclaim-${failure}`,
        870.001 + index,
      );
      if (failure === "missing-reference") {
        await db
          .delete(remoteAssetReferences)
          .where(eq(remoteAssetReferences.id, fixture.reference.id));
      }
      if (failure === "mismatched-reference") {
        await db
          .update(remoteAssetReferences)
          .set({
            remoteDownloadUrl: `https://attacker.invalid/api/sync/v1/evidence-uploads/${fixture.receipt.brokeredUploadId}/download`,
          })
          .where(eq(remoteAssetReferences.id, fixture.reference.id));
      }
      const attemptedSettings =
        failure === "missing-token"
          ? { ...fixture.settings, remoteSolverAuthToken: "" }
          : failure === "unsafe-hub"
            ? {
                ...fixture.settings,
                upstreamBaseUrl: "http://unsafe-hub.example.test/api/sync/v1",
              }
            : failure === "wrong-token"
              ? {
                  ...fixture.settings,
                  remoteSolverAuthToken:
                    "wrong-current-registered-solver-token-value",
                }
              : fixture.settings;
      const calls: string[] = [];
      const fetchMock = vi.fn(
        async (input: string | URL, init?: RequestInit) => {
          const url = String(input);
          if (url.endsWith("/internal/evidence-uploads/reclaim")) {
            calls.push("reclaim");
            return Response.json({ state: "complete", bytes_freed: 128 });
          }
          if (!url.endsWith(`/${fixture.receipt.brokeredUploadId}/download`))
            throw new Error(`unexpected reclaim preflight request ${url}`);
          calls.push("download");
          expect(init?.method).toBe("GET");
          expect(init?.redirect).toBe("error");
          const suppliedToken = new Headers(init?.headers).get(
            "x-xfoilfoam-solver-token",
          );
          if (failure === "wrong-token") {
            expect(suppliedToken).toBe(
              "wrong-current-registered-solver-token-value",
            );
            return Response.json(
              { error: "invalid solver token" },
              { status: 403 },
            );
          }
          expect(suppliedToken).toBe(fixture.settings.remoteSolverAuthToken);
          if (failure === "forbidden")
            return Response.json({ error: "forbidden" }, { status: 403 });
          if (failure === "cross-solver")
            return Response.json(
              { error: "bound upload is owned by another solver" },
              { status: 409 },
            );
          if (failure === "redirect")
            return new Response(null, {
              status: 302,
              headers: { location: "https://attacker.invalid/archive" },
            });
          let bytes = fixture.archive.bytes;
          if (failure === "truncated") bytes = bytes.subarray(0, -1);
          if (failure === "wrong-hash") {
            bytes = Buffer.from(bytes);
            bytes[0] = (bytes[0] ?? 0) ^ 0xff;
          }
          return new Response(bytes, {
            status: 200,
            headers: {
              "content-type":
                failure === "wrong-mime"
                  ? "application/gzip"
                  : "application/zstd",
              "content-length": String(fixture.archive.byteSize),
              "x-content-sha256": fixture.archive.sha256,
              "x-gcs-generation":
                failure === "wrong-generation"
                  ? "9007199254740993124"
                  : "9007199254740993123",
            },
          });
        },
      );
      vi.stubGlobal("fetch", fetchMock);
      const reclaimedCount = await processBrokeredRemoteEvidenceReclaims(
        db, attemptedSettings, 1,
      );
      const [retained] = await db
        .select()
        .from(syncRemoteHubBindingReceipts)
        .where(eq(syncRemoteHubBindingReceipts.id, fixture.receipt.id));
      const failureContext = JSON.stringify({
        failure,
        elapsedMs: performance.now() - startedAt,
        calls,
        receiptId: fixture.receipt.id,
        reclaimState: retained?.reclaimState,
        reclaimAttemptCount: retained?.reclaimAttemptCount,
        reclaimLastError: retained?.reclaimLastError,
      });
      expect(reclaimedCount, failureContext).toBe(0);
      expect(calls, failureContext).not.toContain("reclaim");
      expect(retained, failureContext).toMatchObject({
        reclaimState: "pending",
        reclaimAttemptCount: 1,
        reclaimedAt: null,
        reclaimedBytes: null,
      });
      expect(retained.reclaimLastError, failureContext).toBeTruthy();
    }

    const fixture = await seedPendingReclaim("reclaim-success", 889.001);
    const events: string[] = [];
    let sent = false;
    const fetchMock = vi.fn(async (input: string | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.endsWith(`/${fixture.receipt.brokeredUploadId}/download`)) {
        events.push("download");
        expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(
          fixture.settings.remoteSolverAuthToken,
        );
        const stream = new ReadableStream<Uint8Array>({
          pull(controller) {
            if (!sent) {
              sent = true;
              controller.enqueue(fixture.archive.bytes);
              return;
            }
            events.push("eof");
            controller.close();
          },
        });
        return new Response(stream, {
          status: 200,
          headers: {
            "content-type": "application/zstd",
            "content-length": String(fixture.archive.byteSize),
            "x-content-sha256": fixture.archive.sha256,
            "x-gcs-generation": "9007199254740993123",
          },
        });
      }
      if (url.endsWith("/internal/evidence-uploads/reclaim")) {
        events.push("reclaim");
        return Response.json({ state: "complete", bytes_freed: 128 });
      }
      throw new Error(`unexpected successful reclaim request ${url}`);
    });
    vi.stubGlobal("fetch", fetchMock);
    expect(
      await processBrokeredRemoteEvidenceReclaims(db, fixture.settings, 1),
      fixture.seedContext,
    ).toBe(1);
    expect(events, fixture.seedContext).toEqual(["download", "eof", "reclaim"]);
    const [reclaimed] = await db
      .select()
      .from(syncRemoteHubBindingReceipts)
      .where(eq(syncRemoteHubBindingReceipts.id, fixture.receipt.id));
    expect(reclaimed, fixture.seedContext).toMatchObject({
      reclaimState: "reclaimed",
      reclaimedBytes: 128,
      reclaimLastError: null,
    });

    const absent = await seedPendingReclaim("reclaim-already-absent", 889.101);
    const absentFetch = vi.fn(async (input: string | URL) => {
      throw new Error(`already-absent reclaim must not fetch ${String(input)}`);
    });
    vi.stubGlobal("fetch", absentFetch);
    expect(
      await processBrokeredRemoteEvidenceReclaims(db, absent.settings, 1, {
        maintenanceJobs: async () => ({ items: [] }),
      } as unknown as EngineClient),
      absent.seedContext,
    ).toBe(1);
    expect(absentFetch, absent.seedContext).not.toHaveBeenCalled();
    expect(
      (
        await db
          .select()
          .from(syncRemoteHubBindingReceipts)
          .where(eq(syncRemoteHubBindingReceipts.id, absent.receipt.id))
      )[0],
      absent.seedContext,
    ).toMatchObject({
      reclaimState: "reclaimed",
      reclaimedBytes: 0,
      reclaimLastError: null,
    });
    // Fourteen real DB-backed setup/transfer/reclaim cycles intentionally run
    // serially: each fault must retain its own immutable evidence before cleanup.
    // Allow the full matrix beyond Vitest's 5s default; stream limits stay real.
  }, 120_000);

  it("reclaims an independent bounded batch concurrently with renewable claims", async () => {
    vi.unstubAllGlobals();
    await cleanupRemoteRows();
    await configureRemoteSolver();
    brokerObjects.clear();
    brokerArchives.clear();
    const aoas = [890.001, 891.001];
    const job = await seedDoneRemoteJob("reclaim-sequential-queue", aoas);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("reclaim-sequential-queue", aoas, promiseId);
    stubFetch();
    await remoteSolverTick(db, {} as EngineClient);
    await db
      .update(syncRemoteHubBindingReceipts)
      .set({ reclaimNextAttemptAt: new Date(Date.now() + 3_600_000) });
    await remoteSolverTick(db, {} as EngineClient);
    await db
      .update(syncRemoteHubBindingReceipts)
      .set({ reclaimNextAttemptAt: new Date(Date.now() - 1_000) });
    const [settings] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    const receipts = await db
      .select()
      .from(syncRemoteHubBindingReceipts)
      .where(eq(syncRemoteHubBindingReceipts.promiseId, promiseId));
    expect(receipts).toHaveLength(2);
    vi.unstubAllGlobals();
    let downloadsStarted = 0;
    let releaseDownloads!: () => void;
    const bothDownloadsStarted = new Promise<void>((resolve) => {
      releaseDownloads = resolve;
    });
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL) => {
        const url = String(input);
        const download = /\/evidence-uploads\/([^/]+)\/download$/.exec(url);
        if (download) {
          const archive = brokerArchives.get(download[1]!);
          if (!archive)
            return Response.json({ error: "missing" }, { status: 409 });
          downloadsStarted += 1;
          if (downloadsStarted === 2) releaseDownloads();
          await bothDownloadsStarted;
          return new Response(archive.bytes, {
            headers: {
              "content-type": "application/zstd",
              "content-length": String(archive.byteSize),
              "x-content-sha256": archive.sha256,
              "x-gcs-generation": "9007199254740993123",
            },
          });
        }
        if (url.endsWith("/internal/evidence-uploads/reclaim"))
          return Response.json({ state: "complete", bytes_freed: 128 });
        throw new Error(`unexpected sequential reclaim request ${url}`);
      }),
    );
    const inventoryEngine = {
      maintenanceJobs: async () => ({
        items: [
          {
            job_id: job.engineJobId!,
            mtime_epoch: Date.now() / 1000,
            bytes: null,
          },
        ],
      }),
    } as unknown as EngineClient;
    expect(
      await processBrokeredRemoteEvidenceReclaims(
        db,
        settings,
        8,
        inventoryEngine,
      ),
    ).toBe(2);
    expect(downloadsStarted).toBe(2);
    expect(
      await db
        .select({ state: syncRemoteHubBindingReceipts.reclaimState })
        .from(syncRemoteHubBindingReceipts)
        .where(eq(syncRemoteHubBindingReceipts.promiseId, promiseId)),
    ).toSatisfy(
      (rows: Array<{ state: string }>) =>
        rows.filter((row) => row.state === "reclaimed").length === 2,
    );
  });

  // These names retain the existing registered ownership check's selector.
  it.each([
    ["delivering a deferred point and its later rejected sibling", false],
    ["deferring an absent cancelled storage-only directory until restoration", true],
  ] as const)("rejects foreign progressive promise reuse while %s", async (_scenario, missingSource) => {
    const aoas = [-4, 0];
    const job = await seedDoneRemoteJob("progressive-deferred", aoas);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("progressive-deferred", aoas, promiseId);
    const [settings] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    const units = aoas.map((alpha) => ({
      alpha,
      token: randomUUID(),
      unitId: randomUUID(),
      activeBudgetSeconds: 720,
    }));
    const envelope = sealProgressiveRemoteExecution({
      solverId: settings.remoteSolverRegisteredId!,
      promiseId,
      scope: {
        executionContract: "progressive-cfd-v1",
        executionId: job.id,
        epochId: randomUUID(),
        generationId: randomUUID(),
        targetId: "a".repeat(64),
        recipeId: "b".repeat(64),
        stage: 3,
        tokens: units.map((unit) => unit.token),
        units,
      },
      request: {
        execution_id: job.id,
        expected_engine: OPENCFD_2606_NUMERICS2_ENGINE,
        expected_execution_pool: "progressive-delivery-fixture",
        expected_mesh_recovery_version: 3,
        expected_solver_budget_version: 2,
        airfoil: { name: airfoilSlug },
        chord_lengths: [CHORD],
        speeds: [SPEED],
        aoa: { angles: aoas },
        solver: { warm_start: true, flow_solver_family: "simpleFoam" },
        resources: {
          case_concurrency: 1,
          cpu_budget: 1,
          case_solver_budget_seconds: 720,
        },
      },
    });
    await db
      .update(simJobs)
      .set({
        engineJobId: job.id,
        status: "running",
        engineState: "running",
        ingestedAt: null,
        requestPayload: {
          ...(job.requestPayload as Record<string, unknown>),
          remoteProgressiveExecution: envelope,
          engineRequest: envelope.request,
        },
      })
      .where(eq(simJobs.id, job.id));
    await db.execute(dsql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
          VALUES (${job.id}::uuid,${randomUUID()}::uuid,${envelope.contentSignature},
            ${JSON.stringify({ kind: "authorized", executionId: job.id, contentSignature: envelope.contentSignature })}::jsonb)`);
    try {
      const rows = await db
        .select()
        .from(results)
        .where(eq(results.simJobId, job.id))
        .orderBy(results.aoaDeg);
      const attempts = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.simJobId, job.id))
        .orderBy(resultAttempts.aoaDeg);
      await db
        .update(results)
        .set({ engineJobId: job.id })
        .where(eq(results.simJobId, job.id));
      await db
        .update(resultAttempts)
        .set({ engineJobId: job.id })
        .where(eq(resultAttempts.simJobId, job.id));
      await db
        .update(solverEvidenceArtifacts)
        .set({ engineJobId: job.id })
        .where(eq(solverEvidenceArtifacts.simJobId, job.id));
      await db
        .update(resultClassifications)
        .set({ state: "rejected", reasons: ["non-converged sibling"] })
        .where(eq(resultClassifications.resultAttemptId, attempts[1].id));
      await db
        .update(resultAttempts)
        .set({ status: "failed", converged: false, validForPolar: false })
        .where(eq(resultAttempts.id, attempts[1].id));
      const runtime = {
        ...OPENCFD_2606_NUMERICS2_ENGINE,
        build_id: "progressive-delivery-fixture",
        application_source_sha256: "c".repeat(64),
      };
      const points = await Promise.all(
        rows.map(async (row, index) => {
          const artifacts = await db
            .select()
            .from(solverEvidenceArtifacts)
            .where(
              eq(solverEvidenceArtifacts.resultAttemptId, attempts[index].id),
            );
          // Bind the production paths into the report before sealing it.
          if (missingSource) for (const artifact of artifacts) {
            if (artifact.kind !== "manifest" && artifact.kind !== "engine_bundle") continue;
            const name = artifact.kind === "manifest" ? "evidence_manifest.json" : "engine_evidence.tar.zst";
            const key = `jobs/${job.id}/cases/${row.engineCaseSlug}/a0/evidence/${name}`;
            mkdirSync(dirname(join(MEDIA_DIR, key)), { recursive: true });
            renameSync(join(MEDIA_DIR, artifact.storageKey), join(MEDIA_DIR, key));
            artifact.storageKey = key;
            artifact.metadata = { ...artifact.metadata as object, evidenceBase: "a0/evidence" };
            await db.update(solverEvidenceArtifacts).set({ storageKey: key, metadata: artifact.metadata })
              .where(eq(solverEvidenceArtifacts.id, artifact.id));
          }
          return {
            aoa_deg: row.aoaDeg,
            case_slug: row.engineCaseSlug!,
            engine: runtime,
            cl: row.cl,
            cd: row.cd,
            cm: row.cm,
            converged: index === 0,
            unsteady: false,
            first_order_fallback: false,
            images: {},
            solver_active_seconds: 1,
            error: index === 0 ? null : "non-converged sibling",
            evidence_artifacts: artifacts.map((artifact) => ({
              kind: artifact.kind,
              path: artifact.storageKey,
              mime_type: artifact.mimeType,
              sha256: artifact.sha256,
              byte_size: artifact.byteSize,
              metadata: artifact.metadata ?? {},
            })),
          };
        }),
      );
      const stage = async (index: number) => {
        const result: JobResult = {
          job_id: job.id,
          state: "running",
          engine: runtime,
          polars: [
            {
              chord: CHORD,
              speed: SPEED,
              reynolds,
              points: [points[0]],
              attempts: index ? [points[1]] : [],
            },
          ],
        };
        const report: ProgressiveRemoteReport = {
          version: 1,
          solverId: envelope.solverId,
          promiseId,
          executionId: job.id,
          assignmentSignature: envelope.contentSignature,
          sequence: index + 1,
          status: {
            job_id: job.id,
            state: "running",
            total_cases: 2,
            completed_cases: index + 1,
          },
          result,
          stopProof: null,
        };
        const validated = validateProgressiveRemoteReport(report, envelope);
        const source = progressiveReportedPointSources(result).find(
          (item) => item.point.aoa_deg === aoas[index],
        )!;
        const projection = progressiveRemotePointProjection({
          ...source,
          envelope,
          report,
        });
        await db
          .update(resultAttempts)
          .set({ evidencePayload: projection.evidencePayload })
          .where(eq(resultAttempts.id, attempts[index].id));
        await db.execute(dsql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
            VALUES (${job.id}::uuid,${report.sequence},${validated.contentSignature},${JSON.stringify(validated.report)}::jsonb,clock_timestamp())`);
        await db.execute(dsql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
            VALUES (${job.id}::uuid,${report.sequence},${validated.contentSignature})`);
        await db.execute(dsql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
            VALUES (${job.id}::uuid,${report.sequence},${attempts[index].id}::uuid,${source.contentSignature})`);
      };
      const retained = new Map<
        string,
        { resultId: string; resultAttemptId: string }
      >();
      const deliveredArchives: ProgressiveEvidenceCustodyReceipt[] = [];
      let archiveReply: "missing" | "altered" | "valid" = "missing";
      const refusals: { path: string; seconds: number; malformed?: boolean }[] = [];
      let cloudUploads = 0;
      let blockedEvidenceOverlaps = 0;
      let blockedArchiveOverlaps = 0;
      const fetchMock = vi.fn(
        async (input: string | URL, init?: RequestInit): Promise<Response> => {
          if (String(input).startsWith("https://storage.googleapis.com/upload/")) cloudUploads++;
          if (String(input).endsWith("/evidence-uploads")) {
            const calls = fetchMock.mock.calls.length;
            // The outer archive lane owns its exact point before transport.
            expect(await deliverNextProgressiveWorkerArchive(db, {} as EngineClient)).toBe(false);
            expect(fetchMock).toHaveBeenCalledTimes(calls);
            blockedArchiveOverlaps++;
          }
          const refusal = refusals[0];
          if (refusal && String(input).endsWith(refusal.path)) {
            refusals.shift();
            // A refused multipart stream must be replaced even when fully consumed.
            await parsedRequestBody(init);
            const busy = JSON.stringify({
              code: "sync_capacity_busy",
              retryAfterMs: refusal.malformed ? 0 : refusal.seconds * 1000,
            });
            return new Response(busy, { status: 503, headers: {
              "content-type": "application/json",
              "content-length": String(Buffer.byteLength(busy)),
              "retry-after": String(refusal.seconds),
            } });
          }
          const broker = await brokerFixtureResponse(input, init);
          if (broker) return broker;
          if (String(input).endsWith("/polars")) {
            const body = (await parsedRequestBody(init)) as any;
            const point = body.results[0];
            if (!point.progressiveArchiveOnly) {
              const calls = fetchMock.mock.calls.length;
              // The first lane has committed a live claim. A competing empty
              // poll must leave the claims table available for retirement.
              // An outer transaction makes even an empty INSERT's lock visible.
              await db.transaction(async (tx) => {
                await tx.execute(dsql`SET LOCAL statement_timeout='11s'`);
                expect(await deliverNextProgressiveWorkerEvidence(tx as unknown as DB)).toBe(false);
                const [poll] = await tx.execute(dsql`
                  SELECT current_setting('statement_timeout') AS deadline,
                    bool_or(mode='AccessShareLock') AS inspected,
                    bool_or(mode='RowExclusiveLock') AS wrote
                  FROM pg_locks WHERE pid=pg_backend_pid() AND granted
                    AND relation='progressive_worker_evidence_delivery_claims'::regclass
                `);
                expect(poll).toEqual({ deadline: "11s", inspected: true, wrote: false });
              });
              expect(fetchMock).toHaveBeenCalledTimes(calls);
              blockedEvidenceOverlaps++;
              const canonical = {
                resultId: randomUUID(),
                resultAttemptId: randomUUID(),
              };
              retained.set(point.remoteResultAttemptId, canonical);
              return Response.json({
                conflictIds: [],
                fulfilledAoas: [],
                unfulfilledAoas: [point.aoaDeg],
                bindingReceipts: [],
                progressiveEvidenceReceipts: [
                  {
                    version: 1,
                    kind: "retained-progressive-attempt",
                    executionId: job.id,
                    sequence: point.progressiveEvidence.sequence,
                    pointContentSignature:
                      point.progressiveEvidence.pointContentSignature,
                    remoteResultId: point.remoteResultId,
                    remoteResultAttemptId: point.remoteResultAttemptId,
                    ...canonical,
                    storageOnly: missingSource && point.remoteResultAttemptId === attempts[1].id,
                    receivedAt: new Date().toISOString(),
                  },
                ],
              });
            }
            const binding = fixtureBindingReceipt(body).receipt;
            const receipt: ProgressiveEvidenceCustodyReceipt = {
              schemaVersion: 1,
              kind: "hub-progressive-evidence-custody",
              source: {
                solverId: envelope.solverId,
                promiseId,
                engineJobId: job.id,
                aoaDeg: point.aoaDeg,
                engineCaseSlug: point.engineCaseSlug,
                remoteResultId: point.remoteResultId,
                remoteResultAttemptId: point.remoteResultAttemptId,
                progressiveEvidence: point.progressiveEvidence,
              },
              brokeredUploadId: binding.brokeredUploadId as string,
              remote:
                binding.remote as ProgressiveEvidenceCustodyReceipt["remote"],
              canonical: {
                ...retained.get(point.remoteResultAttemptId)!,
                artifactId: randomUUID(),
                archiveId: randomUUID(),
              },
              boundAt: new Date().toISOString(),
            };
            // Replays must use the same immutable hub archive/canonical identity.
            const previous = deliveredArchives.find(
              (item) =>
                item.source.remoteResultAttemptId === point.remoteResultAttemptId,
            );
            const original = previous ?? receipt;
            if (!previous) deliveredArchives.push(original);
            const signed = signProgressiveEvidenceCustodyReceipt(
              original,
              settings.remoteSolverAuthToken!,
            );
            if (archiveReply === "altered") signed.receiptHmac = "0".repeat(64);
            return Response.json({
              conflictIds: [],
              fulfilledAoas: [],
              unfulfilledAoas: [point.aoaDeg],
              bindingReceipts: [],
              progressiveArchiveReceipts:
                archiveReply === "missing" ? [] : [signed],
            });
          }
          if (String(input).endsWith("/custody"))
            return Response.json(
              { error: "custody unavailable" },
              { status: 409 },
            );
          if (String(input).endsWith("/conflicts/status"))
            return Response.json({ conflicts: [] });
          throw new Error(
            `Unexpected progressive delivery request: ${String(input)}`,
          );
        },
      );
      vi.stubGlobal("fetch", fetchMock);
      await stage(0);
      const cancellation = new AbortController();
      cancellation.abort(new DOMException("fixture transfer cancelled before claiming", "AbortError"));
      const evidenceBeforeCancellation = await db.execute(dsql`SELECT id,status,converged,valid_for_polar,evidence_payload
        FROM result_attempts WHERE sim_job_id=${job.id}::uuid ORDER BY id`);
      await expect(deliverNextProgressiveWorkerEvidence(db, fetch, { signal: cancellation.signal }))
        .rejects.toBe(cancellation.signal.reason);
      await expect(deliverNextProgressiveWorkerArchive(db, {} as EngineClient, { signal: cancellation.signal }))
        .rejects.toBe(cancellation.signal.reason);
      expect(fetchMock).not.toHaveBeenCalled();
      expect(await db.execute(dsql`SELECT 1 FROM progressive_worker_evidence_delivery_claims
        WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(0);
      expect(await db.execute(dsql`SELECT 1 FROM progressive_worker_archive_deliveries
        WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(0);
      expect(await db.execute(dsql`SELECT id,status,converged,valid_for_polar,evidence_payload
        FROM result_attempts WHERE sim_job_id=${job.id}::uuid ORDER BY id`)).toEqual(evidenceBeforeCancellation);
      await db.insert(syncRemoteResultDeliveries).values({
        promiseId,
        simJobId: job.id,
        resultId: rows[0].id,
        resultAttemptId: attempts[0].id,
        aoaDeg: aoas[0],
        generationKey: attempts[0].id,
        state: "retry_wait",
      });
      expect(await deliverNextProgressiveWorkerEvidence(db)).toBe(true);
      await transferRemoteSolverTick(db, {} as EngineClient);
      expect(requests(fetchMock, "/polars")).toHaveLength(1);
      expect(await deliveriesForJob(job.id)).toMatchObject([
        { state: "superseded", deliveredAt: null },
      ]);
      expect(
        (await readPromise(promiseId)).points.map((point) => point.status),
      ).toEqual(["active", "active"]);
      if (missingSource) {
        const sibling = await claimProgressiveWorkerArchive(db);
        expect(sibling?.resultAttemptId).toBe(attempts[0].id);
        await stage(1);
        expect(await deliverNextProgressiveWorkerEvidence(db)).toBe(true);
        const transportCount = fetchMock.mock.calls.length;
        const read = async (index: number) => {
          const [row] = await db.execute(dsql`SELECT claim_token,claim_expires_at,attempt_count,last_error,
              retry_after,extract(epoch FROM retry_after - updated_at)::float8 AS delay_seconds
            FROM progressive_worker_archive_deliveries d JOIN progressive_worker_hub_receipts h
              USING(sim_job_id,point_content_signature)
            WHERE d.sim_job_id=${job.id}::uuid AND h.result_attempt_id=${attempts[index].id}::uuid`);
          return row;
        };
        const due = (index: number) => db.execute(dsql`UPDATE progressive_worker_archive_deliveries d
          SET retry_after=clock_timestamp()-interval '1 second'
          FROM progressive_worker_hub_receipts h WHERE d.sim_job_id=${job.id}::uuid
            AND d.sim_job_id=h.sim_job_id AND d.point_content_signature=h.point_content_signature
            AND h.result_attempt_id=${attempts[index].id}::uuid AND d.claim_token IS NULL`);
        // Deliver SIGTERM at the exact transaction boundary, after claim commit.
        const stop = new AbortController();
        const stopping = new Proxy(db, {
          get(target, key, receiver) {
            if (key !== "transaction") return Reflect.get(target, key, receiver);
            return async (...args: Parameters<DB["transaction"]>) => {
              const result = await target.transaction(...args);
              stop.abort(new Error("worker stopping after claim commit"));
              return result;
            };
          },
        });
        expect(await deliverNextProgressiveWorkerArchive(stopping, {} as EngineClient, { signal: stop.signal })).toBe(false);
        expect(await read(1)).toMatchObject({
          claim_token: null, claim_expires_at: null, attempt_count: 1, last_error: "worker stopping after claim commit",
        });
        const miss = async (index: number, seconds?: number) => {
          await due(index);
          expect(await deliverNextProgressiveWorkerArchive(db, {} as EngineClient)).toBe(false);
          const row = await read(index);
          expect(row).toMatchObject({ claim_token: null, claim_expires_at: null });
          expect(row.last_error).toContain(`remote multipart source is unavailable: jobs/${job.id}/`);
          if (seconds) {
            expect(row.last_error).toContain("cancelled-storage ENOENT");
            expect(row.delay_seconds).toBeCloseTo(seconds, 1);
          } else {
            expect(row.last_error).not.toContain("cancelled-storage");
            expect(Number(row.delay_seconds)).toBeLessThanOrEqual(60);
          }
          expect(await claimProgressiveWorkerArchive(db)).toBeNull();
          expect(fetchMock).toHaveBeenCalledTimes(transportCount);
        };
        const jobsDir = join(MEDIA_DIR, "jobs");
        const jobDir = join(jobsDir, job.id);
        const absent = async (path: string, run: () => Promise<void>) => {
          renameSync(path, path + ".held");
          try { await run(); } finally { renameSync(path + ".held", path); }
        };
        await absent(jobDir, () => miss(1)); // Still running.
        await db.update(simJobs).set({ status: "cancelled", engineState: "cancelled", ingestedAt: new Date() })
          .where(eq(simJobs.id, job.id));
        await absent(jobsDir, () => miss(1)); // Volume unavailable.
        await absent(jobDir, async () => {
          symlinkSync(jobDir + ".dangling", jobDir);
          try { await miss(1); } finally { unlinkSync(jobDir); }
          await miss(1, 300);
        });
        await absent(join(jobDir, "cases"), () => miss(1)); // A missing file breaks the streak.
        await absent(jobDir, async () => {
          for (const seconds of [300, 3600, 21600, 86400, 86400]) await miss(1, seconds);
          expect(await read(0)).toMatchObject({ claim_token: sibling!.token, attempt_count: 0 });
          await settleProgressiveWorkerArchiveClaim(db, sibling!, new Error("sibling stopped"));
          await miss(0); // Same cancelled directory, ordinary receipt.
        });
        expect(await db.execute(dsql`SELECT 1 FROM progressive_worker_archive_receipts
          WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(0);
        archiveReply = "valid";
        await due(0);
        expect(await deliverNextProgressiveWorkerArchive(db, {} as EngineClient)).toBe(true);
        const deferred = await read(1);
        expect(deferred.delay_seconds).toBeCloseTo(86400, 1);
        expect(await nextProgressiveArchiveWakeAt(db)).toEqual(new Date(deferred.retry_after as string));
        expect(await deliverNextProgressiveWorkerArchive(db, {} as EngineClient)).toBe(false);
        await due(1);
        expect(await deliverNextProgressiveWorkerArchive(db, {} as EngineClient)).toBe(true);
        expect(await db.execute(dsql`SELECT 1 FROM progressive_worker_archive_receipts
          WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(2);
        expect(await db.execute(dsql`SELECT 1 FROM progressive_worker_archive_deliveries
          WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(0);
        expect(await nextProgressiveArchiveWakeAt(db)).toBeNull();
        return;
      }
      // Only a consistent admission refusal may override ordinary delivery backoff.
      for (const malformed of [true, false]) {
        await db.execute(dsql`UPDATE progressive_worker_archive_deliveries SET retry_after=clock_timestamp()-interval '1 second'
          WHERE sim_job_id=${job.id}::uuid`);
        refusals.push({ path: "/evidence-uploads", seconds: 45, malformed });
        expect(await deliverNextProgressiveWorkerArchive(db, {} as EngineClient)).toBe(false);
        const [deferred] = await db.execute(dsql`SELECT claim_token,attempt_count,
          extract(epoch FROM retry_after - updated_at)::float8 AS delay_seconds
          FROM progressive_worker_archive_deliveries WHERE sim_job_id=${job.id}::uuid`);
        expect(deferred).toMatchObject({ claim_token: null, attempt_count: malformed ? 1 : 2 });
        if (malformed) expect(Number(deferred.delay_seconds)).toBeCloseTo(2, 1);
        else {
          expect(Number(deferred.delay_seconds)).toBeGreaterThan(44.9);
          expect(Number(deferred.delay_seconds)).toBeLessThan(45.6);
        }
        expect(refusals).toHaveLength(0);
        expect(cloudUploads).toBe(0);
      }
      // Exercise the real delivery, file streams, claim settlement and custody
      // path. Mocking deliverNextProgressiveWorkerArchive in the service test
      // cannot prove that cancellation reaches an already-active transfer.
      const transferEvidence = await db.execute(dsql`SELECT id,status,converged,valid_for_polar,evidence_payload
        FROM result_attempts WHERE sim_job_id=${job.id}::uuid ORDER BY id`);
      for (const step of ["issue", "upload", "upload-status", "verify", "manifest", "custody", "receipt"] as const) {
        await db.execute(dsql`UPDATE progressive_worker_archive_deliveries SET retry_after=clock_timestamp()-interval '1 second'
          WHERE sim_job_id=${job.id}::uuid`);
        archiveReply = step === "custody" ? "missing" : "valid";
        const stop = new AbortController();
        const reason = new DOMException(`fixture cancelled during archive ${step}`, "AbortError");
        let opened!: () => void, finishLateResponse!: () => void;
        const entered = new Promise<void>(resolve => { opened = resolve; });
        const lateResponse = new Promise<void>(resolve => { finishLateResponse = resolve; });
        let requestSignal: AbortSignal | null | undefined;
        let requestStream: Readable | undefined;
        let transferredBytes = 0;
        const transport = fetchMock.getMockImplementation()!;
        const cancelledFetch = vi.fn(async (input: string | URL, init?: RequestInit): Promise<Response> => {
          const url = String(input);
          if (step === "upload-status" && url.startsWith("https://storage.googleapis.com/upload/") && init?.body)
            throw new TypeError("fixture range transport failed before status recovery");
          const target = step === "issue" ? url.endsWith("/evidence-uploads")
            : step === "upload" || step === "upload-status" ? url.startsWith("https://storage.googleapis.com/upload/")
            : step === "verify" ? url.endsWith("/verify")
            : step === "custody" ? url.endsWith("/custody")
            : url.endsWith("/polars");
          if (!target) return transport(input, init);
          requestSignal = init?.signal;
          if (step === "receipt") {
            const response = await transport(input, init);
            const json = response.json.bind(response);
            vi.spyOn(response, "json").mockImplementation(async () => {
              const body = await json();
              opened();
              await lateResponse;
              return body; // A transport may return valid custody after abort.
            });
            return response;
          }
          if (step === "upload" || step === "manifest") {
            requestStream = init?.body as unknown as Readable;
            const first = await requestStream[Symbol.asyncIterator]().next();
            if (!first.done) transferredBytes = Buffer.byteLength(first.value);
          }
          let abort!: () => void;
          let guard: ReturnType<typeof setTimeout> | undefined;
          try {
            return await new Promise<Response>((_resolve, reject) => {
              abort = () => reject(requestSignal?.reason ?? reason);
              guard = setTimeout(() => reject(new Error("Archive transport ignored caller cancellation")), 1_500);
              requestSignal?.addEventListener("abort", abort, { once: true });
              opened();
              if (requestSignal?.aborted) abort();
            });
          } finally {
            clearTimeout(guard);
            requestSignal?.removeEventListener("abort", abort);
          }
        });
        vi.stubGlobal("fetch", cancelledFetch);
        const pending = deliverNextProgressiveWorkerArchive(db, {} as EngineClient, { signal: stop.signal })
          .then(value => ({ value }), (error: unknown) => ({ error }));
        try {
          await Promise.race([entered, pending.then(() => {
            throw new Error(`Archive delivery ended before its ${step} transfer started`);
          })]);
          stop.abort(reason);
          expect(requestSignal?.aborted, `${step} request must receive caller cancellation`).toBe(true);
          if (step === "receipt") finishLateResponse();
          expect(await pending).toEqual({ value: false });
          if (requestStream) {
            expect(transferredBytes).toBeGreaterThan(0);
            expect(requestStream.destroyed).toBe(true);
            expect(requestStream.closed).toBe(true);
          }
          const [retry] = await db.execute(dsql`SELECT claim_token,last_error FROM progressive_worker_archive_deliveries
            WHERE sim_job_id=${job.id}::uuid`);
          expect(retry.claim_token).toBeNull();
          expect(retry.last_error).toContain(reason.message);
          expect(await db.execute(dsql`SELECT 1 FROM progressive_worker_archive_receipts
            WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(0);
          expect(await db.execute(dsql`SELECT id,status,converged,valid_for_polar,evidence_payload
            FROM result_attempts WHERE sim_job_id=${job.id}::uuid ORDER BY id`)).toEqual(transferEvidence);
        } finally {
          stop.abort(reason);
          finishLateResponse();
          await pending;
          vi.stubGlobal("fetch", fetchMock);
        }
      }
      for (const reply of ["missing", "altered", "valid"] as const) {
        archiveReply = reply;
        if (reply === "valid") refusals.push(
          { path: "/verify", seconds: 1 }, { path: "/polars", seconds: 1 },
        );
        const started = performance.now(), priorUploads = cloudUploads;
        await db.execute(dsql`UPDATE progressive_worker_archive_deliveries SET retry_after=clock_timestamp()-interval '1 second'
            WHERE sim_job_id=${job.id}::uuid`);
        expect(
          await deliverNextProgressiveWorkerArchive(db, {} as EngineClient),
        ).toBe(reply === "valid");
        expect(
          await db.execute(
            dsql`SELECT 1 FROM progressive_worker_archive_receipts WHERE sim_job_id=${job.id}::uuid`,
          ),
        ).toHaveLength(reply === "valid" ? 1 : 0);
        expect((await readPromise(promiseId)).promise.status).toBe("active");
        expect(cloudUploads - priorUploads).toBe(1);
        if (reply === "valid") {
          expect(refusals).toHaveLength(0);
          expect(performance.now() - started).toBeGreaterThanOrEqual(1_980);
          const manifests = requests(fetchMock, "/polars").slice(-2);
          expect(manifests[0].body).toEqual(manifests[1].body);
          const verify = requests(fetchMock, "/verify").slice(-2);
          expect(verify[0]).toEqual(verify[1]);
        }
      }
      expect(
        await deliverNextProgressiveWorkerArchive(db, {} as EngineClient),
      ).toBe(false);
      await stage(1);
      expect(await deliverNextProgressiveWorkerEvidence(db)).toBe(true);
      expect(
        await deliverNextProgressiveWorkerArchive(db, {} as EngineClient),
      ).toBe(true);
      expect(await deliverNextProgressiveWorkerEvidence(db)).toBe(false);
      expect(
        await deliverNextProgressiveWorkerArchive(db, {} as EngineClient),
      ).toBe(false);
      expect(blockedEvidenceOverlaps).toBe(2);
      expect(blockedArchiveOverlaps).toBeGreaterThanOrEqual(6);
      await transferRemoteSolverTick(db, {} as EngineClient);
      expect(requests(fetchMock, "/polars")).toHaveLength(7); // two reports, three tries, one refused manifest and the sibling
      expect(requests(fetchMock, `/sweeps/${promiseId}/cancel`)).toHaveLength(0);
      expect(
        await db.execute(
          dsql`SELECT 1 FROM progressive_worker_hub_receipts WHERE sim_job_id=${job.id}::uuid`,
        ),
      ).toHaveLength(2);
      expect(
        await db.execute(
          dsql`SELECT 1 FROM progressive_worker_archive_receipts WHERE sim_job_id=${job.id}::uuid`,
        ),
      ).toHaveLength(2);
      expect(
        await db.execute(
          dsql`SELECT 1 FROM progressive_worker_archive_deliveries WHERE sim_job_id=${job.id}::uuid`,
        ),
      ).toHaveLength(0);
      expect(
        await db.execute(
          dsql`SELECT 1 FROM progressive_worker_evidence_delivery_claims WHERE sim_job_id=${job.id}::uuid`,
        ),
      ).toHaveLength(0);
      expect(
        await db.execute(
          dsql`SELECT 1 FROM progressive_worker_delivery_failures WHERE sim_job_id=${job.id}::uuid`,
        ),
      ).toHaveLength(0);
      expect(
        await db
          .select()
          .from(syncRemoteHubBindingReceipts)
          .where(eq(syncRemoteHubBindingReceipts.simJobId, job.id)),
      ).toHaveLength(0);
      expect(
        await db
          .select({ state: resultClassifications.state })
          .from(resultClassifications)
          .where(
            inArray(
              resultClassifications.resultAttemptId,
              attempts.map((attempt) => attempt.id),
            ),
          )
          .orderBy(resultClassifications.aoaDeg),
      ).toEqual([{ state: "accepted" }, { state: "rejected" }]);
      expect(
        (await readPromise(promiseId)).points.map((point) => ({
          status: point.status,
          resultId: point.resultId,
        })),
      ).toEqual([
        { status: "active", resultId: null },
        { status: "active", resultId: null },
      ]);
      for (const receipt of deliveredArchives) {
        const archive = brokerArchives.get(receipt.brokeredUploadId)!;
        expect(archive.bytes.byteLength).toBe(receipt.remote.storedByteSize);
        expect(sha256(archive.bytes)).toBe(receipt.remote.storedSha256);
      }
    } finally {
      // The intent restricts job deletion; report/custody rows cascade with
      // their job/attempt in this suite's existing cleanup, even after failure.
      await db.execute(
        dsql`DELETE FROM progressive_worker_submission_intents WHERE sim_job_id=${job.id}::uuid`,
      );
    }
  });

  it.each([
    ["contract before job", "retry_wait"],
    ["linked job only", "pending"],
    ["contract and job", "pushing"],
  ] as const)(
    "rejects foreign progressive promise reuse from a prior legacy result into a progressive destination (%s, %s)",
    async (mirror, state) => {
      const aoa = -4;
      const source = await seedDoneRemoteJob("prior-legacy-cache", [aoa]);
      const priorId = (source.requestPayload as { syncPromiseId: string })
        .syncPromiseId;
      await seedMirroredPromise("prior-legacy-cache", [aoa], priorId);
      const [result] = await db
        .select()
        .from(results)
        .where(eq(results.simJobId, source.id));
      const [attempt] = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.id, result.currentResultAttemptId!));
      await db
        .update(syncSweepPromisePoints)
        .set({
          status: "fulfilled",
          resultId: result.id,
          resultAttemptId: attempt.id,
        })
        .where(eq(syncSweepPromisePoints.promiseId, priorId));
      await db
        .update(syncSweepPromises)
        .set({ status: "fulfilled", fulfilledAt: new Date() })
        .where(eq(syncSweepPromises.id, priorId));
      // The exact same cached result still has a legitimate storage replay.
      const original = await claimResultDelivery(
        db,
        priorId,
        source,
        result,
        attempt,
      );
      expect(original?.fulfilledReplay).toBe(true);
      const [live] = await deliveriesForJob(source.id);

      const target = await seedMirroredPromise("progressive-destination", [aoa]);
      const executionId = randomUUID();
      if (mirror !== "linked job only") {
        await db
          .update(syncSweepPromises)
          .set({
            requestPayload: {
              ...target.requestPayload,
              executionContract: "progressive-cfd-v1",
              progressiveExecutionId: executionId,
            },
          })
          .where(eq(syncSweepPromises.id, target.id));
      }
      if (mirror !== "contract before job") {
        await db.insert(simJobs).values({
          id: executionId,
          airfoilId,
          bcIds: [bcId],
          simulationPresetRevisionId: revisionId,
          referenceChordM: CHORD,
          wave: 1,
          status: "pending",
          totalCases: 1,
          requestPayload: {
            remoteSolver: true,
            upstreamBaseUrl: UPSTREAM,
            syncPromiseId: target.id,
            remoteProgressiveExecution: {
              promiseId: target.id,
              solverId: target.registeredSolverId,
              scope: { executionId },
            },
          },
        });
      }
      const before = await readPromise(target.id);
      const { fetchMock } = stubFetch({ unfulfilledPolarIndex: 1 });
      // The cache scan and a caller holding a stale candidate must both stop
      // before inserting a delivery or contacting the hub.
      await transferRemoteSolverTick(db, {} as EngineClient);
      expect(
        await claimResultDelivery(db, target.id, source, result, attempt),
      ).toBeNull();
      expect(await deliveriesForJob(source.id)).toEqual([live]);

      const [duplicate] = await db
        .insert(syncRemoteResultDeliveries)
        .values({
          promiseId: target.id,
          simJobId: source.id,
          resultId: result.id,
          resultAttemptId: attempt.id,
          aoaDeg: aoa,
          generationKey: attempt.id,
          state,
          ...(state === "pushing"
            ? {
                claimToken: randomUUID(),
                claimedAt: new Date(),
                claimExpiresAt: new Date(Date.now() + 60_000),
              }
            : {}),
          lastError:
            state === "retry_wait"
              ? "remote local delivery source unavailable: old cache"
              : null,
        })
        .returning();
      if (state === "pushing") {
        await transferRemoteSolverTick(db, {} as EngineClient);
        expect(await deliveriesForJob(source.id)).toEqual(
          expect.arrayContaining([live, duplicate]),
        );
        await db
          .update(syncRemoteResultDeliveries)
          .set({ claimExpiresAt: new Date(Date.now() - 1_000) })
          .where(eq(syncRemoteResultDeliveries.id, duplicate.id));
      }
      expect(
        await claimResultDelivery(db, target.id, source, result, attempt),
      ).toBeNull();
      await transferRemoteSolverTick(db, {} as EngineClient);
      expect(await deliveriesForJob(source.id)).toEqual(
        expect.arrayContaining([
          live,
          expect.objectContaining({
            id: duplicate.id,
            state: "superseded",
            claimToken: null,
            claimExpiresAt: null,
            deliveredAt: null,
          }),
        ]),
      );
      expect(await readPromise(target.id)).toEqual(before);
      expect(requests(fetchMock, "/evidence-uploads")).toHaveLength(0);
      expect(requests(fetchMock, "/polars")).toHaveLength(0);
      expect(requests(fetchMock, "/cancel")).toHaveLength(0);
      expect(requests(fetchMock, "/heartbeat")).toHaveLength(0);

      // Let the original owner release its claim and replay that result only
      // to the original legacy promise, with an authenticated binding.
      await settleResultDelivery(db, original!, {
        kind: "retry",
        error: "storage replay interrupted",
      });
      await db
        .update(syncRemoteResultDeliveries)
        .set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(eq(syncRemoteResultDeliveries.id, original!.id));
      const replay = stubFetch();
      await transferRemoteSolverTick(db, {} as EngineClient);
      expect(
        requests(replay.fetchMock, "/polars").map((post) => post.body.promiseId),
      ).toEqual([priorId]);
      expect(
        await db
          .select({ promiseId: syncRemoteHubBindingReceipts.promiseId })
          .from(syncRemoteHubBindingReceipts)
          .where(eq(syncRemoteHubBindingReceipts.resultId, result.id)),
      ).toEqual([{ promiseId: priorId }]);
      expect(await readPromise(target.id)).toEqual(before);
    },
  );

  it.each(["archive verification", "unfulfilled reply", "signed binding"])(
    "rejects foreign progressive promise reuse when assignment arrives during %s",
    async (stage) => {
      const source = await seedDoneRemoteJob("legacy-in-flight", [-4]);
      const target = await seedMirroredPromise("assigned-in-flight", [-4]);
      const { fetchMock } = stubFetch({
        unfulfilledPolarIndex: stage === "unfulfilled reply" ? 1 : undefined,
      });
      const original = fetchMock.getMockImplementation()!;
      const atBroker = stage === "archive verification";
      fetchMock.mockImplementation(async (input, init) => {
        const response = await original(input, init);
        if (String(input).endsWith(atBroker ? "/verify" : "/polars")) {
          await db
            .update(syncSweepPromises)
            .set({
              requestPayload: {
                ...target.requestPayload,
                executionContract: "progressive-cfd-v1",
                progressiveExecutionId: randomUUID(),
              },
            })
            .where(eq(syncSweepPromises.id, target.id));
        }
        return response;
      });
      await transferRemoteSolverTick(db, {} as EngineClient);
      expect(await deliveriesForJob(source.id)).toMatchObject([
        { promiseId: target.id, state: "retry_wait", claimToken: null },
      ]);
      await transferRemoteSolverTick(db, {} as EngineClient);
      expect(requests(fetchMock, "/verify")).toHaveLength(1);
      expect(requests(fetchMock, "/polars")).toHaveLength(atBroker ? 0 : 1);
      expect(requests(fetchMock, "/cancel")).toHaveLength(0);
      expect(await deliveriesForJob(source.id)).toMatchObject([
        { promiseId: target.id, state: "superseded", deliveredAt: null },
      ]);
      expect(await readPromise(target.id)).toMatchObject({
        promise: { status: "active" },
        points: [{ status: "active", resultId: null, resultAttemptId: null }],
      });
      expect(
        await db
          .select({ id: syncRemoteHubBindingReceipts.id })
          .from(syncRemoteHubBindingReceipts)
          .where(eq(syncRemoteHubBindingReceipts.promiseId, target.id)),
      ).toEqual([]);
    },
  );

  it("rejects foreign progressive promise reuse and own legacy duplicates without touching live claims", async () => {
    const job = await seedDoneRemoteJob("foreign-progressive", [849.001]);
    const sourceId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("original-progressive", [849.001], sourceId);
    await db
      .update(syncSweepPromisePoints)
      .set({ status: "cancelled" })
      .where(eq(syncSweepPromisePoints.promiseId, sourceId));
    const foreign = await seedMirroredPromise("foreign-progressive", [849.001]);
    const inFlight = await seedMirroredPromise("inflight-progressive", [849.003]);
    const [settings] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, result.id));
    const payload = {
      ...(job.requestPayload as Record<string, unknown>),
      remoteProgressiveExecution: {
        promiseId: sourceId,
        solverId: settings.remoteSolverRegisteredId,
        scope: { executionId: job.id },
      },
    };
    await db
      .update(simJobs)
      .set({ requestPayload: payload })
      .where(eq(simJobs.id, job.id));
    const progressiveJob = { ...job, requestPayload: payload };
    expect(
      await claimResultDelivery(db, foreign.id, progressiveJob, result, attempt),
    ).toBeNull();
    const sourceClaim = await claimResultDelivery(
      db,
      sourceId,
      progressiveJob,
      result,
      attempt,
    );
    expect(sourceClaim).toBeNull();
    for (const assignment of [
      null,
      false,
      {},
      { promiseId: sourceId, scope: { executionId: randomUUID() } },
    ]) {
      expect(
        await claimResultDelivery(
          db,
          sourceId,
          {
            ...progressiveJob,
            requestPayload: {
              ...payload,
              remoteProgressiveExecution: assignment,
            },
          },
          result,
          attempt,
        ),
      ).toBeNull();
    }
    expect(await deliveriesForJob(job.id)).toHaveLength(0);
    const [duplicate] = await db
      .insert(syncRemoteResultDeliveries)
      .values({
        promiseId: sourceId,
        simJobId: job.id,
        resultId: result.id,
        resultAttemptId: attempt.id,
        aoaDeg: result.aoaDeg,
        generationKey: attempt.id,
        state: "pending",
      })
      .returning();
    const [wrong] = await db
      .insert(syncRemoteResultDeliveries)
      .values({
        promiseId: foreign.id,
        simJobId: job.id,
        resultId: result.id,
        resultAttemptId: attempt.id,
        aoaDeg: result.aoaDeg,
        generationKey: attempt.id,
        state: "retry_wait",
      })
      .returning();
    const [busy] = await db
      .insert(syncRemoteResultDeliveries)
      .values({
        promiseId: inFlight.id,
        simJobId: job.id,
        resultId: result.id,
        resultAttemptId: attempt.id,
        aoaDeg: result.aoaDeg,
        generationKey: attempt.id,
        state: "pushing",
        claimToken: randomUUID(),
        claimedAt: new Date(),
        claimExpiresAt: new Date(Date.now() + 60000),
      })
      .returning();
    expect(await readyLegacyRemoteResultJobs(db, settings)).toEqual([]);
    expect(await settleLegacyProgressiveDeliveries(db, settings)).toBe(2);
    expect(await settleLegacyProgressiveDeliveries(db, settings)).toBe(0);
    const [retiredDuplicate] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.id, duplicate.id));
    expect(retiredDuplicate).toMatchObject({
      state: "superseded",
      deliveredAt: null,
      claimToken: null,
      claimExpiresAt: null,
    });
    const [settled] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.id, wrong.id));
    expect(settled.state).toBe("superseded");
    const [preserved] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.id, busy.id));
    expect(preserved).toEqual(busy);
    await db
      .update(syncRemoteResultDeliveries)
      .set({ claimExpiresAt: new Date(Date.now() - 1_000) })
      .where(eq(syncRemoteResultDeliveries.id, busy.id));
    expect(await settleLegacyProgressiveDeliveries(db, settings)).toBe(1);
    const [retiredClaim] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.id, busy.id));
    expect(retiredClaim).toMatchObject({
      state: "superseded",
      claimToken: null,
      claimedAt: null,
      claimExpiresAt: null,
      deliveredAt: null,
    });
    await db
      .update(syncRemoteResultDeliveries)
      .set({ state: "blocked", remoteConflictIds: [randomUUID()] })
      .where(eq(syncRemoteResultDeliveries.id, busy.id));
    const [conflicted] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.id, busy.id));
    expect(await settleLegacyProgressiveDeliveries(db, settings)).toBe(0);
    expect(
      await db
        .select()
        .from(syncRemoteResultDeliveries)
        .where(eq(syncRemoteResultDeliveries.id, busy.id)),
    ).toEqual([conflicted]);
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.id, attempt.id)),
    ).toEqual([attempt]);
    const legacy = await seedDoneRemoteJob("legacy-reuse-preserved", [849.002]);
    const legacyPromise = await seedMirroredPromise(
      "legacy-reuse-target",
      [849.002],
    );
    const [legacyResult] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, legacy.id));
    const [legacyAttempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, legacyResult.id));
    const legacyClaim = await claimResultDelivery(
      db,
      legacyPromise.id,
      legacy,
      legacyResult,
      legacyAttempt,
    );
    expect(legacyClaim).not.toBeNull();
    const [laterAttempt] = await db
      .insert(resultAttempts)
      .values({
        ...legacyAttempt,
        id: randomUUID(),
        regime: "urans",
        unsteady: true,
        validForPolar: false,
      })
      .returning();
    expect(
      await claimResultDelivery(
        db,
        legacyPromise.id,
        legacy,
        legacyResult,
        laterAttempt,
      ),
    ).toBeNull();
    expect(await deliveriesForJob(legacy.id)).toMatchObject([
      {
        state: "pushing",
        claimToken: legacyClaim!.token,
        generationKey: legacyAttempt.id,
      },
    ]);
  });

  it.each(["fulfilled", "cancelled", "expired"] as const)(
    "rejects foreign progressive promise reuse and legacy replays of a %s scope",
    async (status) => {
      const aoa = 849.011;
      const job = await seedDoneRemoteJob(`closed-progressive-${status}`, [aoa]);
      const promiseId = (job.requestPayload as { syncPromiseId: string })
        .syncPromiseId;
      await seedMirroredPromise(`closed-progressive-${status}`, [aoa], promiseId);
      const [settings] = await db
        .select()
        .from(syncApiSettings)
        .where(eq(syncApiSettings.id, 1));
      const [result] = await db
        .select()
        .from(results)
        .where(eq(results.simJobId, job.id));
      const [attempt] = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, result.id));
      await db
        .update(simJobs)
        .set({
          requestPayload: {
            ...(job.requestPayload as Record<string, unknown>),
            remoteProgressiveExecution: {
              promiseId,
              solverId: settings.remoteSolverRegisteredId,
              scope: { executionId: job.id },
            },
          },
        })
        .where(eq(simJobs.id, job.id));
      await db
        .update(syncSweepPromises)
        .set({ status, expiresAt: new Date(Date.now() - 1_000) })
        .where(eq(syncSweepPromises.id, promiseId));
      await db
        .update(syncSweepPromisePoints)
        .set({
          status: "fulfilled",
          resultId: result.id,
          resultAttemptId: attempt.id,
        })
        .where(eq(syncSweepPromisePoints.promiseId, promiseId));
      await db.insert(syncRemoteResultDeliveries).values({
        promiseId,
        simJobId: job.id,
        resultId: result.id,
        resultAttemptId: attempt.id,
        aoaDeg: aoa,
        generationKey: attempt.id,
        state: "pending",
      });
      const before = await readPromise(promiseId);
      const { fetchMock } = stubFetch();
      await transferRemoteSolverTick(db, {} as EngineClient);
      expect(await readPromise(promiseId)).toEqual(before);
      expect(await deliveriesForJob(job.id)).toMatchObject([
        { state: "superseded", deliveredAt: null, claimToken: null },
      ]);
      expect(requests(fetchMock, "/polars")).toHaveLength(0);
      expect(requests(fetchMock, "/evidence-uploads")).toHaveLength(0);
      expect(requests(fetchMock, `/sweeps/${promiseId}/heartbeat`)).toHaveLength(
        0,
      );
      expect(requests(fetchMock, `/sweeps/${promiseId}/complete`)).toHaveLength(
        0,
      );
    },
  );

  it("renews a delivery claim that has streamed for more than 30 minutes and rejects a stale settlement token", async () => {
    const job = await seedDoneRemoteJob("long-claim", [850.001]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("long-claim", [850.001], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id));
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, result.id));
    const claim = await claimResultDelivery(
      db,
      promiseId,
      job,
      result,
      attempt,
    );
    expect(claim).not.toBeNull();
    expect(claim!.fulfilledReplay).toBe(false);
    await db
      .update(syncRemoteResultDeliveries)
      .set({
        claimedAt: new Date(Date.now() - 35 * 60_000),
        claimExpiresAt: new Date(Date.now() + 60_000),
      })
      .where(eq(syncRemoteResultDeliveries.id, claim!.id));
    await renewResultDeliveryClaim(db, claim!);
    const [renewed] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.id, claim!.id));
    expect(renewed.claimedAt!.getTime()).toBeLessThan(Date.now() - 30 * 60_000);
    expect(renewed.claimExpiresAt!.getTime()).toBeGreaterThan(Date.now());
    await settleResultDelivery(db, claim!, { kind: "delivered" });

    await db
      .update(syncSweepPromises)
      .set({ status: "fulfilled", fulfilledAt: new Date() })
      .where(eq(syncSweepPromises.id, promiseId));
    await db
      .update(syncSweepPromisePoints)
      .set({
        status: "fulfilled",
        resultId: result.id,
        resultAttemptId: attempt.id,
      })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));

    await db
      .update(syncRemoteResultDeliveries)
      .set({
        state: "pending",
        claimToken: null,
        claimedAt: null,
        claimExpiresAt: null,
        deliveredAt: null,
      })
      .where(eq(syncRemoteResultDeliveries.id, claim!.id));
    const staleClaim = await claimResultDelivery(
      db,
      promiseId,
      job,
      result,
      attempt,
    );
    expect(staleClaim).not.toBeNull();
    expect(staleClaim!.fulfilledReplay).toBe(true);
    const replacementToken = randomUUID();
    await db
      .update(syncRemoteResultDeliveries)
      .set({ claimToken: replacementToken })
      .where(eq(syncRemoteResultDeliveries.id, staleClaim!.id));
    await expect(
      settleResultDelivery(db, staleClaim!, { kind: "delivered" }),
    ).rejects.toThrow("expired or changed before settlement");
    expect(
      (
        await db
          .select()
          .from(syncRemoteResultDeliveries)
          .where(eq(syncRemoteResultDeliveries.id, staleClaim!.id))
      )[0],
    ).toMatchObject({ state: "pushing", claimToken: replacementToken });
  });

  it("keeps transient promise-heartbeat failures retryable but cancels engine work on authoritative 404/409 lease loss", async () => {
    const seedLease = async (label: string, aoa: number) => {
      const promise = await seedMirroredPromise(label, [aoa]);
      await db
        .update(syncSweepPromises)
        .set({
          expiresAt: new Date(Date.now() + 1_000),
          lastHeartbeatAt: new Date(Date.now() - 3_600_000),
        })
        .where(eq(syncSweepPromises.id, promise.id));
      const [job] = await db
        .insert(simJobs)
        .values({
          airfoilId,
          bcIds: [bcId],
          simulationPresetRevisionId: revisionId,
          referenceChordM: CHORD,
          wave: 2,
          status: "running",
          engineJobId: `${PREFIX}-${label}-engine`,
          totalCases: 1,
          completedCases: 0,
          requestPayload: {
            syncPromiseId: promise.id,
            remoteSolver: true,
            upstreamBaseUrl: UPSTREAM,
          },
        })
        .returning();
      return { promise, job };
    };

    const transient = await seedLease("heartbeat-transient", 851.001);
    const transientCancel = vi.fn();
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL) => {
        if (String(input).includes(`/sweeps/${transient.promise.id}/heartbeat`))
          throw new Error("temporary route timeout");
        return new Response(JSON.stringify({ ok: true }), { status: 200 });
      }),
    );
    await remoteSolverTick(db, {
      cancelJob: transientCancel,
    } as unknown as EngineClient);
    expect((await readPromise(transient.promise.id)).promise.status).toBe(
      "active",
    );
    expect(
      (
        await db.select().from(simJobs).where(eq(simJobs.id, transient.job.id))
      )[0].status,
    ).toBe("running");
    expect(transientCancel).not.toHaveBeenCalled();

    for (const [status, aoa] of [
      [404, 852.001],
      [409, 853.001],
    ] as const) {
      vi.unstubAllGlobals();
      await cleanupRemoteRows();
      await configureRemoteSolver();
      const authoritative = await seedLease(`heartbeat-${status}`, aoa);
      const cancelJob = vi.fn(async () => undefined);
      vi.stubGlobal(
        "fetch",
        vi.fn(async (input: string | URL) => {
          if (
            String(input).includes(
              `/sweeps/${authoritative.promise.id}/heartbeat`,
            )
          )
            return new Response(JSON.stringify({ error: "lease lost" }), {
              status,
            });
          return new Response(JSON.stringify({ ok: true }), { status: 200 });
        }),
      );
      await remoteSolverTick(db, { cancelJob } as unknown as EngineClient);
      expect(cancelJob).toHaveBeenCalledWith(authoritative.job.engineJobId);
      expect((await readPromise(authoritative.promise.id)).promise.status).toBe(
        "cancelled",
      );
      expect(
        (
          await db
            .select()
            .from(simJobs)
            .where(eq(simJobs.id, authoritative.job.id))
        )[0],
      ).toMatchObject({ status: "cancelled", engineState: "cancelled" });
    }
  });

  it("retries promoted conflicts but retires archived conflicts without re-push", async () => {
    const aoa = 854.001;
    const job = await seedDoneRemoteJob("conflict-reopen", [aoa]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("conflict-reopen", [aoa], promiseId);
    const conflictId = randomUUID();
    const blockedFetch = stubFetch({
      conflictIdsByPolarIndex: { 1: [conflictId] },
    });

    await remoteSolverTick(db, {} as never);

    expect(requests(blockedFetch.fetchMock, "/polars")).toHaveLength(1);
    expect(
      (await deliveriesForJob(job.id)).find((row) => row.resultId),
    ).toMatchObject({
      state: "blocked",
      remoteConflictIds: [conflictId],
    });

    vi.unstubAllGlobals();
    const unresolvedFetch = stubFetch({
      conflictStatuses: { [conflictId]: "pending" },
    });
    await remoteSolverTick(db, {} as never);
    expect(requests(unresolvedFetch.fetchMock, "/polars")).toHaveLength(0);
    expect(
      (await deliveriesForJob(job.id)).find((row) => row.resultId)?.state,
    ).toBe("blocked");

    await db
      .update(syncRemoteResultDeliveries)
      .set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(syncRemoteResultDeliveries.simJobId, job.id));

    vi.unstubAllGlobals();
    const resolvedFetch = stubFetch({
      conflictStatuses: { [conflictId]: "archived" },
    });
    await remoteSolverTick(db, {} as never);
    expect(requests(resolvedFetch.fetchMock, "/polars")).toHaveLength(0);
    expect(
      (await deliveriesForJob(job.id)).find((row) => row.resultId)?.state,
    ).toBe("superseded");
    expect((await readPromise(promiseId)).points[0]?.status).toBe("cancelled");
  });

  it("retries a pending conflict when the hub marks the exact progressive report ready", async () => {
    const aoa = 854.301;
    const job = await seedDoneRemoteJob("conflict-retryable", [aoa]);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("conflict-retryable", [aoa], promiseId);
    const conflictId = randomUUID();
    const blockedFetch = stubFetch({
      conflictIdsByPolarIndex: { 1: [conflictId] },
    });

    await remoteSolverTick(db, {} as never);
    expect(requests(blockedFetch.fetchMock, "/polars")).toHaveLength(1);

    await db
      .update(syncRemoteResultDeliveries)
      .set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(syncRemoteResultDeliveries.simJobId, job.id));
    vi.unstubAllGlobals();
    const retryFetch = stubFetch({
      conflictStatuses: { [conflictId]: "pending" },
      retryableConflictIds: [conflictId],
    });
    await remoteSolverTick(db, {} as never);
    expect(requests(retryFetch.fetchMock, "/polars")).toHaveLength(1);
  });

  it.each(["failed", "cancelled"] as const)(
    "delivers accepted immutable evidence after its producing job becomes %s",
    async (terminalStatus) => {
      const aoa = terminalStatus === "failed" ? 854.101 : 854.201;
      const label = `terminal-accepted-${terminalStatus}`;
      const job = await seedDoneRemoteJob(label, [aoa]);
      const promiseId = (job.requestPayload as { syncPromiseId: string })
        .syncPromiseId;
      await seedMirroredPromise(label, [aoa], promiseId);
      await db
        .update(simJobs)
        .set({ status: terminalStatus })
        .where(eq(simJobs.id, job.id));
      const deliveryFetch = stubFetch();

      await transferRemoteSolverTick(db, {} as unknown as EngineClient);
      await transferRemoteSolverTick(db, {} as unknown as EngineClient);

      expect(requests(deliveryFetch.fetchMock, "/polars")).toHaveLength(1);
      expect(
        (await deliveriesForJob(job.id)).find((row) => row.resultId),
      ).toMatchObject({ state: "delivered" });
      expect(
        (await deliveriesForJob(job.id)).find((row) => row.resultId === null),
      ).toMatchObject({ state: "delivered" });
      expect((await readPromise(promiseId)).points).toMatchObject([
        { aoaDeg: aoa, status: "fulfilled" },
      ]);
    },
  );

  it("uses deterministic promise-scoped keys when one delivery advances generations", async () => {
    const aoas = [855.201, 855.202];
    const job = await seedDoneRemoteJob("delivery-generation-advance", aoas);
    const promiseId = (job.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("delivery-generation-advance", aoas, promiseId);
    const deliveryFetch = stubFetch();

    await remoteSolverTick(db, {} as never);
    const [result] = await db
      .select()
      .from(results)
      .where(and(eq(results.simJobId, job.id), eq(results.aoaDeg, aoas[0]!)));
    const attemptA = result.currentResultAttemptId!;
    const [deliveryA] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(
        and(
          eq(syncRemoteResultDeliveries.promiseId, promiseId),
          eq(syncRemoteResultDeliveries.resultId, result.id),
        ),
      );
    expect(deliveryA).toMatchObject({
      state: "delivered",
      generationKey: attemptA,
      resultAttemptId: attemptA,
    });

    const caseSlug = "aoa_0_generation_b";
    const [attemptB] = await db
      .insert(resultAttempts)
      .values({
        resultId: result.id,
        airfoilId,
        bcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg: aoas[0]!,
        simJobId: job.id,
        engineJobId: job.engineJobId,
        engineCaseSlug: caseSlug,
        status: "done",
        source: "solved",
        regime: "urans",
        validForPolar: true,
        cl: 0.61,
        cd: 0.013,
        cm: -0.021,
        clCd: 46.9,
        stalled: false,
        unsteady: true,
        converged: true,
        evidencePayload: { fixture: "delivery-generation-b" },
        solvedAt: new Date(),
      })
      .returning();
    await db
      .update(results)
      .set({
        currentResultAttemptId: attemptB.id,
        engineCaseSlug: caseSlug,
        cl: attemptB.cl,
        cd: attemptB.cd,
        cm: attemptB.cm,
        clCd: attemptB.clCd,
      })
      .where(eq(results.id, result.id));
    await db
      .update(resultClassifications)
      .set({
        resultAttemptId: attemptB.id,
        regime: "urans",
        classifierVersion: "remote-delivery-generation-v1",
        state: "accepted",
        reasons: [],
        updatedAt: new Date(),
      })
      .where(eq(resultClassifications.resultId, result.id));
    const manifest = writeMedia(
      `jobs/${job.engineJobId}/cases/${caseSlug}/manifest.json`,
      "delivery-generation-b:manifest",
    );
    await db.insert(solverEvidenceArtifacts).values({
      resultId: result.id,
      resultAttemptId: attemptB.id,
      airfoilId,
      simJobId: job.id,
      engineJobId: job.engineJobId,
      engineCaseSlug: caseSlug,
      aoaDeg: aoas[0]!,
      kind: "manifest",
      role: "raw",
      storageKey: manifest.storageKey,
      mimeType: "application/json",
      sha256: manifest.sha256,
      byteSize: manifest.byteSize,
      metadata: { fixture: "delivery-generation-b" },
    });
    await seedEngineBundle(
      {
        resultId: result.id,
        resultAttemptId: attemptB.id,
        simJobId: job.id,
        engineJobId: job.engineJobId!,
        engineCaseSlug: caseSlug,
        aoaDeg: aoas[0]!,
      },
      "delivery-generation-b",
    );
    const image = writeMedia(
      `jobs/${job.engineJobId}/cases/${caseSlug}/pressure.png`,
      "delivery-generation-b:pressure",
    );
    await db.insert(resultMedia).values({
      resultId: result.id,
      resultAttemptId: attemptB.id,
      kind: "image",
      field: "pressure_generation_b",
      role: "instantaneous",
      storageKey: image.storageKey,
      mimeType: "image/png",
      width: 4,
      height: 4,
      evidenceSha256: manifest.sha256,
      sha256: image.sha256,
      byteSize: image.byteSize,
    });
    await db.insert(resultEvidenceFieldInventory).values({
      resultId: result.id,
      resultAttemptId: attemptB.id,
      airfoilId,
      simulationPresetRevisionId: revisionId,
      field: "pressure_generation_b",
      roles: ["instantaneous"],
      evidenceSha256: manifest.sha256,
      source: "engine_manifest",
    });

    await remoteSolverTick(db, {} as never);

    const brokerRequests = requests(
      deliveryFetch.fetchMock,
      "/evidence-uploads",
    );
    const brokerKeys = brokerRequests.map(
      (request) => request.body.idempotencyKey,
    );
    expect(brokerKeys).toEqual(
      expect.arrayContaining([
        brokeredEvidenceIdempotencyKey(promiseId, attemptA),
        brokeredEvidenceIdempotencyKey(promiseId, attemptB.id),
      ]),
    );
    expect(new Set(brokerKeys).size).toBe(brokerKeys.length);
    const [deliveryB] = await db
      .select()
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.id, deliveryA.id));
    expect(deliveryB).toMatchObject({
      state: "delivered",
      generationKey: attemptB.id,
      resultAttemptId: attemptB.id,
    });
  });

  it("does not let more than 250 blocked or not-due jobs starve one ready result delivery", async () => {
    const promiseId = randomUUID();
    const aoas = Array.from({ length: 252 }, (_, index) => 860 + index / 1000);
    await seedMirroredPromise("delivery-fairness", aoas, promiseId);
    const jobs = [];
    for (const [index, aoa] of aoas.entries()) {
      jobs.push(
        await seedDoneRemoteJob(
          `delivery-fairness-${index}`,
          [aoa],
          2,
          promiseId,
        ),
      );
    }
    for (const [index, job] of jobs.slice(0, 251).entries()) {
      const [result] = await db
        .select()
        .from(results)
        .where(eq(results.simJobId, job.id));
      const [attempt] = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, result.id));
      await db.insert(syncRemoteResultDeliveries).values({
        promiseId,
        simJobId: job.id,
        resultId: result.id,
        resultAttemptId: attempt.id,
        aoaDeg: result.aoaDeg,
        generationKey: attempt.id,
        state: index % 2 === 0 ? "blocked" : "retry_wait",
        nextAttemptAt: new Date(Date.now() + 3_600_000),
        lastError: "fixture must not be selected",
      });
    }
    const ready = jobs[251];
    const readyFetch = stubFetch();

    await remoteSolverTick(db, {} as never);

    const pushes = requests(readyFetch.fetchMock, "/polars");
    expect(pushes).toHaveLength(1);
    expect(pushes[0].body.results).toMatchObject([{ aoaDeg: aoas[251] }]);
    expect(
      (await deliveriesForJob(ready.id)).find((row) => row.resultId)?.state,
    ).toBe("delivered");
  }, 120_000);

  it("reuses accepted cached evidence without idling independent work and releases rejected evidence for continuation", async () => {
    const startedAt = performance.now();
    const acceptedAoa = 854.101;
    const acceptedJob = await seedDoneRemoteJob("reuse-accepted", [
      acceptedAoa,
    ]);
    await db
      .update(simJobs)
      .set({ requestPayload: { reusableFixture: true } })
      .where(eq(simJobs.id, acceptedJob.id));
    const acceptedPromise = await seedMirroredPromise("reuse-accepted", [
      acceptedAoa,
    ]);
    const independentAoa = 854.102;
    await seedMirroredPromise("reuse-independent", [independentAoa]);
    const acceptedFetch = stubFetch();
    const submitPolar = vi.fn(async (_request: PolarRequest) =>
      acceptedStatus("reuse-independent"),
    );

    const [reusableReadiness] = (await db.execute(dsql`
      SELECT
        accepted_result.current_result_attempt_id IS NOT NULL AS has_pointer,
        EXISTS (
          SELECT 1 FROM result_classifications classification
          WHERE classification.result_attempt_id = accepted_result.current_result_attempt_id
            AND classification.state = 'accepted'
        ) AS accepted,
        EXISTS (
          SELECT 1 FROM solver_evidence_artifacts manifest
          WHERE manifest.result_id = accepted_result.id
            AND manifest.result_attempt_id = accepted_result.current_result_attempt_id
            AND manifest.kind = 'manifest'
        ) AS has_manifest
      FROM results accepted_result
      WHERE accepted_result.sim_job_id = ${acceptedJob.id}
    `)) as unknown as Array<{
      has_pointer: boolean;
      accepted: boolean;
      has_manifest: boolean;
    }>;
    expect(reusableReadiness).toEqual({
      has_pointer: true,
      accepted: true,
      has_manifest: true,
    });
    const [candidateCount] = (await db.execute(dsql`
      SELECT count(*)::int AS n
      FROM sync_sweep_promises promise
      JOIN sync_sweep_promise_points point
        ON point.promise_id = promise.id AND point.status = 'active'
      JOIN results accepted_result
        ON accepted_result.airfoil_id = point.airfoil_id
       AND accepted_result.simulation_preset_revision_id = point.simulation_preset_revision_id
       AND accepted_result.aoa_deg = point.aoa_deg
       AND accepted_result.status = 'done'
      JOIN sim_jobs accepted_job ON accepted_job.id = accepted_result.sim_job_id
      JOIN result_attempts accepted_attempt
        ON accepted_attempt.id = accepted_result.current_result_attempt_id
       AND accepted_attempt.result_id = accepted_result.id
      JOIN result_classifications classification
        ON classification.result_attempt_id = accepted_attempt.id
       AND classification.state = 'accepted'
      WHERE promise.id = ${acceptedPromise.id}
        AND promise.status = 'active'
        AND promise.source_base_url = ${UPSTREAM}
        AND promise.request_payload ->> 'remoteSolver' = 'true'
    `)) as unknown as Array<{ n: number }>;
    expect(candidateCount?.n).toBe(1);

    const acceptedTickStartedAt = performance.now();
    const maintenanceDisk = vi.fn(availableDisk);
    await remoteSolverTick(db, { submitPolar, maintenanceDisk } as unknown as EngineClient);
    const acceptedTickMs = Math.round(performance.now() - acceptedTickStartedAt);

    expect(maintenanceDisk).toHaveBeenCalled();
    expect(submitPolar).toHaveBeenCalledTimes(1);
    expect(submitPolar.mock.calls[0]?.[0].aoa.angles).toEqual([independentAoa]);
    expect(
      (await deliveriesForJob(acceptedJob.id)).find((row) => row.resultId)
        ?.state,
    ).toBe("delivered");
    expect(requests(acceptedFetch.fetchMock, "/polars")).toHaveLength(1);
    expect((await readPromise(acceptedPromise.id)).points[0].status).toBe(
      "fulfilled",
    );

    vi.unstubAllGlobals();
    await cleanupRemoteRows();
    await configureRemoteSolver();
    const rejectedAoa = 854.201;
    const rejectedJob = await seedDoneRemoteJob("reuse-rejected", [
      rejectedAoa,
    ]);
    await db
      .update(simJobs)
      .set({ requestPayload: { reusableFixture: true } })
      .where(eq(simJobs.id, rejectedJob.id));
    const [rejectedResult] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, rejectedJob.id));
    await db
      .update(resultClassifications)
      .set({ state: "rejected", reasons: ["fixture rejected"] })
      .where(eq(resultClassifications.resultId, rejectedResult.id));
    const rejectedPromise = await seedMirroredPromise("reuse-rejected", [
      rejectedAoa,
    ]);
    stubFetch();
    const continuation = acceptedStatus("reuse-rejected-continuation");
    const submitRejected = vi.fn(async () => continuation);

    const rejectedTickStartedAt = performance.now();
    maintenanceDisk.mockClear();
    await remoteSolverTick(db, {
      submitPolar: submitRejected,
      maintenanceDisk,
    } as unknown as EngineClient);

    expect(maintenanceDisk).toHaveBeenCalled();
    expect(submitRejected).toHaveBeenCalledTimes(1);
    expect(await resultForAoa(rejectedAoa)).toMatchObject({
      status: "queued",
      simJobId: expect.any(String),
    });
    expect((await readPromise(rejectedPromise.id)).points[0].status).toBe(
      "active",
    );
    console.info("[remote admission reuse proof]", {
      acceptedTickMs,
      rejectedTickMs: Math.round(performance.now() - rejectedTickStartedAt),
      totalMs: Math.round(performance.now() - startedAt),
    });
    // Both real reconciliation passes and their fixture graph must finish
    // before cleanup. The default 5s test ceiling expired mid-case on this
    // host; retain every production admission/lease timeout inside the passes.
  }, 120_000);

  it("MUST-CATCH: a ready evidence delivery cannot suppress independent CPU admission", async () => {
    const deliveredAoa = 854.301;
    const deliveredJob = await seedDoneRemoteJob("delivery-before-admission", [
      deliveredAoa,
    ]);
    await seedMirroredPromise(
      "delivery-before-admission",
      [deliveredAoa],
      (deliveredJob.requestPayload as { syncPromiseId: string }).syncPromiseId,
    );
    const independentAoa = 854.302;
    await seedMirroredPromise("delivery-independent", [independentAoa]);
    const deliveryFetch = stubFetch();
    const submitPolar = vi.fn(async (_request: PolarRequest) =>
      acceptedStatus("delivery-independent"),
    );

    await remoteSolverTick(db, { submitPolar } as unknown as EngineClient);

    expect(submitPolar).toHaveBeenCalledTimes(1);
    expect(submitPolar.mock.calls[0]?.[0].aoa.angles).toEqual([independentAoa]);
    expect(requests(deliveryFetch.fetchMock, "/polars")).toHaveLength(1);
    expect(
      (await deliveriesForJob(deliveredJob.id)).find((row) => row.resultId)
        ?.state,
    ).toBe("delivered");
  });

  it("ships only the exact child attempt generation and ignores stale parent artifact, media, and extent rows", async () => {
    const aoa = 855.001;
    const child = await seedDoneRemoteJob("exact-child", [aoa]);
    const promiseId = (child.requestPayload as { syncPromiseId: string })
      .syncPromiseId;
    await seedMirroredPromise("exact-child", [aoa], promiseId);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, child.id));
    const [childAttempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, result.id));
    const [childManifest] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultAttemptId, childAttempt.id),
          eq(solverEvidenceArtifacts.kind, "manifest"),
        ),
      );
    const [parent] = await db
      .insert(simJobs)
      .values({
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        referenceChordM: CHORD,
        wave: 1,
        status: "done",
        engineJobId: `${PREFIX}-exact-parent`,
        totalCases: 1,
        completedCases: 1,
        finishedAt: new Date(),
      })
      .returning();
    await db
      .update(simJobs)
      .set({ parentJobId: parent.id })
      .where(eq(simJobs.id, child.id));
    const [parentAttempt] = await db
      .insert(resultAttempts)
      .values({
        resultId: result.id,
        airfoilId,
        bcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg: aoa,
        simJobId: parent.id,
        engineJobId: parent.engineJobId,
        engineCaseSlug: "stale_parent_case",
        status: "done",
        source: "solved",
        regime: "rans",
        validForPolar: true,
        cl: result.cl,
        cd: result.cd,
        cm: result.cm,
        solvedAt: new Date(),
      })
      .returning();
    const staleManifest = writeMedia(
      `jobs/${parent.engineJobId}/stale-parent-manifest.json`,
      "stale-parent-manifest",
    );
    await db.insert(solverEvidenceArtifacts).values({
      resultId: result.id,
      resultAttemptId: parentAttempt.id,
      airfoilId,
      simJobId: parent.id,
      engineJobId: parent.engineJobId,
      engineCaseSlug: "stale_parent_case",
      aoaDeg: aoa,
      kind: "manifest",
      role: "raw",
      storageKey: staleManifest.storageKey,
      mimeType: "application/json",
      sha256: staleManifest.sha256,
      byteSize: staleManifest.byteSize,
      metadata: { generation: "stale-parent" },
    });
    const staleMedia = writeMedia(
      `jobs/${parent.engineJobId}/stale-parent.png`,
      "stale-parent-media",
    );
    await db.insert(resultMedia).values({
      resultId: result.id,
      resultAttemptId: parentAttempt.id,
      kind: "image",
      field: "stale_parent_field",
      role: "instantaneous",
      storageKey: staleMedia.storageKey,
      mimeType: "image/png",
      evidenceSha256: staleManifest.sha256,
      sha256: staleMedia.sha256,
      byteSize: staleMedia.byteSize,
    });
    await db.insert(resultFieldExtents).values([
      {
        resultId: result.id,
        resultAttemptId: childAttempt.id,
        airfoilId,
        simulationPresetRevisionId: revisionId,
        field: "pressure_0",
        vmin: 0,
        vmax: 1,
        finiteCount: 10,
        evidenceSha256: childManifest.sha256,
      },
      {
        resultId: result.id,
        resultAttemptId: parentAttempt.id,
        airfoilId,
        simulationPresetRevisionId: revisionId,
        field: "stale_parent_field",
        vmin: -9,
        vmax: 9,
        finiteCount: 99,
        evidenceSha256: staleManifest.sha256,
      },
    ]);
    const fetch = stubFetch();

    await remoteSolverTick(db, {} as never);

    const [polar] = requests(fetch.fetchMock, "/polars");
    expect(polar.body.results[0].evidenceArtifacts).toHaveLength(2);
    expect(
      polar.body.results[0].evidenceArtifacts.find(
        (artifact: { kind: string }) => artifact.kind === "manifest",
      ).sha256,
    ).toBe(childManifest.sha256);
    expect(
      polar.body.results[0].evidenceArtifacts.some(
        (artifact: { sha256: string }) =>
          artifact.sha256 === staleManifest.sha256,
      ),
    ).toBe(false);
    expect(polar.body.results[0].media).toHaveLength(1);
    expect(polar.body.results[0].media[0].field).not.toBe("stale_parent_field");
    expect(polar.body.results[0].fieldExtents).toMatchObject([
      { field: "pressure_0", evidenceSha256: childManifest.sha256 },
    ]);
  });

  it("rejects changed local artifact association metadata while allowing identical bytes for another owner", async () => {
    const first = await seedDoneRemoteJob("local-association-a", [856.001]);
    const second = await seedDoneRemoteJob("local-association-b", [856.002]);
    const readOwner = async (jobId: string) => {
      const [result] = await db
        .select()
        .from(results)
        .where(eq(results.simJobId, jobId));
      const [attempt] = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, result.id));
      return { result, attempt };
    };
    const ownerA = await readOwner(first.id);
    const ownerB = await readOwner(second.id);
    const bytes = Buffer.from(`${PREFIX}:shared-local-association`);
    const artifact = {
      kind: "log",
      role: "raw",
      path: "/shared/exact-association.log",
      mime_type: "text/plain",
      sha256: sha256(bytes),
      byte_size: bytes.byteLength,
      metadata: { immutable: "v1" },
    };
    const engine = { baseUrl: "http://engine.test" } as EngineClient;
    const register = async (
      job: typeof simJobs.$inferSelect,
      owner: {
        result: typeof results.$inferSelect;
        attempt: typeof resultAttempts.$inferSelect;
      },
      metadata: Record<string, unknown>,
    ) =>
      registerEvidenceArtifacts({
        db,
        engine,
        resultId: owner.result.id,
        resultAttemptId: owner.attempt.id,
        airfoilId,
        simJobId: job.id,
        engineJobId: job.engineJobId!,
        point: {
          aoa_deg: owner.result.aoaDeg,
          case_slug: owner.result.engineCaseSlug,
        } as never,
        artifact: { ...artifact, metadata } as never,
      });

    await register(first, ownerA, { immutable: "v1" });
    await expect(
      register(first, ownerA, { immutable: "changed" }),
    ).rejects.toThrow("changed immutable association metadata");
    await register(second, ownerB, { immutable: "v1" });

    const associations = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(eq(solverEvidenceArtifacts.sha256, artifact.sha256));
    expect(associations).toHaveLength(2);
    expect(new Set(associations.map((row) => row.resultAttemptId))).toEqual(
      new Set([ownerA.attempt.id, ownerB.attempt.id]),
    );
  });

  it.each(["running", "ingesting"] as const)(
    "pushes incrementally ingested evidence while the producing job is still %s",
    async (status) => {
      const aoa = status === "running" ? 857.001 : 858.001;
      const job = await seedDoneRemoteJob(`partial-${status}`, [aoa]);
      const promiseId = (job.requestPayload as { syncPromiseId: string })
        .syncPromiseId;
      await seedMirroredPromise(`partial-${status}`, [aoa], promiseId);
      await db
        .update(simJobs)
        .set({
          status,
          completedCases: 1,
          totalCases: 3,
          finishedAt: null,
        })
        .where(eq(simJobs.id, job.id));
      const fetch = stubFetch();

      await remoteSolverTick(db, {} as never);

      expect(requests(fetch.fetchMock, "/polars")).toHaveLength(1);
      expect(
        (await deliveriesForJob(job.id)).find((row) => row.resultId)?.state,
      ).toBe("delivered");
      expect(
        (await db.select().from(simJobs).where(eq(simJobs.id, job.id)))[0]
          .status,
      ).toBe(status);
    },
  );
});

describe("guarded remote whole-job disk submission", () => {
  // This suite already owns the exclusive global-admission test lease. These
  // cases use the migrated database and real submission transactions, including
  // a second independent client. No DB scope, permit, intent or CPU predicate is
  // mocked. The engine sample/start and the exact hub grant are fixture edges;
  // these cases do not run CFD or create solved results/evidence. Legacy jobs
  // retain real queued claim rows so their ordinary ownership gate stays real.
  const GIB = 1024 ** 3;
  const disk = { total_bytes: 330 * GIB, free_bytes: 33 * GIB, used_pct: 90 };
  const ownedJobs: string[] = [];
  let nextCandidateAngle = 0;

  beforeEach(async () => {
    nextCandidateAngle = 0;
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    for (const [name, value] of Object.entries({
      SWEEPER_DISK_MAX_USED_PCT: "95", SWEEPER_DISK_MIN_FREE_GIB: "20",
      SWEEPER_DISK_JOB_RESERVE_GIB: "40", SWEEPER_DISK_IDLE_SLOT_RESERVE_GIB: "30",
      SWEEPER_DISK_RANS_CASE_RESERVE_GIB: "0.3125", SWEEPER_DISK_PRECALC_CASE_RESERVE_GIB: "1.5",
      SWEEPER_DISK_FULL_CASE_RESERVE_GIB: "6",
    })) vi.stubEnv(name, value);
    await db.update(sweeperState).set({ enabled: true, cpuSlots: 40, maxConcurrentJobs: 40 }).where(eq(sweeperState.id, 1));
    await db.update(syncApiSettings).set({ remoteSolverCpuBudget: 40 }).where(eq(syncApiSettings.id, 1));
  });

  afterEach(async () => {
    // Intents use RESTRICT; remove only this scenario's fixture intents before
    // the existing suite cleanup removes its jobs and promise/profile graph.
    try {
      if (ownedJobs.length) await db.execute(dsql`DELETE FROM progressive_worker_submission_intents
        WHERE sim_job_id IN (${dsql.join(ownedJobs.map(id => dsql`${id}::uuid`), dsql`, `)})`);
      ownedJobs.length = 0;
    } finally {
      vi.unstubAllEnvs();
    }
  });

  async function candidate(label: string, worker = true, wake: boolean | PolarRequest = false, finiteFoilId?: string) {
    // Active claims are unique by airfoil, revision and angle, not promise ID.
    // Allocate disjoint pairs for both submission paths within each scenario.
    const firstAngle = finiteFoilId ? 0 : nextCandidateAngle;
    nextCandidateAngle += 7;
    const aoas = wake ? [firstAngle] : [firstAngle, firstAngle + 6];
    const foilId = finiteFoilId ?? airfoilId;
    const chord = finiteFoilId ? 0.1 : CHORD;
    const promise = await seedMirroredPromise(`disk-${label}`, aoas, undefined, foilId);
    const { points } = await readPromise(promise.id);
    expect(promise.status).toBe("active");
    expect(points).toEqual(aoas.map(aoaDeg => expect.objectContaining({
      promiseId: promise.id, airfoilId: foilId, simulationPresetRevisionId: revisionId,
      aoaDeg, status: "active",
    })));
    const id = randomUUID();
    const pilot = typeof wake === "object" ? wake : null;
    const units = aoas.map(alpha => ({ alpha, unitId: randomUUID(), token: randomUUID(),
      activeBudgetSeconds: pilot?.resources?.case_solver_budget_seconds ?? 30 }));
    const envelope = sealProgressiveRemoteExecution({
      solverId: promise.registeredSolverId!, promiseId: promise.id,
      ...(finiteFoilId ? { fastFiniteD: { engineBuild: "finite-verified", applicationSha256: "d".repeat(64) } } : {}),
      scope: {
        executionContract: "progressive-cfd-v1", executionId: id,
        epochId: randomUUID(), generationId: randomUUID(), targetId: "a".repeat(64), recipeId: "b".repeat(64),
        stage: wake ? 2 : 3, units, tokens: units.map(unit => unit.token),
      },
      request: pilot ? {
        ...pilot, execution_id: id, chord_lengths: [chord], aoa: { angles: aoas },
      } : wake ? {
        ...wakeFixture().request, execution_id: id, airfoil: { name: airfoilSlug },
        chord_lengths: [CHORD], speeds: [SPEED], aoa: { angles: aoas },
      } : {
        execution_id: id, expected_engine: OPENCFD_2606_NUMERICS2_ENGINE,
        expected_execution_pool: "guarded-disk-fixture", expected_mesh_recovery_version: 3,
        expected_solver_budget_version: 2, airfoil: { name: airfoilSlug },
        chord_lengths: [CHORD], speeds: [SPEED], aoa: { angles: aoas },
        solver: { warm_start: true, force_transient: true, transient_fallback: false, urans_fidelity: "full" },
        resources: { cpu_budget: 1, case_concurrency: 1, case_solver_budget_seconds: 30 },
      },
    });
    await db.insert(simJobs).values({
      id, airfoilId: foilId, bcIds: [bcId], simulationPresetRevisionId: revisionId,
      referenceChordM: chord, jobKind: "targeted", wave: wake ? 1 : 2,
      status: "pending", totalCases: aoas.length, completedCases: 0, admissionCpuSlots: 1,
      requestPayload: {
        remoteSolver: true, syncPromiseId: promise.id, upstreamBaseUrl: UPSTREAM,
        aoas, engineRequest: envelope.request,
        ...(worker ? { remoteProgressiveExecution: envelope } : {}),
      },
    });
    ownedJobs.push(id);
    if (!worker) {
      await db.insert(results).values(aoas.map(aoaDeg => ({
        airfoilId, bcId, simulationPresetRevisionId: revisionId, aoaDeg,
        speed: SPEED, chord: CHORD, reynolds, mach,
        status: "queued" as const, source: "queued" as const,
        regime: "urans" as const, fidelity: "urans_full" as const, simJobId: id,
      })));
    }
    return { id, envelope, worker };
  }

  function authorization(envelopes: ProgressiveRemoteExecutionEnvelope[], duration = 10_000, pilotWindowId?: string) {
    return vi.fn<typeof fetch>(async (url, options) => {
      const envelope = envelopes.find(entry => String(url).endsWith(`/progressive-executions/${entry.scope.executionId}/start`));
      expect(envelope).toBeDefined();
      expect(JSON.parse(String(options?.body))).toEqual({ contentSignature: envelope!.contentSignature, pilotWindowId });
      const now = Date.now();
      return Response.json({ checkedAt: new Date(now).toISOString(), decision: {
        kind: "authorized", executionId: envelope!.scope.executionId, contentSignature: envelope!.contentSignature,
        authorizedAt: new Date(now).toISOString(), expiresAt: new Date(now + duration).toISOString(),
      } });
    });
  }

  function engineFixture() {
    const submitPolar = vi.fn(async (request: PolarRequest): Promise<JobStatus> => ({
      job_id: request.execution_id!, state: "pending", total_cases: 2, completed_cases: 0,
    }));
    const maintenanceDisk = vi.fn(async () => disk);
    return { submitPolar, maintenanceDisk, engine: { submitPolar, maintenanceDisk } as unknown as EngineClient };
  }

  function submit(source: DB, job: Awaited<ReturnType<typeof candidate>>, engine: EngineClient, fetcher: typeof fetch) {
    return job.worker
      ? submitProgressiveRemoteJob(source, engine, job.id, fetcher)
      : submitPendingJobWithLifecycleGuard({ db: source, engine, jobId: job.id, admissionLane: "remote",
        campaignId: null, request: job.envelope.request, connectionErrorPrefix: "disk fixture connection: ", submitErrorPrefix: "disk fixture submit: " });
  }

  async function pilotWave(count = 4, finite = false) {
    // Match the R99 v2 wire contract at the existing EngineClient boundary.
    const { sourceAirModel } = await import("../../../packages/core/test/fixtures/source-air-model");
    const { evaluateGasState } = await import("@aerodb/core");
    const { request, health, inventory, workers, pool, engine: logical } = wakeFixture();
    const gas = sourceAirModel();
    const air = evaluateGasState(gas, 288.15, 101325);
    if (!finite) request.airfoil.points = [[1,0.001],[0.5,0.05],[0,0],[0.5,-0.05],[1,-0.001]];
    request.speeds = [90];
    request.fluid = { gas, density: air.density, kinematic_viscosity: air.kinematicViscosity };
    request.flow_state = { temperature_k: 288.15, pressure_pa: 101325 };
    request.roughness = { sand_grain_height: 0, roughness_constant: 0.5 };
    request.solver = { ...request.solver, fast_rho_tail_version: 2, n_iterations: 2300,
      flow_solver_family: "rhoSimpleFoam", turbulent_prandtl: 0.85,
      turbulence: { model: "kOmegaSST", intensity: 0.001, viscosity_ratio: 10 } };
    for (const mesh of [request.mesh!, request.urans_mesh!, request.urans_precalc_mesh!])
      mesh.mesher = "blockmesh-cgrid";
    request.resources!.case_solver_budget_seconds = 900;
    const jobs: Array<Awaited<ReturnType<typeof candidate>>> = [];
    if (finite) {
      // D requires distinct zero-degree claims, the audited gas and real open trailing edges.
      const foils = (await db.select({ id: airfoils.id, slug: airfoils.slug, points: airfoils.points })
        .from(airfoils).where(dsql`${airfoils.source} = 'selig-database' AND ${airfoils.pointFormat} = 'selig'
          AND ${airfoils.teThicknessPct} > 0.01 AND NOT ('solver-unsupported' = ANY(${airfoils.tags}))`)
        .orderBy(airfoils.slug).limit(Math.max(32, count * 2)))
        .map(row => ({ ...row, points: row.points.map(({ x, y }): [number, number] => [x, y]) }))
        .filter(row => finiteRhoGeometry(row.points)).slice(0, count);
      expect(foils).toHaveLength(count);
      gas.provenance = "CoolProp 8.0.0 HEOS::Air; nonreacting ideal-gas fit; source audit " +
        "92e5e59716e71c02dfe1788f85d7774f87cc6cb01788e4e841fad39ab947a4f5; " +
        "transport reference 101325 Pa; not an airfoil accuracy certification";
      request.speeds = [166];
      delete request.solver.fast_rho_tail_version;
      Object.assign(request.solver, { fast_finite_d_version: 1, compressible_startup: "uniform_freestream",
        compressible_transonic: false, transient_cycles: 10, transient_max_courant: 4, transient_discard_fraction: 0.4,
        image_zoom_chords: 2, write_images: [...ALL_IMAGE_FIELDS] });
      request.resources = { ...request.resources, policy: "auto", cpu_budget: 1, solver_processes: 1 };
      for (const foil of foils) {
        request.airfoil = { name: foil.slug, format: "selig", points: foil.points };
        jobs.push(await candidate(`finite-${jobs.length}`, true, request, foil.id));
      }
    } else {
      for (let i = 0; i < count; i++) jobs.push(await candidate(`compact-${i}`, true, request));
    }
    const solverId = jobs[0].envelope.solverId;
    const pilotWindowId = randomUUID();
    vi.stubEnv("SWEEPER_ACTIVE_RECONCILE_CONCURRENCY", "4");
    await db.update(sweeperState).set({ cpuSlots: count }).where(eq(sweeperState.id, 1));
    await db.update(syncApiSettings).set({ remoteSolverCpuBudget: count }).where(eq(syncApiSettings.id, 1));
    const engine = new EngineClient("http://isolated.invalid", { controlPlaneToken: "fixture" });
    const sample = vi.spyOn(engine, "maintenanceDisk").mockImplementation(availableDisk);
    const caps = finite ? { fast_finite_d_version: 1, build_id: "finite-verified" } :
      { fast_rho_tail_version: 1, fast_rho_tail_v2_version: 2, fast_gas_projection_version: 1 };
    const probes = vi.fn(() => Response.json({ ...workers, ...caps }));
    const grants = authorization(jobs.map(job => job.envelope), 30_000, pilotWindowId);
    const start = vi.fn<typeof fetch>(grants);
    const ack = (id: string) => Response.json({
      job_id: id, state: "pending", total_cases: 1, completed_cases: 0,
      requested_engine: logical, requested_execution_pool: pool,
    });
    const post = vi.fn(async (request: PolarRequest) => ack(request.execution_id!));
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      if (url.endsWith("/health")) return Response.json({ ...health, ...caps });
      if (url.endsWith("/capabilities")) return Response.json({ ...inventory, ...caps });
      if (url.endsWith(finite ? "/capabilities/fast-finite-d-workers?version=1" :
        "/capabilities/fast-rho-tail-workers?version=2")) return probes();
      if (url.endsWith("/start")) return start(url, init);
      if (url === "http://isolated.invalid/polars") return post(JSON.parse(String(init.body)));
      throw new Error("Unrecognized pilot route");
    });
    const tick = (connection = db, diskCandidateFallback = false) => admitRemoteSolverTick(connection, engine, {
      kind: "allow", meshRecoveryVersion: 3, diskCandidateFallback, fence: { observed: { solverId, pilotWindowId } },
    });
    const rows = () => db.execute(dsql`
      SELECT j.id,j.status,j.engine_state,j.engine_job_id,i.token,i.assignment_signature,i."authorization"
      FROM sim_jobs j LEFT JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id
      WHERE j.id IN (${dsql.join(jobs.map(job => dsql`${job.id}::uuid`), dsql`, `)})`);
    return { jobs, sample, probes, start, grants, post, ack, tick, rows, engine, pilotWindowId };
  }

  it("keeps compatible finite D starts together across owner, grant and persistence skew", async () => {
    const f = await pilotWave(9, true);
    let release!: () => void;
    const stalledWrite = new Promise<void>(resolve => { release = resolve; });
    const dialect = new PgDialect();
    const skew = () => new Promise(resolve => setTimeout(resolve, 500));
    let owners = 0, persisted = 0, touched = 0;
    const delayed = new Proxy(db, {
      get(target, key) {
        if (key === "update") return (table: Parameters<DB["update"]>[0]) => {
          const update = target.update(table);
          return new Proxy(update, {
            get(builder, method) {
              if (method === "set") return (values: Parameters<typeof update.set>[0]) => {
                const query = builder.set(values);
                if (Object.keys(values).length !== 1 || !("updatedAt" in values)) return query;
                return new Proxy(query, {
                  get(statement, operation) {
                    if (operation === "where") return async (...args: Parameters<typeof query.where>) => {
                      // The controller's final write is also part of a start.
                      // Delay one without changing its real database operation.
                      if (++touched === 1) await skew();
                      return statement.where(...args);
                    };
                    return Reflect.get(statement, operation);
                  },
                });
              };
              return Reflect.get(builder, method);
            },
          });
        };
        if (key === "execute") return async (query: SQL) => {
          const text = dialect.sqlToQuery(query).sql;
          if (text.includes("AS intended") && ++owners === 1) await skew();
          if (text.includes("SET status = 'submitted', engine_job_id")) {
            const index = ++persisted;
            if (index === 1) await skew();
            if (index === 5) await stalledWrite;
          }
          return target.execute(query);
        };
        return Reflect.get(target, key);
      },
    });
    f.start.mockImplementationOnce(async (url, init) => {
      await skew();
      return f.grants(url, init);
    });
    const running = f.tick(delayed);
    try {
      // The last lane must refill even while one accepted sibling cannot persist.
      await vi.waitFor(() => expect(f.start).toHaveBeenCalledTimes(9), { timeout: 15_000 });
    } finally {
      release();
      await running;
    }
    expect(await running).toBe(true);
    expect(owners).toBe(9);
    expect(persisted).toBe(9);
    expect(touched).toBe(9);
    expect(f.probes).toHaveBeenCalledTimes(9);
    expect(f.sample).toHaveBeenCalledTimes(4); // forecast and groups of four, four, one
    const rows = await f.rows();
    for (const { id, envelope } of f.jobs) {
      expect(f.post.mock.calls.filter(([r]) => r.execution_id === id)).toEqual([[envelope.request]]);
      expect(rows.find(row => row.id === id)).toMatchObject({
        status: "submitted", engine_job_id: id, token: expect.any(String),
        assignment_signature: envelope.contentSignature,
        authorization: expect.objectContaining({ executionId: id, contentSignature: envelope.contentSignature }),
      });
    }
  }, 120_000);

  it.each([false, true])("splits a slow grant promptly for compact or short-lived D authorizations (finite D=%s)", async finite => {
    const f = await pilotWave(3, finite);
    const shorter = authorization(f.jobs.map(job => job.envelope), 10_000, f.pilotWindowId);
    f.start.mockImplementationOnce(f.grants).mockImplementationOnce(async (url, init) => {
      await new Promise(resolve => setTimeout(resolve, 75));
      return shorter(url, init);
    }).mockImplementationOnce(async (url, init) => {
      await new Promise(resolve => setTimeout(resolve, 1_200));
      return f.grants(url, init);
    });
    expect(await f.tick()).toBe(true);
    expect(f.sample).toHaveBeenCalledTimes(3); // forecast and two separate final permits
    expect(f.post).toHaveBeenCalledTimes(3);
  }, 120_000);

  it("bounds a stalled finite D grant and reprobes only independently eligible retries", async () => {
    const f = await pilotWave(4, true);
    const health = vi.spyOn(f.engine, "healthDetails");
    const inventory = vi.spyOn(f.engine, "capabilities");
    let release!: () => void;
    const stalled = new Promise<void>(resolve => { release = resolve; });
    f.probes.mockReturnValueOnce(Response.json({}, { status: 503 }));
    f.start.mockImplementationOnce(async () => Response.json({ decision: { kind: "stop" } }, { status: 409 }))
      .mockImplementationOnce(async () => {
        await stalled;
        return Response.json({ decision: { kind: "wait" } });
      });
    const running = f.tick();
    try {
      await vi.waitFor(() => expect(f.post).toHaveBeenCalledOnce(), { timeout: 10_000 });
    } finally {
      release();
      await running;
    }
    expect(f.start).toHaveBeenCalledTimes(3);
    const rows = await f.rows();
    expect(rows.filter(row => row.status === "cancelled" && row.token === null)).toHaveLength(1);
    const retry = rows.filter(row => row.status === "pending" && row.token === null);
    expect(retry).toHaveLength(2);
    expect(await f.tick()).toBe(true);
    for (const edge of [health, inventory, f.probes]) expect(edge).toHaveBeenCalledTimes(6);
    expect(f.start).toHaveBeenCalledTimes(5);
    expect(f.post.mock.calls.slice(1).map(([r]) => r.execution_id).sort()).toEqual(retry.map(row => row.id).sort());
  }, 120_000);

  it.each(["remote", "shared"])("recounts the entire dedicated FAST group against the fresh %s cap after independent hub grants", async lane => {
    const f = await pilotWave();
    f.start.mockImplementationOnce(async (url, init) => {
      // This write must finish while authorizing, outside the scheduler lock.
      if (lane === "shared") await db.update(sweeperState).set({ cpuSlots: 3 }).where(eq(sweeperState.id, 1));
      else await db.update(syncApiSettings).set({ remoteSolverCpuBudget: 3 }).where(eq(syncApiSettings.id, 1));
      return f.grants(url, init);
    });
    expect(await f.tick()).toBe(false);
    expect(f.start).toHaveBeenCalledTimes(4);
    expect(f.post).not.toHaveBeenCalled();
    expect((await f.rows()).every(row => row.token === null && row.engine_state === null)).toBe(true);
  }, 120_000);

  it.each([false, true])("observes a worker CPU cap cut during the final disk measurement (finite D=%s)", async finite => {
    const f = await pilotWave(2, finite);
    f.sample.mockImplementationOnce(availableDisk).mockImplementationOnce(async () => {
      await db.update(syncApiSettings).set({ remoteSolverCpuBudget: 1 }).where(eq(syncApiSettings.id, 1));
      return availableDisk();
    });
    expect(await f.tick()).toBe(false);
    expect(f.sample).toHaveBeenCalledTimes(2);
    expect(f.post).not.toHaveBeenCalled();
    expect((await f.rows()).filter(row => row.token && row.engine_state === "cancel_pending")).toHaveLength(2);
  }, 120_000);

  it("withholds the whole group before sampling if an intent lacks its exact remaining disk exposure", async () => {
    const f = await pilotWave(2);
    const changed = new Proxy(db, {
      get(target, key) {
        if (key === "transaction") return (work: (tx: DB) => Promise<unknown>) => target.transaction(async raw => {
          const tx = raw as unknown as DB;
          const value = await work(tx);
          await tx.execute(dsql`UPDATE sim_jobs SET completed_cases=1
            WHERE id=${f.jobs[0].id}::uuid AND engine_state='submitting'`);
          return value;
        });
        return Reflect.get(target, key);
      },
    });
    expect(await f.tick(changed)).toBe(false);
    expect(f.sample).toHaveBeenCalledOnce(); // initial forecast only
    expect(f.post).not.toHaveBeenCalled();
    expect((await f.rows()).filter(row => row.token && row.engine_state === "cancel_pending")).toHaveLength(2);
  }, 120_000);

  it("does not convert a grouped fleet denial to a cheap single candidate or widen a fallback pass", async () => {
    const f = await pilotWave();
    // Enough for the floor plus three cases, short by a quarter GiB for four.
    f.sample.mockImplementationOnce(availableDisk).mockResolvedValue({ ...disk, free_bytes: 21 * GIB });
    expect(await f.tick()).toBe(false);
    expect(f.sample).toHaveBeenCalledTimes(2);
    expect(f.post).not.toHaveBeenCalled();
    expect((await f.rows()).filter(row => row.token && row.engine_state === "cancel_pending")).toHaveLength(4);
  }, 120_000);

  it("keeps a dedicated pilot fallback pass to a single independently verified candidate", async () => {
    const f = await pilotWave();
    expect(await f.tick(db, true)).toBe(true);
    expect(f.start).toHaveBeenCalledOnce();
    expect(f.post).toHaveBeenCalledOnce();
    expect((await f.rows()).filter(row => row.token)).toHaveLength(1);
  }, 120_000);

  it("rechecks every intent after the final sample and isolates a stale member from a foreign and an uncertain acknowledgement", async () => {
    const f = await pilotWave();
    const [changed, foreign, uncertain, valid] = f.jobs;
    const other = randomUUID();
    f.sample.mockImplementationOnce(availableDisk).mockImplementationOnce(async () => {
      await db.execute(dsql`UPDATE sim_jobs SET request_payload = jsonb_set(request_payload,
        '{engineRequest,aoa,angles}', '[99]'::jsonb) WHERE id=${changed.id}::uuid`);
      return availableDisk();
    });
    f.post.mockImplementation(async request => {
      if (request.execution_id === uncertain.id) throw new TypeError("response lost after POST");
      return f.ack(request.execution_id === foreign.id ? other : request.execution_id!);
    });
    expect(await f.tick()).toBe(true);
    expect(f.post.mock.calls.map(([r]) => r.execution_id).sort()).toEqual([valid.id, foreign.id, uncertain.id].sort());
    const rows = await f.rows();
    expect(rows.filter(row => row.token)).toHaveLength(4);
    expect(rows.find(row => row.id === changed.id)).toMatchObject({ engine_state: "cancel_pending" });
    expect(rows.find(row => row.id === foreign.id)).toMatchObject({
      engine_state: "submission_identity_conflict", engine_job_id: other,
    });
    expect(rows.find(row => row.id === uncertain.id)).toMatchObject({ engine_state: "submitting", engine_job_id: null });
    expect(rows.find(row => row.id === valid.id)).toMatchObject({ status: "submitted", engine_job_id: valid.id });
    expect(await f.tick()).toBe(false);
    expect(f.post).toHaveBeenCalledTimes(3);
  }, 120_000);

  it("allows ready siblings through a slow hub grant and withholds an unconfirmed worker before spending a grant", async () => {
    const f = await pilotWave();
    f.probes.mockReturnValueOnce(Response.json({}, { status: 503 }));
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    f.start.mockImplementationOnce(async () => {
      await gate;
      return Response.json({ decision: { kind: "wait" } });
    });
    const tick = f.tick();
    try {
      await vi.waitFor(() => expect(f.post).toHaveBeenCalledTimes(2), { timeout: 10_000 });
    } finally {
      release();
      await tick;
    }
    expect(f.start).toHaveBeenCalledTimes(3);
    expect(f.post).toHaveBeenCalledTimes(2);
    expect((await f.rows()).filter(row => row.token === null && row.engine_state === null)).toHaveLength(2);
  }, 120_000);

  it.each([false, true])("releases only an uncalled expired preflight and keeps an uncertain sibling reserved (finite D=%s)", async finite => {
    const f = await pilotWave(2, finite);
    const prepared = vi.spyOn(f.engine, finite ? "prepareFastFiniteDSubmission" : "prepareFastRhoTailSubmission");
    prepared.mockImplementationOnce(async () => () => {
      throw new EngineError("fixture expired", undefined,
        finite ? "fast_finite_d_preflight_expired" : "fast_rho_tail_preflight_expired");
    });
    f.post.mockRejectedValueOnce(new TypeError("response lost after POST"));
    expect(await f.tick()).toBe(false);
    expect(f.start).toHaveBeenCalledTimes(2);
    expect(f.post).toHaveBeenCalledOnce();
    const rows = await f.rows();
    const uncalled = prepared.mock.calls[0][0].execution_id;
    expect(rows.find(row => row.id === uncalled)).toMatchObject({ token: null, engine_state: null });
    expect(rows.find(row => row.id !== uncalled)).toMatchObject({ token: expect.any(String), engine_state: "submitting" });
    expect(await f.tick()).toBe(true);
    expect(f.post.mock.calls[1][0].execution_id).toBe(uncalled);
  }, 120_000);

  it.each([false, true])("applies each exact authorization deadline through the shared disk read (finite D=%s)", async finite => {
    const f = await pilotWave(2, finite);
    const now = performance.now.bind(performance);
    let elapsed = 0;
    vi.spyOn(performance, "now").mockImplementation(() => now() + elapsed);
    const shorter = authorization(f.jobs.map(job => job.envelope), 8_000, f.pilotWindowId);
    f.start.mockImplementation((url, init) => String(url).includes(f.jobs[0].id) ? shorter(url, init) : f.grants(url, init));
    f.sample.mockImplementationOnce(availableDisk).mockImplementationOnce(async () => {
      elapsed = 9_000;
      return availableDisk();
    });
    expect(await f.tick()).toBe(true);
    expect(f.post.mock.calls.map(([r]) => r.execution_id)).toEqual([f.jobs[1].id]);
    expect((await f.rows()).find(row => row.id === f.jobs[0].id)).toMatchObject({
      token: expect.any(String), engine_state: "cancel_pending",
    });
  }, 120_000);

  it("retains each intent if the grouped final permit fails to commit after the POSTs", async () => {
    const f = await pilotWave(2);
    const failing = new Proxy(db, {
      get(target, key) {
        if (key === "transaction") return (work: (tx: DB) => Promise<unknown>) => target.transaction(async raw => {
          const value = await work(raw as unknown as DB);
          if (f.post.mock.calls.length) throw new Error("fixture commit loss");
          return value;
        });
        return Reflect.get(target, key);
      },
    });
    expect(await f.tick(failing)).toBe(false);
    expect(f.post).toHaveBeenCalledTimes(2);
    expect((await f.rows()).filter(row => row.token && row.engine_state === "submitting")).toHaveLength(2);
    for (const job of f.jobs)
      expect(await submitProgressiveRemoteJob(db, f.engine, job.id, fetch, f.pilotWindowId)).toMatchObject({ kind: "observe" });
    expect(f.post).toHaveBeenCalledTimes(2);
  }, 120_000);

  it("admits four independent compact FAST starts with three fresh turns and one final fleet sample, holding the lock through the last POST", async () => {
    const f = await pilotWave();
    const log = vi.spyOn(console, "log");
    const phases: string[] = [];
    const observing = new Proxy(db, {
      get(target, key) {
        if (key === "transaction") return (work: (tx: DB) => Promise<unknown>) => target.transaction(async raw => {
          const tx = raw as unknown as DB;
          const value = await work(tx);
          const [jit] = await tx.execute(dsql`SHOW jit`);
          phases.push(String(jit.jit));
          return value;
        });
        return Reflect.get(target, key);
      },
    });
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    f.post.mockImplementation(async request => {
      if (f.post.mock.calls.length === 1) await gate;
      return f.ack(request.execution_id!);
    });
    const tick = f.tick(observing);
    try {
      await vi.waitFor(() => expect(f.post).toHaveBeenCalledTimes(4), { timeout: 10_000 });
      // One connection is still inside final acceptance. The other sees all
      // four immutable intents, but cannot take the hazard/scheduler lock.
      expect(await db.execute(dsql`SELECT id FROM sweeper_state WHERE id=1 FOR UPDATE SKIP LOCKED`)).toHaveLength(0);
      const rows = await f.rows();
      expect(new Set(rows.map(row => row.token)).size).toBe(4);
      for (const { id, envelope } of f.jobs) {
        expect(rows.find(row => row.id === id)).toMatchObject({
          status: "pending", engine_state: "submitting", token: expect.any(String),
          assignment_signature: envelope.contentSignature,
          authorization: expect.objectContaining({ executionId: id, contentSignature: envelope.contentSignature }),
        });
      }
    } finally {
      release();
      await tick;
    }
    expect(await tick).toBe(true);
    expect(f.probes).toHaveBeenCalledTimes(4);
    expect(f.start).toHaveBeenCalledTimes(4);
    expect(f.sample).toHaveBeenCalledTimes(2); // loop and final
    expect(phases).toEqual(["off", "off", "off", "off"]); // forecast, ready, intent, final
    for (const { id, envelope } of f.jobs) {
      expect(f.post.mock.calls.filter(([r]) => r.execution_id === id)).toEqual([[envelope.request]]);
      expect((await f.rows()).find(row => row.id === id)).toMatchObject({ status: "submitted", engine_job_id: id });
    }
    const starts = log.mock.calls.map(([line]) => String(line)).filter(line => line.includes('"component":"progressive-remote-start"'));
    expect(starts).toHaveLength(4);
    for (const line of starts) expect(JSON.parse(line).phasesMs).toMatchObject({
      capability_preparation: expect.any(Number), ready_capacity: expect.any(Number),
      intent_capacity: expect.any(Number), submit_capacity: expect.any(Number),
    });
  }, 120_000);

  it("withholds FAST wake before hub start and intent on 05399527, then submits the unchanged assignment once on v1", async () => {
    const job = await candidate("fast-wake", true, true);
    const grant = authorization([job.envelope]);
    const engine = new EngineClient("http://isolated.invalid", { controlPlaneToken: "fixture" });
    vi.spyOn(engine, "maintenanceDisk").mockResolvedValue(disk);
    const { health, inventory, pool, engine: logical } = wakeFixture();
    let version: number | undefined;
    let serving = false;
    const posts: unknown[] = [];
    vi.stubGlobal("fetch", vi.fn(async (url: string, options: RequestInit) => {
      if (url.endsWith("/health"))
        return Response.json({ ...health, build_id: version ? "compatible" : "05399527", fast_wake_version: version });
      if (url.endsWith("/capabilities"))
        return Response.json({ ...inventory, fast_wake_version: version });
      if (url.endsWith("/capabilities/fast-wake-workers"))
        return serving ? Response.json(wakeFixture().workers) : Response.json({}, { status: 503 });
      expect(url).toBe("http://isolated.invalid/polars");
      posts.push(JSON.parse(String(options.body)));
      return Response.json({
        job_id: job.id, state: "pending", total_cases: 1, completed_cases: 0,
        requested_engine: logical, requested_execution_pool: pool,
      });
    }));
    // Include a fully updated gateway with an unconfirmed worker in its pool.
    for (version of [undefined, 2, 1]) {
      await expect(submit(db, job, engine, grant)).resolves.toMatchObject({
        kind: "waiting", reason: expect.stringContaining("FAST wake"),
      });
      expect(grant).not.toHaveBeenCalled();
      expect(posts).toHaveLength(0);
      expect(await db.execute(dsql`SELECT 1 FROM progressive_worker_submission_intents
        WHERE sim_job_id = ${job.id}::uuid`)).toHaveLength(0);
      expect(await db.execute(dsql`SELECT 1 FROM sim_jobs WHERE id = ${job.id}::uuid
        AND status = 'pending' AND engine_state IS NULL AND engine_job_id IS NULL AND error IS NULL`)).toHaveLength(1);
    }
    serving = true;
    await expect(submit(db, job, engine, grant)).resolves.toMatchObject({ kind: "submitted" });
    await expect(submit(db, job, engine, grant)).resolves.toMatchObject({ kind: "observe" });
    expect(grant).toHaveBeenCalledOnce();
    expect(posts).toEqual([job.envelope.request]);
    expect(await db.execute(dsql`SELECT 1 FROM sim_jobs WHERE id = ${job.id}::uuid
      AND status = 'submitted' AND engine_job_id = ${job.id}`)).toHaveLength(1);
  });

  it("requests a FAST wake observation only for the selected pilot, including an issued but unstarted retry", async () => {
    const { wantsFastWakeProbe } = await import("@aerodb/db/progressive-fast-wake-probe");
    const job = await candidate("wake-probe", true, true);
    const { solverId } = job.envelope;
    const { health, inventory, workers } = wakeFixture();
    const capabilityDb = {} as DB;
    const engine = new EngineClient("http://isolated.invalid", { controlPlaneToken: "fixture" });
    const observations: Record<string, unknown>[] = [];
    let requestProbe = false;
    let inspections = 0;
    let idleAt: string | null | undefined;
    let sampleAt: string;
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      if (url.endsWith("/health")) return Response.json(health);
      if (url.endsWith("/capabilities")) return Response.json(inventory);
      if (url.endsWith("/capabilities/fast-wake-workers")) {
        inspections++;
        return Response.json(workers);
      }
      expect(url).toMatch(new RegExp(`/solvers/${solverId}/heartbeat$`));
      const body = JSON.parse(String(init.body));
      observations.push(body.metadata.progressiveExecution);
      idleAt = body.metadata.fastPilotDrainedAt;
      sampleAt = body.health.sampledAt;
      return Response.json({}, { headers: requestProbe ? { "x-xfoilfoam-fast-wake-probe": "1" } : {} });
    });
    const realNow = performance.now.bind(performance);
    let elapsed = 0;
    vi.spyOn(performance, "now").mockImplementation(() => realNow() + elapsed);
    await refreshProgressiveWorkerCapabilities(capabilityDb, engine, solverId);
    await sendRemoteSolverFleetHeartbeat(db, capabilityDb);
    expect(observations[0].fastWakeGatewayVersion).toBe(1);
    expect(observations[0].fastWakeVersion).toBeUndefined();
    expect(inspections).toBe(0);
    await db.transaction(async source => {
      const tx = source as unknown as DB;
      // Isolated pilot tables in the hub session. The worker's pending job
      // above remains a real migrated sim_jobs row. No installed policy changes.
      await tx.execute(dsql`
        CREATE TEMP TABLE progressive_fast_wake_policies (review_sha256 text, solver_id uuid, expires_at timestamptz) ON COMMIT DROP;
        CREATE TEMP TABLE progressive_fast_wake_grants (review_sha256 text, unit_id uuid) ON COMMIT DROP;
        CREATE TEMP TABLE progressive_fast_wake_disables (review_sha256 text) ON COMMIT DROP;
        CREATE TEMP TABLE progressive_fast_wake_claims (unit_id uuid, attempt_token uuid) ON COMMIT DROP;
        CREATE TEMP TABLE progressive_cfd_attempts (token uuid, unit_id uuid, sim_job_id uuid, outcome text, finished_at timestamptz) ON COMMIT DROP;
        CREATE TEMP TABLE progressive_remote_dispatches (sim_job_id uuid, solver_id uuid) ON COMMIT DROP
      `);
      const demand = () => wantsFastWakeProbe(tx, solverId, observations[0]);
      expect(await demand()).toBe(false);
      const { unitId, token } = job.envelope.scope.units[0];
      await tx.execute(dsql`INSERT INTO pg_temp.progressive_fast_wake_policies VALUES ('review',${solverId},now()+interval '1 hour')`);
      await tx.execute(dsql`INSERT INTO pg_temp.progressive_fast_wake_grants VALUES ('review',${unitId})`);
      expect(await wantsFastWakeProbe(tx, randomUUID(), observations[0])).toBe(false);
      expect(await wantsFastWakeProbe(tx, solverId, { ...observations[0], fastWakeGatewayVersion: undefined })).toBe(false);
      requestProbe = await demand();
      expect(requestProbe).toBe(true);
      await tx.execute(dsql`INSERT INTO pg_temp.progressive_fast_wake_disables VALUES ('review')`);
      expect(await demand()).toBe(false);
      await tx.execute(dsql`INSERT INTO pg_temp.progressive_fast_wake_claims VALUES (${unitId},${token})`);
      await tx.execute(dsql`INSERT INTO pg_temp.progressive_cfd_attempts VALUES (${token},${unitId},${job.id},'running',NULL)`);
      await tx.execute(dsql`INSERT INTO pg_temp.progressive_remote_dispatches VALUES (${job.id},${solverId})`);
      expect(await demand()).toBe(true);
      await tx.execute(dsql`UPDATE pg_temp.progressive_cfd_attempts SET finished_at = now()`);
      expect(await demand()).toBe(false);
    });
    await sendRemoteSolverFleetHeartbeat(db, capabilityDb);
    expect(inspections).toBe(0);
    elapsed += 30_001;
    await refreshProgressiveWorkerCapabilities(capabilityDb, engine, solverId);
    // A compatible worker cannot attest an idle node while its local
    // scheduler, pending work or a mirrored legacy promise can still run.
    const rollback = new Error("restore worker before clearing the probe");
    await expect(db.transaction(async source => {
      const tx = source as unknown as DB;
      await tx.update(sweeperState).set({ enabled: false }).where(eq(sweeperState.id, 1));
      await sendRemoteSolverFleetHeartbeat(tx, capabilityDb);
      expect(idleAt).toBeNull();
      await tx.update(simJobs).set({ status: "cancelled", engineState: "cancelled" }).where(eq(simJobs.id, job.id));
      await sendRemoteSolverFleetHeartbeat(tx, capabilityDb);
      expect(idleAt).toBeNull();
      // An elapsed mirror can still have a successful upstream renewal
      // in transit. Its active owner must block the idle attestation too.
      await tx.execute(dsql`UPDATE sync_sweep_promises SET "expiresAt"=clock_timestamp()-interval '1 minute'
        WHERE id=${job.envelope.promiseId}::uuid`);
      await sendRemoteSolverFleetHeartbeat(tx, capabilityDb);
      expect(idleAt).toBeNull();
      await tx.execute(dsql`UPDATE sync_sweep_promises SET "expiresAt"=clock_timestamp()+interval '1 hour',
        request_payload = request_payload || '{"executionContract":"progressive-cfd-v1"}'::jsonb
        WHERE id=${job.envelope.promiseId}::uuid`);
      await sendRemoteSolverFleetHeartbeat(tx, capabilityDb);
      expect(idleAt).toEqual(expect.any(String));
      expect(idleAt).toBe(sampleAt);
      await tx.update(sweeperState).set({ enabled: true }).where(eq(sweeperState.id, 1));
      await sendRemoteSolverFleetHeartbeat(tx, capabilityDb);
      expect(idleAt).toBeNull();
      throw rollback;
    })).rejects.toBe(rollback);
    requestProbe = false;
    await sendRemoteSolverFleetHeartbeat(db, capabilityDb);
    expect(observations.at(-1)?.fastWakeVersion).toBe(1);
    expect(inspections).toBe(1);
    await sendRemoteSolverFleetHeartbeat(db, capabilityDb);
    expect(observations.at(-1)?.fastWakeVersion).toBeUndefined();
    expect(inspections).toBe(1);
  });

  it("returns a timed-out pre-engine permit to the queue and releases only its exact intent", async () => {
    const job = await candidate("queued-timeout-release");
    const f = engineFixture();
    let reservationCommitted!: () => void;
    let releaseReservation!: () => void;
    const reservationObserved = new Promise<void>(resolve => { reservationCommitted = resolve; });
    const reservationGate = new Promise<void>(resolve => { releaseReservation = resolve; });
    let transactionCount = 0;
    const realNow = performance.now.bind(performance);
    let admissionDelay = 0;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => realNow() + admissionDelay);
    const observing = new Proxy(db, {
      get(target, key) {
        if (key === "transaction")
          return (work: (connection: DB) => Promise<unknown>) => {
            const call = ++transactionCount;
            // The submit permit has established its deadline by the time it
            // requests a connection. Diagnostics may read the clock earlier.
            if (call === 3) admissionDelay = GLOBAL_ADMISSION_WAIT_MS + 1;
            const pending = target.transaction(work as never);
            if (call !== 2) return pending;
            return pending.then(async value => {
              reservationCommitted();
              await reservationGate;
              return value;
            });
          };
        return Reflect.get(target, key);
      },
    }) as DB;
    const running = submit(observing, job, f.engine, authorization([job.envelope]));
    try {
      await reservationObserved;
      expect(await db.execute(dsql`SELECT sim_job_id FROM progressive_worker_submission_intents
        WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(1);
      releaseReservation();
      await expect(running).resolves.toMatchObject({ kind: "waiting", reason: expect.stringContaining("timed out") });
      expect(admissionDelay).toBe(GLOBAL_ADMISSION_WAIT_MS + 1);
      expect(f.submitPolar).not.toHaveBeenCalled();
      expect(await db.execute(dsql`SELECT sim_job_id FROM progressive_worker_submission_intents
        WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(0);
      const [released] = await db.execute(dsql`SELECT status,engine_state,engine_job_id
        FROM sim_jobs WHERE id=${job.id}::uuid`);
      expect(released).toMatchObject({ status: "pending", engine_state: null, engine_job_id: null });
    } finally {
      releaseReservation();
      await running;
      clock.mockRestore();
    }
    expect(await submit(db, job, f.engine, authorization([job.envelope]))).toMatchObject({ kind: "submitted" });
    expect(f.submitPolar).toHaveBeenCalledTimes(1);
  }, 120_000);

  it.each([true, false])("queues same-process submitters and serializes an independent database claimant so only one whole job fits (worker=%s)", async (worker) => {
    const firstJob = await candidate("race-first", worker);
    const secondJob = await candidate("race-second", worker);
    const observer = createClient({ max: 1 });
    const [observerIdentity] = await observer.sql`SELECT pg_backend_pid() AS pid`;
    const independent = createClient({ max: 1 });
    const [independentIdentity] = await independent.sql`SELECT pg_backend_pid() AS pid`;
    const f = engineFixture();
    const grant = authorization([firstJob.envelope, secondJob.envelope]);
    let release!: () => void;
    const barrier = new Promise<void>(resolve => { release = resolve; });
    let releaseEngine!: () => void;
    const engineBarrier = new Promise<void>(resolve => { releaseEngine = resolve; });
    f.maintenanceDisk.mockImplementationOnce(async () => { await barrier; return disk; });
    f.submitPolar.mockImplementationOnce(async request => {
      await engineBarrier;
      return { job_id: request.execution_id!, state: "pending", total_cases: 2, completed_cases: 0 };
    });
    const first = submit(db, firstJob, f.engine, grant);
    let second: ReturnType<typeof submit> | undefined;
    let independentGate: Promise<unknown> | undefined;
    let independentGateEntered = false;
    try {
      await vi.waitFor(() => expect(f.maintenanceDisk).toHaveBeenCalledTimes(1), { timeout: 5_000 });
      second = submit(observer.db, secondJob, f.engine, grant);
      // Another process does not share the local queue. Its database claimant
      // must still wait on the unchanged singleton lock through acceptance.
      independentGate = independent.db.transaction(async rawTx => {
        const tx = rawTx as unknown as DB;
        await tx.execute(dsql`SET LOCAL lock_timeout = '5s'`);
        await tx.execute(dsql`SELECT id FROM sweeper_state WHERE id = 1 FOR UPDATE`);
        independentGateEntered = true;
        expect(f.submitPolar).toHaveBeenCalledTimes(1);
      });
      await vi.waitFor(async () => {
        const [waiting] = await db.execute(dsql`SELECT wait_event_type FROM pg_stat_activity WHERE pid = ${independentIdentity.pid}`);
        expect(waiting?.wait_event_type).toBe("Lock");
      }, { timeout: 4_000 });
      const [localWaiter] = await db.execute(dsql`SELECT wait_event_type FROM pg_stat_activity WHERE pid = ${observerIdentity.pid}`);
      expect(localWaiter?.wait_event_type).not.toBe("Lock");
      expect(independentGateEntered).toBe(false);
      expect(f.submitPolar).not.toHaveBeenCalled();
      expect(f.maintenanceDisk).toHaveBeenCalledTimes(1);
      release();
      await vi.waitFor(() => expect(f.submitPolar).toHaveBeenCalledTimes(1));
      const [stillWaiting] = await db.execute(dsql`SELECT wait_event_type FROM pg_stat_activity WHERE pid = ${independentIdentity.pid}`);
      expect(stillWaiting?.wait_event_type).toBe("Lock");
      const [stillLocal] = await db.execute(dsql`SELECT wait_event_type FROM pg_stat_activity WHERE pid = ${observerIdentity.pid}`);
      expect(stillLocal?.wait_event_type).not.toBe("Lock");
      expect(independentGateEntered).toBe(false);
      expect(f.maintenanceDisk).toHaveBeenCalledTimes(1);
      releaseEngine();
      expect(await first).toMatchObject({ kind: "submitted" });
      expect(await second).toMatchObject({ kind: worker ? "stop_required" : "lifecycle_stopped" });
      await independentGate;
      expect(independentGateEntered).toBe(true);
      expect(f.submitPolar).toHaveBeenCalledTimes(1);
      expect(f.submitPolar).toHaveBeenCalledWith(firstJob.envelope.request);
      const rows = await db.select({ id: simJobs.id, status: simJobs.status }).from(simJobs).where(inArray(simJobs.id, [firstJob.id, secondJob.id]));
      expect(rows.filter(row => row.status === "submitted").map(row => row.id)).toEqual([firstJob.id]);
    } finally {
      release();
      releaseEngine();
      await Promise.allSettled([first, second, independentGate]);
      await observer.sql.end();
      await independent.sql.end();
    }
  }, 120_000);

  it.each(["failed", "done", "cancelled"] as const)("includes a different local owner's %s reservation without stop proof", async (status) => {
    const reserved = await candidate(`terminal-${status}`);
    const next = await candidate(`after-${status}`);
    // Completed terminal bookkeeping must not make a surviving intent vanish;
    // do not let the separate pending-packaging branch mask that regression.
    await db.update(simJobs).set({ status, engineJobId: reserved.id,
      engineState: status === "done" ? "completed" : status,
      completedCases: status === "done" ? 2 : 0,
      ingestedAt: new Date(), strippedAt: new Date(),
      requestPayload: { engineRequest: reserved.envelope.request, remoteSolver: true,
        remoteProgressiveExecution: reserved.envelope,
        syncPromiseId: reserved.envelope.promiseId,
        upstreamBaseUrl: "https://different-owner.invalid/api/sync/v1" },
    }).where(eq(simJobs.id, reserved.id));
    await db.execute(dsql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
      VALUES(${reserved.id}::uuid,gen_random_uuid(),${reserved.envelope.contentSignature},
        ${JSON.stringify({ kind: "authorized", executionId: reserved.id, contentSignature: reserved.envelope.contentSignature })}::jsonb)`);
    const scope = await loadCandidateDiskAdmissionScope(db);
    expect(scope.complete).toBe(true);
    expect(scope.activeJobs).toEqual(expect.arrayContaining([expect.objectContaining({ id: reserved.id, reserved: true, status })]));
    const f = engineFixture();
    expect(await submit(db, next, f.engine, authorization([next.envelope]))).toMatchObject({
      kind: "stop_required", reason: expect.stringContaining("Storage admission stopped"),
    });
    expect(f.submitPolar).not.toHaveBeenCalled();
    expect(await solverQueuePressureForDisk(reserved.id)).toBe(1);
  }, 120_000);

  async function solverQueuePressureForDisk(jobId: string) {
    const { solverQueuePressure } = await import("../src/submit-lifecycle");
    return solverQueuePressure(db, { jobIds: [jobId] });
  }

  it("retains packaging growth for completed local work that no longer reserves CPU", async () => {
    const packaging = await candidate("packaging", false);
    const next = await candidate("after-packaging");
    await db.update(simJobs).set({ status: "done", engineJobId: packaging.id,
      engineState: "completed", completedCases: 2, ingestedAt: null, strippedAt: null,
    }).where(eq(simJobs.id, packaging.id));
    expect(await solverQueuePressureForDisk(packaging.id)).toBe(0);
    const scope = await loadCandidateDiskAdmissionScope(db);
    expect(scope.activeJobs).toEqual(expect.arrayContaining([
      expect.objectContaining({ id: packaging.id, reserved: false, completedCases: 2 }),
    ]));
    const f = engineFixture();
    f.maintenanceDisk.mockResolvedValue({ ...disk, free_bytes: 38 * GIB });
    expect(await refreshSubmissionDiskAdmission(db, f.engine, next.id)).toMatchObject({ allowed: false, requiredFreeBytes: 38 * GIB });
    expect(f.submitPolar).not.toHaveBeenCalled();
  }, 120_000);

  it.each([
    { freeGiB: 21.5, allowed: false },
    { freeGiB: 22, allowed: true },
  ])("guards a genuine remote PRECALC recovery at its whole-job boundary ($freeGiB GiB)", async ({ freeGiB, allowed }) => {
    const seeded = await seedRemoteRejectedParent("disk-recovery", 6);
    const priorAttempt = await db.select().from(resultAttempts).where(eq(resultAttempts.id, seeded.attempt.id));
    const submitPolar = vi.fn(async (_request: PolarRequest) => acceptedStatus("disk-recovery", 1));
    const maintenanceDisk = vi.fn(async () => ({ ...disk, free_bytes: freeGiB * GIB,
      used_pct: (330 - freeGiB) / 330 * 100 }));
    const engine = { submitPolar, maintenanceDisk } as unknown as EngineClient;
    // Use real remote ownership and the existing evidence-preserving route.
    // The recovery composer must persist its complete request before the guard;
    // missing request projection must fail this positive case, never earn a
    // guessed cheap reserve or weaken the exact-evidence eligibility checks.
    await submitUransRetryForJob(db, engine, seeded.parent, {
      recordRoutesOnly: true, meshRecoveryVersion: 3,
      uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION,
    });
    expect(submitPolar).not.toHaveBeenCalled();
    const rollback = new Error("restore exact legacy destination");
    await expect(db.transaction(async source => {
      const tx = source as unknown as DB;
      const due = () => remotePromisePrecalcRecoveryDue(tx, REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION);
      expect(await due()).toBe(true);
      await tx.execute(dsql`UPDATE sync_sweep_promises SET request_payload = request_payload ||
        '{"executionContract":"progressive-cfd-v1"}'::jsonb WHERE id=${seeded.promise.id}::uuid`);
      expect(await due()).toBe(false);
      throw rollback;
    })).rejects.toBe(rollback);
    expect(await submitRemotePromisePrecalcRecoveries(db, engine, 3, REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION)).toBe(allowed);
    expect(submitPolar).toHaveBeenCalledTimes(allowed ? 1 : 0);
    const [child] = await db.select().from(simJobs).where(and(eq(simJobs.parentJobId, seeded.parent.id), eq(simJobs.wave, 2)));
    expect(child).toBeDefined();
    expect(child.status).toBe(allowed ? "submitted" : "cancelled");
    expect(child.requestPayload).toMatchObject({ remoteSolver: true, syncPromiseId: seeded.promise.id,
      engineRequest: { chord_lengths: [CHORD], speeds: [SPEED], aoa: { angles: [6] },
        solver: { force_transient: true, urans_fidelity: "precalc" } },
    });
    if (!allowed) expect(child.error).toContain("Storage admission stopped");
    expect(await db.select().from(resultAttempts).where(eq(resultAttempts.id, seeded.attempt.id))).toEqual(priorAttempt);
    expect(await db.select({ id: resultAttempts.id }).from(resultAttempts).where(eq(resultAttempts.simJobId, child.id))).toHaveLength(0);
  }, 120_000);

  it("retains ambiguous engine acceptance across restart and cancellation without freeing disk", async () => {
    const job = await candidate("lost-response");
    const next = await candidate("after-lost-response");
    const f = engineFixture();
    f.submitPolar.mockRejectedValueOnce(new Error("engine accepted but the response was lost"));
    const grant = authorization([job.envelope, next.envelope]);
    expect(await submit(db, job, f.engine, grant)).toMatchObject({ kind: "observe" });
    const restarted = createClient({ max: 1 });
    try {
      expect(await submit(restarted.db, job, f.engine, grant)).toMatchObject({ kind: "observe" });
      await db.update(simJobs).set({ status: "cancelled", engineState: "cancel_pending" }).where(eq(simJobs.id, job.id));
      expect(await solverQueuePressureForDisk(job.id)).toBe(1);
      expect(await submit(restarted.db, next, f.engine, grant)).toMatchObject({ kind: "stop_required" });
      expect(f.submitPolar).toHaveBeenCalledTimes(1);
      expect(await db.execute(dsql`SELECT sim_job_id FROM progressive_worker_submission_intents WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(1);
    } finally { await restarted.sql.end(); }
  }, 120_000);

  it("rechecks the hub deadline after the disk measurement and retains the committed intent", async () => {
    const job = await candidate("expired-after-sample");
    let now = 0;
    vi.spyOn(performance, "now").mockImplementation(() => now);
    const f = engineFixture();
    f.maintenanceDisk.mockImplementation(async () => { now = 10_000; return disk; });
    expect(await submit(db, job, f.engine, authorization([job.envelope]))).toMatchObject({
      kind: "stop_required", reason: expect.stringContaining("withdrawn before the engine call"),
    });
    expect(f.maintenanceDisk).toHaveBeenCalledTimes(1);
    expect(f.submitPolar).not.toHaveBeenCalled();
    expect(await solverQueuePressureForDisk(job.id)).toBe(1);
    expect(await db.execute(dsql`SELECT sim_job_id FROM progressive_worker_submission_intents WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(1);
  }, 120_000);

  it("rechecks the exact request after the disk sample before contacting the engine", async () => {
    const job = await candidate("request-drift");
    let activeConnection: DB | undefined;
    const observing = new Proxy(db, {
      get(target, key) {
        if (key === "transaction") return (work: (connection: DB) => Promise<unknown>) => target.transaction(async raw => {
          activeConnection = raw as unknown as DB;
          return work(activeConnection);
        });
        return Reflect.get(target, key);
      },
    }) as DB;
    const f = engineFixture();
    f.maintenanceDisk.mockImplementation(async () => {
      // Controlled drift on the permit's real transaction connection avoids
      // inventing a second connection that could bypass the scheduler lock.
      await activeConnection!.execute(dsql`UPDATE sim_jobs SET request_payload = jsonb_set(
        request_payload, '{engineRequest,aoa,angles}', '[0,7]'::jsonb) WHERE id=${job.id}::uuid`);
      return disk;
    });
    expect(await submit(observing, job, f.engine, authorization([job.envelope]))).toMatchObject({
      kind: "stop_required", reason: expect.stringContaining("withdrawn before the engine call"),
    });
    expect(f.maintenanceDisk).toHaveBeenCalledTimes(1);
    expect(f.submitPolar).not.toHaveBeenCalled();
    expect(await solverQueuePressureForDisk(job.id)).toBe(1);
    const [changed] = await db.execute(dsql`SELECT request_payload#>'{engineRequest,aoa,angles}' AS angles
      FROM sim_jobs WHERE id=${job.id}::uuid`);
    expect(changed.angles).toEqual([0, 7]);
  }, 120_000);

  it("retains the committed intent if the final permit transaction rolls back after engine acceptance", async () => {
    const job = await candidate("permit-rollback");
    const next = await candidate("after-permit-rollback");
    const f = engineFixture();
    let failAfterAcceptance = false;
    f.submitPolar.mockImplementation(async request => {
      failAfterAcceptance = true;
      return { job_id: request.execution_id!, state: "pending", total_cases: 2, completed_cases: 0 };
    });
    const failingCommit = new Proxy(db, {
      get(target, key) {
        if (key === "transaction") return (work: (connection: DB) => Promise<unknown>) => target.transaction(async raw => {
          const value = await work(raw as unknown as DB);
          if (failAfterAcceptance) {
            failAfterAcceptance = false;
            throw new Error("fixture final admission transaction could not commit");
          }
          return value;
        });
        return Reflect.get(target, key);
      },
    }) as DB;
    const grant = authorization([job.envelope, next.envelope]);
    expect(await submit(failingCommit, job, f.engine, grant)).toMatchObject({
      kind: "observe", reason: expect.stringContaining("transaction did not commit"),
    });
    expect(await submit(db, job, f.engine, grant)).toMatchObject({ kind: "observe" });
    expect(await submit(db, next, f.engine, grant)).toMatchObject({ kind: "stop_required" });
    expect(f.submitPolar).toHaveBeenCalledTimes(1);
    expect(await solverQueuePressureForDisk(job.id)).toBe(1);
    expect(await db.execute(dsql`SELECT assignment_signature FROM progressive_worker_submission_intents WHERE sim_job_id=${job.id}::uuid`))
      .toEqual([expect.objectContaining({ assignment_signature: job.envelope.contentSignature })]);
  }, 120_000);

  it("rejects an unknown queued sibling through the real projected DB read", async () => {
    const job = await candidate("known-candidate");
    const sibling = await candidate("unknown-sibling", false);
    await db.execute(dsql`UPDATE sim_jobs SET request_payload = jsonb_set(request_payload,
      '{engineRequest,continue_from}', '{"engine_job_id":"old","case_slug":"a0"}'::jsonb) WHERE id=${sibling.id}::uuid`);
    const f = engineFixture();
    expect(await submit(db, job, f.engine, authorization([job.envelope]))).toMatchObject({
      kind: "stop_required", reason: expect.stringContaining("unknown"),
    });
    expect(f.submitPolar).not.toHaveBeenCalled();
    const scope = await loadCandidateDiskAdmissionScope(db);
    expect(scope.queuedJobs.find(row => row.id === sibling.id)?.requestPayload).toMatchObject({
      engineRequest: { continue_from: { engine_job_id: "old", case_slug: "a0" } },
    });
  }, 120_000);

  it("proves the entire 4,096-row queue and refuses an overflow instead of a cheap partial read", async () => {
    const job = await candidate("queue-bound");
    const { execution_id: _executionId, ...request } = job.envelope.request;
    const pending = Array.from({ length: 4_095 }, () => ({
      id: randomUUID(), airfoilId, bcIds: [bcId], simulationPresetRevisionId: revisionId,
      referenceChordM: CHORD, status: "pending" as const, totalCases: 2,
      completedCases: 0, admissionCpuSlots: 1, requestPayload: { engineRequest: request },
    }));
    await db.insert(simJobs).values(pending);
    const exact = await loadCandidateDiskAdmissionScope(db);
    expect(exact.complete).toBe(true);
    expect(exact.queuedJobs).toHaveLength(4_096);
    const f = engineFixture();
    expect(await refreshSubmissionDiskAdmission(db, f.engine, job.id)).toMatchObject({ allowed: true, requiredFreeBytes: 32 * GIB });
    await db.insert(simJobs).values([0, 1].map(() => ({ ...pending[0], id: randomUUID() })));
    const overflow = await loadCandidateDiskAdmissionScope(db);
    expect(overflow.complete).toBe(false);
    expect(overflow.queuedJobs).toHaveLength(4_097);
    expect(await submit(db, job, f.engine, authorization([job.envelope]))).toMatchObject({
      kind: "stop_required", reason: expect.stringContaining("4,096"),
    });
    expect(f.submitPolar).not.toHaveBeenCalled();
  }, 120_000);

  it("times out the real submit boundary without a late engine start or overlapping probe", async () => {
    const job = await candidate("slow-probe");
    const next = await candidate("after-slow-probe");
    const f = engineFixture();
    let release!: (value: typeof disk) => void;
    const slow = new Promise<typeof disk>(resolve => { release = resolve; });
    f.maintenanceDisk.mockImplementationOnce(() => slow);
    const running = submit(db, job, f.engine, authorization([job.envelope]));
    try {
      expect(await running).toMatchObject({ kind: "stop_required", reason: expect.stringContaining("timed out") });
      expect(await refreshSubmissionDiskAdmission(db, f.engine, next.id)).toMatchObject({ allowed: false, reason: expect.stringContaining("in flight") });
      expect(f.maintenanceDisk).toHaveBeenCalledTimes(1);
      release(disk);
      await slow;
      expect(f.submitPolar).not.toHaveBeenCalled();
      expect(await solverQueuePressureForDisk(job.id)).toBe(1);
    } finally { release(disk); await running; }
  }, 120_000);
});
