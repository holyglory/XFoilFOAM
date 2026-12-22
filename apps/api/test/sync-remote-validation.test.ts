import { createHash, randomUUID } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { and, eq, inArray, sql as query } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { sourceAirModel } from "../../../packages/core/test/fixtures/source-air-model";
import type { DB } from "@aerodb/db/client";
import { analysisContentHash } from "@aerodb/db/analysis-target";
import {
  activeRegisteredShortWorkOnly,
  REGISTERED_SHORT_WORK_ONLY_POLICY,
  SHORT_WORK_ONLY_MAX_CASES,
  SHORT_WORK_ONLY_MAX_SECONDS,
  type RegisteredShortWorkOnlyPlan,
} from "@aerodb/db/registered-short-work-only";

const attemptReadScope = vi.hoisted(() => ({ connection: null as DB | null }));
vi.mock("../src/db", async (original) => {
  const actual = await original<typeof import("../src/db")>();
  const scoped = (pool: DB) => new Proxy(pool, {
    get(target, property) {
      const connection = attemptReadScope.connection ?? target;
      const value = Reflect.get(connection, property);
      return typeof value === "function" ? value.bind(connection) : value;
    },
  });
  return { ...actual, db: scoped(actual.db), syncDb: scoped(actual.syncDb) };
});
import { SolverHistoryGcsStore } from "@aerodb/core/solver-history-gcs";
import { decodeSolverHistory, encodeSolverHistory, type SolverHistoryArchiveIdentity } from "@aerodb/core/solver-history-storage";
import { loadSolverHistorySource } from "@aerodb/db/solver-history-storage";
import { archiveSolverHistory } from "../../sweeper/src/solver-history-archive";

const statfsControl = vi.hoisted(() => ({
  availableBytes: null as bigint | null,
  paths: [] as string[],
}));

vi.mock("node:fs/promises", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:fs/promises")>();
  return {
    ...actual,
    statfs: async (...args: unknown[]) => {
      statfsControl.paths.push(String(args[0]));
      if (statfsControl.availableBytes == null) {
        return (actual.statfs as (...input: unknown[]) => unknown)(...args);
      }
      return { bavail: statfsControl.availableBytes, bsize: 1n };
    },
  };
});

const MEDIA_DIR = join(
  tmpdir(),
  `xff-api-sync-${process.pid}-${Date.now().toString(36)}`,
);
mkdirSync(MEDIA_DIR, { recursive: true });
process.env.MEDIA_DIR = MEDIA_DIR;
const savedEngineControlPlaneToken = process.env.ENGINE_CONTROL_PLANE_TOKEN;
process.env.ENGINE_CONTROL_PLANE_TOKEN = "sync-remote-validation-engine-token";
const TEST_MULTIPART_UPLOAD_LIMIT_BYTES = 2 * 1024 * 1024;
const TEST_MULTIPART_MANIFEST_LIMIT_BYTES = 2 * 1024 * 1024;
const savedMultipartUploadLimit =
  process.env.SYNC_POLAR_MULTIPART_MAX_UPLOAD_BYTES;
const savedMultipartManifestLimit =
  process.env.SYNC_POLAR_MULTIPART_MAX_MANIFEST_BYTES;
process.env.SYNC_POLAR_MULTIPART_MAX_UPLOAD_BYTES = String(
  TEST_MULTIPART_UPLOAD_LIMIT_BYTES,
);
process.env.SYNC_POLAR_MULTIPART_MAX_MANIFEST_BYTES = String(
  TEST_MULTIPART_MANIFEST_LIMIT_BYTES,
);

const dbSchema = await import("@aerodb/db");
const { ensureSimulationPresetRevision } =
  await import("@aerodb/db/simulation-setup");
const { db, sql, syncSql, closeDatabasePools } = await import("../src/db");
const { buildServer } = await import("../src/server");
const { createProgressiveReportFixture } = await import("./progressive-report-fixture");
const {
  assertMultipartDiskReserveAvailableBytes,
  expireStaleRemotePromiseLeases,
  lockAndFilterRemoteClaimAoas,
} = await import("../src/sync-routes");

const {
  airfoils,
  boundaryConditions,
  boundaryProfiles,
  categories,
  fieldColorScales,
  flowConditions,
  forceHistory,
  mediums,
  meshProfiles,
  outputProfiles,
  polarFitSets,
  referenceGeometryProfiles,
  registeredRemoteSolvers,
  remoteAssetReferences,
  resultAttempts,
  resultClassifications,
  resultMedia,
  results,
  schedulingProfiles,
  simJobs,
  simulationPresetRevisions,
  simulationPresetAirfoilTargets,
  simulationPresets,
  solverEvidenceArtifacts,
  solverEvidenceArchives,
  solverEvidenceArtifactMembers,
  solverEvidenceBlobs,
  solverProfiles,
  solverRuntimeBuilds,
  syncApiPermissions,
  syncApiSettings,
  syncBrokeredEvidenceUploads,
  syncImportConflicts,
  syncRemotePromiseCancellations,
  syncRemoteResultDeliveries,
  syncSweepPromisePoints,
  syncSweepPromises,
  simUransVerifyQueue,
  sweepDefinitions,
} = dbSchema;

const PREFIX = `sync-remote-validation-${process.pid}-${Date.now().toString(36)}`;
const SECRET = `${PREFIX}-secret`;
const SYNC_TYPES = [
  "sweeps",
  "airfoils",
  "catalog_metadata",
  "mediums",
  "simulation_setup",
  "polars",
  "evidence_artifacts",
  "result_media",
] as const;
const contour = [
  { x: 1, y: 0 },
  { x: 0.5, y: 0.07 },
  { x: 0, y: 0 },
  { x: 0.5, y: -0.05 },
  { x: 1, y: 0 },
];

let app: Awaited<ReturnType<typeof buildServer>>;
let savedSettings: typeof syncApiSettings.$inferSelect | null = null;
let savedPermissions: (typeof syncApiPermissions.$inferSelect)[] = [];
let categoryId = "";
let airfoilId = "";
let airfoilSlug = "";
let mediumId = "";
let legacyBcId = "";
let validLocalBcId = "";
let flowId = "";
let referenceGeometryId = "";
let presetId = "";
let revisionId = "";
let revisionSignatureHash = "";
let reynolds = 0;
let mach: number | null = null;
let speed = 0;
let kinematicViscosity = 0;
const CHORD = 0.432;
const profileIds = {
  boundary: "",
  mesh: "",
  solver: "",
  scheduling: "",
  output: "",
  sweep: "",
};
const cleanupPromiseIds = new Set<string>();
const cleanupConflictIds = new Set<string>();
const cleanupRuntimeBuildIds = new Set<string>();
const cleanupMaterialSlugs = new Set<string>();

function sha256(buf: Buffer): string {
  return createHash("sha256").update(buf).digest("hex");
}

async function deleteIds(table: any, column: any, ids: string[]) {
  if (ids.length) await db.delete(table).where(inArray(column, ids));
}

async function configureSync() {
  await db.insert(syncApiSettings).values({ id: 1 }).onConflictDoNothing();
  const [settings] = await db
    .select()
    .from(syncApiSettings)
    .where(eq(syncApiSettings.id, 1))
    .limit(1);
  savedSettings = settings ?? null;
  savedPermissions = await db.select().from(syncApiPermissions);
  await db
    .update(syncApiSettings)
    .set({
      enabled: true,
      secret: SECRET,
      defaultPromiseTtlHours: 24,
      upstreamBaseUrl: null,
      upstreamSecret: "",
      remoteSolverAuthToken: "",
      remoteSolverEnabled: false,
      updatedAt: new Date(),
    })
    .where(eq(syncApiSettings.id, 1));
  for (const dataType of SYNC_TYPES) {
    await db
      .insert(syncApiPermissions)
      .values({ dataType, canFetch: true, canPush: true })
      .onConflictDoUpdate({
        target: syncApiPermissions.dataType,
        set: { canFetch: true, canPush: true, updatedAt: new Date() },
      });
  }
}

async function restoreSync() {
  if (savedSettings) {
    const { id: _id, createdAt: _createdAt, ...rest } = savedSettings;
    await db
      .update(syncApiSettings)
      .set({ ...rest, updatedAt: new Date() })
      .where(eq(syncApiSettings.id, 1));
  } else {
    await db.delete(syncApiSettings).where(eq(syncApiSettings.id, 1));
  }
  await db.delete(syncApiPermissions);
  if (savedPermissions.length)
    await db.insert(syncApiPermissions).values(savedPermissions);
}

async function createBoundaryCondition(suffix: string, speedMps: number) {
  const [bc] = await db
    .insert(boundaryConditions)
    .values({
      slug: `${PREFIX}-${suffix}-bc`,
      name: `${PREFIX} ${suffix} BC`,
      mediumId,
      reynolds: Math.round((speedMps * CHORD) / kinematicViscosity),
      referenceChordM: CHORD,
      temperatureK: 288.15,
      pressurePa: 101325,
      speedMps,
      density: 1.225,
      dynamicViscosity: 1.789e-5,
      kinematicViscosity,
      mach,
      enabled: true,
    })
    .returning({ id: boundaryConditions.id });
  return bc.id;
}

async function createFixture() {
  const [air] = await db
    .select()
    .from(mediums)
    .where(eq(mediums.slug, "air"))
    .limit(1);
  if (!air) throw new Error("seeded air medium required");
  mediumId = air.id;
  speed = 23.75;
  kinematicViscosity = air.kinematicViscosity;
  reynolds = Math.round((speed * CHORD) / air.kinematicViscosity);
  mach = air.speedOfSound ? speed / air.speedOfSound : null;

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

  const [legacy] = await db
    .insert(boundaryConditions)
    .values({
      slug: `${PREFIX}-legacy-bc`,
      name: `${PREFIX} legacy BC`,
      mediumId,
      reynolds,
      referenceChordM: CHORD,
      temperatureK: air.refTemperatureK,
      pressurePa: air.refPressurePa,
      speedMps: speed,
      density: air.density,
      dynamicViscosity: air.dynamicViscosity,
      kinematicViscosity: air.kinematicViscosity,
      mach,
      enabled: true,
    })
    .returning({ id: boundaryConditions.id });
  legacyBcId = legacy.id;
  validLocalBcId = await createBoundaryCondition("valid-local", speed + 1.25);

  const [flow] = await db
    .insert(flowConditions)
    .values({
      slug: `${PREFIX}-flow`,
      name: `${PREFIX} flow`,
      mediumId,
      temperatureK: air.refTemperatureK,
      pressurePa: air.refPressurePa,
      speedMps: speed,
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
    .values({ slug: `${PREFIX}-solver`, name: `${PREFIX} solver` })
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
      aoaList: [700.001, 701.001, 702.001],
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
      legacyBoundaryConditionId: legacyBcId,
      enabled: false,
    })
    .returning({ id: simulationPresets.id });
  presetId = preset.id;
  const resolved = await ensureSimulationPresetRevision(db, presetId);
  if (!resolved) throw new Error("simulation preset revision required");
  revisionId = resolved.revision.id;
  revisionSignatureHash = resolved.revision.signatureHash;
}

function bytesItem(label: string, mimeType = "application/json") {
  const buf = Buffer.from(`${PREFIX}:${label}`);
  const contentBase64 = buf.toString("base64");
  return {
    contentBase64,
    sha256: sha256(buf),
    byteSize: buf.byteLength,
    mimeType,
  };
}

function mediaItem(label: string, mimeType = "image/png") {
  return {
    kind: "image",
    field: `pressure_${label.replace(/[^a-z0-9]+/gi, "_")}`,
    role: "instantaneous",
    width: 2,
    height: 2,
    renderProfileKey: "default:v1:zoom2",
    ...bytesItem(`media:${label}`, mimeType),
  };
}

function videoItem(label: string) {
  return {
    kind: "video",
    field: `pressure_${label.replace(/[^a-z0-9]+/gi, "_")}`,
    role: "instantaneous",
    width: 8,
    height: 8,
    frameCount: 80,
    durationS: 4,
    renderProfileKey: "default:v1:zoom2",
    ...bytesItem(`video:${label}`, "video/mp4"),
  };
}

function artifactItem(label: string) {
  return {
    kind: "manifest",
    role: "raw",
    filename: `${label}.json`,
    metadata: { label, retained: true },
    ...bytesItem(`artifact:${label}`, "application/json"),
  };
}

function brokeredRestartManifest(memberCount: number) {
  const paths = [
    ["openfoam/transient/transient_start.json", "continuation_state"],
    ["openfoam/transient/system/controlDict", "dictionary"],
    ["openfoam/transient/system/fvSchemes", "dictionary"],
    ["openfoam/transient/system/fvSolution", "dictionary"],
    ["openfoam/transient/constant/polyMesh/points", "mesh"],
    ["openfoam/transient/constant/polyMesh/faces", "mesh"],
    ["openfoam/transient/constant/polyMesh/owner", "mesh"],
    ["openfoam/transient/constant/polyMesh/neighbour", "mesh"],
    ["openfoam/transient/constant/polyMesh/boundary", "mesh"],
    ["openfoam/transient/constant/transportProperties", "dictionary"],
    ["openfoam/transient/constant/turbulenceProperties", "dictionary"],
    ["time_directories/0.1/U", "time_directory"],
    ["time_directories/0.1/p", "time_directory"],
    ["time_directories/0.1/k", "time_directory"],
    ["time_directories/0.1/omega", "time_directory"],
    ["time_directories/0.1/nut", "time_directory"],
    ["time_directories/0.1/phi", "time_directory"],
    [
      "openfoam/postProcessing/forceCoeffs/0/coefficient.dat",
      "force_coefficients",
    ],
    ["diagnostics/custom.json", "solver_diagnostic"],
  ];
  // Real archived time directories contribute many separate logical files.
  // Two paths with the same bytes must still retain distinct artifact IDs.
  const fields = ["U", "p", "k", "omega", "nut", "phi"];
  for (let index = 0; paths.length < memberCount - 1; index++) {
    const time = 2 + Math.floor(index / fields.length);
    paths.push([`time_directories/${time}/${fields[index % fields.length]}`, "time_directory"]);
  }
  const members = paths.map(([path, role]) => {
    if (path.endsWith("/nut")) {
      const bytes = Buffer.from("uniform 0");
      return { path, role, sha256: sha256(bytes), byteSize: bytes.length };
    }
    const bytes = Buffer.from(`${PREFIX}:brokered-member:${path}`);
    return {
      path,
      role,
      sha256: sha256(bytes),
      byteSize: bytes.byteLength,
    };
  });
  const bytes = Buffer.from(
    JSON.stringify({ schemaVersion: 1, bundleExcludes: [], files: members }),
  );
  return { bytes, members };
}

function measureArchiveRegistration() {
  const register = dbSchema.registerVerifiedBrokeredEvidenceArchive;
  const samples: { roundTrips: number; memberInserts: number; artifactInserts: number; elapsedMs: number }[] = [];
  // Count driver calls made by the real helper inside the HTTP transaction.
  // The public route and the broker verification run outside this timer.
  const spy = vi.spyOn(dbSchema, "registerVerifiedBrokeredEvidenceArchive").mockImplementation(async (tx, input) => {
    const previous = syncSql.options.debug;
    const sample = { roundTrips: 0, memberInserts: 0, artifactInserts: 0, elapsedMs: 0 };
    const start = performance.now();
    syncSql.options.debug = (_id, statement) => {
      sample.roundTrips++;
      if (/^\s*insert into "solver_evidence_artifact_members"/i.test(statement)) sample.memberInserts++;
      if (/^\s*insert into "solver_evidence_artifacts"/i.test(statement)) sample.artifactInserts++;
    };
    try {
      return await register(tx, input);
    } finally {
      syncSql.options.debug = previous;
      sample.elapsedMs = Math.round(performance.now() - start);
      samples.push(sample);
    }
  });
  return { samples, restore: () => spy.mockRestore() };
}

function brokeredMemberRows(archiveId: string) {
  return db.select({
    id: solverEvidenceArtifacts.id,
    path: solverEvidenceArtifactMembers.memberPath,
    kind: solverEvidenceArtifacts.kind,
    role: solverEvidenceArtifacts.role,
    sha256: solverEvidenceArtifacts.sha256,
    byteSize: solverEvidenceArtifacts.byteSize,
    resultId: solverEvidenceArtifacts.resultId,
    attemptId: solverEvidenceArtifacts.resultAttemptId,
  }).from(solverEvidenceArtifactMembers)
    .innerJoin(solverEvidenceArtifacts, eq(solverEvidenceArtifacts.id, solverEvidenceArtifactMembers.artifactId))
    .where(eq(solverEvidenceArtifactMembers.archiveId, archiveId))
    .orderBy(solverEvidenceArtifactMembers.memberPath);
}

function makePoint(aoaDeg: number, patch: Record<string, unknown> = {}) {
  const point = {
    aoaDeg,
    status: "done",
    source: "solved",
    regime: "rans",
    reynolds,
    speed,
    chord: CHORD,
    mach,
    cl: 0.4 + aoaDeg / 10000,
    cd: 0.012 + aoaDeg / 100000,
    cm: -0.02,
    clCd: 30,
    stalled: false,
    unsteady: false,
    converged: true,
    firstOrderFallback: false,
    finalResidual: 1e-5,
    iterations: 1200,
    engineJobId: `${PREFIX}-engine-${aoaDeg}`,
    engineCaseSlug: `aoa_${String(aoaDeg).replace(".", "_")}`,
    fieldExtents: [],
    evidenceArtifacts: [artifactItem(`default-manifest-${aoaDeg}`)],
    media: [],
    ...patch,
  } as Record<string, unknown>;
  const artifacts = Array.isArray(point.evidenceArtifacts)
    ? (point.evidenceArtifacts as Array<Record<string, unknown>>)
    : [];
  const manifest = artifacts.find((item) => item.kind === "manifest");
  const manifestSha = manifest?.sha256;
  if (typeof manifestSha === "string") {
    point.media = (Array.isArray(point.media) ? point.media : []).map(
      (item: Record<string, unknown>) => ({
        ...item,
        evidenceSha256:
          item.evidenceSha256 ?? item.evidence_sha256 ?? manifestSha,
      }),
    );
    point.fieldExtents = (
      Array.isArray(point.fieldExtents) ? point.fieldExtents : []
    ).map((item: Record<string, unknown>) => ({
      ...item,
      evidenceSha256:
        item.evidenceSha256 ?? item.evidence_sha256 ?? manifestSha,
    }));
  }
  return point;
}

function uransEvidencePatch(label: string, qualityWarnings: string[] = []) {
  return {
    regime: "urans",
    fidelity: "urans_precalc",
    stalled: true,
    unsteady: true,
    converged: true,
    clStd: 0.021,
    cdStd: 0.0012,
    cmStd: 0.004,
    nCells: 123_456,
    qualityWarnings,
    frameTrack: {
      stationary: true,
      periods_retained: 3.5,
      selected_frame_count: 80,
      contract: `${label}-frame-track`,
    },
    steadyHistory: {
      iterations: [100, 200, 300],
      cl: [0.4, 0.41, 0.405],
      cd: [0.02, 0.021, 0.0205],
      cm: [-0.02, -0.021, -0.0205],
      window: { start_iter: 100, end_iter: 300 },
      mean_stable: true,
      note: `${label}-steady-history`,
    },
    forceHistory: {
      t: [0, 1, 2, 3, 4],
      cl: [0.4, 0.5, 0.4, 0.5, 0.4],
      cd: [0.02, 0.03, 0.02, 0.03, 0.02],
      cm: [-0.02, -0.03, -0.02, -0.03, -0.02],
      clMean: 0.45,
      clRms: 0.05,
      cdMean: 0.025,
      cdRms: 0.005,
      strouhal: 0.18,
      sheddingFreqHz: 4.2,
      sampleCount: 5,
    },
    media: [videoItem(label)],
  };
}

function polarPayload(
  resultsPayload: unknown[],
  patch: Record<string, unknown> = {},
) {
  return {
    sourceInstanceId: `${PREFIX}-source`,
    sourceInstanceName: "remote validation test",
    airfoilSlug,
    simulationPresetRevisionId: revisionId,
    simulationPresetSignatureHash: revisionSignatureHash,
    bcId: legacyBcId,
    fieldColorScales: [],
    results: resultsPayload,
    ...patch,
  };
}

async function postJson(url: string, payload: unknown) {
  return app.inject({
    method: "POST",
    url,
    headers: {
      "content-type": "application/json",
      "x-xfoilfoam-sync-secret": SECRET,
    },
    payload: JSON.stringify(payload),
  });
}

async function postPolars(payload: unknown) {
  return postJson("/api/sync/v1/polars", payload);
}

type MultipartTestPart =
  | { type: "field"; fieldName: string; value: string }
  | {
      type: "file";
      fieldName: string;
      filename: string;
      mimeType: string;
      bytes: Buffer;
    };

function multipartFilePart(
  fieldName: string,
  bytes: Buffer,
  mimeType = "application/json",
): MultipartTestPart {
  return {
    type: "file",
    fieldName,
    filename: `${fieldName}.bin`,
    mimeType,
    bytes,
  };
}

function multipartManifestPart(value: unknown): MultipartTestPart {
  return {
    type: "field",
    fieldName: "manifest",
    value: typeof value === "string" ? value : JSON.stringify(value),
  };
}

async function postMultipartPolars(parts: MultipartTestPart[]) {
  const boundary = `sync-test-${randomUUID()}`;
  const chunks: Buffer[] = [];
  for (const part of parts) {
    if (part.type === "field") {
      chunks.push(
        Buffer.from(
          `--${boundary}\r\nContent-Disposition: form-data; name="${part.fieldName}"\r\nContent-Type: application/json\r\n\r\n${part.value}\r\n`,
        ),
      );
      continue;
    }
    chunks.push(
      Buffer.from(
        `--${boundary}\r\nContent-Disposition: form-data; name="${part.fieldName}"; filename="${part.filename}"\r\nContent-Type: ${part.mimeType}\r\n\r\n`,
      ),
      part.bytes,
      Buffer.from("\r\n"),
    );
  }
  chunks.push(Buffer.from(`--${boundary}--\r\n`));
  return app.inject({
    method: "POST",
    url: "/api/sync/v1/polars",
    headers: {
      "content-type": `multipart/form-data; boundary=${boundary}`,
      "x-xfoilfoam-sync-secret": SECRET,
    },
    payload: Buffer.concat(chunks),
  });
}

function multipartArtifact(
  fieldName: string,
  bytes: Buffer,
  index: number,
): Record<string, unknown> {
  return {
    kind: index === 0 ? "manifest" : "field_data",
    field: index === 0 ? null : `multipart_file_${index}`,
    role: index === 0 ? "exact-attempt" : "raw",
    filename: `${fieldName}.json`,
    mimeType: "application/json",
    uploadField: fieldName,
    sha256: sha256(bytes),
    byteSize: bytes.byteLength,
  };
}

function mediaFilePaths(root = MEDIA_DIR, prefix = ""): string[] {
  if (!existsSync(root)) return [];
  const paths: string[] = [];
  for (const entry of readdirSync(root, { withFileTypes: true })) {
    const relative = prefix ? join(prefix, entry.name) : entry.name;
    const full = join(root, entry.name);
    if (entry.isDirectory()) paths.push(...mediaFilePaths(full, relative));
    else paths.push(relative);
  }
  return paths.sort();
}

async function expectMultipartFailureCleansFiles(opts: {
  parts: MultipartTestPart[];
  aoaDeg?: number;
  statusCode?: number;
  error?: RegExp;
  unreferencedSha256?: string;
}) {
  const before = mediaFilePaths();
  const response = await postMultipartPolars(opts.parts);
  if (opts.statusCode != null)
    expect(response.statusCode, response.body).toBe(opts.statusCode);
  else expect(response.statusCode).toBeGreaterThanOrEqual(400);
  if (opts.error) {
    const error = response.json().error;
    expect(typeof error === "string" ? error : JSON.stringify(error)).toMatch(
      opts.error,
    );
  }
  if (opts.unreferencedSha256) {
    expect(
      await db
        .select({ id: solverEvidenceArtifacts.id })
        .from(solverEvidenceArtifacts)
        .where(eq(solverEvidenceArtifacts.sha256, opts.unreferencedSha256)),
    ).toHaveLength(0);
    expect(
      await db
        .select({ id: resultMedia.id })
        .from(resultMedia)
        .where(eq(resultMedia.sha256, opts.unreferencedSha256)),
    ).toHaveLength(0);
  }
  expect(mediaFilePaths()).toEqual(before);
  if (opts.aoaDeg != null) expect(await resultAt(opts.aoaDeg)).toBeNull();
  return response;
}

async function resultAt(aoaDeg: number) {
  const [row] = await db
    .select()
    .from(results)
    .where(
      and(
        eq(results.airfoilId, airfoilId),
        eq(results.simulationPresetRevisionId, revisionId),
        eq(results.aoaDeg, aoaDeg),
      ),
    )
    .limit(1);
  return row ?? null;
}

async function createSelectedRemoteAssetGeneration(
  aoaDeg: number,
  label: string,
  pointPatch: Record<string, unknown> = {},
) {
  const remoteResultId = `${PREFIX}-${label}-remote-result`;
  const imported = await postPolars(
    polarPayload([
      makePoint(aoaDeg, {
        ...pointPatch,
        engineJobId: remoteResultId,
        evidenceArtifacts: [artifactItem(`${label}-manifest`)],
      }),
    ]),
  );
  expect(imported.statusCode, imported.body).toBe(200);
  const result = await resultAt(aoaDeg);
  if (!result?.currentResultAttemptId) {
    throw new Error(`selected remote generation missing at aoa ${aoaDeg}`);
  }
  const manifests = await db
    .select()
    .from(solverEvidenceArtifacts)
    .where(
      and(
        eq(solverEvidenceArtifacts.resultId, result.id),
        eq(
          solverEvidenceArtifacts.resultAttemptId,
          result.currentResultAttemptId,
        ),
        eq(solverEvidenceArtifacts.kind, "manifest"),
      ),
    );
  expect(manifests).toHaveLength(1);
  return { remoteResultId, result, manifest: manifests[0] };
}

async function runUpstreamEvidenceExport(
  data: Record<string, unknown>,
  mode: "full" | "db_only_remote_assets" = "full",
) {
  const [settingsBefore] = await db
    .select()
    .from(syncApiSettings)
    .where(eq(syncApiSettings.id, 1))
    .limit(1);
  if (!settingsBefore) throw new Error("sync settings fixture missing");
  const upstreamBaseUrl = "https://upstream.example.test/api/sync/v1";
  await db
    .update(syncApiSettings)
    .set({
      upstreamBaseUrl,
      upstreamSecret: `${PREFIX}-upstream-secret`,
      updatedAt: new Date(),
    })
    .where(eq(syncApiSettings.id, 1));
  const beforeFiles = mediaFilePaths();
  const fetchMock = vi.fn(async (input: string | URL) => {
    const url = String(input);
    if (url === `${upstreamBaseUrl}/status`) {
      return new Response(
        JSON.stringify({
          instanceId: `${PREFIX}-source`,
          instanceName: "remote validation test",
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }
    if (url.startsWith(`${upstreamBaseUrl}/export?`)) {
      return new Response(
        JSON.stringify({
          items: [{ type: "evidence_artifacts", data }],
          nextCursor: null,
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }
    return new Response("unexpected asset download", { status: 500 });
  });
  vi.stubGlobal("fetch", fetchMock);
  try {
    const response = await app.inject({
      method: "POST",
      url: "/api/admin/sync/upstream/run",
      headers: {
        "content-type": "application/json",
        "x-xfoilfoam-sync-secret": SECRET,
      },
      payload: JSON.stringify({
        mode,
        types: ["evidence_artifacts"],
        limit: 25,
      }),
    });
    return {
      response,
      urls: fetchMock.mock.calls.map(([input]) => String(input)),
      beforeFiles,
    };
  } finally {
    vi.unstubAllGlobals();
    const { id: _id, createdAt: _createdAt, ...restore } = settingsBefore;
    await db
      .update(syncApiSettings)
      .set({ ...restore, updatedAt: new Date() })
      .where(eq(syncApiSettings.id, 1));
  }
}

async function createPromise(
  status: "active" | "fulfilled" | "cancelled",
  aoas: number | number[],
) {
  const aoaList = Array.isArray(aoas) ? aoas : [aoas];
  const [promise] = await db
    .insert(syncSweepPromises)
    .values({
      sourceInstanceId: `${PREFIX}-source`,
      sourceInstanceName: "remote validation test",
      status,
      airfoilId,
      simulationPresetRevisionId: revisionId,
      aoaCount: aoaList.length,
      expiresAt: new Date(Date.now() + 3600_000),
      fulfilledAt: status === "fulfilled" ? new Date() : null,
      cancelledAt: status === "cancelled" ? new Date() : null,
    })
    .returning({ id: syncSweepPromises.id });
  cleanupPromiseIds.add(promise.id);
  await db.insert(syncSweepPromisePoints).values(
    aoaList.map((aoaDeg) => ({
      promiseId: promise.id,
      airfoilId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
      status,
    })),
  );
  return promise.id;
}

async function readPromise(promiseId: string) {
  const [promise] = await db
    .select()
    .from(syncSweepPromises)
    .where(eq(syncSweepPromises.id, promiseId))
    .limit(1);
  const points = await db
    .select()
    .from(syncSweepPromisePoints)
    .where(eq(syncSweepPromisePoints.promiseId, promiseId))
    .orderBy(syncSweepPromisePoints.aoaDeg);
  return { promise, points };
}

beforeAll(async () => {
  await configureSync();
  await createFixture();
  app = await buildServer();
});

afterAll(async () => {
  await app?.close();
  await db
    .delete(solverEvidenceArtifacts)
    .where(eq(solverEvidenceArtifacts.airfoilId, airfoilId));
  await db
    .delete(resultClassifications)
    .where(eq(resultClassifications.simulationPresetRevisionId, revisionId));
  await db
    .delete(fieldColorScales)
    .where(eq(fieldColorScales.simulationPresetRevisionId, revisionId));
  await db
    .delete(polarFitSets)
    .where(eq(polarFitSets.simulationPresetRevisionId, revisionId));
  if (cleanupPromiseIds.size) {
    await db
      .delete(syncRemotePromiseCancellations)
      .where(
        inArray(
          syncRemotePromiseCancellations.promiseId,
          Array.from(cleanupPromiseIds),
        ),
      );
    await db
      .delete(syncSweepPromises)
      .where(inArray(syncSweepPromises.id, Array.from(cleanupPromiseIds)));
  }
  await db
    .delete(results)
    .where(eq(results.simulationPresetRevisionId, revisionId));
  await db
    .delete(resultAttempts)
    .where(eq(resultAttempts.simulationPresetRevisionId, revisionId));
  await db
    .delete(simJobs)
    .where(eq(simJobs.simulationPresetRevisionId, revisionId));
  if (cleanupRuntimeBuildIds.size)
    await db
      .delete(solverRuntimeBuilds)
      .where(
        inArray(solverRuntimeBuilds.id, Array.from(cleanupRuntimeBuildIds)),
      );
  if (cleanupConflictIds.size)
    await db
      .delete(syncImportConflicts)
      .where(inArray(syncImportConflicts.id, Array.from(cleanupConflictIds)));
  await db
    .delete(syncImportConflicts)
    .where(eq(syncImportConflicts.sourceInstanceId, `${PREFIX}-source`));
  await deleteIds(
    simulationPresets,
    simulationPresets.id,
    [presetId].filter(Boolean),
  );
  await deleteIds(
    boundaryConditions,
    boundaryConditions.id,
    [legacyBcId, validLocalBcId].filter(Boolean),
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
  await deleteIds(
    schedulingProfiles,
    schedulingProfiles.id,
    [profileIds.scheduling].filter(Boolean),
  );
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
  if (cleanupMaterialSlugs.size) {
    const owned = await db
      .select({ id: mediums.id })
      .from(mediums)
      .where(inArray(mediums.slug, [...cleanupMaterialSlugs]));
    await deleteIds(
      mediums,
      mediums.id,
      owned.map((row) => row.id),
    );
  }
  await restoreSync();
  await closeDatabasePools();
  rmSync(MEDIA_DIR, { recursive: true, force: true });
  if (savedMultipartUploadLimit == null)
    delete process.env.SYNC_POLAR_MULTIPART_MAX_UPLOAD_BYTES;
  else
    process.env.SYNC_POLAR_MULTIPART_MAX_UPLOAD_BYTES =
      savedMultipartUploadLimit;
  if (savedMultipartManifestLimit == null)
    delete process.env.SYNC_POLAR_MULTIPART_MAX_MANIFEST_BYTES;
  else
    process.env.SYNC_POLAR_MULTIPART_MAX_MANIFEST_BYTES =
      savedMultipartManifestLimit;
  if (savedEngineControlPlaneToken == null)
    delete process.env.ENGINE_CONTROL_PLANE_TOKEN;
  else process.env.ENGINE_CONTROL_PLANE_TOKEN = savedEngineControlPlaneToken;
});

describe("remote solver sync validation regressions", () => {
  it.each(["active", "activated after candidate scan", "unset", "off", "expired", "other solver"] as const)(
    "enforces short-work-only legacy claim isolation (%s)",
    async (mode) => {
      const rollback = new Error("rollback isolated legacy short-work-only claim");
      try {
        await db.transaction(async (rawTx) => {
          const connection = rawTx as unknown as DB;
          attemptReadScope.connection = connection;
          const solverId = randomUUID();
          const otherSolverId = randomUUID();
          const instanceId = `${PREFIX}-short-only-${solverId}`;
          const solverToken = `${instanceId}-token`;
          const otherToken = `${instanceId}-other-token`;
          await connection.insert(registeredRemoteSolvers).values([
            {
              id: solverId, instanceId, instanceName: "Isolated HZ short-work solver",
              authTokenHash: sha256(Buffer.from(solverToken)), credentialVersion: 1,
              cpuCapacity: 40, cpuBudget: 40, maxActivePolarPromises: 2,
              buildVersion: "short-only-regression", lastHeartbeatAt: new Date(),
            },
            {
              id: otherSolverId, instanceId: `${instanceId}-other`, instanceName: "Other solver",
              authTokenHash: sha256(Buffer.from(otherToken)), credentialVersion: 1,
              maxActivePolarPromises: 1,
            },
          ]);
          // Add an owned, enabled legacy gap without editing any existing
          // preset, campaign, result or shared fixture. Everything rolls back.
          const [sweep] = await connection.insert(sweepDefinitions).values({
            slug: `${instanceId}-sweep`, name: "Isolated legacy claim sweep", aoaList: [0, 1, 2],
          }).returning();
          const [preset] = await connection.insert(simulationPresets).values({
            slug: `${instanceId}-preset`, name: "Isolated legacy claim preset",
            flowConditionId: flowId, referenceGeometryProfileId: referenceGeometryId,
            boundaryProfileId: profileIds.boundary, meshProfileId: profileIds.mesh,
            solverProfileId: profileIds.solver, schedulingProfileId: profileIds.scheduling,
            outputProfileId: profileIds.output, sweepDefinitionId: sweep.id,
            legacyBoundaryConditionId: legacyBcId, targetScope: "airfoils", enabled: true,
          }).returning();
          await connection.insert(simulationPresetAirfoilTargets).values({ presetId: preset.id, airfoilId });
          expect(await ensureSimulationPresetRevision(connection, preset.id)).not.toBeNull();

          // Leave real spare promise capacity: an existing assignment alone
          // must not make the pre-fix route appear correctly blocked at cap.
          const alpha = 698.751;
          const [bound] = await connection.insert(syncSweepPromises).values({
            sourceInstanceId: instanceId, sourceInstanceName: "Isolated HZ short-work solver",
            registeredSolverId: solverId, airfoilId, simulationPresetRevisionId: revisionId,
            aoaCount: 1, expiresAt: new Date(Date.now() + 3600_000),
            requestPayload: { solverId },
          }).returning();
          await connection.insert(syncSweepPromisePoints).values({
            promiseId: bound.id, airfoilId, simulationPresetRevisionId: revisionId, aoaDeg: alpha,
          });
          const openWindow = async () => {
            const [clock] = await connection.execute(query`SELECT clock_timestamp() AS at`);
            const at = new Date(clock.at as Date | string).getTime();
            const until = new Date(at + (mode === "expired" ? -3600_000 : 3600_000));
            const plan: RegisteredShortWorkOnlyPlan = {
              version: 1, policy: REGISTERED_SHORT_WORK_ONLY_POLICY,
              solverId, workerInstanceId: instanceId, workerName: "Isolated HZ short-work solver",
              credentialVersion: 1, workerBuild: "short-only-regression",
              cpuCapacity: 40, cpuBudget: 40, maxActivePolarPromises: 2,
              expiresAt: until.toISOString(), maxActiveSeconds: SHORT_WORK_ONLY_MAX_SECONDS,
              maxCases: SHORT_WORK_ONLY_MAX_CASES,
            };
            await connection.execute(query`
              INSERT INTO registered_short_work_only_windows
                (id,solver_id,plan,plan_sha256,opened_at,expires_at,ended_at)
              VALUES (${randomUUID()}::uuid,${solverId}::uuid,${JSON.stringify(plan)}::jsonb,
                ${analysisContentHash(plan)},${new Date(at - 7200_000).toISOString()}::timestamptz,
                ${until.toISOString()}::timestamptz,${mode === "off" ? new Date(at).toISOString() : null}::timestamptz)
            `);
          };
          if (mode !== "activated after candidate scan" && mode !== "unset") await openWindow();
          expect(Boolean(await activeRegisteredShortWorkOnly(connection, solverId)))
            .toBe(mode === "active" || mode === "other solver");

          const inventory = async () => ({
            solver: await connection.select().from(registeredRemoteSolvers)
              .where(eq(registeredRemoteSolvers.id, solverId)),
            promises: await connection.select().from(syncSweepPromises)
              .where(eq(syncSweepPromises.registeredSolverId, solverId)).orderBy(syncSweepPromises.id),
            bound: await readPromise(bound.id),
            results: await connection.select().from(results)
              .where(eq(results.airfoilId, airfoilId)).orderBy(results.id),
            attempts: await connection.select().from(resultAttempts)
              .where(eq(resultAttempts.airfoilId, airfoilId)).orderBy(resultAttempts.id),
          });
          const before = await inventory();
          let candidateScans = 0;
          let activatedAfterScan = false;
          // Run the real SQL, then activate at the exact interleaving between
          // candidate discovery and final binding. No sleeps or mocked policy
          // result can hide a missing recheck under the solver owner lock.
          attemptReadScope.connection = new Proxy(connection, {
            get(target, property) {
              if (property === "execute") return async (...args: Parameters<DB["execute"]>) => {
                const rows = await target.execute(...args);
                const first = rows[0];
                if (first && "airfoil_id" in first && "revision_id" in first && "signature_hash" in first && "aoa_deg" in first) {
                  candidateScans++;
                  if (mode === "activated after candidate scan" && !activatedAfterScan) {
                    activatedAfterScan = true;
                    await openWindow();
                  }
                }
                return rows;
              };
              const value = Reflect.get(target, property);
              return typeof value === "function" ? value.bind(target) : value;
            },
          });
          const claimingOther = mode === "other solver";
          const claim = await app.inject({
            method: "POST", url: "/api/sync/v1/sweeps/claim",
            headers: { "x-xfoilfoam-solver-token": claimingOther ? otherToken : solverToken },
            payload: { solverId: claimingOther ? otherSolverId : solverId, limit: 1 },
          });
          attemptReadScope.connection = connection;
          expect(claim.statusCode, claim.body).toBe(200);
          if (mode === "active" || mode === "activated after candidate scan") {
            expect(claim.json()).toEqual({ promise: null });
            expect(await inventory()).toEqual(before);
            expect(candidateScans).toBe(mode === "active" ? 0 : 1);
            expect(activatedAfterScan).toBe(mode === "activated after candidate scan");
            expect(await activeRegisteredShortWorkOnly(connection, solverId)).not.toBeNull();
          } else {
            expect(claim.json().promise?.id).toEqual(expect.any(String));
            const admitted = await readPromise(claim.json().promise.id);
            expect(admitted.promise.registeredSolverId).toBe(claimingOther ? otherSolverId : solverId);
            expect(admitted.points).toHaveLength(1);
            expect(admitted.points[0].status).toBe("active");
          }
          if (mode === "active") {
            const heartbeat = await app.inject({
              method: "POST", url: `/api/sync/v1/sweeps/${bound.id}/heartbeat`,
              headers: { "x-xfoilfoam-solver-token": solverToken }, payload: { ttlHours: 2 },
            });
            expect(heartbeat.statusCode, heartbeat.body).toBe(200);
            expect(heartbeat.json()).toMatchObject({ ok: true });
            expect((await readPromise(bound.id)).points).toEqual(before.bound.points);
            const pushed = await app.inject({
              method: "POST", url: "/api/sync/v1/polars",
              headers: { "x-xfoilfoam-solver-token": solverToken },
              payload: polarPayload([makePoint(alpha)], { promiseId: bound.id, sourceInstanceId: instanceId }),
            });
            expect(pushed.statusCode, pushed.body).toBe(200);
            expect(pushed.json()).toMatchObject({ imported: 1, attempts: 1, fulfilledAoas: [alpha], conflictIds: [] });
            const stored = await resultAt(alpha);
            expect(stored?.currentResultAttemptId).toEqual(expect.any(String));
            expect((await readPromise(bound.id)).points[0]).toMatchObject({
              status: "fulfilled", resultId: stored!.id, resultAttemptId: stored!.currentResultAttemptId,
            });
          }
          throw rollback;
        });
      } catch (error) {
        if (error !== rollback) throw error;
      } finally {
        attemptReadScope.connection = null;
      }
    },
    60_000,
  );

  it("publishes authentic ordered live reports, compact progress and uncertain retries through the registered route", async () => {
    const { verifyProgressivePublicationBatch } = await import("./progressive-publication-batch-fixture");
    const rollback = new Error("rollback ordered report publication test");
    try {
      await db.transaction(async tx => {
      const connection = tx as unknown as DB;
      attemptReadScope.connection = connection;
      try {
        await verifyProgressivePublicationBatch(connection, app, { airfoilId, revisionId, bcId: legacyBcId });
        throw rollback;
      } finally {
        attemptReadScope.connection = null;
      }
      });
    } catch (error) {
      if (error !== rollback) throw error;
    }
  }, 60_000);

  it.each([
    ["pending", "pending"],
    ["running", "pushing"],
    ["ingesting", "retry_wait"],
    ["done", "blocked"],
    ["failed", "pending"],
    ["cancelled", "pending"],
  ] as const)(
    "expires stale remote promises before cap counting but preserves a live job, a %s progressive dispatch and a %s terminal delivery",
    async (progressiveStatus, deliveryState) => {
      const solverId = randomUUID();
      const solverToken = `${PREFIX}-stale-promise-token`;
      const stalePromiseId = randomUUID();
      const livePromiseId = randomUUID();
      const progressivePromiseId = randomUUID();
      const terminalPromiseId = randomUUID();
      let liveJobId: string | null = null;
      let terminalJobId: string | null = null;
      let claimPresetId: string | null = null;
      let progressiveFixture: Awaited<
        ReturnType<typeof createProgressiveReportFixture>
      > | null = null;
      await db.insert(registeredRemoteSolvers).values({
        id: solverId,
        instanceId: `${PREFIX}-stale-promise-solver`,
        instanceName: `${PREFIX} stale promise solver`,
        maxActivePolarPromises: 0,
        authTokenHash: sha256(Buffer.from(solverToken)),
        credentialVersion: 1,
      });
      try {
        // The shared import preset stays disabled. A separate, airfoil-scoped
        // legacy preset supplies a real gap so claim reaches the cap/expiry
        // transaction rather than returning early with no candidate.
        const [claimPreset] = await db
          .insert(simulationPresets)
          .values({
            slug: `${PREFIX}-claim-cap-${progressiveStatus}`,
            name: `${PREFIX} claim cap ${progressiveStatus}`,
            flowConditionId: flowId,
            referenceGeometryProfileId: referenceGeometryId,
            boundaryProfileId: profileIds.boundary,
            meshProfileId: profileIds.mesh,
            solverProfileId: profileIds.solver,
            schedulingProfileId: profileIds.scheduling,
            outputProfileId: profileIds.output,
            sweepDefinitionId: profileIds.sweep,
            legacyBoundaryConditionId: legacyBcId,
            targetScope: "airfoils",
            enabled: true,
          })
          .returning({ id: simulationPresets.id });
        claimPresetId = claimPreset.id;
        await db.insert(simulationPresetAirfoilTargets).values({
          presetId: claimPreset.id,
          airfoilId,
        });
        await db.insert(syncSweepPromises).values([
          {
            id: stalePromiseId,
            sourceInstanceId: `${PREFIX}-stale-promise-solver`,
            sourceInstanceName: `${PREFIX} stale promise solver`,
            sourceBaseUrl: `${PREFIX}-hub`,
            registeredSolverId: solverId,
            status: "active",
            airfoilId,
            simulationPresetRevisionId: revisionId,
            aoaCount: 1,
            expiresAt: new Date(Date.now() + 3_600_000),
            createdAt: new Date(Date.now() - 20 * 60_000),
            lastHeartbeatAt: new Date(Date.now() - 20 * 60_000),
            requestPayload: {
              remoteSolver: true,
              executionContract: "progressive-cfd-v1",
              progressiveExecutionId: randomUUID(),
            },
          },
          {
            id: livePromiseId,
            sourceInstanceId: `${PREFIX}-stale-promise-solver`,
            sourceInstanceName: `${PREFIX} stale promise solver`,
            sourceBaseUrl: `${PREFIX}-hub`,
            registeredSolverId: solverId,
            status: "active",
            airfoilId,
            simulationPresetRevisionId: revisionId,
            aoaCount: 1,
            expiresAt: new Date(Date.now() + 3_600_000),
            createdAt: new Date(Date.now() - 20 * 60_000),
            lastHeartbeatAt: new Date(),
            requestPayload: { remoteSolver: true },
          },
          {
            id: progressivePromiseId,
            sourceInstanceId: `${PREFIX}-stale-promise-solver`,
            sourceInstanceName: `${PREFIX} stale promise solver`,
            sourceBaseUrl: `${PREFIX}-hub`,
            registeredSolverId: solverId,
            status: "active",
            airfoilId,
            simulationPresetRevisionId: revisionId,
            aoaCount: 1,
            expiresAt: new Date(Date.now() + 3_600_000),
            createdAt: new Date(Date.now() - 20 * 60_000),
            lastHeartbeatAt: new Date(),
            requestPayload: { remoteSolver: true, progressive: true },
          },
          {
            id: terminalPromiseId,
            sourceInstanceId: `${PREFIX}-stale-promise-solver`,
            sourceInstanceName: `${PREFIX} stale promise solver`,
            sourceBaseUrl: `${PREFIX}-hub`,
            registeredSolverId: solverId,
            status: "active",
            airfoilId,
            simulationPresetRevisionId: revisionId,
            aoaCount: 1,
            expiresAt: new Date(Date.now() + 3_600_000),
            createdAt: new Date(Date.now() - 20 * 60_000),
            lastHeartbeatAt: new Date(Date.now() - 20 * 60_000),
            requestPayload: { remoteSolver: true },
          },
        ]);
        await db.insert(syncSweepPromisePoints).values([
          {
            promiseId: stalePromiseId,
            airfoilId,
            simulationPresetRevisionId: revisionId,
            aoaDeg: 733.001,
            status: "active",
          },
          {
            promiseId: livePromiseId,
            airfoilId,
            simulationPresetRevisionId: revisionId,
            aoaDeg: 733.002,
            status: "active",
          },
          {
            promiseId: progressivePromiseId,
            airfoilId,
            simulationPresetRevisionId: revisionId,
            aoaDeg: 733.003,
            status: "active",
          },
          {
            promiseId: terminalPromiseId,
            airfoilId,
            simulationPresetRevisionId: revisionId,
            aoaDeg: 733.004,
            status: "active",
          },
        ]);
        [{ id: liveJobId }] = await db
          .insert(simJobs)
          .values({
            airfoilId,
            bcIds: [legacyBcId],
            simulationPresetRevisionId: revisionId,
            referenceChordM: CHORD,
            status: "running",
            requestPayload: { syncPromiseId: livePromiseId },
          })
          .returning({ id: simJobs.id });
        [{ id: terminalJobId }] = await db
          .insert(simJobs)
          .values({
            airfoilId,
            bcIds: [legacyBcId],
            simulationPresetRevisionId: revisionId,
            referenceChordM: CHORD,
            status: "done",
            requestPayload: { syncPromiseId: terminalPromiseId },
          })
          .returning({ id: simJobs.id });
        await db.insert(syncRemoteResultDeliveries).values({
          promiseId: terminalPromiseId,
          simJobId: terminalJobId!,
          generationKey: `${PREFIX}-terminal-lease-${progressiveStatus}`,
          state: deliveryState,
          ...(deliveryState === "pushing"
            ? {
                claimToken: randomUUID(),
                claimedAt: new Date(),
                claimExpiresAt: new Date(Date.now() + 3_600_000),
              }
            : {}),
        });
        progressiveFixture = await createProgressiveReportFixture({
          solverId,
          promiseId: progressivePromiseId,
          airfoilId,
          revisionId,
          bcId: legacyBcId,
          alpha: 733.003,
        });
        await db
          .update(simJobs)
          .set({ status: progressiveStatus })
          .where(eq(simJobs.id, progressiveFixture.executionId));
        const claim = () =>
          app.inject({
            method: "POST",
            url: "/api/sync/v1/sweeps/claim",
            headers: { "x-xfoilfoam-solver-token": solverToken },
            payload: { solverId, limit: 1 },
          });
        const claimed = await claim();
        expect(claimed.statusCode, claimed.body).toBe(200);
        expect(claimed.json()).toMatchObject({
          promise: null,
          admission: { state: "at_cap", active: 3, cap: 0 },
        });
        expect(await expireStaleRemotePromiseLeases(db, solverId)).toBe(0);
        const rows = await db
          .select({ id: syncSweepPromises.id, status: syncSweepPromises.status })
          .from(syncSweepPromises)
          .where(
            inArray(syncSweepPromises.id, [
              stalePromiseId,
              livePromiseId,
              progressivePromiseId,
              terminalPromiseId,
            ]),
          );
        const progressive = await db
          .select({ id: syncSweepPromises.id, status: syncSweepPromises.status })
          .from(syncSweepPromises)
          .where(eq(syncSweepPromises.id, progressivePromiseId));
        expect(progressive).toEqual([
          { id: progressivePromiseId, status: "active" },
        ]);
        expect(rows).toEqual(
          expect.arrayContaining([
            { id: stalePromiseId, status: "expired" },
            { id: livePromiseId, status: "active" },
            { id: terminalPromiseId, status: "active" },
          ]),
        );
        const points = await db
          .select({
            promiseId: syncSweepPromisePoints.promiseId,
            status: syncSweepPromisePoints.status,
          })
          .from(syncSweepPromisePoints)
          .where(
            inArray(syncSweepPromisePoints.promiseId, [
              stalePromiseId,
              livePromiseId,
              progressivePromiseId,
              terminalPromiseId,
            ]),
          );
        expect(points).toEqual(
          expect.arrayContaining([
            { promiseId: stalePromiseId, status: "expired" },
            { promiseId: livePromiseId, status: "active" },
            { promiseId: progressivePromiseId, status: "active" },
            { promiseId: terminalPromiseId, status: "active" },
          ]),
        );
        await db
          .update(syncSweepPromises)
          .set({ expiresAt: new Date(Date.now() - 1_000) })
          .where(eq(syncSweepPromises.id, progressivePromiseId));
        const expiredClaim = await claim();
        expect(expiredClaim.statusCode, expiredClaim.body).toBe(200);
        const expired = await readPromise(progressivePromiseId);
        expect(expired.promise.status).toBe("expired");
        expect(expired.promise.expiredAt).not.toBeNull();
        expect(expired.points).toHaveLength(1);
        expect(expired.points[0].status).toBe("expired");
        expect((await readPromise(terminalPromiseId)).promise.status).toBe(
          "active",
        );
        const [delivery] = await db
          .select({ state: syncRemoteResultDeliveries.state })
          .from(syncRemoteResultDeliveries)
          .where(eq(syncRemoteResultDeliveries.promiseId, terminalPromiseId));
        expect(delivery.state).toBe(deliveryState);
      } finally {
        if (liveJobId) await db.delete(simJobs).where(eq(simJobs.id, liveJobId));
        if (terminalJobId)
          await db.delete(simJobs).where(eq(simJobs.id, terminalJobId));
        await progressiveFixture?.cleanup();
        await db
          .delete(syncSweepPromises)
          // Also clean any lease incorrectly admitted by a cap regression;
          // this randomly generated solver belongs only to this case.
          .where(eq(syncSweepPromises.registeredSolverId, solverId));
        await db
          .delete(registeredRemoteSolvers)
          .where(eq(registeredRemoteSolvers.id, solverId));
        if (claimPresetId)
          await db
            .delete(simulationPresets)
            .where(eq(simulationPresets.id, claimPresetId));
      }
    },
  );

  it("preserves explicit gas material through import, export, replay and conflict review", async () => {
    const gas = sourceAirModel();
    const slug = `${PREFIX}-gas-model`;
    cleanupMaterialSlugs.add(slug);
    const since = new Date().toISOString();
    const payload = {
      slug,
      name: "Isolated sourced gas model",
      phase: "gas",
      density: 1.225539021373505,
      refTemperatureK: 288.15,
      refPressurePa: 101325,
      speedOfSound: 340.40998328942305,
      viscosityModel: "constant",
      constantDynamicViscosity: 1.7961537371721837e-5,
      dynamicViscosity: 1.7961537371721837e-5,
      kinematicViscosity: 1.4656030577950679e-5,
      viscosityTable: [],
      gasThermodynamics: gas,
      notes: "Isolated source fixture, not an installed production material",
    };
    const imported = await postJson("/api/sync/v1/import", {
      sourceInstanceId: `${PREFIX}-source`,
      items: [{ type: "mediums", data: payload }],
    });
    expect(imported.statusCode, imported.body).toBe(200);
    expect(imported.json()).toMatchObject({ imported: 1, conflicts: [] });
    const [stored] = await db
      .select()
      .from(mediums)
      .where(eq(mediums.slug, slug));
    expect(stored.gasThermodynamics).toEqual(gas);
    const exported = await app.inject({
      method: "GET",
      url: `/api/sync/v1/export?types=mediums&limit=500&since=${encodeURIComponent(since)}`,
      headers: { "x-xfoilfoam-sync-secret": SECRET },
    });
    expect(exported.statusCode, exported.body).toBe(200);
    const item = exported
      .json()
      .items.find(
        (entry: { data: { slug: string } }) => entry.data.slug === slug,
      );
    expect(item?.data.gasThermodynamics).toEqual(gas);
    const replay = await postJson("/api/sync/v1/import", { items: [item] });
    expect(replay.statusCode, replay.body).toBe(200);
    expect(replay.json()).toMatchObject({ imported: 0, conflicts: [] });
    for (const incomingModel of [
      { ...gas, gas_constant: gas.gas_constant * 1.0001 },
      null,
    ]) {
      const conflicting = await postJson("/api/sync/v1/import", {
        sourceInstanceId: `${PREFIX}-source`,
        items: [
          {
            type: "mediums",
            data: { ...payload, gasThermodynamics: incomingModel },
          },
        ],
      });
      expect(conflicting.statusCode, conflicting.body).toBe(200);
      const conflicts: string[] = conflicting.json().conflicts;
      for (const conflictId of conflicts) cleanupConflictIds.add(conflictId);
      expect(conflicts).toHaveLength(1);
      const [preserved] = await db
        .select()
        .from(mediums)
        .where(eq(mediums.id, stored.id));
      expect(preserved.gasThermodynamics).toEqual(gas);
    }
  });

  it("rejects invalid explicit gas material before any item in its import batch is written", async () => {
    const prefix = `${PREFIX}-invalid-gas-model`;
    const valid = {
      slug: `${prefix}-valid`,
      name: "Isolated valid gas model",
      phase: "gas",
      density: 1.225539021373505,
      refTemperatureK: 288.15,
      refPressurePa: 101325,
      speedOfSound: 340.40998328942305,
      viscosityModel: "constant",
      constantDynamicViscosity: 1.7961537371721837e-5,
      kinematicViscosity: 1.4656030577950679e-5,
      viscosityTable: [],
      dynamicViscosity: 1.7961537371721837e-5,
      gasThermodynamics: sourceAirModel(),
    };
    const invalid = {
      ...valid,
      slug: `${prefix}-invalid`,
      gasThermodynamics: { ...sourceAirModel(), gas_constant: -1 },
    };
    cleanupMaterialSlugs.add(valid.slug);
    cleanupMaterialSlugs.add(invalid.slug);
    const response = await postJson("/api/sync/v1/import", {
      items: [
        { type: "mediums", data: valid },
        { type: "mediums", data: invalid },
      ],
    });
    expect(response.statusCode, response.body).toBe(400);
    expect(
      await db
        .select({ id: mediums.id })
        .from(mediums)
        .where(inArray(mediums.slug, [valid.slug, invalid.slug])),
    ).toEqual([]);
  });

  it("separates live promise bundles, individual AoA states, and accepted-result scope", async () => {
    type PromiseSummary = {
      byStatus: Record<string, number>;
      pointsByStatus: Record<string, number>;
      live: {
        activeBundles: number;
        remainingAoas: number;
        acceptedAoas: number;
      };
      acceptedScope: {
        currentCampaignAoas: number;
        backgroundAoas: number;
      };
    };
    const read = async (): Promise<PromiseSummary> => {
      const response = await app.inject({
        method: "GET",
        url: "/api/admin/sync",
        headers: { "x-xfoilfoam-sync-secret": SECRET },
      });
      expect(response.statusCode, response.body).toBe(200);
      return (response.json() as { promises: PromiseSummary }).promises;
    };
    const before = await read();
    const activePromiseId = await createPromise("active", [798.101, 798.201]);
    await db
      .update(syncSweepPromisePoints)
      .set({ status: "fulfilled", updatedAt: new Date() })
      .where(
        and(
          eq(syncSweepPromisePoints.promiseId, activePromiseId),
          eq(syncSweepPromisePoints.aoaDeg, 798.101),
        ),
      );
    const cancelledPromiseId = await createPromise(
      "cancelled",
      [798.301, 798.401],
    );
    await db
      .update(syncSweepPromisePoints)
      .set({ status: "fulfilled", updatedAt: new Date() })
      .where(
        and(
          eq(syncSweepPromisePoints.promiseId, cancelledPromiseId),
          eq(syncSweepPromisePoints.aoaDeg, 798.301),
        ),
      );

    const after = await read();
    expect(after.byStatus.active - (before.byStatus.active ?? 0)).toBe(1);
    expect(after.byStatus.cancelled - (before.byStatus.cancelled ?? 0)).toBe(1);
    expect(
      after.pointsByStatus.fulfilled - (before.pointsByStatus.fulfilled ?? 0),
    ).toBe(2);
    expect(
      after.pointsByStatus.active - (before.pointsByStatus.active ?? 0),
    ).toBe(1);
    expect(
      after.pointsByStatus.cancelled - (before.pointsByStatus.cancelled ?? 0),
    ).toBe(1);
    expect(after.live.activeBundles - before.live.activeBundles).toBe(1);
    expect(after.live.remainingAoas - before.live.remainingAoas).toBe(1);
    expect(after.live.acceptedAoas - before.live.acceptedAoas).toBe(1);
    expect(
      after.acceptedScope.currentCampaignAoas -
        before.acceptedScope.currentCampaignAoas,
    ).toBe(0);
    expect(
      after.acceptedScope.backgroundAoas - before.acceptedScope.backgroundAoas,
    ).toBe(2);
  });

  it("rechecks remote claim candidates under the shared cell lock", async () => {
    const aoaDeg = 699.951;
    const promiseId = await createPromise("active", aoaDeg);
    const blockedByPromise = await db.transaction((rawTx) =>
      lockAndFilterRemoteClaimAoas(
        rawTx as unknown as typeof db,
        airfoilId,
        revisionId,
        [aoaDeg],
      ),
    );
    expect(blockedByPromise).toEqual([]);

    await db
      .update(syncSweepPromises)
      .set({
        status: "expired",
        expiredAt: new Date(),
        expiresAt: new Date(Date.now() - 1000),
        updatedAt: new Date(),
      })
      .where(eq(syncSweepPromises.id, promiseId));
    await db
      .update(syncSweepPromisePoints)
      .set({ status: "expired", updatedAt: new Date() })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));
    const released = await db.transaction((rawTx) =>
      lockAndFilterRemoteClaimAoas(
        rawTx as unknown as typeof db,
        airfoilId,
        revisionId,
        [aoaDeg],
      ),
    );
    expect(released).toEqual([aoaDeg]);

    await db.insert(results).values({
      airfoilId,
      bcId: legacyBcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
      status: "queued",
      source: "queued",
    });
    const blockedByLocalClaim = await db.transaction((rawTx) =>
      lockAndFilterRemoteClaimAoas(
        rawTx as unknown as typeof db,
        airfoilId,
        revisionId,
        [aoaDeg],
      ),
    );
    expect(blockedByLocalClaim).toEqual([]);
  });

  it("rechecks remote claim parents after a concurrent setup deletion", async () => {
    const [original] = await db
      .select()
      .from(simulationPresetRevisions)
      .where(eq(simulationPresetRevisions.id, revisionId));
    const copyId = randomUUID();
    await db.insert(simulationPresetRevisions).values({
      ...original,
      id: copyId,
      revisionNumber: original.revisionNumber + 1000,
      signatureHash: createHash("sha256").update(copyId).digest("hex"),
    });
    let release!: () => void;
    let notify!: (pid: number) => void;
    const ready = new Promise<number>((resolve) => {
      notify = resolve;
    });
    const proceed = new Promise<void>((resolve) => {
      release = resolve;
    });
    const deleting = db.transaction(async (transaction) => {
      const [backend] = await transaction.execute(
        query`SELECT pg_backend_pid() AS pid`,
      );
      await transaction
        .delete(simulationPresetRevisions)
        .where(eq(simulationPresetRevisions.id, copyId));
      notify(Number(backend.pid));
      await proceed;
    });
    const blocker = await ready;
    const claiming = db.transaction((transaction) =>
      lockAndFilterRemoteClaimAoas(
        transaction as unknown as typeof db,
        airfoilId,
        copyId,
        [699.953],
      ),
    );
    try {
      await expect
        .poll(
          async () => {
            const [waiting] = await db.execute(
              query`SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE ${blocker}::integer = ANY(pg_blocking_pids(pid))) AS blocked`,
            );
            return waiting.blocked;
          },
          { timeout: 10000, interval: 10 },
        )
        .toBe(true);
    } finally {
      release();
      await deleting;
    }
    expect(await claiming).toEqual([]);
    expect(
      await db.transaction((transaction) =>
        lockAndFilterRemoteClaimAoas(
          transaction as unknown as typeof db,
          randomUUID(),
          revisionId,
          [699.954],
        ),
      ),
    ).toEqual([]);
    expect(
      await db.transaction((transaction) =>
        lockAndFilterRemoteClaimAoas(
          transaction as unknown as typeof db,
          airfoilId,
          randomUUID(),
          [699.955],
        ),
      ),
    ).toEqual([]);
  });

  it("exchanges the bootstrap secret exactly once for a legacy solver credential", async () => {
    const instanceId = randomUUID();
    const [legacy] = await db
      .insert(registeredRemoteSolvers)
      .values({
        instanceId,
        instanceName: `${PREFIX} legacy solver`,
        cpuCapacity: 8,
        cpuBudget: 6,
        authTokenHash: null,
        credentialVersion: 0,
        revokedAt: null,
        metadata: { test: PREFIX, legacy: true },
      })
      .returning();
    const body = {
      instanceId,
      instanceName: `${PREFIX} provisioned legacy solver`,
      cpuCapacity: 8,
      cpuBudget: 5,
      metadata: { test: PREFIX, legacy: true },
    };
    try {
      const attempts = await Promise.all([
        app.inject({
          method: "POST",
          url: "/api/sync/v1/solvers/register",
          headers: {
            "content-type": "application/json",
            "x-xfoilfoam-sync-secret": SECRET,
          },
          payload: JSON.stringify(body),
        }),
        app.inject({
          method: "POST",
          url: "/api/sync/v1/solvers/register",
          headers: {
            "content-type": "application/json",
            "x-xfoilfoam-sync-secret": SECRET,
          },
          payload: JSON.stringify(body),
        }),
      ]);
      const winners = attempts.filter(
        (response) => response.statusCode === 200,
      );
      const losers = attempts.filter((response) => response.statusCode !== 200);
      expect(winners).toHaveLength(1);
      expect(losers).toHaveLength(1);
      expect([401, 409]).toContain(losers[0]!.statusCode);

      const credential = winners[0]!.json<{
        authToken: string;
        solver: { id: string };
      }>();
      expect(credential.authToken).toBeTruthy();
      expect(credential.solver.id).toBe(legacy.id);

      const [provisioned] = await db
        .select()
        .from(registeredRemoteSolvers)
        .where(eq(registeredRemoteSolvers.id, legacy.id));
      expect(provisioned).toMatchObject({
        authTokenHash: sha256(Buffer.from(credential.authToken)),
        credentialVersion: 1,
        revokedAt: null,
      });

      const bootstrapReplay = await app.inject({
        method: "POST",
        url: "/api/sync/v1/solvers/register",
        headers: {
          "content-type": "application/json",
          "x-xfoilfoam-sync-secret": SECRET,
        },
        payload: JSON.stringify(body),
      });
      expect(bootstrapReplay.statusCode, bootstrapReplay.body).toBe(401);
      expect(bootstrapReplay.json()).toEqual({
        error: "remote solver credential required",
      });
    } finally {
      await db
        .delete(registeredRemoteSolvers)
        .where(eq(registeredRemoteSolvers.instanceId, instanceId));
    }
  });

  it("issues one bootstrap credential under concurrent registration and keeps refresh non-rotating", async () => {
    const instanceId = randomUUID();
    const body = {
      instanceId,
      instanceName: `${PREFIX} concurrent solver`,
      cpuCapacity: 8,
      cpuBudget: 6,
      metadata: { test: PREFIX },
    };
    try {
      const responses = await Promise.all([
        app.inject({
          method: "POST",
          url: "/api/sync/v1/solvers/register",
          headers: {
            "content-type": "application/json",
            "x-xfoilfoam-sync-secret": SECRET,
          },
          payload: JSON.stringify(body),
        }),
        app.inject({
          method: "POST",
          url: "/api/sync/v1/solvers/register",
          headers: {
            "content-type": "application/json",
            "x-xfoilfoam-sync-secret": SECRET,
          },
          payload: JSON.stringify(body),
        }),
      ]);
      expect(responses.map((response) => response.statusCode).sort()).toEqual([
        200, 409,
      ]);
      const winner = responses.find((response) => response.statusCode === 200)!;
      const credential = winner.json<{
        authToken: string;
        solver: { id: string };
      }>();
      expect(credential.authToken).toBeTruthy();

      const [registered] = await db
        .select()
        .from(registeredRemoteSolvers)
        .where(eq(registeredRemoteSolvers.instanceId, instanceId));
      expect(registered).toMatchObject({
        id: credential.solver.id,
        credentialVersion: 1,
        authTokenHash: sha256(Buffer.from(credential.authToken)),
      });

      const refreshed = await app.inject({
        method: "POST",
        url: "/api/sync/v1/solvers/register",
        headers: {
          "content-type": "application/json",
          "x-xfoilfoam-solver-token": credential.authToken,
        },
        payload: JSON.stringify({
          ...body,
          instanceName: `${PREFIX} refreshed solver`,
          cpuBudget: 5,
        }),
      });
      expect(refreshed.statusCode, refreshed.body).toBe(200);
      expect(refreshed.json()).toMatchObject({
        credentialRotated: false,
        solver: {
          id: credential.solver.id,
          instanceName: `${PREFIX} refreshed solver`,
          cpuBudget: 5,
        },
      });
      expect(refreshed.json()).not.toHaveProperty("authToken");
      const [afterRefresh] = await db
        .select()
        .from(registeredRemoteSolvers)
        .where(eq(registeredRemoteSolvers.id, credential.solver.id));
      expect(afterRefresh.authTokenHash).toBe(registered.authTokenHash);
      expect(afterRefresh.credentialVersion).toBe(1);
    } finally {
      await db
        .delete(registeredRemoteSolvers)
        .where(eq(registeredRemoteSolvers.instanceId, instanceId));
    }
  });

  it("reads a reclaimed remote-solver archive through the hub with only the solver credential", async () => {
    const [settingsBefore] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    if (!settingsBefore) throw new Error("sync settings fixture missing");
    const hubBaseUrl = "https://solver-hub.example.test/api/sync/v1";
    const solverToken = `${PREFIX}-archive-solver-token`;
    const uploadId = randomUUID();
    const generation = "918273645";
    const bytes = Buffer.from(`${PREFIX}:reclaimed-remote-engine-bundle`);
    const storageKey = `jobs/${PREFIX}/cases/case/evidence/engine_evidence.tar.zst`;
    await db
      .update(syncApiSettings)
      .set({
        upstreamBaseUrl: hubBaseUrl,
        upstreamSecret: `${PREFIX}-must-not-be-used`,
        remoteSolverAuthToken: solverToken,
        updatedAt: new Date(),
      })
      .where(eq(syncApiSettings.id, 1));
    await db.insert(remoteAssetReferences).values({
      localKind: "evidence_artifact",
      localStorageKey: storageKey,
      remoteDownloadUrl: `https://solver-hub.example.test/api/sync/v1/evidence-uploads/${uploadId}/download`,
      sha256: sha256(bytes),
      byteSize: bytes.byteLength,
      mimeType: "application/zstd",
      availability: "remote_only",
      metadata: {
        source: "remote-solver-hub",
        authMode: "remote_solver_token",
        hubBaseUrl,
        brokeredUploadId: uploadId,
        generation,
      },
    });
    const fetchMock = vi.fn(
      async (input: string | URL | Request, init?: RequestInit) => {
        if (new URL(String(input)).pathname.startsWith("/jobs/"))
          return Response.json(
            { detail: "local archive was reclaimed" },
            { status: 404 },
          );
        const requestHeaders = new Headers(init?.headers);
        expect(requestHeaders.get("x-xfoilfoam-solver-token")).toBe(
          solverToken,
        );
        expect(requestHeaders.has("x-xfoilfoam-sync-secret")).toBe(false);
        return new Response(bytes, {
          status: 200,
          headers: {
            "content-type": "application/zstd",
            "content-length": String(bytes.byteLength),
            "x-content-sha256": sha256(bytes),
            "x-gcs-generation": generation,
          },
        });
      },
    );
    vi.stubGlobal("fetch", fetchMock);
    try {
      const response = await app.inject({
        method: "GET",
        url: `/api/media/${storageKey}`,
      });
      expect(response.statusCode, response.body).toBe(200);
      expect(response.rawPayload).toEqual(bytes);
      expect(fetchMock).toHaveBeenCalledTimes(2);

      await db
        .update(syncApiSettings)
        .set({
          upstreamBaseUrl: "http://unsafe-solver-hub.example.test/api/sync/v1",
          updatedAt: new Date(),
        })
        .where(eq(syncApiSettings.id, 1));
      fetchMock.mockClear();
      const unsafeProxy = await app.inject({
        method: "GET",
        url: `/api/media/${storageKey}`,
      });
      expect(unsafeProxy.statusCode).toBe(502);
      expect(
        fetchMock.mock.calls.some(
          ([input]) =>
            new URL(String(input)).hostname ===
            "unsafe-solver-hub.example.test",
        ),
      ).toBe(false);
    } finally {
      vi.unstubAllGlobals();
      await db
        .delete(remoteAssetReferences)
        .where(eq(remoteAssetReferences.localStorageKey, storageKey));
      const { id: _id, createdAt: _createdAt, ...rest } = settingsBefore;
      await db
        .update(syncApiSettings)
        .set({ ...rest, updatedAt: new Date() })
        .where(eq(syncApiSettings.id, 1));
    }
  });

  it("keeps sync credentials server-side in every admin settings response", async () => {
    const [settingsBefore] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    if (!settingsBefore) throw new Error("sync settings fixture missing");
    const upstreamBaseUrl =
      "https://credential-redaction.example.test/api/sync/v1";
    const upstreamSecret = `${PREFIX}-credential-redaction-upstream-secret`;
    const remoteSolverAuthToken = `${PREFIX}-credential-redaction-solver-token`;
    await db
      .update(syncApiSettings)
      .set({
        upstreamBaseUrl,
        upstreamSecret,
        remoteSolverAuthToken,
        updatedAt: new Date(),
      })
      .where(eq(syncApiSettings.id, 1));

    const expectRedacted = (response: {
      statusCode: number;
      body: string;
      json: () => { settings: Record<string, unknown> };
    }) => {
      expect(response.statusCode, response.body).toBe(200);
      const payload = response.json();
      expect(payload.settings).toMatchObject({
        secretConfigured: true,
        upstreamSecretConfigured: true,
      });
      expect(payload.settings).not.toHaveProperty("secret");
      expect(payload.settings).not.toHaveProperty("upstreamSecret");
      expect(payload.settings).not.toHaveProperty("remoteSolverAuthToken");
      expect(response.body).not.toContain(SECRET);
      expect(response.body).not.toContain(upstreamSecret);
      expect(response.body).not.toContain(remoteSolverAuthToken);
    };

    try {
      const read = await app.inject({
        method: "GET",
        url: "/api/admin/sync",
      });
      expectRedacted(read);

      const patched = await app.inject({
        method: "PATCH",
        url: "/api/admin/sync",
        headers: { "content-type": "application/json" },
        payload: JSON.stringify({
          defaultPromiseTtlHours: settingsBefore.defaultPromiseTtlHours,
        }),
      });
      expectRedacted(patched);

      const authenticated = await app.inject({
        method: "GET",
        url: "/api/sync/v1/status",
        headers: { "x-xfoilfoam-sync-secret": SECRET },
      });
      expect(authenticated.statusCode, authenticated.body).toBe(200);

      const fetchMock = vi.fn(
        async (_input: string | URL | Request, init?: RequestInit) => {
          expect(
            new Headers(init?.headers).get("x-xfoilfoam-sync-secret"),
          ).toBe(upstreamSecret);
          return new Response(
            JSON.stringify({
              instanceId: `${PREFIX}-redaction-source`,
              instanceName: "credential redaction source",
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        },
      );
      vi.stubGlobal("fetch", fetchMock);
      const run = await app.inject({
        method: "POST",
        url: "/api/admin/sync/upstream/run",
        headers: { "content-type": "application/json" },
        payload: JSON.stringify({ types: [] }),
      });
      expectRedacted(run);
      expect(fetchMock).toHaveBeenCalledTimes(1);
    } finally {
      vi.unstubAllGlobals();
      const { id: _id, createdAt: _createdAt, ...restore } = settingsBefore;
      await db
        .update(syncApiSettings)
        .set({ ...restore, updatedAt: new Date() })
        .where(eq(syncApiSettings.id, 1));
    }
  });

  it("stores only canonical HTTPS remote hubs while permitting literal loopback HTTP", async () => {
    const [settingsBefore] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    if (!settingsBefore) throw new Error("sync settings fixture missing");
    await db
      .update(syncApiSettings)
      .set({ remoteSolverEnabled: false, updatedAt: new Date() })
      .where(eq(syncApiSettings.id, 1));

    try {
      for (const upstreamBaseUrl of [
        "http://public-hub.example.test/api/sync/v1",
        "https://user:password@hub.example.test/api/sync/v1",
        "https://hub.example.test/api/sync/v1?token=x",
        "https://hub.example.test/api/sync/v1#fragment",
        "https://hub.example.test/api/sync/v1/",
        "https://hub.example.test/api/sync/v1/claim",
      ]) {
        const rejected = await app.inject({
          method: "PATCH",
          url: "/api/admin/sync",
          headers: { "content-type": "application/json" },
          payload: JSON.stringify({ upstreamBaseUrl }),
        });
        expect(
          rejected.statusCode,
          `${upstreamBaseUrl}: ${rejected.body}`,
        ).toBe(400);
      }

      const acceptedLoopback = await app.inject({
        method: "PATCH",
        url: "/api/admin/sync",
        headers: { "content-type": "application/json" },
        payload: JSON.stringify({
          upstreamBaseUrl: "http://127.0.0.1:4317/api/sync/v1",
        }),
      });
      expect(acceptedLoopback.statusCode, acceptedLoopback.body).toBe(200);
      const [stored] = await db
        .select({ upstreamBaseUrl: syncApiSettings.upstreamBaseUrl })
        .from(syncApiSettings)
        .where(eq(syncApiSettings.id, 1));
      expect(stored.upstreamBaseUrl).toBe("http://127.0.0.1:4317/api/sync/v1");

      const enabledWithoutHub = await app.inject({
        method: "PATCH",
        url: "/api/admin/sync",
        headers: { "content-type": "application/json" },
        payload: JSON.stringify({
          upstreamBaseUrl: null,
          remoteSolverEnabled: true,
        }),
      });
      expect(enabledWithoutHub.statusCode, enabledWithoutHub.body).toBe(400);
    } finally {
      const { id: _id, createdAt: _createdAt, ...restore } = settingsBefore;
      await db
        .update(syncApiSettings)
        .set({ ...restore, updatedAt: new Date() })
        .where(eq(syncApiSettings.id, 1));
    }
  });

  it("refuses to install a solver credential for an unsafe stored hub", async () => {
    const [settingsBefore] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    if (!settingsBefore) throw new Error("sync settings fixture missing");
    const priorToken = `${PREFIX}-prior-remote-solver-token`;
    await db
      .update(syncApiSettings)
      .set({
        upstreamBaseUrl: "http://unsafe-hub.example.test/api/sync/v1",
        remoteSolverAuthToken: priorToken,
        updatedAt: new Date(),
      })
      .where(eq(syncApiSettings.id, 1));

    try {
      const response = await app.inject({
        method: "POST",
        url: "/api/admin/sync/remote-solver/credential",
        headers: { "content-type": "application/json" },
        payload: JSON.stringify({
          registeredSolverId: randomUUID(),
          authToken: `${PREFIX}-replacement-remote-solver-token-32chars`,
        }),
      });
      expect(response.statusCode, response.body).toBe(400);
      const [stored] = await db
        .select({
          remoteSolverAuthToken: syncApiSettings.remoteSolverAuthToken,
        })
        .from(syncApiSettings)
        .where(eq(syncApiSettings.id, 1));
      expect(stored.remoteSolverAuthToken).toBe(priorToken);
    } finally {
      const { id: _id, createdAt: _createdAt, ...restore } = settingsBefore;
      await db
        .update(syncApiSettings)
        .set({ ...restore, updatedAt: new Date() })
        .where(eq(syncApiSettings.id, 1));
    }
  });

  it("preserves the generic cross-engine bundle kind during remote asset sync", async () => {
    const applicationSourceSha256 = sha256(
      Buffer.from(`${PREFIX}:remote-application-source`),
    );
    const engine = {
      family: "openfoam",
      distribution: "opencfd",
      version: "2406",
      numericsRevision: "1",
      adapterContractVersion: 1,
      buildId: `${PREFIX}-remote-build`,
      sourceRevision: null,
      imageDigest: null,
      applicationSourceSha256,
      packageSha256: null,
      binarySha256: null,
      architecture: "x86_64",
    };
    const bundleBytes = Buffer.from(`${PREFIX}:generic-engine-bundle`);
    const bundle = {
      kind: "engine_bundle",
      field: null,
      role: "evidence",
      mimeType: "application/gzip",
      sha256: sha256(bundleBytes),
      byteSize: bundleBytes.byteLength,
      downloadUrl: "/artifacts/generic-engine-bundle/download",
    };

    // Generic sync retains the runtime but has no local steady job/request
    // or authenticated final dictionary. Its manifest cannot grant selection.
    const remoteResultId = `${PREFIX}-unverified-steady-remote-result`;
    const manifest = artifactItem("generic-engine-bundle-unselected-manifest");
    const pushed = await postPolars(polarPayload([makePoint(726.901, {
      methodKey: "openfoam.rans", engine, engineJobId: remoteResultId, evidenceArtifacts: [manifest],
    })]));
    expect(pushed.statusCode, pushed.body).toBe(200);
    const held = await resultAt(726.901);
    expect(held?.currentResultAttemptId).toBeNull();
    const [retained] = await db
      .select({
        id: resultAttempts.id, job: resultAttempts.simJobId, runtime: resultAttempts.solverRuntimeBuildId,
        state: resultClassifications.state, reasons: resultClassifications.reasons,
        manifest: solverEvidenceArtifacts.sha256,
      })
      .from(resultAttempts)
      .innerJoin(resultClassifications, eq(resultClassifications.resultAttemptId, resultAttempts.id))
      .innerJoin(solverEvidenceArtifacts, eq(solverEvidenceArtifacts.resultAttemptId, resultAttempts.id))
      .where(and(eq(resultAttempts.resultId, held!.id), eq(solverEvidenceArtifacts.kind, "manifest")));
    expect(retained).toMatchObject({
      job: null, runtime: expect.any(String), manifest: manifest.sha256, state: "rejected",
      reasons: expect.arrayContaining(["rans-unverified-momentum-scheme"]),
    });
    cleanupRuntimeBuildIds.add(retained.runtime!);
    const refused = await runUpstreamEvidenceExport({
      ...bundle, remoteArtifactId: `${PREFIX}-unselected-bundle`, remoteResultId,
      remoteResultAttemptId: retained.id, generationManifestSha256: manifest.sha256,
    }, "db_only_remote_assets");
    expect(refused.response.statusCode, refused.response.body).toBe(200);
    const refusal = refused.response.json().lastRun;
    expect(refusal.imported).toBe(0);
    expect(refusal.conflicts).toHaveLength(1);
    cleanupConflictIds.add(refusal.conflicts[0]);
    expect(refused.urls.some(url => url.includes("/download"))).toBe(false);
    expect(await db.select({ id: solverEvidenceArtifacts.id }).from(solverEvidenceArtifacts)
      .where(and(eq(solverEvidenceArtifacts.resultAttemptId, retained.id),
        eq(solverEvidenceArtifacts.kind, "engine_bundle")))).toHaveLength(0);

    // Keep the exact remote build and the real selected-generation path.
    // The full unsteady fixture supplies its own time history and video.
    const fixture = await createSelectedRemoteAssetGeneration(
      726.902,
      "generic-engine-bundle",
      { ...uransEvidencePatch("generic-engine-bundle"), methodKey: "openfoam.urans", engine },
    );
    const [runtime] = await db
      .select({
        id: solverRuntimeBuilds.id,
        state: resultClassifications.state,
        applicationSourceSha256: solverRuntimeBuilds.applicationSourceSha256,
      })
      .from(resultAttempts)
      .innerJoin(resultClassifications, eq(resultClassifications.resultAttemptId, resultAttempts.id))
      .innerJoin(
        solverRuntimeBuilds,
        eq(resultAttempts.solverRuntimeBuildId, solverRuntimeBuilds.id),
      )
      .where(eq(resultAttempts.id, fixture.result.currentResultAttemptId!))
      .limit(1);
    expect(runtime?.applicationSourceSha256).toBe(applicationSourceSha256);
    expect(runtime).toMatchObject({ id: retained.runtime, state: "accepted" });
    cleanupRuntimeBuildIds.add(runtime!.id);
    const run = await runUpstreamEvidenceExport(
      {
        ...bundle,
        remoteArtifactId: `${PREFIX}-generic-engine-bundle-artifact`,
        remoteResultId: fixture.remoteResultId,
        remoteResultAttemptId: fixture.result.currentResultAttemptId,
        generationManifestSha256: fixture.manifest.sha256,
      },
      "db_only_remote_assets",
    );

    expect(run.response.statusCode, run.response.body).toBe(200);
    expect(run.response.json().lastRun).toMatchObject({
      imported: 1,
      conflicts: [],
    });
    const [stored] = await db
      .select({
        kind: solverEvidenceArtifacts.kind,
        runtime: solverEvidenceArtifacts.solverRuntimeBuildId,
        role: solverEvidenceArtifacts.role,
        engineUrl: solverEvidenceArtifacts.engineUrl,
      })
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(
            solverEvidenceArtifacts.resultAttemptId,
            fixture.result.currentResultAttemptId!,
          ),
          eq(solverEvidenceArtifacts.sha256, sha256(bundleBytes)),
        ),
      )
      .limit(1);
    expect(stored).toMatchObject({
      runtime: runtime!.id,
      kind: "engine_bundle",
      role: "evidence",
      engineUrl:
        "https://upstream.example.test/api/sync/v1/artifacts/generic-engine-bundle/download",
    });
  });

  it("refuses an up-tier authority switch while mirrored work is unfinished", async () => {
    const oldBase = "https://old-hub.test/api/sync/v1";
    const oldSecret = `${PREFIX}-old-upstream-secret`;
    await db
      .update(syncApiSettings)
      .set({
        upstreamBaseUrl: oldBase,
        upstreamSecret: oldSecret,
        updatedAt: new Date(),
      })
      .where(eq(syncApiSettings.id, 1));
    const promiseId = await createPromise("active", 699.001);
    await db
      .update(syncSweepPromises)
      .set({
        sourceBaseUrl: oldBase,
        requestPayload: { remoteSolver: true },
        updatedAt: new Date(),
      })
      .where(eq(syncSweepPromises.id, promiseId));

    const blocked = await app.inject({
      method: "PATCH",
      url: "/api/admin/sync",
      headers: {
        "content-type": "application/json",
        "x-xfoilfoam-sync-secret": SECRET,
      },
      payload: JSON.stringify({
        upstreamBaseUrl: "https://new-hub.test/api/sync/v1",
        upstreamSecret: `${PREFIX}-new-upstream-secret`,
      }),
    });
    expect(blocked.statusCode).toBe(409);
    const [unchanged] = await db
      .select({
        upstreamBaseUrl: syncApiSettings.upstreamBaseUrl,
        upstreamSecret: syncApiSettings.upstreamSecret,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect(unchanged).toEqual({
      upstreamBaseUrl: oldBase,
      upstreamSecret: oldSecret,
    });

    const cleared = await app.inject({
      method: "PATCH",
      url: "/api/admin/sync",
      headers: {
        "content-type": "application/json",
        "x-xfoilfoam-sync-secret": SECRET,
      },
      payload: JSON.stringify({
        upstreamBaseUrl: oldBase,
        upstreamSecret: "",
      }),
    });
    expect(cleared.statusCode).toBe(409);

    const rotatedSecret = `${PREFIX}-rotated-upstream-secret`;
    const rotated = await app.inject({
      method: "PATCH",
      url: "/api/admin/sync",
      headers: {
        "content-type": "application/json",
        "x-xfoilfoam-sync-secret": SECRET,
      },
      payload: JSON.stringify({
        upstreamBaseUrl: oldBase,
        upstreamSecret: rotatedSecret,
      }),
    });
    expect(rotated.statusCode).toBe(200);
    const [afterRotation] = await db
      .select({
        upstreamBaseUrl: syncApiSettings.upstreamBaseUrl,
        upstreamSecret: syncApiSettings.upstreamSecret,
      })
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    expect(afterRotation).toEqual({
      upstreamBaseUrl: oldBase,
      upstreamSecret: rotatedSecret,
    });

    await db
      .update(syncSweepPromises)
      .set({
        status: "cancelled",
        cancelledAt: new Date(),
        updatedAt: new Date(),
      })
      .where(eq(syncSweepPromises.id, promiseId));
    await db
      .update(syncSweepPromisePoints)
      .set({ status: "cancelled", updatedAt: new Date() })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));
    const released = await app.inject({
      method: "PATCH",
      url: "/api/admin/sync",
      headers: {
        "content-type": "application/json",
        "x-xfoilfoam-sync-secret": SECRET,
      },
      payload: JSON.stringify({
        upstreamBaseUrl: "https://new-hub.test/api/sync/v1",
        upstreamSecret: rotatedSecret,
      }),
    });
    expect(released.statusCode).toBe(200);
    await db
      .update(syncApiSettings)
      .set({
        upstreamBaseUrl: oldBase,
        upstreamSecret: oldSecret,
        updatedAt: new Date(),
      })
      .where(eq(syncApiSettings.id, 1));
  });

  it("replays the selected attempt's sole manifest without a second row or download", async () => {
    const fixture = await createSelectedRemoteAssetGeneration(
      727.001,
      "manifest-exact-replay",
    );
    const refsBefore = await db
      .select({ id: remoteAssetReferences.id })
      .from(remoteAssetReferences)
      .where(eq(remoteAssetReferences.localRowId, fixture.manifest.id));
    const run = await runUpstreamEvidenceExport({
      remoteArtifactId: `${PREFIX}-manifest-exact-replay-artifact`,
      remoteResultId: fixture.remoteResultId,
      remoteResultAttemptId: fixture.result.currentResultAttemptId,
      kind: "manifest",
      field: fixture.manifest.field,
      role: fixture.manifest.role,
      storageKey: fixture.manifest.storageKey,
      mimeType: fixture.manifest.mimeType,
      sha256: fixture.manifest.sha256,
      byteSize: fixture.manifest.byteSize,
      generationManifestSha256: fixture.manifest.sha256,
      downloadUrl: "/artifacts/manifest-exact-replay/download",
    });
    expect(run.response.statusCode, run.response.body).toBe(200);
    expect(run.response.json().lastRun).toMatchObject({
      imported: 1,
      conflicts: [],
    });
    expect(run.urls).toHaveLength(2);
    expect(run.urls.some((url) => url.includes("/download"))).toBe(false);
    expect(mediaFilePaths()).toEqual(run.beforeFiles);
    const manifestsAfter = await db
      .select({ id: solverEvidenceArtifacts.id })
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, fixture.result.id),
          eq(
            solverEvidenceArtifacts.resultAttemptId,
            fixture.result.currentResultAttemptId!,
          ),
          eq(solverEvidenceArtifacts.kind, "manifest"),
        ),
      );
    expect(manifestsAfter).toEqual([{ id: fixture.manifest.id }]);
    expect(
      await db
        .select({ id: remoteAssetReferences.id })
        .from(remoteAssetReferences)
        .where(eq(remoteAssetReferences.localRowId, fixture.manifest.id)),
    ).toEqual(refsBefore);
    expect((await resultAt(727.001))?.currentResultAttemptId).toBe(
      fixture.result.currentResultAttemptId,
    );
  });

  it("conflicts a same-checksum manifest with another storage identity without downloading or mutating selection", async () => {
    const fixture = await createSelectedRemoteAssetGeneration(
      728.001,
      "manifest-storage-conflict",
    );
    const run = await runUpstreamEvidenceExport({
      remoteArtifactId: `${PREFIX}-manifest-storage-conflict-artifact`,
      remoteResultId: fixture.remoteResultId,
      remoteResultAttemptId: fixture.result.currentResultAttemptId,
      kind: "manifest",
      field: fixture.manifest.field,
      role: fixture.manifest.role,
      storageKey: `${fixture.manifest.storageKey}.different-owner`,
      mimeType: fixture.manifest.mimeType,
      sha256: fixture.manifest.sha256,
      byteSize: fixture.manifest.byteSize,
      generationManifestSha256: fixture.manifest.sha256,
      downloadUrl: "/artifacts/manifest-storage-conflict/download",
    });
    expect(run.response.statusCode, run.response.body).toBe(200);
    const lastRun = run.response.json().lastRun as {
      imported: number;
      conflicts: string[];
    };
    expect(lastRun.imported).toBe(0);
    expect(lastRun.conflicts).toHaveLength(1);
    cleanupConflictIds.add(lastRun.conflicts[0]);
    expect(run.urls).toHaveLength(2);
    expect(run.urls.some((url) => url.includes("/download"))).toBe(false);
    expect(mediaFilePaths()).toEqual(run.beforeFiles);
    const manifestsAfter = await db
      .select({ id: solverEvidenceArtifacts.id })
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, fixture.result.id),
          eq(
            solverEvidenceArtifacts.resultAttemptId,
            fixture.result.currentResultAttemptId!,
          ),
          eq(solverEvidenceArtifacts.kind, "manifest"),
        ),
      );
    expect(manifestsAfter).toEqual([{ id: fixture.manifest.id }]);
    expect(
      await db
        .select({ id: remoteAssetReferences.id })
        .from(remoteAssetReferences)
        .where(eq(remoteAssetReferences.localRowId, fixture.manifest.id)),
    ).toHaveLength(0);
    expect((await resultAt(728.001))?.currentResultAttemptId).toBe(
      fixture.result.currentResultAttemptId,
    );
  });

  it("MUST-CATCH: /polars accepts a >1 MiB inline-media body while other sync POST routes keep the default 413 limit", async () => {
    const buf = Buffer.alloc(1_600_000, 7);
    const bigMedia = {
      kind: "image",
      field: "pressure_big",
      role: "instantaneous",
      width: 16,
      height: 16,
      mimeType: "image/png",
      contentBase64: buf.toString("base64"),
      sha256: sha256(buf),
      byteSize: buf.byteLength,
    };

    const accepted = await postPolars(
      polarPayload([makePoint(700.001, { media: [bigMedia] })]),
    );
    expect(accepted.statusCode).toBeGreaterThanOrEqual(200);
    expect(accepted.statusCode).toBeLessThan(300);
    expect(accepted.json()).toMatchObject({
      imported: 1,
      attempts: 1,
      media: 1,
    });

    const tooLargeForDefault = await postJson("/api/sync/v1/sweeps/claim", {
      limit: 1,
      sourceInstanceId: `${PREFIX}-default-limit`,
      padding: bigMedia.contentBase64,
    });
    expect(tooLargeForDefault.statusCode).toBe(413);
  });

  it("uses the hub revision legacy boundary condition for foreign bcId and preserves a valid local bcId", async () => {
    const foreignBcId = randomUUID();
    const foreign = await postPolars(
      polarPayload([makePoint(701.001)], { bcId: foreignBcId }),
    );
    expect(foreign.statusCode).toBe(200);
    const foreignRow = await resultAt(701.001);
    expect(foreignRow?.bcId).toBe(legacyBcId);
    expect(foreignRow?.bcId).not.toBe(foreignBcId);

    const validLocal = await postPolars(
      polarPayload([makePoint(702.001)], { bcId: validLocalBcId }),
    );
    expect(validLocal.statusCode).toBe(200);
    const validLocalRow = await resultAt(702.001);
    expect(validLocalRow?.bcId).toBe(validLocalBcId);
  });

  it("uses the hub preset boundary condition when a modern snapshot omits its legacy id", async () => {
    const aoaDeg = 702.501;
    const promiseId = await createPromise("active", aoaDeg);
    const [revision] = await db
      .select({ snapshot: simulationPresetRevisions.snapshot })
      .from(simulationPresetRevisions)
      .where(eq(simulationPresetRevisions.id, revisionId))
      .limit(1);
    if (!revision) throw new Error("test revision required");
    const modernSnapshot = structuredClone(revision.snapshot) as Record<
      string,
      unknown
    >;
    const snapshotPreset = {
      ...((modernSnapshot.preset as Record<string, unknown> | undefined) ?? {}),
      legacyBoundaryConditionId: null,
    };
    modernSnapshot.preset = snapshotPreset;
    await db
      .update(simulationPresetRevisions)
      .set({ snapshot: modernSnapshot })
      .where(eq(simulationPresetRevisions.id, revisionId));
    try {
      const pushed = await postPolars(
        polarPayload([makePoint(aoaDeg)], {
          promiseId,
          bcId: randomUUID(),
        }),
      );
      expect(pushed.statusCode).toBe(200);
      expect(pushed.json()).toMatchObject({ imported: 1, conflictIds: [] });
      const row = await resultAt(aoaDeg);
      expect(row?.bcId).toBe(legacyBcId);
      expect((await readPromise(promiseId)).points).toMatchObject([
        {
          aoaDeg,
          status: "fulfilled",
          resultId: row?.id,
          resultAttemptId: row?.currentResultAttemptId,
        },
      ]);
      const boundaryResolutionConflicts = await db
        .select({
          id: syncImportConflicts.id,
          incomingPayload: syncImportConflicts.incomingPayload,
        })
        .from(syncImportConflicts)
        .where(
          eq(syncImportConflicts.naturalKey, `${airfoilId}:${revisionId}`),
        );
      expect(
        boundaryResolutionConflicts.filter(
          (conflict) =>
            (conflict.incomingPayload as Record<string, unknown> | null)
              ?.promiseId === promiseId,
        ),
      ).toHaveLength(0);
    } finally {
      await db
        .update(simulationPresetRevisions)
        .set({ snapshot: revision.snapshot })
        .where(eq(simulationPresetRevisions.id, revisionId));
    }
  });

  it("strips media and evidence artifact contentBase64 from result_attempts.evidence_payload while retaining hashes and metadata", async () => {
    const artifact = artifactItem("attempt-sanitize");
    const media = mediaItem("attempt-sanitize");
    const pushed = await postPolars(
      polarPayload([
        makePoint(703.001, { evidenceArtifacts: [artifact], media: [media] }),
      ]),
    );
    expect(pushed.statusCode).toBe(200);
    const row = await resultAt(703.001);
    expect(row?.id).toBeTruthy();
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, row!.id))
      .limit(1);
    const evidencePayload = attempt.evidencePayload as {
      evidenceArtifacts?: Record<string, unknown>[];
      media?: Record<string, unknown>[];
    };
    const serialized = JSON.stringify(evidencePayload);
    expect(serialized).not.toContain(artifact.contentBase64);
    expect(serialized).not.toContain(media.contentBase64);
    expect(evidencePayload.evidenceArtifacts?.[0]).toMatchObject({
      contentBase64: `[stripped ${artifact.contentBase64.length} base64 chars]`,
      sha256: artifact.sha256,
      metadata: { label: "attempt-sanitize", retained: true },
    });
    expect(evidencePayload.media?.[0]).toMatchObject({
      contentBase64: `[stripped ${media.contentBase64.length} base64 chars]`,
      sha256: media.sha256,
      field: media.field,
    });
  });

  it("normalizes mesh_evidence artifacts while retaining engine kind provenance and bytes", async () => {
    const aoaDeg = 703.051;
    const meshBytes = Buffer.from(`${PREFIX}:mesh-evidence-import`);
    const meshArtifact = {
      kind: "mesh_evidence",
      role: "mesh_evidence",
      filename: "mesh-evidence.bin",
      metadata: { label: "mesh-evidence-import" },
      contentBase64: meshBytes.toString("base64"),
      sha256: sha256(meshBytes),
      byteSize: meshBytes.byteLength,
      mimeType: "application/octet-stream",
    };
    const pushed = await postPolars(
      polarPayload([
        makePoint(aoaDeg, {
          evidenceArtifacts: [
            artifactItem("mesh-evidence-manifest"),
            meshArtifact,
          ],
        }),
      ]),
    );
    expect(pushed.statusCode, pushed.body).toBe(200);
    const row = await resultAt(aoaDeg);
    expect(row?.currentResultAttemptId).toBeTruthy();
    const [stored] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(
            solverEvidenceArtifacts.resultAttemptId,
            row!.currentResultAttemptId!,
          ),
          eq(solverEvidenceArtifacts.sha256, meshArtifact.sha256),
        ),
      )
      .limit(1);
    expect(stored).toMatchObject({
      kind: "mesh",
      role: "mesh_evidence",
      metadata: {
        label: "mesh-evidence-import",
        engineArtifactKind: "mesh_evidence",
      },
    });
    expect(readFileSync(join(MEDIA_DIR, stored.storageKey))).toEqual(
      meshBytes,
    );
    const [attempt] = await db
      .select({ evidencePayload: resultAttempts.evidencePayload })
      .from(resultAttempts)
      .where(eq(resultAttempts.id, row!.currentResultAttemptId!))
      .limit(1);
    expect(attempt?.evidencePayload).toMatchObject({
      evidenceArtifacts: expect.arrayContaining([
        expect.objectContaining({ kind: "mesh_evidence" }),
      ]),
    });
  });

  it("reuses one attempt when an exact replay omits regime and normalizes a completed queued point", async () => {
    const aoaDeg = 703.101;
    const point = makePoint(aoaDeg, {
      regime: undefined,
      source: "queued",
    });
    const payload = polarPayload([point]);

    const first = await postPolars(payload);
    expect(first.statusCode).toBe(200);
    expect(first.json()).toMatchObject({
      imported: 1,
      attempts: 1,
      conflictIds: [],
    });
    expect(await resultAt(aoaDeg)).toMatchObject({
      source: "solved",
      regime: "rans",
    });

    const replay = await postPolars(payload);
    expect(replay.statusCode).toBe(200);
    expect(replay.json()).toMatchObject({
      imported: 0,
      attempts: 0,
      conflictIds: [],
    });
    const canonical = await resultAt(aoaDeg);
    const storedAttempts = await db
      .select({ id: resultAttempts.id })
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, canonical!.id));
    expect(storedAttempts).toHaveLength(1);
  });

  it("replays full attempt evidence from its exact archive without adding a generation or changing the compact source", async () => {
    // Preserve this suite's delayed API import: MEDIA_DIR is configured above
    // before any module may capture the API environment/media store.
    const { verifyAttemptEvidenceSyncReplay } = await import("./attempt-evidence-readthrough-fixture");
    const aoaDeg = 703.122;
    const point = makePoint(aoaDeg, { cl: 0.45, cd: 0.025, cm: -0.02, clCd: 18, clStd: 0.05, cdStd: 0.005,
      forceHistory: { t: [0, 1, 2, 3], cl: [0.4, 0.5, 0.4, 0.5], cd: [0.02, 0.03, 0.02, 0.03], cm: [-0.02, -0.02, -0.02, -0.02],
        clMean: 0.45, clRms: 0.05, cdMean: 0.025, cdRms: 0.005, strouhal: null, sheddingFreqHz: null, sampleCount: 4 },
    });
    const payload = polarPayload([point]);
    const first = await postPolars(payload);
    expect(first.statusCode, first.body).toBe(200);
    expect(first.json()).toMatchObject({ imported: 1, attempts: 1, conflictIds: [] });
    const canonical = await resultAt(aoaDeg);
    const [attempt] = await db.select().from(resultAttempts).where(eq(resultAttempts.resultId, canonical!.id)).limit(1);
    await verifyAttemptEvidenceSyncReplay({ db, resultId: canonical!.id, attemptId: attempt.id,
      replay: () => postPolars(payload), setConnection: (connection) => { attemptReadScope.connection = connection; },
    });
  });

  it("replays an offloaded force history without changing evidence or creating an immutable-value conflict", async () => {
    const aoaDeg = 703.121;
    const point = makePoint(aoaDeg, { forceHistory: {
      t: [0, 1, 2, 3], cl: [0.4, 0.5, 0.4, 0.5], cd: [0.02, 0.03, 0.02, 0.03], cm: null,
      clMean: 0.45, clRms: 0.05, cdMean: 0.025, cdRms: 0.005, strouhal: null, sheddingFreqHz: null, sampleCount: 4,
    } });
    const payload = polarPayload([point]);
    const first = await postPolars(payload);
    expect(first.statusCode, first.body).toBe(200);
    expect(first.json()).toMatchObject({ imported: 1, attempts: 1, conflictIds: [] });
    const canonical = await resultAt(aoaDeg);
    const [history] = await db.select().from(forceHistory).where(eq(forceHistory.resultId, canonical!.id)).limit(1);
    const source = await loadSolverHistorySource(db, "force_history", history.id);
    const encoded = encodeSolverHistory("sync-history-fixture", source);
    const identity: SolverHistoryArchiveIdentity = {
      ...source, ...encoded, sourceInstance: "sync-history-fixture", bucket: "fixture-evidence",
      objectKey: `solver-histories/v1/${history.id}/${encoded.storedSha256}.json.gz`, generation: "1", crc32c: "AAAAAA==",
    };
    const store = { put: async () => identity, read: async (pointer: SolverHistoryArchiveIdentity) => decodeSolverHistory(encoded.stored, pointer) };
    const read = vi.spyOn(SolverHistoryGcsStore.prototype, "read").mockImplementation(store.read);
    try {
      expect((await archiveSolverHistory(db, store, { bucket: identity.bucket, sourceInstance: identity.sourceInstance,
        sourceKind: "force_history", sourceId: history.id })).offloaded).toBe(true);
      const replay = await postPolars(payload);
      expect(replay.statusCode, replay.body).toBe(200);
      expect(replay.json()).toMatchObject({ imported: 0, attempts: 0, conflictIds: [] });
      expect(read).toHaveBeenCalled();
      const [stored] = await db.select().from(forceHistory).where(eq(forceHistory.id, history.id));
      expect([stored.t, stored.cl, stored.cd, stored.cm]).toEqual([null, null, null, null]);
      expect(await resultAt(aoaDeg)).toMatchObject({ id: canonical!.id, cl: canonical!.cl, cd: canonical!.cd });
    } finally {
      await db.update(forceHistory).set({ t: history.t, cl: history.cl, cd: history.cd, cm: history.cm }).where(eq(forceHistory.id, history.id));
      read.mockRestore();
    }
  });

  it("conflicts an exact-attempt replay that rebinds the sole manifest to another storage identity", async () => {
    const aoaDeg = 703.151;
    const manifest = artifactItem("polar-replay-manifest-storage");
    const point = makePoint(aoaDeg, {
      evidencePayload: { contract: "stable-polar-replay-v1" },
      evidenceArtifacts: [manifest],
    });
    const first = await postPolars(polarPayload([point]));
    expect(first.statusCode, first.body).toBe(200);
    expect(first.json()).toMatchObject({
      imported: 1,
      attempts: 1,
      conflictIds: [],
    });
    const canonical = await resultAt(aoaDeg);
    if (!canonical?.currentResultAttemptId) {
      throw new Error("selected exact replay fixture has no current attempt");
    }
    const [storedManifest] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, canonical.id),
          eq(
            solverEvidenceArtifacts.resultAttemptId,
            canonical.currentResultAttemptId,
          ),
          eq(solverEvidenceArtifacts.kind, "manifest"),
        ),
      );
    expect(storedManifest.storageKey).toMatch(/\.json$/);
    const filesBeforeReplay = mediaFilePaths();

    const replay = await postPolars(
      polarPayload([
        {
          ...point,
          evidenceArtifacts: [
            {
              ...manifest,
              filename: "same-manifest-bytes-different-owner.txt",
            },
          ],
        },
      ]),
    );
    expect(replay.statusCode, replay.body).toBe(200);
    const replayBody = replay.json() as {
      imported: number;
      attempts: number;
      conflictIds: string[];
    };
    expect(replayBody.imported).toBe(0);
    expect(replayBody.attempts).toBe(0);
    expect(replayBody.conflictIds).toHaveLength(1);
    cleanupConflictIds.add(replayBody.conflictIds[0]);
    expect(mediaFilePaths()).toEqual(filesBeforeReplay);
    expect(
      await db
        .select({ id: solverEvidenceArtifacts.id })
        .from(solverEvidenceArtifacts)
        .where(
          and(
            eq(solverEvidenceArtifacts.resultId, canonical.id),
            eq(
              solverEvidenceArtifacts.resultAttemptId,
              canonical.currentResultAttemptId,
            ),
            eq(solverEvidenceArtifacts.kind, "manifest"),
          ),
        ),
    ).toEqual([{ id: storedManifest.id }]);
    expect((await resultAt(aoaDeg))?.currentResultAttemptId).toBe(
      canonical.currentResultAttemptId,
    );
  });

  it.each([
    ["legacy result-level", 703.201, "result", "cancelled"],
    ["non-selected attempt", 703.301, "stale", "cancelled"],
    ["selected exact attempt", 703.401, "selected", "fulfilled"],
  ] as const)(
    "settles an archived conflict safely for a %s accepted classification",
    async (
      _classificationLabel,
      aoaDeg,
      classificationOwner,
      expectedStatus,
    ) => {
      const [canonical] = await db
        .insert(results)
        .values({
          airfoilId,
          bcId: legacyBcId,
          simulationPresetRevisionId: revisionId,
          aoaDeg,
          status: "done",
          source: "solved",
          regime: "rans",
          reynolds,
          speed,
          chord: CHORD,
          mach,
          cl: 0.51,
          cd: 0.013,
          cm: -0.02,
          converged: true,
          engineJobId: `${PREFIX}-projection-${aoaDeg}`,
          solvedAt: new Date(),
        })
        .returning({ id: results.id });
      const attempts = await db
        .insert(resultAttempts)
        .values([
          {
            resultId: canonical.id,
            airfoilId,
            bcId: legacyBcId,
            simulationPresetRevisionId: revisionId,
            aoaDeg,
            status: "done" as const,
            source: "solved" as const,
            regime: "rans" as const,
            cl: 0.41,
            cd: 0.014,
            cm: -0.02,
            converged: true,
            engineJobId: `${PREFIX}-stale-attempt-${aoaDeg}`,
            solvedAt: new Date(),
          },
          {
            resultId: canonical.id,
            airfoilId,
            bcId: legacyBcId,
            simulationPresetRevisionId: revisionId,
            aoaDeg,
            status: "done" as const,
            source: "solved" as const,
            regime: "rans" as const,
            cl: 0.51,
            cd: 0.013,
            cm: -0.02,
            converged: true,
            engineJobId: `${PREFIX}-selected-attempt-${aoaDeg}`,
            solvedAt: new Date(),
          },
        ])
        .returning({ id: resultAttempts.id });
      const [staleAttempt, selectedAttempt] = attempts;
      await db
        .update(results)
        .set({ currentResultAttemptId: selectedAttempt.id })
        .where(eq(results.id, canonical.id));
      await db.insert(resultClassifications).values({
        resultId: classificationOwner === "result" ? canonical.id : null,
        resultAttemptId:
          classificationOwner === "stale"
            ? staleAttempt.id
            : classificationOwner === "selected"
              ? selectedAttempt.id
              : null,
        airfoilId,
        simulationPresetRevisionId: revisionId,
        aoaDeg,
        regime: "rans",
        classifierVersion: `${PREFIX}-stale-classification`,
        state: "accepted",
        region: "attached",
      });

      const promiseId = await createPromise("active", aoaDeg);
      const [conflict] = await db
        .insert(syncImportConflicts)
        .values({
          dataType: "polars",
          naturalKey: `${airfoilId}:${revisionId}:${aoaDeg}`,
          sourceInstanceId: `${PREFIX}-source`,
          incomingPayload: {},
          artifactManifest: { promiseId },
        })
        .returning({ id: syncImportConflicts.id });
      cleanupConflictIds.add(conflict.id);

      const archived = await postJson(
        `/api/admin/sync/conflicts/${conflict.id}/archive`,
        {},
      );
      expect(archived.statusCode).toBe(200);

      const settled = await readPromise(promiseId);
      expect(settled.promise).toMatchObject({ status: expectedStatus });
      if (expectedStatus === "cancelled") {
        expect(settled.promise.cancelledAt).not.toBeNull();
        expect(settled.points).toMatchObject([
          {
            status: "cancelled",
            resultId: null,
            resultAttemptId: null,
          },
        ]);
      } else {
        expect(settled.points).toMatchObject([
          {
            status: "fulfilled",
            resultId: canonical.id,
            resultAttemptId: selectedAttempt.id,
          },
        ]);
      }
      const [archivedConflict] = await db
        .select({ status: syncImportConflicts.status })
        .from(syncImportConflicts)
        .where(eq(syncImportConflicts.id, conflict.id));
      expect(archivedConflict?.status).toBe("archived");
    },
  );

  it("automatically clears an obsolete exact-generation replay while retaining a genuinely different generation for review", async () => {
    const aoaDeg = 703.951;
    const remoteEngineJobId = `${PREFIX}-accepted-remote-generation`;
    const canonicalEngineJobId = `sync:${PREFIX}-source:${remoteEngineJobId}`;
    const [canonical] = await db
      .insert(results)
      .values({
        airfoilId,
        bcId: legacyBcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg,
        status: "done",
        source: "solved",
        regime: "urans",
        fidelity: "urans_precalc",
        reynolds,
        speed,
        chord: CHORD,
        mach,
        cl: 0.64,
        cd: 0.041,
        cm: -0.08,
        converged: true,
        engineJobId: canonicalEngineJobId,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    const [attempt] = await db
      .insert(resultAttempts)
      .values({
        resultId: canonical.id,
        airfoilId,
        bcId: legacyBcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg,
        status: "done",
        source: "solved",
        regime: "urans",
        cl: 0.64,
        cd: 0.041,
        cm: -0.08,
        converged: true,
        engineJobId: canonicalEngineJobId,
        solvedAt: new Date(),
      })
      .returning({ id: resultAttempts.id });
    await db
      .update(results)
      .set({ currentResultAttemptId: attempt.id })
      .where(eq(results.id, canonical.id));
    await db.insert(resultClassifications).values({
      resultId: canonical.id,
      resultAttemptId: attempt.id,
      airfoilId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
      regime: "urans",
      classifierVersion: `${PREFIX}-accepted-replay`,
      state: "accepted",
      region: "post_stall",
    });

    const promiseId = await createPromise("fulfilled", aoaDeg);
    await db
      .update(syncSweepPromisePoints)
      .set({
        resultId: canonical.id,
        resultAttemptId: attempt.id,
        updatedAt: new Date(),
      })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));
    const inserted = await db
      .insert(syncImportConflicts)
      .values([
        {
          dataType: "polars" as const,
          naturalKey: `${airfoilId}:${revisionId}:${aoaDeg}`,
          sourceInstanceId: `${PREFIX}-source`,
          sourceInstanceName: "remote validation test",
          incomingPayload: {
            aoaDeg,
            engineJobId: remoteEngineJobId,
            cl: 0.64,
            cd: 0.041,
            cm: -0.08,
            fidelity: "urans_precalc",
          },
          localSnapshot: {
            id: canonical.id,
            currentResultAttemptId: attempt.id,
            cl: 0.64,
            cd: 0.041,
            cm: -0.08,
            reynolds,
            speed,
            chord: CHORD,
          },
          artifactManifest: { promiseId },
        },
        {
          dataType: "polars" as const,
          naturalKey: `${airfoilId}:${revisionId}:${aoaDeg}`,
          sourceInstanceId: `${PREFIX}-source`,
          sourceInstanceName: "remote validation test",
          incomingPayload: {
            aoaDeg,
            engineJobId: `${remoteEngineJobId}-different`,
            cl: 0.71,
            cd: 0.052,
            cm: -0.09,
            fidelity: "urans_precalc",
          },
          localSnapshot: {
            id: canonical.id,
            currentResultAttemptId: attempt.id,
            cl: 0.64,
            cd: 0.041,
            cm: -0.08,
            reynolds,
            speed,
            chord: CHORD,
          },
          artifactManifest: { promiseId },
        },
        {
          dataType: "polars" as const,
          naturalKey: `${airfoilId}:${revisionId}:${aoaDeg}`,
          sourceInstanceId: `${PREFIX}-source`,
          sourceInstanceName: "remote validation test",
          incomingPayload: {
            aoaDeg,
            engineJobId: remoteEngineJobId,
            cl: 0.91,
            cd: 0.041,
            cm: -0.08,
            fidelity: "urans_precalc",
          },
          localSnapshot: {
            id: canonical.id,
            currentResultAttemptId: attempt.id,
            cl: 0.64,
            cd: 0.041,
            cm: -0.08,
            reynolds,
            speed,
            chord: CHORD,
          },
          artifactManifest: { promiseId },
        },
      ])
      .returning({ id: syncImportConflicts.id });
    inserted.forEach((row) => cleanupConflictIds.add(row.id));

    const response = await app.inject({
      method: "GET",
      url: "/api/admin/sync",
      headers: { "x-xfoilfoam-sync-secret": SECRET },
    });
    expect(response.statusCode, response.body).toBe(200);
    const body = response.json() as {
      conflicts: Array<{
        id: string;
        canPromote: boolean;
        review: { title: string; context: string };
      }>;
    };
    expect(body.conflicts.map((conflict) => conflict.id)).not.toContain(
      inserted[0]!.id,
    );
    expect(body.conflicts).toContainEqual(
      expect.objectContaining({
        id: inserted[1]!.id,
        canPromote: false,
        review: expect.objectContaining({
          title: expect.stringContaining("α 703.951°"),
          context: expect.stringContaining("Re "),
        }),
      }),
    );
    const conflictStates = await db
      .select({
        id: syncImportConflicts.id,
        status: syncImportConflicts.status,
        resolutionNote: syncImportConflicts.resolutionNote,
      })
      .from(syncImportConflicts)
      .where(
        inArray(
          syncImportConflicts.id,
          inserted.map((row) => row.id),
        ),
      )
      .orderBy(syncImportConflicts.id);
    const byId = new Map(conflictStates.map((row) => [row.id, row] as const));
    expect(byId.get(inserted[0]!.id)).toMatchObject({
      status: "archived",
      resolutionNote: expect.stringContaining("exact promised generation"),
    });
    expect(byId.get(inserted[1]!.id)).toMatchObject({ status: "pending" });
    expect(byId.get(inserted[2]!.id)).toMatchObject({ status: "pending" });
  });

  it("clears progressive conflicts whose accepted attempt keeps the raw engine job id", async () => {
    const aoaDeg = 703.961;
    const engineJobId = `${PREFIX}-progressive-accepted-generation`;
    const [canonical] = await db
      .insert(results)
      .values({
        airfoilId,
        bcId: legacyBcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg,
        status: "done",
        source: "solved",
        regime: "rans",
        fidelity: "rans",
        reynolds,
        speed,
        chord: CHORD,
        mach,
        cl: 0.64,
        cd: 0.041,
        cm: -0.08,
        converged: true,
        engineJobId,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    const [attempt] = await db
      .insert(resultAttempts)
      .values({
        resultId: canonical.id,
        airfoilId,
        bcId: legacyBcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg,
        status: "done",
        source: "solved",
        regime: "rans",
        cl: 0.64,
        cd: 0.041,
        cm: -0.08,
        converged: true,
        engineJobId,
        solvedAt: new Date(),
      })
      .returning({ id: resultAttempts.id });
    await db
      .update(results)
      .set({ currentResultAttemptId: attempt.id })
      .where(eq(results.id, canonical.id));
    await db.insert(resultClassifications).values({
      resultId: canonical.id,
      resultAttemptId: attempt.id,
      airfoilId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
      regime: "rans",
      classifierVersion: `${PREFIX}-progressive-accepted`,
      state: "accepted",
      region: "attached",
    });
    const promiseId = await createPromise("fulfilled", aoaDeg);
    await db
      .update(syncSweepPromisePoints)
      .set({
        resultId: canonical.id,
        resultAttemptId: attempt.id,
        updatedAt: new Date(),
      })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));
    const [conflict] = await db
      .insert(syncImportConflicts)
      .values({
        dataType: "polars",
        naturalKey: `${airfoilId}:${revisionId}:${aoaDeg}`,
        sourceInstanceId: `${PREFIX}-source`,
        incomingPayload: {
          aoaDeg,
          engineJobId,
          cl: 0.64,
          cd: 0.041,
          cm: -0.08,
          fidelity: "rans",
        },
        localSnapshot: {
          id: canonical.id,
          currentResultAttemptId: attempt.id,
          cl: 0.64,
          cd: 0.041,
          cm: -0.08,
        },
        artifactManifest: { promiseId },
      })
      .returning({ id: syncImportConflicts.id });
    cleanupConflictIds.add(conflict.id);

    const response = await app.inject({
      method: "GET",
      url: "/api/admin/sync",
      headers: { "x-xfoilfoam-sync-secret": SECRET },
    });
    expect(response.statusCode, response.body).toBe(200);
    const [archived] = await db
      .select({ status: syncImportConflicts.status })
      .from(syncImportConflicts)
      .where(eq(syncImportConflicts.id, conflict.id));
    expect(archived?.status).toBe("archived");
    const conflictStatus = await app.inject({
      method: "POST",
      url: "/api/sync/v1/conflicts/status",
      headers: { "x-xfoilfoam-sync-secret": SECRET },
      payload: { ids: [conflict.id] },
    });
    expect(conflictStatus.statusCode, conflictStatus.body).toBe(200);
    expect(conflictStatus.json().conflicts).toEqual([
      {
        id: conflict.id,
        status: "archived",
        exactGenerationAccepted: true,
        retryable: false,
      },
    ]);
    await db
      .update(syncImportConflicts)
      .set({ resolutionNote: "Manually retained local evidence" })
      .where(eq(syncImportConflicts.id, conflict.id));
    const manualStatus = await app.inject({
      method: "POST",
      url: "/api/sync/v1/conflicts/status",
      headers: { "x-xfoilfoam-sync-secret": SECRET },
      payload: { ids: [conflict.id] },
    });
    expect(manualStatus.statusCode, manualStatus.body).toBe(200);
    expect(manualStatus.json().conflicts).toEqual([
      {
        id: conflict.id,
        status: "archived",
        exactGenerationAccepted: false,
        retryable: false,
      },
    ]);
  });

  it("strips base64 from sync conflict incoming_payload for non-equivalent existing polar rows", async () => {
    const aoaDeg = 704.001;
    await db.insert(results).values({
      airfoilId,
      bcId: legacyBcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
      status: "done",
      source: "solved",
      regime: "rans",
      reynolds,
      speed,
      chord: CHORD,
      mach,
      cl: 0.42,
      cd: 0.011,
      cm: -0.02,
      stalled: false,
      unsteady: false,
      converged: true,
      engineJobId: `${PREFIX}-existing-conflict`,
      solvedAt: new Date(),
    });
    const promiseId = await createPromise("active", aoaDeg);

    const media = mediaItem("conflict-sanitize");
    const pushed = await postPolars(
      polarPayload([makePoint(aoaDeg, { cl: 0.99, media: [media] })], {
        promiseId,
      }),
    );
    expect(pushed.statusCode).toBe(200);
    const body = pushed.json() as { conflictIds: string[] };
    expect(body.conflictIds).toHaveLength(1);
    cleanupConflictIds.add(body.conflictIds[0]);

    const [conflict] = await db
      .select()
      .from(syncImportConflicts)
      .where(eq(syncImportConflicts.id, body.conflictIds[0]))
      .limit(1);
    const incoming = conflict.incomingPayload as {
      media?: Record<string, unknown>[];
    };
    const serialized = JSON.stringify(incoming);
    expect(serialized).not.toContain(media.contentBase64);
    expect(incoming.media?.[0]).toMatchObject({
      contentBase64: `[stripped ${media.contentBase64.length} base64 chars]`,
      sha256: media.sha256,
      field: media.field,
    });

    expect(await resultAt(aoaDeg)).toMatchObject({
      cl: 0.42,
      engineJobId: `${PREFIX}-existing-conflict`,
    });
    const attemptsForConflict = await db
      .select({ id: resultAttempts.id })
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, (await resultAt(aoaDeg))!.id));
    expect(attemptsForConflict).toHaveLength(0);
    expect((await readPromise(promiseId)).points).toMatchObject([
      { status: "active", resultId: null },
    ]);
    const incomplete = await postJson(
      `/api/sync/v1/sweeps/${promiseId}/complete`,
      {},
    );
    expect(incomplete.statusCode).toBe(409);

    const refusedPromotion = await postJson(
      `/api/admin/sync/conflicts/${conflict.id}/promote`,
      {},
    );
    expect(refusedPromotion.statusCode).toBe(409);
    expect(refusedPromotion.json()).toMatchObject({
      error: expect.stringContaining("bytes are not retained"),
    });
    const [stillPending] = await db
      .select({ status: syncImportConflicts.status })
      .from(syncImportConflicts)
      .where(eq(syncImportConflicts.id, conflict.id));
    expect(stillPending?.status).toBe("pending");
  });

  it("keeps metadata-only polar conflict promotion fail-closed", async () => {
    const aoaDeg = 704.101;
    await db.insert(results).values({
      airfoilId,
      bcId: legacyBcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
      status: "done",
      source: "solved",
      regime: "rans",
      reynolds,
      speed,
      chord: CHORD,
      mach,
      cl: 0.31,
      cd: 0.018,
      cm: -0.01,
      converged: true,
      engineJobId: `${PREFIX}-local-before-promote`,
      solvedAt: new Date(),
    });
    const promiseId = await createPromise("active", aoaDeg);
    const point = makePoint(aoaDeg, {
      ...uransEvidencePatch("conflict-promote"),
      evidenceArtifacts: [],
      media: [],
    });
    const payload = polarPayload([point], { promiseId });
    const pushed = await postPolars(payload);
    expect(pushed.statusCode).toBe(200);
    const [conflictId] = (pushed.json() as { conflictIds: string[] })
      .conflictIds;
    expect(conflictId).toBeTruthy();
    cleanupConflictIds.add(conflictId);

    const before = await resultAt(aoaDeg);
    const refused = await postJson(
      `/api/admin/sync/conflicts/${conflictId}/promote`,
      {},
    );
    expect(refused.statusCode).toBe(409);
    expect(refused.json()).toMatchObject({
      error: expect.stringContaining("re-push the complete exact-attempt"),
    });
    expect(await resultAt(aoaDeg)).toMatchObject({
      id: before!.id,
      cl: before!.cl,
      cd: before!.cd,
      regime: before!.regime,
      engineJobId: before!.engineJobId,
      currentResultAttemptId: null,
    });
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, before!.id)),
    ).toHaveLength(0);
    const [stillPending] = await db
      .select({ status: syncImportConflicts.status })
      .from(syncImportConflicts)
      .where(eq(syncImportConflicts.id, conflictId));
    expect(stillPending?.status).toBe("pending");
  });

  it("does not reach a promotion status write for legacy polar conflicts", async () => {
    const aoaDeg = 704.151;
    await db.insert(results).values({
      airfoilId,
      bcId: legacyBcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg,
      status: "done",
      source: "solved",
      regime: "rans",
      reynolds,
      speed,
      chord: CHORD,
      mach,
      cl: 0.211,
      cd: 0.021,
      cm: -0.011,
      converged: true,
      engineJobId: `${PREFIX}-atomic-local`,
      solvedAt: new Date(),
    });
    const incoming = makePoint(aoaDeg, {
      cl: 0.933,
      evidenceArtifacts: [],
      media: [],
    });
    const conflicted = await postPolars(polarPayload([incoming]));
    expect(conflicted.statusCode).toBe(200);
    const [conflictId] = (conflicted.json() as { conflictIds: string[] })
      .conflictIds;
    cleanupConflictIds.add(conflictId);
    const before = await resultAt(aoaDeg);
    const suffix = `${process.pid}_${randomUUID().replace(/-/g, "")}`;
    const functionName = `sync_promotion_fault_${suffix}`;
    const triggerName = `sync_promotion_fault_trigger_${suffix}`;
    await sql.unsafe(`
      CREATE FUNCTION "${functionName}"() RETURNS trigger
      LANGUAGE plpgsql AS $$
      BEGIN
        IF NEW.id = '${conflictId}'::uuid AND NEW.status = 'promoted' THEN
          RAISE EXCEPTION 'injected promotion status fault';
        END IF;
        RETURN NEW;
      END
      $$
    `);
    await sql.unsafe(`
      CREATE TRIGGER "${triggerName}"
      BEFORE UPDATE ON sync_import_conflicts
      FOR EACH ROW EXECUTE FUNCTION "${functionName}"()
    `);
    try {
      const promoted = await postJson(
        `/api/admin/sync/conflicts/${conflictId}/promote`,
        {},
      );
      expect(promoted.statusCode).toBe(409);
    } finally {
      await sql.unsafe(
        `DROP TRIGGER IF EXISTS "${triggerName}" ON sync_import_conflicts`,
      );
      await sql.unsafe(`DROP FUNCTION IF EXISTS "${functionName}"()`);
    }

    expect(await resultAt(aoaDeg)).toMatchObject({
      id: before!.id,
      cl: before!.cl,
      cd: before!.cd,
      engineJobId: before!.engineJobId,
      regime: before!.regime,
    });
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, before!.id)),
    ).toHaveLength(0);
    expect(
      (
        await db
          .select()
          .from(syncImportConflicts)
          .where(eq(syncImportConflicts.id, conflictId))
      )[0].status,
    ).toBe("pending");
  });

  it("refuses to relabel existing local media as remote conflict truth", async () => {
    const aoaDeg = 704.201;
    const [local] = await db
      .insert(results)
      .values({
        airfoilId,
        bcId: legacyBcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg,
        status: "done",
        source: "solved",
        regime: "rans",
        cl: 0.2,
        cd: 0.02,
        cm: -0.01,
        converged: true,
        engineJobId: `${PREFIX}-local-media-engine`,
        solvedAt: new Date(),
      })
      .returning({ id: results.id });
    await db.insert(resultMedia).values({
      resultId: local.id,
      kind: "image",
      field: "pressure",
      role: "instantaneous",
      storageKey: `${PREFIX}/local-only-pressure.png`,
      mimeType: "image/png",
      sha256: sha256(Buffer.from("local-only-pressure")),
      byteSize: Buffer.byteLength("local-only-pressure"),
    });
    const promiseId = await createPromise("active", aoaDeg);
    const pushed = await postPolars(
      polarPayload([makePoint(aoaDeg, { evidenceArtifacts: [] })], {
        promiseId,
      }),
    );
    const [conflictId] = (pushed.json() as { conflictIds: string[] })
      .conflictIds;
    cleanupConflictIds.add(conflictId);

    const refused = await postJson(
      `/api/admin/sync/conflicts/${conflictId}/promote`,
      {},
    );
    expect(refused.statusCode).toBe(409);
    expect(refused.json()).toMatchObject({
      error: expect.stringContaining("re-push the complete exact-attempt"),
    });
    expect(await resultAt(aoaDeg)).toMatchObject({
      id: local.id,
      engineJobId: `${PREFIX}-local-media-engine`,
      cl: 0.2,
    });
    const retainedMedia = await db
      .select({ storageKey: resultMedia.storageKey })
      .from(resultMedia)
      .where(eq(resultMedia.resultId, local.id));
    expect(retainedMedia).toEqual([
      { storageKey: `${PREFIX}/local-only-pressure.png` },
    ]);
  });

  it("keeps a partially imported promise active and rejects completion until every point has canonical evidence", async () => {
    const aoas = [707.001, 708.001];
    const promiseId = await createPromise("active", aoas);

    const firstPush = await postPolars(
      polarPayload([makePoint(aoas[0])], {
        promiseId,
        bcId: undefined,
      }),
    );
    expect(firstPush.statusCode).toBe(200);
    expect(firstPush.json()).toMatchObject({
      imported: 1,
      attempts: 1,
      conflictIds: [],
    });

    const partial = await readPromise(promiseId);
    expect(partial.promise.status).toBe("active");
    expect(partial.points.map((point) => point.status)).toEqual([
      "fulfilled",
      "active",
    ]);
    expect(partial.points[0].resultId).toBe((await resultAt(aoas[0]))?.id);
    expect(partial.points[1].resultId).toBeNull();

    const rejectedCompletion = await postJson(
      `/api/sync/v1/sweeps/${promiseId}/complete`,
      { partial: true },
    );
    expect(rejectedCompletion.statusCode).toBe(409);
    expect(rejectedCompletion.json()).toMatchObject({
      expectedPointCount: 2,
      pointCount: 2,
      unfulfilledPointCount: 1,
    });
    expect((await readPromise(promiseId)).promise.status).toBe("active");

    const secondPush = await postPolars(
      polarPayload([makePoint(aoas[1])], {
        promiseId,
        bcId: undefined,
      }),
    );
    expect(secondPush.statusCode).toBe(200);
    expect((await readPromise(promiseId)).promise.status).toBe("active");

    const completed = await postJson(
      `/api/sync/v1/sweeps/${promiseId}/complete`,
      { allPointsPushed: true },
    );
    expect(completed.statusCode).toBe(200);
    const finalState = await readPromise(promiseId);
    expect(finalState.promise.status).toBe("fulfilled");
    expect(finalState.points.map((point) => point.status)).toEqual([
      "fulfilled",
      "fulfilled",
    ]);
  });

  it("retargets a fulfilled RANS sibling to its accepted preliminary URANS generation while the exact promise remains active", async () => {
    const aoas = [711.101, 711.201];
    const promiseId = await createPromise("active", aoas);
    const ransPush = await postPolars(
      polarPayload([makePoint(aoas[0])], {
        promiseId,
        bcId: undefined,
      }),
    );
    expect(ransPush.statusCode).toBe(200);
    expect(ransPush.json()).toMatchObject({
      fulfilledAoas: [aoas[0]],
      unfulfilledAoas: [],
    });
    const afterRans = await readPromise(promiseId);
    const ransPoint = afterRans.points[0]!;
    expect(ransPoint).toMatchObject({
      aoaDeg: aoas[0],
      status: "fulfilled",
    });
    expect(ransPoint.resultId).toBeTruthy();
    expect(ransPoint.resultAttemptId).toBeTruthy();
    expect(afterRans.points[1]).toMatchObject({
      aoaDeg: aoas[1],
      status: "active",
    });

    const uransPush = await postPolars(
      polarPayload(
        [
          makePoint(aoas[0], {
            ...uransEvidencePatch("fulfilled-rans-to-precalc"),
            engineJobId: `${PREFIX}-fulfilled-rans-to-precalc-urans`,
          }),
        ],
        { promiseId, bcId: undefined },
      ),
    );

    expect(uransPush.statusCode).toBe(200);
    expect(uransPush.json()).toMatchObject({
      conflictIds: [],
      fulfilledAoas: [aoas[0]],
      unfulfilledAoas: [],
    });
    const afterUrans = await readPromise(promiseId);
    expect(afterUrans.promise.status).toBe("active");
    expect(afterUrans.points[0]).toMatchObject({
      aoaDeg: aoas[0],
      status: "fulfilled",
      resultId: ransPoint.resultId,
    });
    expect(afterUrans.points[0]!.resultAttemptId).not.toBe(
      ransPoint.resultAttemptId,
    );
    expect(afterUrans.points[1]).toMatchObject({
      aoaDeg: aoas[1],
      status: "active",
    });
    expect(
      await db
        .select({ id: resultAttempts.id, regime: resultAttempts.regime })
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, ransPoint.resultId!))
        .orderBy(resultAttempts.createdAt),
    ).toMatchObject([{ regime: "rans" }, { regime: "urans" }]);
  });

  it("does not retarget a fulfilled point to an unrelated changed RANS generation", async () => {
    const aoas = [711.301, 711.401];
    const promiseId = await createPromise("active", aoas);
    const first = await postPolars(
      polarPayload([makePoint(aoas[0])], {
        promiseId,
        bcId: undefined,
      }),
    );
    expect(first.statusCode).toBe(200);
    const originalPoint = (await readPromise(promiseId)).points[0]!;
    expect(originalPoint).toMatchObject({
      status: "fulfilled",
      aoaDeg: aoas[0],
    });

    const changedRans = await postPolars(
      polarPayload(
        [
          makePoint(aoas[0], {
            engineJobId: `${PREFIX}-unrelated-second-rans-generation`,
          }),
        ],
        { promiseId, bcId: undefined },
      ),
    );

    expect(changedRans.statusCode).toBe(200);
    expect(changedRans.json()).toMatchObject({
      fulfilledAoas: [],
      unfulfilledAoas: [aoas[0]],
    });
    expect((await readPromise(promiseId)).points[0]).toMatchObject({
      status: "fulfilled",
      resultId: originalPoint.resultId,
      resultAttemptId: originalPoint.resultAttemptId,
    });
  });

  it("serializes concurrent preliminary URANS replacements so one fulfilled RANS sibling advances exactly once", async () => {
    const aoas = [711.601, 711.701];
    const promiseId = await createPromise("active", aoas);
    const ransPush = await postPolars(
      polarPayload([makePoint(aoas[0])], {
        promiseId,
        bcId: undefined,
      }),
    );
    expect(ransPush.statusCode).toBe(200);
    const ransPoint = (await readPromise(promiseId)).points[0]!;
    const evidenceA = uransEvidencePatch("concurrent-rans-upgrade-a");
    const evidenceB = {
      ...uransEvidencePatch("concurrent-rans-upgrade-b"),
      forceHistory: {
        ...uransEvidencePatch("concurrent-rans-upgrade-b").forceHistory,
        cl: [0.4, 0.72, 0.4, 0.72, 0.4],
        clMean: 0.56,
      },
    };

    const [responseA, responseB] = await Promise.all([
      postPolars(
        polarPayload(
          [
            makePoint(aoas[0], {
              ...evidenceA,
              engineJobId: `${PREFIX}-concurrent-rans-upgrade-a`,
            }),
          ],
          { promiseId, bcId: undefined },
        ),
      ),
      postPolars(
        polarPayload(
          [
            makePoint(aoas[0], {
              ...evidenceB,
              engineJobId: `${PREFIX}-concurrent-rans-upgrade-b`,
            }),
          ],
          { promiseId, bcId: undefined },
        ),
      ),
    ]);

    const bodies = [responseA.json(), responseB.json()] as Array<{
      conflictIds: string[];
      fulfilledAoas: number[];
      unfulfilledAoas: number[];
    }>;
    const accepted = bodies.filter((body) => body.conflictIds.length === 0);
    const conflicted = bodies.filter((body) => body.conflictIds.length === 1);
    expect(accepted).toHaveLength(1);
    expect(conflicted).toHaveLength(1);
    expect(accepted[0]).toMatchObject({
      fulfilledAoas: [aoas[0]],
      unfulfilledAoas: [],
    });
    expect(conflicted[0]).toMatchObject({
      fulfilledAoas: [],
      unfulfilledAoas: [aoas[0]],
    });
    cleanupConflictIds.add(conflicted[0]!.conflictIds[0]!);
    const final = await readPromise(promiseId);
    expect(final.promise.status).toBe("active");
    expect(final.points[0]).toMatchObject({
      status: "fulfilled",
      resultId: ransPoint.resultId,
    });
    expect(final.points[0]!.resultAttemptId).not.toBe(
      ransPoint.resultAttemptId,
    );
    expect(final.points[1]).toMatchObject({ status: "active" });
    const canonical = await resultAt(aoas[0]);
    expect(canonical?.currentResultAttemptId).toBe(
      final.points[0]!.resultAttemptId,
    );
    expect(
      await db
        .select({ regime: resultAttempts.regime })
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, ransPoint.resultId!)),
    ).toHaveLength(2);
  });

  it.each([
    ["pending", 709.001],
    ["queued", 709.501],
    ["stale", 710.001],
  ] as const)(
    "promotes a %s no-truth placeholder at the same result id without a conflict",
    async (status, aoaDeg) => {
      const [placeholder] = await db
        .insert(results)
        .values({
          airfoilId,
          bcId: legacyBcId,
          simulationPresetRevisionId: revisionId,
          aoaDeg,
          status,
          source: "queued",
          simJobId: null,
        })
        .returning({ id: results.id });
      const promiseId = await createPromise("active", aoaDeg);

      const pushed = await postPolars(
        polarPayload([makePoint(aoaDeg)], {
          promiseId,
          bcId: undefined,
        }),
      );
      expect(pushed.statusCode).toBe(200);
      expect(pushed.json()).toMatchObject({
        imported: 1,
        attempts: 1,
        conflictIds: [],
      });

      const promoted = await resultAt(aoaDeg);
      expect(promoted).toMatchObject({
        id: placeholder.id,
        status: "done",
        source: "solved",
        cl: 0.4 + aoaDeg / 10000,
        simJobId: null,
      });
      const attemptsForResult = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, placeholder.id));
      expect(attemptsForResult).toHaveLength(1);
      expect((await readPromise(promiseId)).points).toMatchObject([
        { status: "fulfilled", resultId: placeholder.id },
      ]);
    },
  );

  it("round-trips accepted URANS classification evidence and fulfills only after result and attempt classify accepted", async () => {
    const aoaDeg = 712.001;
    const promiseId = await createPromise("active", aoaDeg);
    const evidence = uransEvidencePatch("accepted-round-trip");

    const pushed = await postPolars(
      polarPayload([makePoint(aoaDeg, evidence)], {
        promiseId,
        bcId: undefined,
      }),
    );

    expect(pushed.statusCode).toBe(200);
    expect(pushed.json()).toMatchObject({
      imported: 1,
      attempts: 1,
      fulfilledAoas: [aoaDeg],
      unfulfilledAoas: [],
    });
    const canonical = await resultAt(aoaDeg);
    expect(canonical).toMatchObject({
      fidelity: "urans_precalc",
      qualityWarnings: [],
      frameTrack: evidence.frameTrack,
      steadyHistory: evidence.steadyHistory,
      clStd: evidence.clStd,
      cdStd: evidence.cdStd,
      cmStd: evidence.cmStd,
      nCells: evidence.nCells,
    });
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, canonical!.id));
    expect(attempt).toMatchObject({
      qualityWarnings: [],
      clStd: evidence.clStd,
      cdStd: evidence.cdStd,
      cmStd: evidence.cmStd,
      nCells: evidence.nCells,
    });
    expect(attempt.evidencePayload).toMatchObject({
      fidelity: "urans_precalc",
      quality_warnings: [],
      frame_track: evidence.frameTrack,
      steady_history: evidence.steadyHistory,
    });
    const [history] = await db
      .select()
      .from(forceHistory)
      .where(eq(forceHistory.resultId, canonical!.id));
    expect(history).toMatchObject(evidence.forceHistory);
    expect(
      await db
        .select({ state: resultClassifications.state })
        .from(resultClassifications)
        .where(eq(resultClassifications.resultId, canonical!.id)),
    ).toEqual([{ state: "accepted" }]);
    expect(
      await db
        .select({ state: resultClassifications.state })
        .from(resultClassifications)
        .where(eq(resultClassifications.resultAttemptId, attempt.id)),
    ).toEqual([{ state: "accepted" }]);
    expect((await readPromise(promiseId)).points).toMatchObject([
      { status: "fulfilled", resultId: canonical!.id },
    ]);
    const repeated = await postPolars(
      polarPayload([makePoint(aoaDeg, evidence)], {
        promiseId,
        bcId: undefined,
      }),
    );
    expect(repeated.statusCode).toBe(200);
    expect(repeated.json()).toMatchObject({
      attempts: 0,
      conflictIds: [],
      fulfilledAoas: [aoaDeg],
    });
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, canonical!.id)),
    ).toHaveLength(1);
    expect(
      (
        await postJson(`/api/sync/v1/sweeps/${promiseId}/complete`, {
          accepted: true,
        })
      ).statusCode,
    ).toBe(200);
  });

  it.each([700, 2876])("registers one generation-pinned brokered PRECALC archive and durably owns FINAL before acknowledging the point (%i members)", async (memberCount) => {
    const aoaDeg = memberCount === 700 ? 712.101 : 712.102;
    const promiseId = await createPromise("active", aoaDeg);
    const [{ id: promisePointId }] = await db
      .select({ id: syncSweepPromisePoints.id })
      .from(syncSweepPromisePoints)
      .where(
        and(
          eq(syncSweepPromisePoints.promiseId, promiseId),
          eq(syncSweepPromisePoints.aoaDeg, aoaDeg),
        ),
      );
    const solverId = randomUUID();
    const solverToken = `${PREFIX}:brokered-token`;
    const uploadId = randomUUID();
    const remoteResultId = randomUUID();
    const remoteResultAttemptId = randomUUID();
    const manifest = brokeredRestartManifest(memberCount);
    const manifestSha256 = sha256(manifest.bytes);
    const storedSha256 = sha256(
      Buffer.from(`${PREFIX}:brokered-restart-archive:${memberCount}`),
    );
    const tarSha256 = sha256(Buffer.from(`${PREFIX}:brokered-restart-tar:${memberCount}`));
    const bucket = `${PREFIX}-bucket`;
    const objectKey = `solver-evidence/v1/sha256/${storedSha256.slice(0, 2)}/${storedSha256}.tar.zst`;
    const generation = "9007199254740993123";
    const crc32c = "ImIEBA==";
    const storedByteSize = 4096;
    const tarByteSize = 8192;
    const engineJobId = `${PREFIX}-brokered-precalc-engine-${memberCount}`;
    const engineCaseSlug = "aoa_712_101";
    const evidenceBase = `cases/${engineCaseSlug}/evidence`;
    let canonicalResultId: string | null = null;
    let blobId: string | null = null;

    await db.insert(registeredRemoteSolvers).values({
      id: solverId,
      instanceId: `${PREFIX}-source`,
      instanceName: `${PREFIX} brokered solver`,
      authTokenHash: sha256(Buffer.from(solverToken)),
      credentialVersion: 1,
    });
    await db
      .update(syncSweepPromises)
      .set({ requestPayload: { remoteSolver: true, solverId } })
      .where(eq(syncSweepPromises.id, promiseId));
    const evidence = uransEvidencePatch("brokered-precalc-final-handoff");
    const immutableEvidencePayload = {
      fixture: "legacy-storage-upgrade",
      fidelity: "urans_precalc",
    };
    const engine = {
      family: "openfoam",
      distribution: "opencfd",
      version: "2406",
      numericsRevision: "1",
      adapterContractVersion: 1,
      buildId: `${PREFIX}-brokered-opencfd-2406`,
      sourceRevision: null,
      imageDigest: null,
      applicationSourceSha256: sha256(
        Buffer.from(`${PREFIX}:brokered-openfoam-application`),
      ),
      packageSha256: null,
      binarySha256: null,
      architecture: "x86_64",
    };
    const legacyArchiveBytes = Buffer.from(
      `${PREFIX}:legacy-openfoam-evidence-gzip`,
    );
    const legacyMember = manifest.members[0]!;
    const legacyMemberBytes = Buffer.from(
      `${PREFIX}:brokered-member:${legacyMember.path}`,
    );
    const legacyPoint = makePoint(aoaDeg, {
      ...evidence,
      methodKey: "openfoam.urans",
      engineJobId,
      engineCaseSlug,
      remoteResultId,
      remoteResultAttemptId,
      engine,
      evidencePayload: immutableEvidencePayload,
      evidenceArtifacts: [
        {
          kind: "manifest",
          role: "raw",
          filename: "evidence_manifest.json",
          mimeType: "application/json",
          contentBase64: manifest.bytes.toString("base64"),
          sha256: manifestSha256,
          byteSize: manifest.bytes.byteLength,
        },
        {
          kind: "openfoam_bundle",
          role: "evidence",
          mimeType: "application/gzip",
          contentBase64: legacyArchiveBytes.toString("base64"),
          sha256: sha256(legacyArchiveBytes),
          byteSize: legacyArchiveBytes.byteLength,
          metadata: { evidenceBase, compression: "gzip" },
        },
        {
          kind: "dictionary",
          role: legacyMember.role,
          mimeType: "application/octet-stream",
          contentBase64: legacyMemberBytes.toString("base64"),
          sha256: legacyMember.sha256,
          byteSize: legacyMember.byteSize,
          metadata: {
            evidenceBase,
            manifestPath: "evidence_manifest.json",
          },
        },
      ],
    });
    const initialLegacyPush = await app.inject({
      method: "POST",
      url: "/api/sync/v1/polars",
      headers: {
        "content-type": "application/json",
        "x-xfoilfoam-solver-token": solverToken,
      },
      payload: JSON.stringify(
        polarPayload([legacyPoint], { promiseId, bcId: undefined }),
      ),
    });
    expect(initialLegacyPush.statusCode, initialLegacyPush.body).toBe(200);
    expect(initialLegacyPush.json()).toMatchObject({
      conflictIds: [],
      fulfilledAoas: [aoaDeg],
      bindingReceipts: [],
    });

    const canonicalBeforeUpgrade = await resultAt(aoaDeg);
    canonicalResultId = canonicalBeforeUpgrade!.id;
    const legacyAttemptId = canonicalBeforeUpgrade!.currentResultAttemptId!;
    const [initialLegacyContainer] = await db
      .select({ id: solverEvidenceArtifacts.id })
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultAttemptId, legacyAttemptId),
          eq(solverEvidenceArtifacts.kind, "openfoam_bundle"),
        ),
      );
    const [initialLogicalMember] = await db
      .select({ id: solverEvidenceArtifacts.id })
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultAttemptId, legacyAttemptId),
          eq(solverEvidenceArtifacts.kind, "dictionary"),
        ),
      );
    expect(initialLegacyContainer).toBeTruthy();
    expect(initialLogicalMember).toBeTruthy();

    // The application and database guards must admit this only after the
    // exact accepted legacy attempt is the fulfilled point owner.
    await db.insert(syncBrokeredEvidenceUploads).values({
      id: uploadId,
      idempotencyKey: randomUUID(),
      promiseId,
      promisePointId,
      solverId,
      sourceInstanceId: `${PREFIX}-source`,
      remoteResultId,
      remoteResultAttemptId,
      aoaDeg,
      engineJobId,
      engineCaseSlug,
      bucket,
      objectKey,
      storedSha256,
      storedByteSize,
      tarSha256,
      tarByteSize,
      manifestSha256,
      manifestByteSize: manifest.bytes.byteLength,
      zstdLevel: 10,
      bundledFileCount: manifest.members.length,
      state: "verified",
      attemptCount: 1,
      generation,
      crc32c,
      verifiedAt: new Date(),
    });

    const point = makePoint(aoaDeg, {
      ...evidence,
      methodKey: "openfoam.urans",
      engineJobId,
      engineCaseSlug,
      remoteResultId,
      remoteResultAttemptId,
      engine,
      evidencePayload: immutableEvidencePayload,
      // Storage-only replay deliberately omits renderer-dependent media and
      // extents. The hub must preserve those from the accepted generation.
      media: [],
      fieldExtents: [],
      evidenceArtifacts: [
        {
          kind: "manifest",
          role: "raw",
          filename: "evidence_manifest.json",
          mimeType: "application/json",
          contentBase64: manifest.bytes.toString("base64"),
          sha256: manifestSha256,
          byteSize: manifest.bytes.byteLength,
        },
        {
          kind: "engine_bundle",
          role: "evidence",
          mimeType: "application/zstd",
          remoteEvidenceUploadId: uploadId,
          sha256: storedSha256,
          byteSize: storedByteSize,
          metadata: {
            evidenceBase,
            storageBackend: "gcs",
            bucket,
            objectKey,
            generation,
            crc32c,
            tarSha256,
            tarByteSize: String(tarByteSize),
            manifestSha256,
            manifestByteSize: String(manifest.bytes.byteLength),
          },
        },
      ],
    });
    const payload = polarPayload([point], {
      promiseId,
      bcId: undefined,
    });
    const postRemote = () =>
      app.inject({
        method: "POST",
        url: "/api/sync/v1/polars",
        headers: {
          "content-type": "application/json",
          "x-xfoilfoam-solver-token": solverToken,
        },
        payload: JSON.stringify(payload),
      });
    const fetchMock = vi.fn(
      async (input: string | URL | Request, init?: RequestInit) => {
        expect(new URL(String(input)).pathname).toBe(
          "/internal/evidence-archives/verify-manifest",
        );
        expect(new Headers(init?.headers).get("authorization")).toBe(
          `Bearer ${process.env.ENGINE_CONTROL_PLANE_TOKEN}`,
        );
        const request = JSON.parse(String(init?.body));
        expect(request.manifestSha256).toBe(manifestSha256);
        expect(request.manifestMemberCount).toBe(memberCount);
        return Response.json({
          state: "verified",
          remote: request.remote,
          manifestSha256: request.manifestSha256,
          manifestByteSize: request.manifestByteSize,
          manifestMemberSetSha256: request.manifestMemberSetSha256,
          manifestMemberCount: request.manifestMemberCount,
        });
      },
    );
    vi.stubGlobal("fetch", fetchMock);
    const registration = measureArchiveRegistration();
    try {
      const pushed = await postRemote();
      expect(pushed.statusCode, pushed.body).toBe(200);
      expect(pushed.json()).toMatchObject({
        conflictIds: [],
        fulfilledAoas: [aoaDeg],
        unfulfilledAoas: [],
        bindingReceipts: [
          {
            receipt: {
              brokeredUploadId: uploadId,
              bindingState: "bound",
              promisePointState: "fulfilled",
            },
            receiptHmac: expect.stringMatching(/^[0-9a-f]{64}$/),
          },
        ],
      });
      const canonical = await resultAt(aoaDeg);
      canonicalResultId = canonical!.id;
      const attemptId = canonical!.currentResultAttemptId!;
      const [archive] = await db
        .select({
          id: solverEvidenceArchives.id,
          blobId: solverEvidenceArchives.blobId,
        })
        .from(solverEvidenceArchives)
        .where(eq(solverEvidenceArchives.resultAttemptId, attemptId));
      expect(archive).toBeTruthy();
      blobId = archive!.blobId;
      const firstMembers = await brokeredMemberRows(archive!.id);
      expect(firstMembers).toHaveLength(memberCount);
      const byPath = new Map(firstMembers.map(row => [row.path, row]));
      expect(byPath.size).toBe(memberCount);
      expect(new Set(firstMembers.map(row => row.id)).size).toBe(memberCount);
      expect(firstMembers.every(row => row.resultId === canonicalResultId && row.attemptId === attemptId)).toBe(true);
      for (const member of manifest.members) expect(byPath.get(member.path)).toMatchObject(member);
      expect(byPath.get("diagnostics/custom.json")).toMatchObject({ kind: "field_data", role: "solver_diagnostic" });
      expect(byPath.get("evidence_manifest.json")).toMatchObject({
        kind: "manifest", sha256: manifestSha256, byteSize: manifest.bytes.length,
      });
      expect(
        await db
          .select()
          .from(solverEvidenceBlobs)
          .where(eq(solverEvidenceBlobs.id, blobId)),
      ).toMatchObject([
        {
          backend: "gcs",
          bucket,
          objectKey,
          generation,
          sha256: storedSha256,
          crc32c,
        },
      ]);
      expect(
        await db
          .select()
          .from(simUransVerifyQueue)
          .where(eq(simUransVerifyQueue.precalcResultAttemptId, attemptId)),
      ).toMatchObject([
        {
          state: "pending",
          backgroundOwner: true,
          precalcResultId: canonicalResultId,
        },
      ]);
      expect((await readPromise(promiseId)).points).toMatchObject([
        {
          status: "fulfilled",
          resultId: canonicalResultId,
          resultAttemptId: attemptId,
        },
      ]);
      expect(
        await db
          .select({ id: solverEvidenceArtifacts.id })
          .from(solverEvidenceArtifacts)
          .where(eq(solverEvidenceArtifacts.id, initialLegacyContainer!.id)),
      ).toHaveLength(0);
      expect(
        await db
          .select({ id: solverEvidenceArtifacts.id })
          .from(solverEvidenceArtifacts)
          .where(eq(solverEvidenceArtifacts.id, initialLogicalMember!.id)),
      ).toHaveLength(1);

      // Legacy hubs retained the uploaded gzip container as a second source
      // association. Once the exact brokered Zstandard generation is current,
      // an exact replay must retire only that obsolete container so sync-import
      // GC can remove its duplicate bytes; member evidence stays registered.
      const [attemptRow] = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.id, attemptId));
      const legacyStorageKey = `sync-imports/aa/${"a".repeat(64)}.gz`;
      const [legacyContainer] = await db
        .insert(solverEvidenceArtifacts)
        .values({
          resultId: canonicalResultId,
          resultAttemptId: attemptId,
          airfoilId: canonical!.airfoilId,
          simJobId: null,
          engineJobId: attemptRow!.engineJobId,
          engineCaseSlug: attemptRow!.engineCaseSlug,
          methodKey: attemptRow!.methodKey,
          solverImplementationId: attemptRow!.solverImplementationId,
          solverRuntimeBuildId: attemptRow!.solverRuntimeBuildId,
          aoaDeg,
          kind: "openfoam_bundle",
          role: "evidence",
          storageKey: legacyStorageKey,
          mimeType: "application/gzip",
          sha256: "a".repeat(64),
          byteSize: 12_345,
          metadata: { evidenceBase, compression: "gzip" },
        })
        .returning({ id: solverEvidenceArtifacts.id });

      // Cancelling a completed batch releases every unfinished angle, but it
      // must not strand an already-fulfilled point on its obsolete gzip
      // container. The exact brokered generation may replay only that point's
      // immutable accepted attempt and retire the duplicate container.
      await db
        .update(syncSweepPromises)
        .set({ status: "cancelled", cancelledAt: new Date() })
        .where(eq(syncSweepPromises.id, promiseId));
      const replay = await postRemote();
      expect(replay.statusCode, replay.body).toBe(200);
      expect(replay.json()).toMatchObject({
        attempts: 0,
        conflictIds: [],
        fulfilledAoas: [aoaDeg],
      });
      expect(fetchMock).toHaveBeenCalledTimes(2);
      expect(await brokeredMemberRows(archive!.id)).toEqual(firstMembers);
      expect(registration.samples).toHaveLength(2);
      const [first, repeated] = registration.samples;
      console.info("brokered-archive-registration", JSON.stringify({ memberCount, first, replay: repeated }));
      // Growth is in bounded groups; a complete replay must not re-run the
      // per-row INSERT triggers, even if every INSERT would hit a conflict.
      expect(first!.artifactInserts).toBeGreaterThan(0);
      expect(first!.memberInserts).toBeGreaterThan(0);
      expect(first!.roundTrips).toBeLessThanOrEqual(12 + 2 * Math.ceil(memberCount / 256));
      expect(repeated!.roundTrips).toBeGreaterThan(0);
      expect(repeated!.roundTrips).toBeLessThanOrEqual(10);
      expect(repeated).toMatchObject({ memberInserts: 0, artifactInserts: 0 });
      const evidenceList = await app.inject({ method: "GET", url: `/api/results/${canonicalResultId}/evidence` });
      expect(evidenceList.statusCode).toBe(200);
      const { artifacts } = evidenceList.json<{ artifacts: { id: string; sha256: string; byteSize: number }[] }>();
      const listed = new Map(artifacts.map(artifact => [artifact.id, artifact]));
      for (const row of firstMembers) expect(listed.get(row.id)).toMatchObject({ sha256: row.sha256, byteSize: row.byteSize });
      expect(listed.get(initialLogicalMember!.id)).toMatchObject({ sha256: legacyMember.sha256, byteSize: legacyMember.byteSize });
      expect(
        await db
          .select({ id: solverEvidenceArtifacts.id })
          .from(solverEvidenceArtifacts)
          .where(eq(solverEvidenceArtifacts.id, legacyContainer!.id)),
      ).toHaveLength(0);
      expect(
        await db
          .select()
          .from(solverEvidenceArchives)
          .where(eq(solverEvidenceArchives.resultAttemptId, attemptId)),
      ).toHaveLength(1);
      expect(
        await db
          .select()
          .from(simUransVerifyQueue)
          .where(eq(simUransVerifyQueue.precalcResultAttemptId, attemptId)),
      ).toHaveLength(1);
    } finally {
      registration.restore();
      vi.unstubAllGlobals();
      // Bound broker rows are deliberately immutable in runtime. This test's
      // isolated fixture cleanup bypasses only those audit triggers so it
      // cannot leak a RESTRICT owner into the shared test database.
      await sql.begin(async (tx) => {
        await tx.unsafe("SET LOCAL session_replication_role = replica");
        await tx`
          DELETE FROM sync_brokered_evidence_uploads
          WHERE id = ${uploadId}::uuid
        `;
      });
      if (canonicalResultId) {
        await db.delete(results).where(eq(results.id, canonicalResultId));
      }
      if (blobId) {
        await db
          .delete(solverEvidenceBlobs)
          .where(eq(solverEvidenceBlobs.id, blobId));
      }
      await db
        .delete(registeredRemoteSolvers)
        .where(eq(registeredRemoteSolvers.id, solverId));
    }
  }, 120_000);

  it("retains a rejected URANS timeout on its attempt without publishing it", async () => {
    const aoaDeg = 713.001;
    const promiseId = await createPromise("active", aoaDeg);
    const timeoutWarning =
      "URANS integration stopped by the wall-clock budget guard: retained 1.4 of 3 periods (budget)";
    const evidence = uransEvidencePatch("timeout-round-trip", [timeoutWarning]);

    const pushed = await postPolars(
      polarPayload([makePoint(aoaDeg, evidence)], {
        promiseId,
        bcId: undefined,
      }),
    );

    expect(pushed.statusCode).toBe(200);
    expect(pushed.json()).toMatchObject({
      fulfilledAoas: [],
      unfulfilledAoas: [aoaDeg],
    });
    const canonical = await resultAt(aoaDeg);
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, canonical!.id));
    expect(canonical).toMatchObject({
      currentResultAttemptId: null,
      qualityWarnings: null,
      fidelity: null,
      frameTrack: null,
    });
    expect(attempt.qualityWarnings).toEqual([timeoutWarning]);
    expect(attempt.evidencePayload).toMatchObject({
      quality_warnings: [timeoutWarning],
      fidelity: "urans_precalc",
      frame_track: evidence.frameTrack,
    });
    const [canonicalClassification] = await db
      .select()
      .from(resultClassifications)
      .where(eq(resultClassifications.resultId, canonical!.id));
    const [attemptClassification] = await db
      .select()
      .from(resultClassifications)
      .where(eq(resultClassifications.resultAttemptId, attempt.id));
    expect(canonicalClassification).toMatchObject({
      state: "rejected",
      resultAttemptId: null,
      reasons: expect.arrayContaining(["missing-coefficients"]),
    });
    expect(attemptClassification).toMatchObject({
      state: "rejected",
      reasons: expect.arrayContaining(["incomplete-urans-integration"]),
    });
    expect((await readPromise(promiseId)).points).toMatchObject([
      { status: "active", resultId: null },
    ]);
    expect(
      (
        await postJson(`/api/sync/v1/sweeps/${promiseId}/complete`, {
          accepted: false,
        })
      ).statusCode,
    ).toBe(409);
  });

  it("rejects malformed force history before writing solver evidence", async () => {
    const aoaDeg = 716.001;
    const promiseId = await createPromise("active", aoaDeg);
    const evidence = uransEvidencePatch("malformed-history");
    const malformed = {
      ...evidence,
      forceHistory: {
        ...evidence.forceHistory,
        t: [0, 0],
        cl: [0.4, 0.5],
        cd: [0.02],
        cm: null,
      },
    };

    const pushed = await postPolars(
      polarPayload([makePoint(aoaDeg, malformed)], {
        promiseId,
        bcId: undefined,
      }),
    );

    expect(pushed.statusCode).toBeGreaterThanOrEqual(400);
    expect(pushed.statusCode).toBeLessThan(500);
    expect(await resultAt(aoaDeg)).toBeNull();
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(
          and(
            eq(resultAttempts.airfoilId, airfoilId),
            eq(resultAttempts.simulationPresetRevisionId, revisionId),
            eq(resultAttempts.aoaDeg, aoaDeg),
          ),
        ),
    ).toHaveLength(0);
    expect((await readPromise(promiseId)).points).toMatchObject([
      { status: "active", resultId: null },
    ]);
  });

  it.each([
    ["missing", undefined, 718.001],
    ["ambiguous", "bad:source", 719.001],
  ] as const)(
    "rejects a %s direct-push source identity before writing evidence",
    async (_label, sourceInstanceId, aoaDeg) => {
      const pushed = await postPolars(
        polarPayload([makePoint(aoaDeg)], { sourceInstanceId }),
      );

      expect(pushed.statusCode).toBe(409);
      expect(await resultAt(aoaDeg)).toBeNull();
      expect(
        await db
          .select()
          .from(resultAttempts)
          .where(
            and(
              eq(resultAttempts.airfoilId, airfoilId),
              eq(resultAttempts.simulationPresetRevisionId, revisionId),
              eq(resultAttempts.aoaDeg, aoaDeg),
            ),
          ),
      ).toHaveLength(0);
    },
  );

  it("turns a force-history mismatch into a reviewable conflict without overwriting canonical evidence", async () => {
    const aoaDeg = 714.001;
    const evidence = uransEvidencePatch("force-history-conflict");
    expect(
      (await postPolars(polarPayload([makePoint(aoaDeg, evidence)])))
        .statusCode,
    ).toBe(200);
    const canonical = await resultAt(aoaDeg);
    const [beforeHistory] = await db
      .select()
      .from(forceHistory)
      .where(eq(forceHistory.resultId, canonical!.id));
    const beforeAttempts = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, canonical!.id));
    const promiseId = await createPromise("active", aoaDeg);
    const altered = {
      ...evidence,
      forceHistory: {
        ...evidence.forceHistory,
        cl: [0.4, 0.8, 0.4, 0.8, 0.4],
        clMean: 0.6,
      },
    };

    const pushed = await postPolars(
      polarPayload([makePoint(aoaDeg, altered)], {
        promiseId,
        bcId: undefined,
      }),
    );

    expect(pushed.statusCode).toBe(200);
    const body = pushed.json() as {
      conflictIds: string[];
      fulfilledAoas: number[];
      unfulfilledAoas: number[];
    };
    expect(body.conflictIds).toHaveLength(1);
    cleanupConflictIds.add(body.conflictIds[0]);
    expect(body.fulfilledAoas).toEqual([]);
    expect(body.unfulfilledAoas).toEqual([aoaDeg]);
    expect(
      await db
        .select()
        .from(forceHistory)
        .where(eq(forceHistory.resultId, canonical!.id)),
    ).toEqual([beforeHistory]);
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, canonical!.id)),
    ).toHaveLength(beforeAttempts.length);
    expect((await readPromise(promiseId)).points).toMatchObject([
      { status: "active", resultId: null },
    ]);
  });

  it("turns a same-role media checksum mismatch into a conflict without replacing stored bytes", async () => {
    const aoaDeg = 715.001;
    const evidence = uransEvidencePatch("media-conflict");
    expect(
      (await postPolars(polarPayload([makePoint(aoaDeg, evidence)])))
        .statusCode,
    ).toBe(200);
    const canonical = await resultAt(aoaDeg);
    const [beforeMedia] = await db
      .select()
      .from(resultMedia)
      .where(eq(resultMedia.resultId, canonical!.id));
    const beforeAttempts = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, canonical!.id));
    const promiseId = await createPromise("active", aoaDeg);
    const alteredBytes = bytesItem("video:media-conflict-altered", "video/mp4");
    const altered = {
      ...evidence,
      media: [{ ...evidence.media[0], ...alteredBytes }],
    };

    const pushed = await postPolars(
      polarPayload([makePoint(aoaDeg, altered)], {
        promiseId,
        bcId: undefined,
      }),
    );

    expect(pushed.statusCode).toBe(200);
    const body = pushed.json() as {
      conflictIds: string[];
      fulfilledAoas: number[];
      unfulfilledAoas: number[];
    };
    expect(body.conflictIds).toHaveLength(1);
    cleanupConflictIds.add(body.conflictIds[0]);
    expect(body.fulfilledAoas).toEqual([]);
    expect(body.unfulfilledAoas).toEqual([aoaDeg]);
    expect(
      await db
        .select()
        .from(resultMedia)
        .where(eq(resultMedia.resultId, canonical!.id)),
    ).toEqual([beforeMedia]);
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.resultId, canonical!.id)),
    ).toHaveLength(beforeAttempts.length);
    expect((await readPromise(promiseId)).points).toMatchObject([
      { status: "active", resultId: null },
    ]);
  });

  it("serializes concurrent differing evidence so one complete point wins and the other becomes a conflict", async () => {
    const aoaDeg = 717.001;
    const promiseId = await createPromise("active", aoaDeg);
    const evidenceA = uransEvidencePatch("concurrent-evidence");
    const alternateBytes = bytesItem(
      "video:concurrent-evidence-alternate",
      "video/mp4",
    );
    const evidenceB = {
      ...evidenceA,
      forceHistory: {
        ...evidenceA.forceHistory,
        cl: [0.4, 0.7, 0.4, 0.7, 0.4],
        clMean: 0.55,
      },
      media: [{ ...evidenceA.media[0], ...alternateBytes }],
    };

    const [responseA, responseB] = await Promise.all([
      postPolars(
        polarPayload([makePoint(aoaDeg, evidenceA)], {
          promiseId,
          bcId: undefined,
        }),
      ),
      postPolars(
        polarPayload([makePoint(aoaDeg, evidenceB)], {
          promiseId,
          bcId: undefined,
        }),
      ),
    ]);

    expect(responseA.statusCode).toBe(200);
    expect(responseB.statusCode).toBe(200);
    const bodies = [responseA.json(), responseB.json()] as Array<{
      conflictIds: string[];
      fulfilledAoas: number[];
      unfulfilledAoas: number[];
    }>;
    const accepted = bodies.filter((body) => body.conflictIds.length === 0);
    const conflicted = bodies.filter((body) => body.conflictIds.length === 1);
    expect(accepted).toHaveLength(1);
    expect(conflicted).toHaveLength(1);
    expect(accepted[0].fulfilledAoas).toEqual([aoaDeg]);
    expect(conflicted[0].unfulfilledAoas).toEqual([aoaDeg]);
    cleanupConflictIds.add(conflicted[0].conflictIds[0]);

    const canonical = await resultAt(aoaDeg);
    const attemptsForResult = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.resultId, canonical!.id));
    const [storedHistory] = await db
      .select()
      .from(forceHistory)
      .where(eq(forceHistory.resultId, canonical!.id));
    const [storedMedia] = await db
      .select()
      .from(resultMedia)
      .where(eq(resultMedia.resultId, canonical!.id));
    expect(attemptsForResult).toHaveLength(1);
    const aWon = storedHistory.clMean === evidenceA.forceHistory.clMean;
    expect(storedHistory.clMean).toBe(
      aWon ? evidenceA.forceHistory.clMean : evidenceB.forceHistory.clMean,
    );
    expect(storedMedia.sha256).toBe(
      aWon ? evidenceA.media[0].sha256 : evidenceB.media[0].sha256,
    );
    expect((await readPromise(promiseId)).points).toMatchObject([
      { status: "fulfilled", resultId: canonical!.id },
    ]);
    expect(
      (
        await postJson(`/api/sync/v1/sweeps/${promiseId}/complete`, {
          concurrentWinner: true,
        })
      ).statusCode,
    ).toBe(200);
  });

  it("rejects a mixed owned/foreign batch before any point, artifact, media, attempt, or field-scale write", async () => {
    const promisedAoa = 711.001;
    const untouchedPromisedAoa = 711.251;
    const unpromisedAoa = 711.501;
    const promiseId = await createPromise("active", [
      promisedAoa,
      untouchedPromisedAoa,
    ]);
    const field = `${PREFIX}-atomic-mixed-pressure`;
    const artifact = artifactItem("atomic-mixed");
    const media = mediaItem("atomic-mixed");

    const pushed = await postPolars(
      polarPayload(
        [
          makePoint(promisedAoa, {
            evidenceArtifacts: [artifact],
            media: [media],
          }),
          makePoint(unpromisedAoa),
        ],
        {
          promiseId,
          bcId: undefined,
          fieldColorScales: [
            {
              field,
              vmin: -1,
              vmax: 1,
              evidenceSignature: `${PREFIX}-atomic-mixed-signature`,
              renderProfileKey: "default:v1:zoom2",
              version: 1,
            },
          ],
        },
      ),
    );

    expect(pushed.statusCode).toBe(409);
    expect(await resultAt(promisedAoa)).toBeNull();
    expect(await resultAt(unpromisedAoa)).toBeNull();
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(
          and(
            eq(resultAttempts.airfoilId, airfoilId),
            eq(resultAttempts.simulationPresetRevisionId, revisionId),
            inArray(resultAttempts.aoaDeg, [promisedAoa, unpromisedAoa]),
          ),
        ),
    ).toHaveLength(0);
    expect(
      await db
        .select()
        .from(solverEvidenceArtifacts)
        .where(eq(solverEvidenceArtifacts.sha256, artifact.sha256)),
    ).toHaveLength(0);
    expect(
      await db
        .select()
        .from(resultMedia)
        .where(eq(resultMedia.sha256, media.sha256)),
    ).toHaveLength(0);
    expect(
      await db
        .select()
        .from(fieldColorScales)
        .where(
          and(
            eq(fieldColorScales.simulationPresetRevisionId, revisionId),
            eq(fieldColorScales.field, field),
          ),
        ),
    ).toHaveLength(0);
    expect((await readPromise(promiseId)).points).toMatchObject([
      { aoaDeg: promisedAoa, status: "active", resultId: null },
      { aoaDeg: untouchedPromisedAoa, status: "active", resultId: null },
    ]);
  });

  it("accepts late chunks for fulfilled promises but rejects cancelled promises without writing a result", async () => {
    const fulfilledPromiseId = await createPromise("fulfilled", 705.001);
    const late = await postPolars(
      polarPayload([makePoint(705.001)], {
        promiseId: fulfilledPromiseId,
        bcId: undefined,
      }),
    );
    expect(late.statusCode).toBe(200);
    expect(await resultAt(705.001)).toMatchObject({
      aoaDeg: 705.001,
      bcId: legacyBcId,
    });

    const cancelledPromiseId = await createPromise("cancelled", 706.001);
    const rejected = await postPolars(
      polarPayload([makePoint(706.001)], {
        promiseId: cancelledPromiseId,
        bcId: undefined,
      }),
    );
    expect(rejected.statusCode).toBeGreaterThanOrEqual(400);
    expect(await resultAt(706.001)).toBeNull();
  });

  it("accepts and exactly replays a production-shaped multipart polar with 3,628 uploaded evidence files", async () => {
    const aoaDeg = 720.001;
    const uploadCount = 3_628;
    const sharedBytes = Buffer.from(`${PREFIX}:multipart-3628-shared-blob`);
    const artifacts = Array.from({ length: uploadCount }, (_, index) =>
      multipartArtifact(`production_file_${index}`, sharedBytes, index),
    );
    const payload = polarPayload([
      makePoint(aoaDeg, { evidenceArtifacts: artifacts }),
    ]);
    const parts: MultipartTestPart[] = [
      multipartManifestPart(payload),
      ...Array.from({ length: uploadCount }, (_, index) =>
        multipartFilePart(`production_file_${index}`, sharedBytes),
      ),
    ];
    const before = mediaFilePaths();

    const accepted = await postMultipartPolars(parts);
    expect(accepted.statusCode).toBe(200);
    expect(accepted.json()).toMatchObject({
      imported: 1,
      attempts: 1,
      artifacts: uploadCount,
      conflictIds: [],
    });
    const canonical = await resultAt(aoaDeg);
    expect(canonical?.id).toBeTruthy();
    const stored = await db
      .select({
        id: solverEvidenceArtifacts.id,
        resultAttemptId: solverEvidenceArtifacts.resultAttemptId,
      })
      .from(solverEvidenceArtifacts)
      .where(eq(solverEvidenceArtifacts.resultId, canonical!.id));
    expect(stored).toHaveLength(uploadCount);
    expect(new Set(stored.map((row) => row.resultAttemptId)).size).toBe(1);
    const afterAccepted = mediaFilePaths();
    expect(afterAccepted.filter((path) => path.includes("/tmp/"))).toEqual([]);
    expect(afterAccepted.filter((path) => !before.includes(path))).toHaveLength(
      1,
    );

    const replayed = await postMultipartPolars(parts);
    expect(replayed.statusCode).toBe(200);
    expect(replayed.json()).toMatchObject({
      imported: 0,
      attempts: 0,
      artifacts: uploadCount,
      conflictIds: [],
    });
    expect(mediaFilePaths()).toEqual(afterAccepted);
    expect(
      await db
        .select({ id: solverEvidenceArtifacts.id })
        .from(solverEvidenceArtifacts)
        .where(eq(solverEvidenceArtifacts.resultId, canonical!.id)),
    ).toHaveLength(uploadCount);
  }, 120_000);

  it("preserves distinct URANS frame indices when two frames have identical bytes", async () => {
    const aoaDeg = 720.051;
    const frameBytes = Buffer.from(
      `${PREFIX}:identical-pressure-frame-content`,
    );
    const manifest = artifactItem("identical-frame-manifest");
    const frames = [25, 84].map((frameIndex) => ({
      kind: "frame_image",
      field: "pressure",
      role: "frame_image",
      filename: `f${String(frameIndex).padStart(4, "0")}.png`,
      mimeType: "image/png",
      uploadField: `pressure_frame_${frameIndex}`,
      sha256: sha256(frameBytes),
      byteSize: frameBytes.byteLength,
      metadata: { frameIndex },
    }));
    const payload = polarPayload([
      makePoint(aoaDeg, {
        evidenceArtifacts: [manifest, ...frames],
      }),
    ]);
    const parts: MultipartTestPart[] = [
      multipartManifestPart(payload),
      ...frames.map((frame) =>
        multipartFilePart(String(frame.uploadField), frameBytes, "image/png"),
      ),
    ];

    const accepted = await postMultipartPolars(parts);
    expect(accepted.statusCode, accepted.body).toBe(200);
    expect(accepted.json()).toMatchObject({
      imported: 1,
      attempts: 1,
      artifacts: 3,
      conflictIds: [],
    });
    const canonical = await resultAt(aoaDeg);
    const storedFrames = await db
      .select({
        storageKey: solverEvidenceArtifacts.storageKey,
        metadata: solverEvidenceArtifacts.metadata,
      })
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, canonical!.id),
          eq(solverEvidenceArtifacts.kind, "frame_image"),
          eq(solverEvidenceArtifacts.field, "pressure"),
        ),
      );
    expect(storedFrames).toHaveLength(2);
    expect(
      storedFrames
        .map((frame) => Number(frame.metadata.frameIndex))
        .sort((a, b) => a - b),
    ).toEqual([25, 84]);
    expect(new Set(storedFrames.map((frame) => frame.storageKey)).size).toBe(1);

    const replayed = await postMultipartPolars(parts);
    expect(replayed.statusCode, replayed.body).toBe(200);
    expect(replayed.json()).toMatchObject({
      imported: 0,
      attempts: 0,
      artifacts: 3,
      conflictIds: [],
    });
    expect(
      await db
        .select({ id: solverEvidenceArtifacts.id })
        .from(solverEvidenceArtifacts)
        .where(eq(solverEvidenceArtifacts.resultId, canonical!.id)),
    ).toHaveLength(3);
  });

  it("rejects changed API artifact association metadata while allowing identical bytes for another owner", async () => {
    const firstAoa = 720.101;
    const secondAoa = 720.102;
    const shared = {
      ...artifactItem("shared-api-association"),
      metadata: { immutable: "v1" },
    };
    const first = await postPolars(
      polarPayload([makePoint(firstAoa, { evidenceArtifacts: [shared] })]),
    );
    expect(first.statusCode).toBe(200);
    const firstResult = await resultAt(firstAoa);
    const [firstAssociation] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(eq(solverEvidenceArtifacts.resultId, firstResult!.id));
    expect(firstAssociation.metadata).toMatchObject({ immutable: "v1" });

    const changed = await postPolars(
      polarPayload([
        makePoint(firstAoa, {
          evidenceArtifacts: [
            { ...shared, metadata: { immutable: "changed" } },
          ],
        }),
      ]),
    );
    expect(changed.statusCode).toBe(200);
    const changedBody = changed.json() as { conflictIds: string[] };
    expect(changedBody.conflictIds).toHaveLength(1);
    cleanupConflictIds.add(changedBody.conflictIds[0]);
    expect(
      (
        await db
          .select()
          .from(solverEvidenceArtifacts)
          .where(eq(solverEvidenceArtifacts.id, firstAssociation.id))
      )[0].metadata,
    ).toMatchObject({ immutable: "v1" });

    const second = await postPolars(
      polarPayload([makePoint(secondAoa, { evidenceArtifacts: [shared] })]),
    );
    expect(second.statusCode).toBe(200);
    expect(second.json()).toMatchObject({ conflictIds: [], imported: 1 });
    const associations = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(eq(solverEvidenceArtifacts.sha256, shared.sha256));
    expect(associations).toHaveLength(2);
    expect(new Set(associations.map((row) => row.resultId))).toEqual(
      new Set([firstResult!.id, (await resultAt(secondAoa))!.id]),
    );
  });

  it("enforces manifest-first ordering, declarations, exact sizes, duplicate fields, file count, and disk reserve", async () => {
    const bytes = Buffer.from(`${PREFIX}:multipart-contract`);
    const artifact = multipartArtifact("contract_file", bytes, 0);
    const payload = polarPayload([
      makePoint(720.201, { evidenceArtifacts: [artifact] }),
    ]);

    await expectMultipartFailureCleansFiles({
      statusCode: 400,
      error: /manifest must be the first part/i,
      parts: [
        multipartFilePart("contract_file", bytes),
        multipartManifestPart(payload),
      ],
    });

    await expectMultipartFailureCleansFiles({
      statusCode: 400,
      error: /not declared by the manifest/i,
      parts: [
        multipartManifestPart(polarPayload([makePoint(720.202)])),
        multipartFilePart("undeclared_file", bytes),
      ],
    });

    await expectMultipartFailureCleansFiles({
      statusCode: 400,
      error: /repeats upload field/i,
      parts: [
        multipartManifestPart(
          polarPayload([
            makePoint(720.203, {
              evidenceArtifacts: [
                artifact,
                { ...artifact, kind: "log", field: "duplicate" },
              ],
            }),
          ]),
        ),
      ],
    });

    await expectMultipartFailureCleansFiles({
      statusCode: 400,
      error: /repeats upload field/i,
      parts: [
        multipartManifestPart(payload),
        multipartFilePart("contract_file", bytes),
        multipartFilePart("contract_file", bytes),
      ],
    });

    await expectMultipartFailureCleansFiles({
      statusCode: 400,
      error: /does not match its declared byteSize/i,
      parts: [
        multipartManifestPart(
          polarPayload([
            makePoint(720.204, {
              evidenceArtifacts: [
                { ...artifact, byteSize: bytes.byteLength + 1 },
              ],
            }),
          ]),
        ),
        multipartFilePart("contract_file", bytes),
      ],
    });

    await expectMultipartFailureCleansFiles({
      statusCode: 400,
      error: /missing multipart upload field/i,
      parts: [multipartManifestPart(payload)],
    });

    const zeroSha = "0".repeat(64);
    const tooMany = Array.from({ length: 8_193 }, (_, index) => ({
      kind: index === 0 ? "manifest" : "log",
      role: "raw",
      uploadField: `f${index}`,
      mimeType: "application/json",
      sha256: zeroSha,
      byteSize: 0,
    }));
    await expectMultipartFailureCleansFiles({
      statusCode: 400,
      error: /more than 8192 artifact\/media items/i,
      parts: [
        multipartManifestPart(
          polarPayload([makePoint(720.205, { evidenceArtifacts: tooMany })]),
        ),
      ],
    });

    expect(() =>
      assertMultipartDiskReserveAvailableBytes(
        new Map([["declared", bytes.byteLength]]),
        0n,
      ),
    ).toThrow(/insufficient free disk.*safety reserve/i);
  }, 120_000);

  it("rejects multipart uploads over the cumulative decoded-byte quota and removes every staged file", async () => {
    const aoaDeg = 721.001;
    const first = Buffer.alloc(
      Math.floor(TEST_MULTIPART_UPLOAD_LIMIT_BYTES / 2) + 1,
      0x61,
    );
    const second = Buffer.alloc(
      Math.floor(TEST_MULTIPART_UPLOAD_LIMIT_BYTES / 2) + 1,
      0x62,
    );
    const artifacts = [
      multipartArtifact("quota_first", first, 0),
      multipartArtifact("quota_second", second, 1),
    ];
    await expectMultipartFailureCleansFiles({
      aoaDeg,
      statusCode: 413,
      error: /upload|quota|bytes|large/i,
      parts: [
        multipartManifestPart(
          polarPayload([makePoint(aoaDeg, { evidenceArtifacts: artifacts })]),
        ),
        multipartFilePart("quota_first", first),
        multipartFilePart("quota_second", second),
      ],
    });
  });

  it("caps the multipart manifest before accepting any uploaded file", async () => {
    const aoaDeg = 722.001;
    const staged = Buffer.from(`${PREFIX}:manifest-cap-staged-file`);
    const artifact = multipartArtifact("manifest_cap_staged", staged, 0);
    const oversized = polarPayload(
      [makePoint(aoaDeg, { evidenceArtifacts: [artifact] })],
      { padding: "x".repeat(TEST_MULTIPART_MANIFEST_LIMIT_BYTES) },
    );
    await expectMultipartFailureCleansFiles({
      aoaDeg,
      statusCode: 413,
      error: /manifest|field|large|limit/i,
      parts: [
        multipartManifestPart(oversized),
        multipartFilePart("manifest_cap_staged", staged),
      ],
    });
  });

  it("removes uploaded files when multipart parsing or manifest schema validation fails", async () => {
    const parseBytes = Buffer.from(`${PREFIX}:multipart-parse-failure`);
    await expectMultipartFailureCleansFiles({
      parts: [
        multipartManifestPart("{not valid json"),
        multipartFilePart("parse_failure_file", parseBytes),
      ],
    });

    const schemaBytes = Buffer.from(`${PREFIX}:multipart-schema-failure`);
    await expectMultipartFailureCleansFiles({
      statusCode: 400,
      parts: [
        multipartManifestPart(
          polarPayload([], { sourceInstanceId: `${PREFIX}-source` }),
        ),
        multipartFilePart("schema_failure_file", schemaBytes),
      ],
    });
  });

  it("removes uploaded evidence when its data-type permission rejects the parsed request", async () => {
    const aoaDeg = 723.001;
    const bytes = Buffer.from(`${PREFIX}:multipart-permission-failure`);
    const artifact = multipartArtifact("permission_failure_file", bytes, 0);
    await db
      .update(syncApiPermissions)
      .set({ canPush: false, updatedAt: new Date() })
      .where(eq(syncApiPermissions.dataType, "evidence_artifacts"));
    try {
      await expectMultipartFailureCleansFiles({
        aoaDeg,
        statusCode: 403,
        error: /push disabled for evidence_artifacts/i,
        parts: [
          multipartManifestPart(
            polarPayload([
              makePoint(aoaDeg, { evidenceArtifacts: [artifact] }),
            ]),
          ),
          multipartFilePart("permission_failure_file", bytes),
        ],
      });
    } finally {
      await db
        .update(syncApiPermissions)
        .set({ canPush: true, updatedAt: new Date() })
        .where(eq(syncApiPermissions.dataType, "evidence_artifacts"));
    }
  });

  it("removes uploaded media when exact-attempt evidence binding rejects it", async () => {
    const aoaDeg = 724.001;
    const bytes = Buffer.from(`${PREFIX}:multipart-unbound-media`);
    const media = {
      kind: "image",
      field: "pressure_unbound_multipart",
      role: "instantaneous",
      width: 2,
      height: 2,
      mimeType: "image/png",
      uploadField: "unbound_media_file",
      sha256: sha256(bytes),
      byteSize: bytes.byteLength,
    };
    await expectMultipartFailureCleansFiles({
      aoaDeg,
      statusCode: 409,
      error: /lacks an exact-attempt manifest/i,
      unreferencedSha256: sha256(bytes),
      parts: [
        multipartManifestPart(
          polarPayload([
            makePoint(aoaDeg, { evidenceArtifacts: [], media: [media] }),
          ]),
        ),
        multipartFilePart("unbound_media_file", bytes, "image/png"),
      ],
    });
  });

  it("removes uploaded evidence when canonical import resolves to a conflict", async () => {
    const aoaDeg = 725.001;
    const initial = await postPolars(polarPayload([makePoint(aoaDeg)]));
    expect(initial.statusCode).toBe(200);
    const bytes = Buffer.from(`${PREFIX}:multipart-import-conflict`);
    const artifact = multipartArtifact("import_conflict_file", bytes, 0);
    const before = mediaFilePaths();
    const conflicted = await postMultipartPolars([
      multipartManifestPart(
        polarPayload([
          makePoint(aoaDeg, {
            cl: 9.99,
            evidenceArtifacts: [artifact],
          }),
        ]),
      ),
      multipartFilePart("import_conflict_file", bytes),
    ]);
    expect(conflicted.statusCode).toBe(200);
    const body = conflicted.json() as {
      imported: number;
      conflictIds: string[];
    };
    expect(body.imported).toBe(0);
    expect(body.conflictIds).toHaveLength(1);
    cleanupConflictIds.add(body.conflictIds[0]);
    expect(mediaFilePaths()).toEqual(before);
    expect(
      await db
        .select({ id: solverEvidenceArtifacts.id })
        .from(solverEvidenceArtifacts)
        .where(eq(solverEvidenceArtifacts.sha256, sha256(bytes))),
    ).toHaveLength(0);
  });

  it("cleans staged legacy JSON/base64 bytes after invalid evidence and after a conflict", async () => {
    const invalidAoa = 726.001;
    const invalid = artifactItem("legacy-json-invalid");
    const beforeInvalid = mediaFilePaths();
    const rejected = await postPolars(
      polarPayload([
        makePoint(invalidAoa, {
          evidenceArtifacts: [{ ...invalid, sha256: "0".repeat(64) }],
        }),
      ]),
    );
    expect(rejected.statusCode).toBeGreaterThanOrEqual(400);
    expect(await resultAt(invalidAoa)).toBeNull();
    expect(mediaFilePaths()).toEqual(beforeInvalid);

    const conflictAoa = 726.101;
    expect(
      (await postPolars(polarPayload([makePoint(conflictAoa)]))).statusCode,
    ).toBe(200);
    const beforeConflict = mediaFilePaths();
    const conflictArtifact = artifactItem("legacy-json-conflict");
    const conflicted = await postPolars(
      polarPayload([
        makePoint(conflictAoa, {
          cl: 9.123,
          evidenceArtifacts: [conflictArtifact],
        }),
      ]),
    );
    expect(conflicted.statusCode).toBe(200);
    const body = conflicted.json() as { conflictIds: string[] };
    expect(body.conflictIds).toHaveLength(1);
    cleanupConflictIds.add(body.conflictIds[0]);
    expect(mediaFilePaths()).toEqual(beforeConflict);
    expect(
      await db
        .select()
        .from(solverEvidenceArtifacts)
        .where(eq(solverEvidenceArtifacts.sha256, conflictArtifact.sha256)),
    ).toHaveLength(0);
  });

  it("fails closed on low statfs reserve before staging legacy JSON/base64 evidence", async () => {
    const aoaDeg = 726.201;
    const artifact = artifactItem("legacy-json-low-disk");
    const before = mediaFilePaths();
    statfsControl.paths = [];
    statfsControl.availableBytes = 0n;
    let response: Awaited<ReturnType<typeof postPolars>>;
    try {
      response = await postPolars(
        polarPayload([makePoint(aoaDeg, { evidenceArtifacts: [artifact] })]),
      );
    } finally {
      statfsControl.availableBytes = null;
    }

    expect(response.statusCode).toBe(507);
    expect(response.json()).toMatchObject({
      error: expect.stringMatching(/insufficient free disk.*safety reserve/i),
    });
    expect(mediaFilePaths()).toEqual(before);
    expect(statfsControl.paths).toEqual([join(MEDIA_DIR, "sync-imports")]);
    expect(await resultAt(aoaDeg)).toBeNull();
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(
          and(
            eq(resultAttempts.airfoilId, airfoilId),
            eq(resultAttempts.simulationPresetRevisionId, revisionId),
            eq(resultAttempts.aoaDeg, aoaDeg),
          ),
        ),
    ).toHaveLength(0);
    expect(
      await db
        .select()
        .from(solverEvidenceArtifacts)
        .where(eq(solverEvidenceArtifacts.sha256, artifact.sha256)),
    ).toHaveLength(0);
  });
});
