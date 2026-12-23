import {
  acquireResultEvidenceLock,
  analysisContentHash,
  airfoils,
  boundaryProfiles,
  boundaryConditions,
  blockFinalUransVerificationAfterMediaRepair,
  categories,
  claimNextResultMediaRepair,
  completeSatisfiedResultMediaRepair,
  createClient,
  discoverMissingResultMediaRepairs,
  deferClaimedResultMediaRepairForStorage,
  failClaimedResultMediaRepair,
  fieldColorScales,
  forceHistory,
  flowConditions,
  healExpiredResultMediaRepairClaims,
  invalidateSatisfiedResultMediaRepair,
  mediums,
  renewResultMediaRepairClaim,
  RESULT_MEDIA_LOCAL_BYTES_UNAVAILABLE_MARKER,
  RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR,
  RESULT_MEDIA_REPAIR_STORAGE_RETRY_MS,
  SelectedResultMediaRepairContentionError,
  RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF,
  resultClassifications,
  resultAttempts,
  resultFieldExtents,
  resultMedia,
  resultMediaBlobs,
  resultMediaRepairs,
  resultMediaRecoveryReceipts,
  resultMediaStorageBindings,
  resultMediaStorageUploads,
  resultReviewVerdicts,
  referenceGeometryProfiles,
  registeredRemoteSolvers,
  results,
  schedulingProfiles,
  simulationPresets,
  simulationPresetRevisions,
  simCampaignAirfoils,
  simCampaignConditions,
  simCampaignPlanRevisions,
  simCampaignPoints,
  simCampaigns,
  simJobs,
  simPrecalcObligationAttempts,
  simPrecalcObligations,
  simSolverIncidents,
  simUransVerifyQueue,
  meshProfiles,
  outputProfiles,
  polarCompatibilityFitSets,
  polarFitSets,
  solverProfiles,
  solverRuntimeBuilds,
  solverEvidenceArtifacts,
  solverEvidenceArchives,
  solverEvidenceArtifactMembers,
  solverEvidenceBlobs,
  sweepDefinitions,
  syncBrokeredEvidenceUploads,
  syncRemoteResultDeliveries,
  syncSweepPromisePoints,
  syncSweepPromises,
  type DB,
  type LegacyResultMediaPhysicalRecoveryTarget,
  type ResultMediaRepairDiscoveryCursor,
  type RecentlyIngestedResultMediaRepairCursor,
  type ReclaimedRansScaleRepairTarget,
  refreshPolarCacheForRevision,
  progressiveRecipes,
  requeueLegacyResultMediaRenderTimeouts,
  requeueLegacyResultMediaPhysicalContext,
  requeueReclaimedRansScaleRepairs,
  requeueSelectedResultMediaRepairs,
  resumeLegacySelectedResultMediaRepair,
  completeSelectedResultMediaRepair,
  claimSelectedResultMediaRepair,
  failSelectedResultMediaRepair,
  resultMediaSelectedRecoveryGrants,
  satisfyPrecalcObligationFromAcceptedResult,
  satisfiedResultMediaRepairs,
  withEvidenceArtifactWriteLocks,
  withResultMediaRepairTransaction,
} from "@aerodb/db";
import { ensureSimulationPresetRevision, type SimulationSetupSnapshot } from "@aerodb/db/simulation-setup";
import { classifyPolarEvidence, PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import { readPolarAttemptEvidenceForConsumerProof } from "@aerodb/db/polar-cache";
import { createAnalysisTarget } from "@aerodb/db/analysis-target";
import { progressiveUnsteadyRecipe } from "@aerodb/db/progressive-cfd-numerical-recovery";
import { sealProgressiveRemoteExecution } from "@aerodb/db/progressive-remote-execution";
import { storeProgressiveRemoteReport } from "@aerodb/db/progressive-remote-reports";
import { progressiveReportedPointSources } from "@aerodb/db/progressive-remote-report";
import { projectSignedProgressivePoint } from "@aerodb/db/progressive-remote-point-projection";
import { readProgressiveEvidenceCustodyReceipt } from "@aerodb/db/progressive-evidence-custody";
import { createVerifiedRestartArchiveFixture, VERIFIED_RESTART_ARCHIVE_MEMBERS } from "@aerodb/db/test-fixtures";
import { withRepairedPreciseMediaFixture } from "../../../packages/db/test/progressive-publication-recovery-fixture";
import { FIRST_COMPLETION_RETRY_ADMITTED } from "../../../packages/db/src/progressive-completion-retry";
import {
  ALL_IMAGE_FIELDS,
  OPENCFD_2606_ENGINE,
  OPENCFD_2606_NUMERICS2_ENGINE,
  FAST_WAKE_MESHER_V1,
  FAST_WAKE_POOL,
  type PolarRequest,
  type JobResult,
  type EngineExecutionStopProof,
  type EngineClient,
  type EngineCallOptions,
  type FieldExtentsRequest,
  type FieldExtentsResponse,
  type ImageFieldName,
  type RemoteEvidencePointerPayload,
  type RenderDefaultMediaRequest,
  type RenderDefaultMediaResponse,
  type VerifyRemoteEvidenceManifestRequest,
  type VerifyRemoteEvidenceManifestResponse,
} from "@aerodb/engine-client";
import { and, eq, inArray, sql as querySql } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { createHash, randomUUID } from "node:crypto";
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createRequire } from "node:module";
import { Readable } from "node:stream";
import { CRC32C, Storage } from "@google-cloud/storage";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { withPreparedProgressiveRemoteRetention } from "@aerodb/db/progressive-remote-retention";
import { verifyProgressiveRemoteExecution } from "@aerodb/db/progressive-remote-execution";
import { recordProgressiveRemoteEvidenceReceipt } from "@aerodb/db/progressive-remote-evidence-receipts";
import { FIRST_WAKE_POLICY } from "@aerodb/db/progressive-first-wake";
import { OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID } from "@aerodb/db/solver-implementations";
import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { readProgressiveReportArchiveText, verifyProgressiveReportArchive } from "@aerodb/db/progressive-report-archive";
import { archiveProgressiveReportBatch } from "../src/progressive-report-archive-service";
import { afterAll, afterEach, beforeAll, describe, expect, it, onTestFinished, vi } from "vitest";
import { classifyRetainedProgressiveEvidence, type RetainedProgressiveClassificationCursor } from "../src/progressive-service";

import {
  discoverRecentlyIngestedResultMediaRepairs,
  finalizeSatisfiedResultMediaRepairs,
  repairNextResultMediaClaim,
  repairSelectedResultMediaRepairs,
  resultMediaRepairTick,
} from "../src/media-repair";
import { publishRepairedResultAttempt, repairDefaultMediaForStoredResult, verifyStoredDefaultMediaForResult } from "../src/ingest";
import { buildPolarRequest } from "../src/build-request";
import { bindResultMediaObject, processResultMediaLocalReclaims,
  type ResultMediaObjectInput, type StoredResultMediaObject, type ResultMediaObjectStore } from "../src/media-object-store";
import * as mediaObjectStorage from "../src/media-object-store";
import * as rejectedMediaCallback from "@aerodb/db/rejected-media-callback";
import { settleRejectedMedia } from "../src/settle-rejected-media";
import { manifestMemberSetSha256, parseEvidenceManifest } from "../src/evidence-manifest";
import {
  recoverUnselectedAttemptMedia,
  type UnselectedAttemptMediaTarget,
} from "../src/unselected-attempt-media-recovery";
import * as unselectedAttemptMediaRecovery from "../src/unselected-attempt-media-recovery";
import { discoverRetainedFailedFastMedia, RETAINED_FAILED_FAST_MEDIA_PREFIX,
  type RetainedFailedFastMediaCursor } from "../src/retained-failed-fast-media";

// Keep the real public route and database reader on the same rollback
// connection as each recovery journey. No result or attempt response is mocked.
const publicConnection = vi.hoisted(() => ({ db: null as unknown }));
vi.mock("../../api/src/db", async original => ({
  ...await original<typeof import("../../api/src/db")>(),
  get db() { return publicConnection.db; }, get syncDb() { return publicConnection.db; },
}));

// These journeys perform real archive, classification and publication queries.
// Keep a finite per-case/hook budget without racing the default five seconds
// when the governed PostgreSQL instance is under load.
vi.setConfig({ testTimeout: 120_000, hookTimeout: 120_000 });
afterEach(() => { vi.restoreAllMocks(); });

const { db, sql } = createClient({ max: 4 });
const PREFIX = `media-repair-${process.pid}-${Date.now().toString(36)}`;
const MEDIA_ROOT = resolve("/tmp", PREFIX);
const previousMediaDir = process.env.MEDIA_DIR;
process.env.MEDIA_DIR = MEDIA_ROOT;
const here = dirname(fileURLToPath(import.meta.url));
const frameTrack = JSON.parse(
  readFileSync(resolve(here, "fixtures/frame-track-contract.json"), "utf8"),
) as Record<string, unknown>;

let bcId = "";
let revisionId = "";
let solverImplementationId = "";
let presetId = "";
let referenceGeometryId = "";
let flowId = "";
const setupIds = {
  medium: "",
  boundary: "",
  mesh: "",
  solver: "",
  scheduling: "",
  output: "",
  sweep: "",
};
const airfoilIds: string[] = [];
const categoryIds: string[] = [];
const campaignIds: string[] = [];
const evidenceBlobIds: string[] = [];
const mediaBlobIds: string[] = [];
let nativeSteadyRuntime: Promise<string> | undefined;
const nativeSteadyRuntimeIds: string[]=[];
let firstWakeMediaSetup: Promise<Awaited<ReturnType<typeof createFirstWakeMediaSetup>>> | undefined;
const firstWakeMediaProfiles={presets:[] as string[],meshes:[] as string[],flow:"",geometry:"",solver:""};

interface Fixture {
  airfoilId: string;
  resultId: string;
  resultAttemptId: string;
  manifestSha: string;
  engineJobId: string;
  caseSlug: string;
}

interface BlockedPrecalcFixture extends Fixture {
  jobId: string;
  resultAttemptId: string;
  obligationId: string;
}

async function createAirfoil(label: string, connection: DB = db): Promise<string> {
  const [category] = await connection
    .insert(categories)
    .values({
      slug: `${PREFIX}-${label}-cat`,
      name: `${PREFIX} ${label}`,
      path: `${PREFIX}-${label}-cat`,
      depth: 0,
    })
    .returning();
  if (connection === db) categoryIds.push(category.id);
  const [airfoil] = await connection
    .insert(airfoils)
    .values({
      slug: `${PREFIX}-${label}`,
      name: `${PREFIX} ${label}`,
      categoryId: category.id,
      points: [
        { x: 1, y: 0 },
        { x: 0.5, y: 0.08 },
        { x: 0, y: 0 },
        { x: 0.5, y: -0.04 },
        { x: 1, y: 0 },
      ],
      isSymmetric: false,
    })
    .returning();
  if (connection === db) airfoilIds.push(airfoil.id);
  return airfoil.id;
}

async function createSolvedResult(
  label: string,
  opts: {
    airfoilId?: string;
    resultId?: string;
    aoa?: number;
    cl?: number;
    unsteady?: boolean;
    fidelity?: "rans" | "urans_precalc" | "urans_full";
    regime?: "rans" | "urans";
    simJobId?: string;
    engineJobId?: string;
    ransHoldCertificate?: unknown;
    classify?: boolean;
    connection?: DB;
    revisionId?: string;
    restartArchive?: boolean;
    implementationId?: string;
    physical?: {chord:number;speed:number;reynolds:number;mach:number};
  } = {},
): Promise<Fixture> {
  const connection = opts.connection ?? db;
  const fixtureRevisionId = opts.revisionId ?? revisionId;
  const fixtureImplementationId=opts.implementationId??solverImplementationId;
  const airfoilId = opts.airfoilId ?? (await createAirfoil(label, connection));
  const aoa = opts.aoa ?? 6;
  const unsteady = opts.unsteady ?? true;
  const fidelity = opts.fidelity ?? "urans_precalc";
  const regime = opts.regime ?? (unsteady ? "urans" : "rans");
  const engineJobId = opts.engineJobId ?? `${PREFIX}-${label}-job`;
  const caseSlug = `${label}-case`;
  const manifestSha = createHash("sha256")
    .update(`${PREFIX}:${label}:manifest`)
    .digest("hex");
  const [result] = await connection
    .insert(results)
    .values({
      id: opts.resultId,
      airfoilId,
      bcId,
      simulationPresetRevisionId: fixtureRevisionId,
      aoaDeg: aoa,
      status: "done",
      source: "solved",
      regime,
      fidelity,
      reynolds: opts.physical?.reynolds??250_000,
      speed: opts.physical?.speed??25,
      chord: opts.physical?.chord??0.15,
      mach: opts.physical?.mach??0.07,
      cl: opts.cl ?? 0.81,
      cd: 0.041,
      cm: -0.032,
      clCd: opts.cl === undefined ? 19.75 : opts.cl / 0.041,
      clStd: unsteady ? 0.02 : null,
      cdStd: unsteady ? 0.002 : null,
      cmStd: unsteady ? 0.001 : null,
      stalled: unsteady,
      unsteady,
      converged: true,
      strouhal: unsteady ? 0.17 : null,
      frameTrack: unsteady ? frameTrack : null,
      engineJobId,
      engineCaseSlug: caseSlug,
      methodKey: fidelity === "rans" ? "openfoam.rans" : "openfoam.urans",
      solverImplementationId:fixtureImplementationId,
      simJobId: opts.simJobId ?? null,
      solvedAt: new Date(),
    })
    .returning();
  const force = unsteady
    ? {
        t: [0, 0.1, 0.2, 0.3],
        cl: [0.79, 0.83, 0.8, 0.82],
        cd: [0.04, 0.042, 0.041, 0.041],
        cm: [-0.03, -0.033, -0.031, -0.032],
      }
    : null;
  const [attempt] = await connection
    .insert(resultAttempts)
    .values({
      resultId: result.id,
      airfoilId,
      bcId,
      simulationPresetRevisionId: fixtureRevisionId,
      aoaDeg: aoa,
      simJobId: opts.simJobId ?? null,
      engineJobId,
      engineCaseSlug: caseSlug,
      methodKey: fidelity === "rans" ? "openfoam.rans" : "openfoam.urans",
      solverImplementationId:fixtureImplementationId,
      status: "done",
      source: "solved",
      regime,
      validForPolar: true,
      cl: opts.cl ?? 0.81,
      cd: 0.041,
      cm: -0.032,
      clCd: opts.cl === undefined ? 19.75 : opts.cl / 0.041,
      clStd: unsteady ? 0.02 : null,
      cdStd: unsteady ? 0.002 : null,
      cmStd: unsteady ? 0.001 : null,
      stalled: unsteady,
      unsteady,
      converged: true,
      strouhal: unsteady ? 0.17 : null,
      evidencePayload: {
        fidelity,
        frame_track: unsteady ? frameTrack : null,
        force_history: force,
        ...("ransHoldCertificate" in opts ? { rans_hold_certificate: opts.ransHoldCertificate } : {}),
      },
      solvedAt: new Date(),
    })
    .returning({ id: resultAttempts.id });
  await connection.insert(solverEvidenceArtifacts).values({
    resultId: result.id,
    resultAttemptId: attempt.id,
    airfoilId,
    simJobId: opts.simJobId ?? null,
    engineJobId,
    engineCaseSlug: caseSlug,
    methodKey: fidelity === "rans" ? "openfoam.rans" : "openfoam.urans",
    solverImplementationId:fixtureImplementationId,
    aoaDeg: aoa,
    kind: "manifest",
    storageKey: `${PREFIX}/${label}/manifest.json`,
    mimeType: "application/json",
    sha256: manifestSha,
    byteSize: 512,
    metadata: { evidenceBase: `evidence/${label}` },
  });
  if (fidelity === "urans_precalc" && opts.restartArchive !== false) {
    const archive = await createVerifiedRestartArchiveFixture(connection, {
      resultId: result.id,
      resultAttemptId: attempt.id,
    });
    evidenceBlobIds.push(archive.blobId);
  }
  if (unsteady) {
    await connection.insert(forceHistory).values({
      resultId: result.id,
      resultAttemptId: attempt.id,
      ...force!,
    });
  }
  // Classify the exact attempt before deciding whether it can own the public
  // pointer. Missing transient media must remain rejected/unselected until the
  // exact-attempt repair finishes and reclassification accepts it.
  if (opts.classify !== false) await refreshPolarCacheForRevision(connection, airfoilId, fixtureRevisionId);
  const [classification] = await connection
    .select({ state: resultClassifications.state })
    .from(resultClassifications)
    .where(eq(resultClassifications.resultAttemptId, attempt.id));
  if (
    classification?.state === "accepted" ||
    classification?.state === "needs_urans"
  ) {
    await connection
      .update(results)
      .set({ currentResultAttemptId: attempt.id })
      .where(eq(results.id, result.id));
  }
  return {
    airfoilId,
    resultId: result.id,
    resultAttemptId: attempt.id,
    manifestSha,
    engineJobId,
    caseSlug,
  };
}

async function selectAlternateAcceptedMediaAttempt(connection: DB, fixture: Fixture) {
  const [raw] = await connection
    .select()
    .from(resultAttempts)
    .where(eq(resultAttempts.id, fixture.resultAttemptId));
  const id = randomUUID();
  const oldJobId = randomUUID();
  const [originalJob] = await connection
    .select()
    .from(simJobs)
    .where(eq(simJobs.id, raw.simJobId!));
  await connection.insert(simJobs).values({
    ...originalJob,
    id: oldJobId,
    engineJobId: oldJobId,
    requestPayload: {},
    parentJobId: null,
  });
  await connection.insert(resultAttempts).values({
    ...raw,
    id,
    engineJobId: oldJobId,
    simJobId: oldJobId,
    createdAt: new Date(raw.createdAt.getTime() - 60_000),
  });
  const [manifest] = await connection
    .select()
    .from(solverEvidenceArtifacts)
    .where(and(
      eq(solverEvidenceArtifacts.resultAttemptId, fixture.resultAttemptId),
      eq(solverEvidenceArtifacts.kind, "manifest"),
    ));
  await connection.insert(solverEvidenceArtifacts).values({
    ...manifest,
    id: randomUUID(),
    resultAttemptId: id,
    simJobId: oldJobId,
    engineJobId: oldJobId,
  });
  const media = await connection
    .select()
    .from(resultMedia)
    .where(eq(resultMedia.resultAttemptId, fixture.resultAttemptId));
  expect(media.length).toBeGreaterThan(0);
  for (const row of media) {
    // Media paths are globally unique even for byte-identical generations.
    // Copy actual bytes under the original job's fixture cleanup root.
    const storageKey = `${row.storageKey}.alternate-${id}`;
    const bytes = readFileSync(resolve(MEDIA_ROOT, row.storageKey));
    expect(bytes.byteLength).toBe(row.byteSize);
    expect(createHash("sha256").update(bytes).digest("hex")).toBe(row.sha256);
    writeFileSync(resolve(MEDIA_ROOT, storageKey), bytes);
    await connection.insert(resultMedia).values({
      ...row,
      id: randomUUID(),
      resultAttemptId: id,
      storageKey,
    });
  }
  await connection.update(results).set({
    status: "done",
    source: "solved",
    currentResultAttemptId: id,
    simJobId: oldJobId,
    engineJobId: oldJobId,
    engineCaseSlug: raw.engineCaseSlug,
  }).where(eq(results.id, fixture.resultId));
  await refreshPolarCacheForRevision(connection, fixture.airfoilId, raw.simulationPresetRevisionId!);
  expect((await connection.select().from(resultClassifications)
    .where(eq(resultClassifications.resultAttemptId, id)))[0].state).toBe("accepted");
  expect((await connection.select().from(results)
    .where(eq(results.id, fixture.resultId)))[0].currentResultAttemptId).toBe(id);
  return id;
}

let nativeSteadySchemeBytes: Promise<Buffer> | undefined;
function nativeSteadySchemeFixture(): Promise<Buffer> {
  return nativeSteadySchemeBytes??= (async()=>{
    if(!process.env.DEVCOORDINATOR_RUN_ID)throw new Error('Native input fixture requires governed tests');
    const command=promisify(execFile);
    const common=await command('git',['rev-parse','--path-format=absolute','--git-common-dir']);
    const python=process.env.XFOILFOAM_PYTHON??resolve(common.stdout.trim(),'..','.venv/bin/python');
    const generated=await command(python,['-IB',resolve(here,'native-steady-scheme-fixture.py')],
      {encoding:'buffer',timeout:30_000,maxBuffer:16384});
    const raw=generated.stdout;
    expect(raw.length).toBe(1386);
    expect(createHash('sha256').update(raw).digest('hex')).toBe('134ada53a61513d991946f7e548e1de8c8bf82e8ec3a14bea0367d39737b145e');
    return raw;
  })();
}

async function createImportedManifestArchive(
  fixture: Fixture,
  scenario = "valid",
  options: {
    connection?: DB;
    steadyScheme?: Buffer;
    prepareSource?: (context: {
      manifest: typeof solverEvidenceArtifacts.$inferSelect;
      blob: typeof solverEvidenceBlobs.$inferSelect;
    }) => Promise<Record<string, unknown>>;
  } = {},
) {
  const connection = options.connection ?? db;
  const [manifest] = await connection
    .select()
    .from(solverEvidenceArtifacts)
    .where(
      and(
        eq(solverEvidenceArtifacts.resultAttemptId, fixture.resultAttemptId),
        eq(solverEvidenceArtifacts.kind, "manifest"),
      ),
    );
  const evidenceBase = `evidence/imported-${fixture.resultAttemptId}`;
  await connection
    .update(solverEvidenceArtifacts)
    .set({
      storageKey: `sync-imports/${manifest.sha256}.json`,
      metadata:
        scenario === "conflicting-base"
          ? { evidenceBase: "different/evidence" }
          : scenario === "invalid-base"
            ? { evidenceBase: null }
            : { sourceInstanceId: "exact-import-source" },
    })
    .where(eq(solverEvidenceArtifacts.id, manifest.id));
  const storedSha = createHash("sha256")
    .update(fixture.resultAttemptId)
    .digest("hex");
  const storageKey = `solver-evidence/v1/sha256/${storedSha.slice(0, 2)}/${storedSha}.tar.zst`;
  const metadata: Record<string, unknown> = {
    evidenceBase: scenario === "unsafe-base" ? "../evidence" : evidenceBase,
    manifestSha256: scenario === "wrong-sha" ? "f".repeat(64) : manifest.sha256,
    manifestByteSize:
      scenario === "wrong-size" ? "513" : String(manifest.byteSize),
  };
  if (scenario === "missing-identity") delete metadata.manifestSha256;
  const { id: manifestId, ...owner } = manifest;
  const [blob] = await connection
    .insert(solverEvidenceBlobs)
    .values({
      backend: "gcs",
      bucket: "exact-import-test",
      objectKey: storageKey,
      generation: String(
        BigInt(`0x${randomUUID().replaceAll("-", "").slice(0, 12)}`) + 1n,
      ),
      compression: "zstd",
      mimeType: "application/zstd",
      sha256: storedSha,
      byteSize: 4096,
      crc32c: "AAAAAA==",
      uncompressedTarSha256: "d".repeat(64),
      uncompressedTarByteSize: 8192,
      verifiedAt: new Date(),
      metadata: {
        fixture: "verified-imported-archive",
        archiveFormat: "tar+zstd",
        zstdLevel: 10,
      },
    })
    .returning();
  evidenceBlobIds.push(blob.id);
  // Authenticated provenance must be complete before the source is inserted
  // and linked. An archived artifact cannot be enriched afterwards.
  const provenance = await options.prepareSource?.({ manifest, blob });
  const [source] = await connection
    .insert(solverEvidenceArtifacts)
    .values({
      ...owner,
      kind: scenario === "wrong-kind" ? "dictionary" : "engine_bundle",
      engineCaseSlug:
        scenario === "wrong-owner" ? "different-case" : manifest.engineCaseSlug,
      storageKey,
      mimeType: "application/zstd",
      sha256: storedSha,
      byteSize: 4096,
      metadata: { ...metadata, ...provenance },
    })
    .returning();
  const archiveId = randomUUID();
  if (scenario !== "missing-archive") {
    await connection.insert(solverEvidenceArchives).values({
      id: archiveId,
      resultId: fixture.resultId,
      resultAttemptId: fixture.resultAttemptId,
      sourceArtifactId: source.id,
      blobId: blob.id,
    });
    const members = await connection
      .insert(solverEvidenceArtifacts)
      .values(
        VERIFIED_RESTART_ARCHIVE_MEMBERS.map((path, index) => ({
          ...owner,
          kind: "time_directory" as const,
          storageKey: `${PREFIX}/imported/${fixture.resultAttemptId}/${path}`,
          mimeType: "application/octet-stream",
          sha256: (index % 16).toString(16).repeat(64),
          byteSize: 64,
          metadata: {},
        })),
      )
      .returning();
    await connection.insert(solverEvidenceArtifactMembers).values([
      ...(scenario === "missing-member"
        ? []
        : [
            {
              archiveId,
              artifactId: manifestId,
              memberPath:
                scenario === "wrong-member"
                  ? "different_manifest.json"
                  : "evidence_manifest.json",
            },
          ]),
      ...members.map((member, index) => ({
        archiveId,
        artifactId: member.id,
        memberPath: VERIFIED_RESTART_ARCHIVE_MEMBERS[index],
      })),
    ]);
    if(options.steadyScheme) {
      const bytes=options.steadyScheme;
      const storageKey=`${PREFIX}/native-inputs/${fixture.resultAttemptId}/fvSchemes`;
      mkdirSync(dirname(resolve(MEDIA_ROOT,storageKey)),{recursive:true});writeFileSync(resolve(MEDIA_ROOT,storageKey),bytes);
      const [dictionary]=await connection.insert(solverEvidenceArtifacts).values({...owner,kind:'dictionary',role:'dictionary',
        storageKey,mimeType:'text/plain',sha256:createHash('sha256').update(bytes).digest('hex'),byteSize:bytes.length,metadata:{}}).returning();
      await connection.insert(solverEvidenceArtifactMembers).values({archiveId,artifactId:dictionary.id,memberPath:'openfoam/system/fvSchemes'});
    }
  }
  return { archiveId, sourceId: source.id, manifestId, evidenceBase };
}

async function createBlockedPrecalcFixture(
  label: string,
): Promise<BlockedPrecalcFixture> {
  const airfoilId = await createAirfoil(label);
  const aoaDeg = 6;
  const [obligation] = await db
    .insert(simPrecalcObligations)
    .values({
      airfoilId,
      revisionId,
      aoaDeg,
      state: "blocked",
      attemptCount: 1,
      maxAttempts: 2,
      lastOutcome: "rejected_exhausted",
      lastError: "missing-urans-video",
      completedAt: new Date(),
    })
    .returning();
  const engineJobId = `${PREFIX}-${label}-job`;
  const [job] = await db
    .insert(simJobs)
    .values({
      airfoilId,
      bcIds: [bcId],
      simulationPresetRevisionId: revisionId,
      campaignId: null,
      referenceChordM: 0.15,
      wave: 2,
      status: "done",
      engineJobId,
      methodKey: "openfoam.urans",
      solverImplementationId,
      totalCases: 1,
      completedCases: 1,
      ingestedAt: new Date(),
      finishedAt: new Date(),
      requestPayload: {
        aoas: [aoaDeg],
        uransFidelity: "precalc",
        precalcObligationIds: [obligation.id],
      },
    })
    .returning();
  const fixture = await createSolvedResult(label, {
    airfoilId,
    aoa: aoaDeg,
    simJobId: job.id,
  });
  const attempt = { id: fixture.resultAttemptId };
  await refreshPolarCacheForRevision(db, airfoilId, revisionId);
  const [attemptClassification] = await db
    .select({ state: resultClassifications.state })
    .from(resultClassifications)
    .where(eq(resultClassifications.resultAttemptId, attempt.id));
  if (attemptClassification?.state !== "rejected") {
    throw new Error(
      `blocked PRECALC fixture must begin rejected, got ${attemptClassification?.state ?? "none"}`,
    );
  }
  await db
    .update(simPrecalcObligations)
    .set({
      sourceResultId: fixture.resultId,
      sourceResultAttemptId: attempt.id,
      latestSimJobId: job.id,
    })
    .where(eq(simPrecalcObligations.id, obligation.id));
  await db.insert(simPrecalcObligationAttempts).values({
    obligationId: obligation.id,
    simJobId: job.id,
    attemptNumber: 1,
    state: "rejected",
    outcome: "rejected_exhausted",
    resultAttemptId: attempt.id,
    error: "missing-urans-video",
    completedAt: new Date(),
  });
  return {
    ...fixture,
    jobId: job.id,
    resultAttemptId: attempt.id,
    obligationId: obligation.id,
  };
}

async function createNoSheddingBlockedPrecalcFixture(
  label: string,
): Promise<BlockedPrecalcFixture> {
  const airfoilId = await createAirfoil(label);
  const aoaDeg = 6;
  const engineJobId = `${PREFIX}-${label}-job`;
  const [job] = await db
    .insert(simJobs)
    .values({
      airfoilId,
      bcIds: [bcId],
      simulationPresetRevisionId: revisionId,
      campaignId: null,
      referenceChordM: 0.15,
      wave: 2,
      status: "done",
      engineJobId,
      methodKey: "openfoam.urans",
      solverImplementationId,
      totalCases: 1,
      completedCases: 1,
      ingestedAt: new Date(),
      finishedAt: new Date(),
      requestPayload: {
        aoas: [aoaDeg],
        uransFidelity: "precalc",
      },
    })
    .returning();
  const fixture = await createSolvedResult(label, {
    airfoilId,
    aoa: aoaDeg,
    unsteady: false,
    simJobId: job.id,
  });
  // createSolvedResult promotes the exact attempt after its first refresh;
  // refresh once more so the canonical result classification sees that newly
  // selected no-shedding PRECALC generation.
  await refreshPolarCacheForRevision(db, airfoilId, revisionId);
  const [classification] = await db
    .select({ state: resultClassifications.state })
    .from(resultClassifications)
    .where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId));
  if (classification?.state !== "accepted") {
    throw new Error(
      `no-shedding PRECALC fixture must begin accepted, got ${classification?.state ?? "none"}`,
    );
  }
  const [obligation] = await db
    .insert(simPrecalcObligations)
    .values({
      airfoilId,
      revisionId,
      aoaDeg,
      state: "blocked",
      attemptCount: 2,
      maxAttempts: 2,
      latestSimJobId: job.id,
      sourceResultId: fixture.resultId,
      sourceResultAttemptId: fixture.resultAttemptId,
      lastOutcome: "rejected_exhausted",
      lastError: "stale classification from before no-shedding PRECALC support",
      completedAt: new Date(),
    })
    .returning();
  await db.insert(simPrecalcObligationAttempts).values({
    obligationId: obligation.id,
    simJobId: job.id,
    attemptNumber: 2,
    state: "rejected",
    outcome: "rejected_exhausted",
    resultAttemptId: fixture.resultAttemptId,
    error: "stale classification from before no-shedding PRECALC support",
    completedAt: new Date(),
  });
  return {
    ...fixture,
    jobId: job.id,
    obligationId: obligation.id,
  };
}

function completeMediaResponse(
  jobId: string,
  request: RenderDefaultMediaRequest,
): RenderDefaultMediaResponse {
  const fields = request.fields ?? [];
  const item = (
    field: ImageFieldName,
    kind: "image" | "video",
    role: "instantaneous" | "mean",
  ) => {
    const path = `scaled/${request.case_slug}/${field}-${role}.${kind === "video" ? "mp4" : "png"}`;
    const bytes = Buffer.from(`${jobId}:${path}:real-rendered-bytes`, "utf8");
    const full = resolve(MEDIA_ROOT, "jobs", jobId, path);
    mkdirSync(dirname(full), { recursive: true });
    writeFileSync(full, bytes);
    return {
      kind,
      field,
      role,
      path,
      url: `/jobs/${jobId}/files/${path}`,
      mime_type: kind === "video" ? "video/mp4" : "image/png",
      sha256: createHash("sha256").update(bytes).digest("hex"),
      byte_size: bytes.byteLength,
    };
  };
  return {
    images: fields.map((field) => item(field, "image", "instantaneous")),
    mean_images: request.unsteady
      ? fields.map((field) => item(field, "image", "mean"))
      : [],
    videos: request.unsteady
      ? fields.map((field) => item(field, "video", "instantaneous"))
      : [],
    scale_version: request.scale_version ?? 1,
    render_profile_key: request.render_profile_key ?? "default:v1:zoom2",
  };
}

function engineWith(
  opts: {
    extents?: (
      jobId: string,
      request: FieldExtentsRequest,
      callOptions?: EngineCallOptions,
    ) => Promise<FieldExtentsResponse>;
    render?: (
      jobId: string,
      request: RenderDefaultMediaRequest,
      callOptions?: EngineCallOptions,
    ) => Promise<RenderDefaultMediaResponse>;
  } = {},
): EngineClient {
  return {
    baseUrl: "http://engine.test",
    computeFieldExtents: opts.extents
      ? (
          jobId: string,
          request: FieldExtentsRequest,
          callOptions?: EngineCallOptions,
        ) => opts.extents!(jobId, request, callOptions)
      : async () => ({
          fields: {
            velocity_magnitude: { min: 0, max: 44, finite_count: 500 },
            pressure: { min: -3, max: 2, finite_count: 500 },
          },
          window_start: 1,
          window_end: 2,
        }),
    renderDefaultMedia: opts.render
      ? (
          jobId: string,
          request: RenderDefaultMediaRequest,
          callOptions?: EngineCallOptions,
        ) => opts.render!(jobId, request, callOptions)
      : async (jobId: string, request: RenderDefaultMediaRequest) =>
          completeMediaResponse(jobId, request),
  } as unknown as EngineClient;
}

/** Use the real binding/reclaim transactions with deterministic object-service
 * receipts. Network transport is covered separately by media-object-store.test. */
function storedMediaObject(input: Pick<ResultMediaObjectInput, "localPath" | "mimeType" | "sha256" | "byteSize">): StoredResultMediaObject {
  const bytes = readFileSync(input.localPath);
  expect(createHash("sha256").update(bytes).digest("hex")).toBe(input.sha256);
  expect(bytes.byteLength).toBe(input.byteSize);
  return { backend: "gcs", bucket: "scale-repair-test", objectKey: `media/sha256/${input.sha256}`,
    generation: String(BigInt(`0x${input.sha256.slice(0, 12)}`) + 1n), sha256: input.sha256,
    byteSize: input.byteSize, mimeType: input.mimeType, crc32c: "AAAAAA==", verifiedAt: new Date() };
}

async function pinReclaimedScaleRepair(connection: DB, fixture: Fixture): Promise<ReclaimedRansScaleRepairTarget> {
  const [owner] = await connection.execute(querySql`
    SELECT repair.id AS "repairId",repair."updatedAt"::text AS "blockedAt",repair.evidence_signature AS "evidenceSignature",
      raw.simulation_preset_revision_id AS "revisionId",archive.id AS "archiveId",archive.blob_id AS "archiveBlobId",
      blob.generation AS "archiveGeneration"
    FROM result_media_repairs repair JOIN result_attempts raw ON raw.id=repair.result_attempt_id
    JOIN solver_evidence_archives archive ON archive.result_attempt_id=raw.id AND archive.state='current'
    JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id WHERE repair.result_id=${fixture.resultId}::uuid
  `);
  const rows = await connection.execute(querySql`
    SELECT media.id AS "mediaId",media.color_scale_id AS "colorScaleId",active.id AS "activeColorScaleId",
      media.color_scale_version AS "colorScaleVersion",media.scale_vmin AS "scaleVmin",media.scale_vmax AS "scaleVmax",media.scale_policy AS "scalePolicy",
      active.version AS "activeColorScaleVersion",active.vmin AS "activeVmin",active.vmax AS "activeVmax",active.scale_policy AS "activePolicy",
      binding.blob_id AS "blobId",blob.generation,media.storage_key AS "storageKey",media.sha256,
      media.byte_size AS "byteSize",binding.reclaimed_at::text AS "reclaimedAt"
    FROM result_media media JOIN result_field_extents extent ON extent.result_attempt_id=media.result_attempt_id AND extent.field=media.field
      AND extent.render_profile_key=media.render_profile_key
    JOIN field_color_scales active ON active.airfoil_id=extent.airfoil_id AND active.simulation_preset_revision_id=extent.simulation_preset_revision_id
      AND active.field=extent.field AND active.render_profile_key=extent.render_profile_key AND active.active
    JOIN result_media_storage_bindings binding ON binding.result_media_id=media.id
    JOIN result_media_blobs blob ON blob.id=binding.blob_id
    WHERE media.result_attempt_id=${fixture.resultAttemptId}::uuid AND media.color_scale_id<>active.id ORDER BY media.id
  `);
  return { resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId, ...owner,
    staleMedia: rows.map(row => ({ ...row, byteSize: Number(row.byteSize), reclaimedAt: row.reclaimedAt ?? owner.blockedAt })),
  } as unknown as ReclaimedRansScaleRepairTarget;
}

function pinnedScaleRepair(targets: ReclaimedRansScaleRepairTarget[]) {
  return { targets, expectedCount: targets.length, expectedSignature: analysisContentHash({
    version: 1, kind: "reclaimed-rans-scale-repair", targets, expectedCount: targets.length,
  }) };
}

function scopedMediaObjectStore(initial:ResultMediaObjectStore|null) {
  const configured=vi.spyOn(mediaObjectStorage,'configuredResultMediaObjectStore').mockReturnValue(initial);
  let active=true;
  const restore=()=>{
    if (!active) return;
    active=false;
    configured.mockRestore();
  };
  // This also runs when Vitest times out a still-pending fixture. Its later
  // finally must not restore a new test's spy or install another stale mock.
  onTestFinished(restore);
  return {restore,setStore:(store:ResultMediaObjectStore|null)=>{
    if (!active) throw new Error('media object-store fixture has already finished');
    configured.mockReturnValue(store);
  }};
}

// Pool transactions use separate connections; this rollback fixture has one.
// Parallel media registration must not open sibling savepoints together: one
// refused write would roll back the later siblings' savepoints as well. Keep
// every real transaction/fence, but queue siblings independently at each level
// so nested transactions can finish without waiting on their own parent.
function serializeRollbackSavepoints(connection:DB):DB {
  let settled=Promise.resolve();
  return new Proxy(connection,{get(target,property){
    if (property==='transaction') return <T>(run:(tx:DB)=>Promise<T>,config?:Parameters<DB['transaction']>[1]):Promise<T>=>{
      const pending=settled.then(()=>target.transaction(rawTx=>run(serializeRollbackSavepoints(rawTx as unknown as DB)),config));
      // Only the queue tail recovers; callers still receive the real rejection.
      settled=pending.then(()=>undefined,()=>undefined);
      return pending;
    };
    const value=Reflect.get(target,property,target);
    return typeof value==='function' && property!=='constructor'?value.bind(target):value;
  }});
}

// Recovery receipts cannot be deleted, so selected journeys must roll back.
// Their outer transaction already owns admission. Inject only that query's
// typed contention here; a separate test exercises the real PostgreSQL lock.
function selectedMediaAdmissionFaults(connection:DB, beforeAdmission:()=>void):DB {
  const dialect=new PgDialect();
  return new Proxy(connection,{get(target,property){
    if (property==='transaction') return <T>(run:(tx:DB)=>Promise<T>,config?:Parameters<DB['transaction']>[1]):Promise<T>=>
      target.transaction(rawTx=>run(selectedMediaAdmissionFaults(rawTx as unknown as DB,beforeAdmission)),config);
    if (property==='execute') return (query:Parameters<DB['execute']>[0])=>{
      const text=typeof query==='string'?query:dialect.sqlToQuery(query.getSQL()).sql;
      if (text.includes('progressive-cfd-admission') && text.includes('advisory_xact_lock')) beforeAdmission();
      return target.execute(query);
    };
    const value=Reflect.get(target,property,target);
    return typeof value==='function' && property!=='constructor'?value.bind(target):value;
  }});
}

async function expectSelectedMediaBytes(connection:DB,fixture:Fixture,unsteady:boolean) {
  const media=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId));
  const scales=await connection.select().from(fieldColorScales).where(and(eq(fieldColorScales.airfoilId,fixture.airfoilId),
    eq(fieldColorScales.simulationPresetRevisionId,revisionId),eq(fieldColorScales.active,true)));
  const roles=unsteady?['image:instantaneous','image:mean','video:instantaneous']:['image:instantaneous'];
  expect(media).toHaveLength(ALL_IMAGE_FIELDS.length*roles.length);
  for (const field of ALL_IMAGE_FIELDS) for (const role of roles) {
    const matching=media.filter(row=>row.field===field && `${row.kind}:${row.role}`===role);
    expect(matching,`${field} ${role}`).toHaveLength(1);
    const [row]=matching;
    expect(row).toMatchObject({resultId:fixture.resultId,resultAttemptId:fixture.resultAttemptId,
      evidenceSha256:fixture.manifestSha,renderProfileKey:'default:v1:zoom2',colorScaleId:scales.find(scale=>scale.field===field)?.id});
    const bytes=readFileSync(resolve(MEDIA_ROOT,row.storageKey));
    expect(bytes.byteLength,row.storageKey).toBe(row.byteSize);
    expect(createHash('sha256').update(bytes).digest('hex'),row.storageKey).toBe(row.sha256);
  }
}

/** Extend the real stored-media journey. Synthetic solver evidence stays in
 * one rollback transaction; render responses create actual checksummed files. */
async function withSelectedMediaRecovery(label:string, unsteady:boolean,
  verify:(connection:DB,fixture:Fixture,engine:EngineClient,setStore:(store:ResultMediaObjectStore|null)=>void)=>Promise<void>) {
  const restore=new Error(`rollback selected media ${label}`);
  const configured=scopedMediaObjectStore(null);
  try {
    await db.transaction(async rawTx=>{
      const connection=serializeRollbackSavepoints(rawTx as unknown as DB);
      const fixture=await createSolvedResult(`selected-${label}`,{connection,unsteady,
        // A selected operator correction owns settled evidence. PRECALC media
        // publication can still enqueue FULL verification and is not settled.
        fidelity:unsteady?'urans_full':'rans',
        ...(!unsteady?{ransHoldCertificate:steadyRecoveryHold()}:{})});
      await createVerifiedRestartArchiveFixture(connection,{resultId:fixture.resultId,resultAttemptId:fixture.resultAttemptId});
      const engine=engineWith({extents:async()=>({fields:Object.fromEntries(ALL_IMAGE_FIELDS.map(field=>[
        field,{min:field==='pressure'?-3:0,max:field==='velocity_magnitude'?44:2,finite_count:500},
      ])),window_start:1,window_end:2})});
      expect(await resultMediaRepairTick(connection,engine,{resultId:fixture.resultId})).toMatchObject({finalized:1});
      expect((await connection.select().from(results).where(eq(results.id,fixture.resultId)))[0])
        .toMatchObject({currentResultAttemptId:fixture.resultAttemptId,status:'done',source:'solved',
          regime:unsteady?'urans':'rans',unsteady});
      expect((await connection.select().from(resultAttempts).where(eq(resultAttempts.id,fixture.resultAttemptId)))[0])
        .toMatchObject({resultId:fixture.resultId,status:'done',source:'solved',regime:unsteady?'urans':'rans',unsteady});
      const [quality]=await connection.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId,fixture.resultAttemptId));
      expect(quality).toMatchObject({state:'accepted',regime:unsteady?'urans':'rans'});
      expect(await connection.select().from(simUransVerifyQueue).where(and(eq(simUransVerifyQueue.airfoilId,fixture.airfoilId),
        eq(simUransVerifyQueue.revisionId,revisionId),inArray(simUransVerifyQueue.state,['pending','running'])))).toEqual([]);
      await verify(connection,fixture,engine,configured.setStore);
      throw restore;
    });
    throw new Error("Selected media fixture committed instead of rolling back");
  } catch (error) {
    // Swallow only the intentional rollback. Keep the actual assertion or
    // database error, including its original stack and comparison.
    if (error !== restore) throw error;
  } finally {configured.restore();}
}

async function selectedMediaScientificState(connection:DB, fixture:Fixture) {
  const rows=await connection.select().from(results).where(eq(results.id,fixture.resultId));
  const attempts=await connection.select().from(resultAttempts).where(eq(resultAttempts.resultId,fixture.resultId)).orderBy(resultAttempts.id);
  const classifications=await connection.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId,fixture.resultAttemptId));
  const reviews=await connection.select().from(resultReviewVerdicts).where(eq(resultReviewVerdicts.resultId,fixture.resultId)).orderBy(resultReviewVerdicts.id);
  const [work]=await connection.execute(querySql`SELECT
    (SELECT jsonb_agg(to_jsonb(point) ORDER BY point.campaign_id,point.condition_id,point.airfoil_id,point.aoa_deg)
      FROM sim_campaign_points point WHERE point.result_id=${fixture.resultId}::uuid) AS points,
    (SELECT jsonb_agg(to_jsonb(unit) ORDER BY unit.id) FROM progressive_cfd_units unit JOIN progressive_cfd_attempts source ON source.unit_id=unit.id
      JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=source.token WHERE evidence.result_attempt_id=${fixture.resultAttemptId}::uuid) AS units,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM sim_urans_verify_queue item WHERE item.precalc_result_id=${fixture.resultId}::uuid) AS verification,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM result_canonical_selections item WHERE item.result_id=${fixture.resultId}::uuid) AS selections,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM result_interpretations item WHERE item.result_id=${fixture.resultId}::uuid) AS interpretations`);
  return {rows,attempts,classifications,reviews,work};
}

async function blockSelectedMediaRecovery(connection:DB,fixture:Fixture,error=`media-repair result ${fixture.resultId} has no valid reference chord`) {
  await connection.update(results).set({chord:null,speed:null}).where(eq(results.id,fixture.resultId));
  const [repair]=await connection.update(resultMediaRepairs).set({state:'blocked',attemptCount:3,maxAttempts:3,
    lastError:error,claimToken:null,claimedAt:null,claimExpiresAt:null,completedAt:null,downstreamFinalizedAt:null,
    createdAt:new Date(Date.parse(RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF)-2000),
    updatedAt:new Date(Date.parse(RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF)-1000)})
    .where(eq(resultMediaRepairs.resultId,fixture.resultId)).returning();
  return {repair,targets:[{resultId:fixture.resultId,resultAttemptId:fixture.resultAttemptId,expectedError:error}]};
}

function steadyRecoveryHold(cl = 0.81) {
  const channel = (mean: number) => ({ mean, min_value: mean, max_value: mean, peak_to_peak: 0, relative_spread: 0 });
  return { reducer_version: "rans-hold-v1", sample_count: 200, required_sample_count: 200,
    start_iteration: 801, end_iteration: 1000, relative_tolerance: 0.002, absolute_floor: 1e-3,
    certified: true, cl: channel(cl), cd: channel(0.041), cm: channel(-0.032) };
}

function nativeSteadyRuntimeId() {
  nativeSteadyRuntime??=(async()=>{
    const [runtime]=await db.insert(solverRuntimeBuilds).values({solverImplementationId,
      buildId:'media-recovery-fixture',provenanceKey:analysisContentHash({fixture:PREFIX,kind:'native-steady-input'}),
      applicationSourceSha256:'a'.repeat(64),metadata:{fixtureOnly:true}}).returning();
    nativeSteadyRuntimeIds.push(runtime.id);return runtime.id;
  })();
  return nativeSteadyRuntime;
}

async function withUnclassifiedSteadyRecovery(
  label: string,
  verify: (connection: DB, context: {
    fixtures: Fixture[]; jobId: string; revisionId: string;
    scope: Parameters<Parameters<typeof withRepairedPreciseMediaFixture>[2]>[1];
  }) => Promise<void>,
  holds: unknown[] = [steadyRecoveryHold()],
  startAoa = 1,
) {
  const runtimeId = await nativeSteadyRuntimeId();
  const airfoilId = await createAirfoil(`steady-${label}`);
  const jobId = randomUUID();
  await db.insert(simJobs).values({ id: jobId, airfoilId, bcIds: [bcId], simulationPresetRevisionId: revisionId,
    referenceChordM: 0.15, status: "done", engineJobId: jobId, ingestedAt: new Date() });
  const fixtures: Fixture[] = [];
  for (const [ordinal, hold] of holds.entries()) {
    const fixture = await createSolvedResult(`steady-${label}-${ordinal}`, { airfoilId, aoa: ordinal + startAoa,
      cl: 0.81 + ordinal * 0.12, fidelity: "rans", unsteady: false, regime: "rans",
      simJobId: jobId, engineJobId: jobId, ransHoldCertificate: hold, classify: false });
    await db.update(results).set({ status: "pending", source: "queued", simJobId: null,
      engineJobId: null, engineCaseSlug: null, currentResultAttemptId: null, chord: null, speed: null })
      .where(eq(results.id, fixture.resultId));
    fixtures.push(fixture);
    await db.update(resultAttempts).set({solverRuntimeBuildId:runtimeId}).where(eq(resultAttempts.id,fixture.resultAttemptId));
    await db.update(solverEvidenceArtifacts).set({solverRuntimeBuildId:runtimeId}).where(eq(solverEvidenceArtifacts.resultAttemptId,fixture.resultAttemptId));
  }
  await db.update(simJobs).set({solverImplementationId,solverRuntimeBuildId:runtimeId}).where(eq(simJobs.id,jobId));
  await withRepairedPreciseMediaFixture(db, fixtures.map(f => f.resultAttemptId), async (connection, scope) => {
    const [raw] = await connection.select({ revisionId: resultAttempts.simulationPresetRevisionId })
      .from(resultAttempts).where(eq(resultAttempts.id, fixtures[0].resultAttemptId));
    const [signed] = await connection.execute(querySql`SELECT dispatch.solver_id,dispatch.promise_id,dispatch.envelope,
      dispatch.content_signature AS assignment_signature,report.content_signature AS report_signature,job.request_payload
      FROM progressive_remote_dispatches dispatch JOIN sim_jobs job ON job.id=dispatch.sim_job_id
      JOIN progressive_remote_reports report ON report.sim_job_id=job.id AND report.sequence=1
      WHERE job.id=${jobId}::uuid`);
    expect(signed.report_signature, "The report and its assignment have independent identities").not.toBe(signed.assignment_signature);
    const envelope = verifyProgressiveRemoteExecution(signed.envelope, { executionId: jobId,
      solverId: String(signed.solver_id), promiseId: String(signed.promise_id), contentSignature: String(signed.assignment_signature) });
    const request = signed.request_payload as { progressive: unknown; engineRequest: unknown };
    expect(request.progressive).toEqual(envelope.scope);
    expect(request.engineRequest).toEqual(envelope.request);
    await verify(connection, { fixtures, jobId, revisionId: raw.revisionId!, scope });
  }, {
    steady: true,
    steadyMomentumScheme: "linearUpwind",
    prepareSteadyArchive: async (connection, delivery) => {
      const fixture = fixtures.find(f => f.resultAttemptId === delivery.resultAttemptId);
      if (!fixture) throw new Error("Steady archive must belong to this media fixture");
      const pointId = randomUUID(), uploadId = randomUUID();
      const promised = await connection.execute(querySql`INSERT INTO sync_sweep_promise_points
        (id,promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
        SELECT ${pointId}::uuid,${delivery.promiseId}::uuid,airfoil_id,simulation_preset_revision_id,aoa_deg,'fulfilled'
        FROM result_attempts WHERE id=${delivery.resultAttemptId}::uuid RETURNING id`);
      expect(promised).toHaveLength(1);
      const archive = await createImportedManifestArchive(fixture, "valid", {
        connection,
        steadyScheme: await nativeSteadySchemeFixture(),
        prepareSource: async ({ manifest, blob }) => {
          // The signed receipt already exists. Use the exact retained-source
          // admission path for a fulfilled lease, with every database guard on.
          await connection.execute(querySql`INSERT INTO sync_brokered_evidence_uploads
            (id,idempotency_key,promise_id,promise_point_id,solver_id,source_instance_id,remote_result_id,remote_result_attempt_id,
              aoa_deg,engine_job_id,engine_case_slug,bucket,object_key,generation,stored_sha256,stored_byte_size,
              tar_sha256,tar_byte_size,manifest_sha256,manifest_byte_size,zstd_level,bundled_file_count,crc32c,
              state,verified_at)
            VALUES(${uploadId}::uuid,${randomUUID()}::uuid,${delivery.promiseId}::uuid,${pointId}::uuid,
              ${delivery.solverId}::uuid,${delivery.sourceInstanceId},${delivery.remoteResultId}::uuid,
              ${delivery.remoteResultAttemptId}::uuid,${delivery.aoaDeg},${delivery.engineJobId},${delivery.engineCaseSlug},
              ${blob.bucket},${blob.objectKey},${blob.generation},${blob.sha256},${blob.byteSize},
              ${blob.uncompressedTarSha256},${blob.uncompressedTarByteSize},${manifest.sha256},${manifest.byteSize},
              10,${VERIFIED_RESTART_ARCHIVE_MEMBERS.length+1},${blob.crc32c},'verified',clock_timestamp())`);
          return {
            remoteEvidenceUploadId: uploadId,
            storageBackend: "gcs",
            bucket: blob.bucket,
            objectKey: blob.objectKey,
            generation: blob.generation,
            crc32c: blob.crc32c,
            tarSha256: blob.uncompressedTarSha256,
            tarByteSize: String(blob.uncompressedTarByteSize),
            manifestSha256: manifest.sha256,
            manifestByteSize: String(manifest.byteSize),
          };
        },
      });
      const bound = await connection.execute(querySql`UPDATE sync_brokered_evidence_uploads
        SET state='bound',bound_at=clock_timestamp(),canonical_result_id=${fixture.resultId}::uuid,
          canonical_result_attempt_id=${fixture.resultAttemptId}::uuid,canonical_artifact_id=${archive.sourceId}::uuid
        WHERE id=${uploadId}::uuid AND state='verified' RETURNING id`);
      expect(bound).toHaveLength(1);
      expect(await readProgressiveEvidenceCustodyReceipt(connection,delivery,uploadId)).not.toBeNull();
    },
  });
}

async function steadyRecoveryPublicApi(connection: DB) {
  publicConnection.db = connection;
  // Resolve Fastify from its owning API workspace; sweeper has no direct
  // Fastify dependency and the captured workspace preserves that boundary.
  const requireApi = createRequire(resolve(here, "../../api/package.json"));
  const app: Awaited<ReturnType<typeof import("../../api/src/server").buildServer>> = requireApi("fastify")({ logger: false });
  const { registerRoutes } = await import("../../api/src/routes");
  await registerRoutes(app);
  await app.ready();
  return app;
}

async function expectSteadyRecoveryPublicResult(connection: DB, fixture: Fixture) {
  const [cell] = await connection.select().from(results).where(eq(results.id, fixture.resultId));
  expect(cell).toMatchObject({ status: "done", source: "solved", currentResultAttemptId: fixture.resultAttemptId,
    simJobId: fixture.engineJobId, regime: "rans", fidelity: "rans" });
  const [airfoil] = await connection.select({ slug: airfoils.slug }).from(airfoils).where(eq(airfoils.id, fixture.airfoilId));
  const app = await steadyRecoveryPublicApi(connection);
  try {
    const response = await app.inject({ method: "GET", url: `/api/airfoils/${airfoil.slug}/sim?resultId=${fixture.resultId}` });
    expect(response.statusCode, response.body).toBe(200);
    expect(response.json()).toMatchObject({ resultId: fixture.resultId, status: "solved", fidelity: "rans" });
    expect(response.json().availableFields).toContain("pressure");
    const [manifest] = await connection.select({ id: solverEvidenceArtifacts.id }).from(solverEvidenceArtifacts)
      .where(and(eq(solverEvidenceArtifacts.resultAttemptId, fixture.resultAttemptId), eq(solverEvidenceArtifacts.kind, "manifest")));
    expect(response.json().evidenceArtifacts.some((artifact: { id: string }) => artifact.id === manifest.id)).toBe(true);
  } finally { await app.close(); }
}

async function steadyRecoverySnapshot(connection: DB, jobId: string, generationId: string) {
  const histories = await connection.execute(querySql`SELECT to_jsonb(attempt) AS attempt FROM progressive_cfd_attempts attempt
    WHERE attempt.sim_job_id=${jobId}::uuid ORDER BY attempt.token`);
  const budget = await connection.execute(querySql`SELECT unit.id,unit.attempts,unit.active_seconds,unit.active_budget_seconds,unit.recipe
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    WHERE work.generation_id=${generationId}::uuid ORDER BY unit.id`);
  const source = await connection.execute(querySql`SELECT to_jsonb(job) AS job,to_jsonb(dispatch) AS dispatch
    FROM sim_jobs job JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=job.id WHERE job.id=${jobId}::uuid`);
  const raw = await connection.select().from(resultAttempts).where(eq(resultAttempts.simJobId, jobId)).orderBy(resultAttempts.id);
  const archives = await connection.execute(querySql`SELECT to_jsonb(archive) AS archive,to_jsonb(blob) AS blob
    FROM solver_evidence_archives archive JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id
    JOIN result_attempts raw ON raw.id=archive.result_attempt_id WHERE raw.sim_job_id=${jobId}::uuid ORDER BY archive.id`);
  const artifacts = await connection.execute(querySql`SELECT to_jsonb(artifact) AS artifact FROM solver_evidence_artifacts artifact
    JOIN result_attempts raw ON raw.id=artifact.result_attempt_id WHERE raw.sim_job_id=${jobId}::uuid ORDER BY artifact.id`);
  const uploads = await connection.execute(querySql`SELECT to_jsonb(upload) AS upload FROM sync_brokered_evidence_uploads upload
    WHERE upload.engine_job_id=${jobId} ORDER BY upload.id`);
  const originalText = await connection.execute(querySql`SELECT id,evidence_payload::text AS original FROM result_attempts
    WHERE sim_job_id=${jobId}::uuid ORDER BY id`);
  return { histories, budget, source, raw, archives, artifacts, uploads, originalText };
}

// This fixture keeps every synthetic solver row and immutable authorization in
// one rollback transaction. It uses real stored media and signed remote FULL
// custody through the same scientific and media projections as publication.
async function withOriginalSweepFullMedia(
  remotePrecalc: boolean,
  verify: (
    connection: DB,
    context: {
      full: Fixture;
      precalc: Fixture;
      trigger: Fixture;
      campaignId: string;
      generationId: string;
      epochId: string;
      unitId: string;
      token: string;
      precalcToken: string;
      baseToken: string;
      firstPlanId: string;
      fullPlanId: string;
      baseJobId: string;
      precalcJobId: string;
      fullJobId: string;
      sourceRevisionId: string;
      fullRevisionId: string;
      precalcRevisionId: string;
    },
  ) => Promise<void>,
) {
  const jobs = [randomUUID(), randomUUID(), randomUUID()];
  const previousPublicConnection = publicConnection.db;
  const restore = new Error("Restore exact original-sweep FULL media fixture");
  try {
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      // Repeated refusal groups use the same label. Keep catalog rows inside
      // the same rollback boundary, including when setup or an assertion fails.
      const airfoilId = await createAirfoil(
        `original-sweep-${remotePrecalc}`,
        connection,
      );
      const [source] = await connection
        .select()
        .from(simulationPresetRevisions)
        .where(eq(simulationPresetRevisions.id, revisionId));
      const [sourcePreset] = await connection
        .select()
        .from(simulationPresets)
        .where(eq(simulationPresets.id, source.presetId));
      const [airfoil] = await connection
        .select()
        .from(airfoils)
        .where(eq(airfoils.id, airfoilId));
      const revisions = [];
      for (const [label, family] of [
        ["base", "simpleFoam"],
        ["precalc", "pimpleFoam"],
        ["full", "pimpleFoam"],
      ] as const) {
        const [preset] = await connection
          .insert(simulationPresets)
          .values({
            ...sourcePreset,
            id: randomUUID(),
            slug: `${PREFIX}-${randomUUID()}-${label}`,
            name: `Original-sweep ${label}`,
          })
          .returning();
        const snapshot = structuredClone(
          source.snapshot,
        ) as unknown as SimulationSetupSnapshot;
        snapshot.preset = {
          ...snapshot.preset,
          id: preset.id,
          slug: preset.slug,
          name: preset.name,
        };
        snapshot.solver.flowSolverFamily = family;
        const [revision] = await connection
          .insert(simulationPresetRevisions)
          .values({
            ...source,
            id: randomUUID(),
            presetId: preset.id,
            revisionNumber: 1,
            signatureHash: analysisContentHash(snapshot),
            physicsHash: null,
            isCanonicalPhysics: false,
            isCanonicalMethod: false,
            methodCompatibilityHash: null,
            methodCompatibilityHashVersion: null,
            snapshot: snapshot as unknown as Record<string, unknown>,
          })
          .returning();
        revisions.push({ revision, snapshot });
      }
      const numeric = (value: object) =>
        Object.fromEntries(
          Object.entries(value).filter(
            ([key]) =>
              ![
                "id",
                "slug",
                "name",
                "flowSolverFamily",
                "timeCoordinate",
                "turbulentPrandtl",
                "compressibleFarfieldBoundary",
              ].includes(key),
          ),
        );
      const baseRecipe = {
        mesh: numeric(revisions[0].snapshot.mesh),
        solver: numeric(revisions[0].snapshot.solver),
        selection: {
          solver: "simpleFoam",
          reason: "low_mach_with_sonic_margin",
        },
      };
      const preliminaryRecipe = {
        ...progressiveUnsteadyRecipe(baseRecipe, "hard_solver")!,
        uransFidelity: "precalc",
      };
      const fullRecipe = { ...preliminaryRecipe, uransFidelity: "full" };
      const recipes = [baseRecipe, preliminaryRecipe, fullRecipe];
      const [epoch] = await connection.execute(
        querySql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
      );
      const campaignId = randomUUID(),
        planRevisionId = randomUUID(),
        generationId = randomUUID(),
        workId = randomUUID();
      const target = createAnalysisTarget({
        airfoilId,
        points: airfoil.points!,
        snapshot: revisions[0].snapshot,
        material: {
          ...revisions[0].snapshot.material!,
          speedOfSound: revisions[0].snapshot.material!.speedOfSound ?? null,
        },
        transition: { model: "fully_turbulent", nCrit: 9, upper: 0, lower: 0 },
        branch: "increasing",
      });
      await connection.execute(querySql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,status)
        VALUES(${campaignId}::uuid,${campaignId},'Original-sweep media proof',${campaignId},'active')`);
      await connection.execute(querySql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
        VALUES(${planRevisionId}::uuid,${campaignId}::uuid,1,'initial','{}','{}')`);
      await connection.execute(
        querySql`UPDATE sim_campaigns SET current_plan_revision_id=${planRevisionId}::uuid WHERE id=${campaignId}::uuid`,
      );
      await connection.execute(querySql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,stage,status)
        VALUES(${generationId}::uuid,${epoch.id}::uuid,${campaignId}::uuid,${planRevisionId}::uuid,${generationId},${"a".repeat(64)},3,'active')`);
      await connection.execute(querySql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical)
        VALUES(${target.signature},${airfoilId}::uuid,${JSON.stringify(target.physical)}::jsonb)`);
      await connection.execute(querySql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
        VALUES(${generationId}::uuid,${target.signature},${revisionId}::uuid,ARRAY[-2,0]::double precision[],${JSON.stringify({ precise: baseRecipe })}::jsonb)`);
      await connection.execute(querySql`INSERT INTO progressive_work(id,generation_id,target_id,stage,state)
        VALUES(${workId}::uuid,${generationId}::uuid,${target.signature},3,'pending')`);
      const units = [
        {
          id: randomUUID(),
          alpha: -2,
          tokens: [randomUUID(), randomUUID(), randomUUID()],
        },
        { id: randomUUID(), alpha: 0, tokens: [randomUUID(), randomUUID()] },
      ];
      for (const [ordinal, unit] of units.entries())
        await connection.execute(querySql`INSERT INTO progressive_cfd_units
        (id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,active_budget_seconds,active_seconds,state,attempts,error)
        VALUES(${unit.id}::uuid,${workId}::uuid,${unit.alpha},${ordinal},'precise',${JSON.stringify(baseRecipe)}::jsonb,
          'original precise calculation',${PROGRESSIVE_COMPUTE_POLICY.version},32400,1200,'gap',${unit.tokens.length},
          'precise evidence remains unresolved')`);
      for (let index = 0; index < 3; index++) {
        const recipeId = analysisContentHash({
          sourceRevisionId: revisionId,
          recipe: recipes[index],
        });
        await connection.execute(querySql`INSERT INTO progressive_cfd_execution_recipes(id,source_revision_id,recipe,execution_revision_id)
          VALUES(${recipeId},${revisionId}::uuid,${JSON.stringify(recipes[index])}::jsonb,${revisions[index].revision.id}::uuid)`);
        const owned = index === 2 ? units.slice(0, 1) : units;
        const { request } = buildPolarRequest({
          airfoil,
          setup: revisions[index].snapshot,
          aoaList: owned.map((unit) => unit.alpha),
          wave: index === 0 ? 1 : 2,
          uransFidelity: index === 1 ? "precalc" : "full",
          ransFailurePolicy: "abort_for_precalc",
        });
        request.execution_id = jobs[index];
        request.expected_solver_budget_version = 2;
        request.expected_execution_pool = "original-sweep-media";
        request.expected_mesh_recovery_version = 0;
        request.solver!.warm_start = true;
        const allocation = (alpha: number) =>
          index === 0
            ? 32400
            : index === 1
              ? 32400 - (alpha === 0 ? 600 : 0)
              : 31800;
        request.resources = {
          ...request.resources,
          case_concurrency: 1,
          ...(index === 1
            ? {
                case_solver_allocations: owned.map((unit) => ({
                  chord: 0.15,
                  speed: 25,
                  aoa_deg: unit.alpha,
                  limit_seconds: allocation(unit.alpha),
                })),
              }
            : { case_solver_budget_seconds: allocation(owned[0].alpha) }),
        };
        const metadata = {
          executionContract: "progressive-cfd-v1" as const,
          executionId: jobs[index],
          epochId: String(epoch.id),
          generationId,
          targetId: target.signature,
          stage: 3 as const,
          recipeId,
          tokens: owned.map((unit) => unit.tokens[index]),
          units: owned.map((unit) => ({
            unitId: unit.id,
            alpha: unit.alpha,
            token: unit.tokens[index],
            activeBudgetSeconds: allocation(unit.alpha),
          })),
        };
        await connection.insert(simJobs).values({
          id: jobs[index],
          airfoilId,
          bcIds: [bcId],
          simulationPresetRevisionId: revisions[index].revision.id,
          referenceChordM: 0.15,
          campaignId,
          parentJobId: index ? jobs[index - 1] : null,
          jobKind: index === 2 ? "targeted" : "sweep",
          status: "done",
          engineJobId: jobs[index],
          ingestedAt: new Date(),
          requestPayload: { progressive: metadata, engineRequest: request },
        });
        for (const unit of owned)
          await connection.execute(querySql`INSERT INTO progressive_cfd_attempts
          (token,unit_id,owner,execution_recipe_id,sim_job_id,started_at,lease_until,outcome,active_seconds,finished_at,error)
          VALUES(${unit.tokens[index]}::uuid,${unit.id}::uuid,'original fixture owner',${recipeId},${jobs[index]}::uuid,
            clock_timestamp()-${3 - index}*interval '1 hour',clock_timestamp()-interval '10 minutes',${index === 0 && unit.alpha === -2 ? "cancelled" : "failed"},${index === 0 && unit.alpha === -2 ? 0 : 600},
            clock_timestamp()-interval '5 minutes','precise evidence remains unresolved')`);
        const proof = {
          version: 1,
          job_id: jobs[index],
          execution_stopped: true,
          producer_stopped: true,
          namespace_verified: true,
          remaining: [],
          error: null,
          fence: "terminal_result",
          ownership_basis: "recorded_execution_namespace",
          observed_at: new Date().toISOString(),
        };
        await connection.execute(querySql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
          VALUES(${jobs[index]}::uuid,${jobs[index]},${epoch.id}::uuid,${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},clock_timestamp())`);
      }
      const trigger = await createSolvedResult("original-trigger", {
        connection,
        revisionId: revisions[0].revision.id,
        airfoilId,
        aoa: 0,
        unsteady: false,
        fidelity: "rans",
        simJobId: jobs[0],
        engineJobId: jobs[0],
        classify: false,
      });
      await connection
        .update(resultAttempts)
        .set({
          status: "failed",
          converged: false,
          validForPolar: false,
          evidencePayload: {
            fidelity: "rans",
            failure_disposition: "hard_solver",
            aoa_deg: 0,
          },
        })
        .where(eq(resultAttempts.id, trigger.resultAttemptId));
      const precalc = await createSolvedResult("original-precalc", {
        connection,
        revisionId: revisions[1].revision.id,
        airfoilId,
        aoa: -2,
        fidelity: "urans_precalc",
        simJobId: jobs[1],
        engineJobId: jobs[1],
        classify: false,
        restartArchive: false,
      });
      const full = await createSolvedResult("original-full", {
        connection,
        revisionId: revisions[2].revision.id,
        airfoilId,
        aoa: -2,
        fidelity: "urans_full",
        simJobId: jobs[2],
        engineJobId: jobs[2],
        classify: false,
      });
      // Historical native URANS may carry this unrelated RANS diagnostic flag.
      // Its original bytes remain evidence; the independent scientific gate decides acceptance.
      for (const fixture of [precalc, full]) {
        const [raw] = await connection
          .select()
          .from(resultAttempts)
          .where(eq(resultAttempts.id, fixture.resultAttemptId));
        await connection
          .update(resultAttempts)
          .set({
            evidencePayload: {
              ...(raw.evidencePayload as object),
              failure_disposition: "hard_solver",
            },
          })
          .where(eq(resultAttempts.id, fixture.resultAttemptId));
      }
      const signed = new Map<
        string,
        {
          solverId: string;
          promiseId: string;
          engineJobId: string;
          sourceInstanceId: string;
          resultAttemptId: string;
          remoteResultId: string;
          remoteResultAttemptId: string;
          aoaDeg: number;
          engineCaseSlug: string;
          progressiveEvidence: {
            sequence: number;
            reportContentSignature: string;
            pointContentSignature: string;
          };
        }
      >();
      for (const [index, fixture] of [
        [1, precalc],
        [2, full],
      ] as const) {
        if (index === 1 && !remotePrecalc) continue;
        const solverId = randomUUID(),
          promiseId = randomUUID(),
          sourceInstanceId = randomUUID();
        // Production dispatch seals the persisted JSON request. The builder's
        // optional undefined fields have no JSON representation and must not
        // be passed directly to the strict analysis identity encoder.
        const [storedJob] = await connection
          .select({ requestPayload: simJobs.requestPayload })
          .from(simJobs)
          .where(eq(simJobs.id, jobs[index]));
        const { engineRequest: request, progressive: metadata } =
          storedJob.requestPayload as {
            engineRequest: PolarRequest;
            progressive: ReturnType<typeof sealProgressiveRemoteExecution>["scope"];
          };
        const envelope = sealProgressiveRemoteExecution({
          solverId,
          promiseId,
          request,
          scope: metadata,
        });
        expect(
          verifyProgressiveRemoteExecution(envelope, {
            solverId,
            promiseId,
            executionId: jobs[index],
            contentSignature: envelope.contentSignature,
          }),
        ).toEqual(envelope);
        await connection.execute(querySql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash)
          VALUES(${solverId}::uuid,${sourceInstanceId},'Original signed source',1,1,1,${analysisContentHash(sourceInstanceId)})`);
        await connection.execute(querySql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,
          aoa_count,"expiresAt",status,source_instance_id,request_payload) VALUES(${promiseId}::uuid,${solverId}::uuid,${airfoilId}::uuid,
          ${revisions[index].revision.id}::uuid,${metadata.units.length},clock_timestamp(),'fulfilled',${sourceInstanceId},${JSON.stringify({ solverId })}::jsonb)`);
        await connection.execute(querySql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
          VALUES(${jobs[index]}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
        await connection
          .update(simJobs)
          .set({
            requestPayload: {
              progressive: metadata,
              engineRequest: request,
              remoteProgressiveExecution: envelope,
            },
          })
          .where(eq(simJobs.id, jobs[index]));
        const [raw] = await connection
          .select()
          .from(resultAttempts)
          .where(eq(resultAttempts.id, fixture.resultAttemptId));
        const runtime = {
          ...request.expected_engine!,
          build_id: "original-sweep-fixture",
          application_source_sha256: "a".repeat(64),
        };
        const result: JobResult = {
          job_id: jobs[index],
          state: "completed",
          engine: runtime,
          polars: [
            {
              chord: 0.15,
              speed: 25,
              reynolds: revisions[index].snapshot.derived.reynolds,
              mach: revisions[index].snapshot.derived.mach!,
              points: [
                {
                  aoa_deg: -2,
                  case_slug: fixture.caseSlug,
                  cl: raw.cl!,
                  cd: raw.cd!,
                  cm: raw.cm!,
                  cl_cd: raw.clCd!,
                  cl_std: raw.clStd!,
                  cd_std: raw.cdStd!,
                  cm_std: raw.cmStd!,
                  unsteady: true,
                  converged: true,
                  first_order_fallback: false,
                  strouhal: raw.strouhal!,
                  method_key: raw.methodKey!,
                  fidelity: index === 1 ? "urans_precalc" : "urans_full",
                  images: {},
                  engine: runtime,
                  solver_active_seconds: 600,
                  ...(raw.evidencePayload as object),
                  evidence_artifacts: [
                    {
                      kind: "manifest",
                      path: "evidence/evidence_manifest.json",
                      mime_type: "application/json",
                      sha256: fixture.manifestSha,
                      byte_size: 512,
                    },
                  ],
                },
              ],
            },
          ],
        };
        const [stop] = await connection.execute(
          querySql`SELECT proof FROM progressive_cfd_execution_stops WHERE sim_job_id=${jobs[index]}::uuid`,
        );
        const stored = await storeProgressiveRemoteReport(connection, {
          solverId,
          promiseId,
          executionId: jobs[index],
          report: {
            version: 1,
            solverId,
            promiseId,
            executionId: jobs[index],
            assignmentSignature: envelope.contentSignature,
            sequence: 1,
            status: {
              job_id: jobs[index],
              state: "completed",
              total_cases: metadata.units.length,
              completed_cases: 1,
            },
            result,
            stopProof: stop.proof as EngineExecutionStopProof,
          },
        });
        const point = progressiveReportedPointSources(result)[0];
        const projection = projectSignedProgressivePoint(
          point.point,
          point.polar,
          envelope,
          undefined,
          undefined,
        );
        await connection
          .update(resultAttempts)
          .set({ evidencePayload: projection.evidencePayload })
          .where(eq(resultAttempts.id, raw.id));
        const delivery = {
          solverId,
          promiseId,
          engineJobId: jobs[index],
          sourceInstanceId,
          resultAttemptId: raw.id,
          remoteResultId: randomUUID(),
          remoteResultAttemptId: randomUUID(),
          aoaDeg: -2,
          engineCaseSlug: fixture.caseSlug,
          progressiveEvidence: {
            sequence: 1,
            reportContentSignature: stored.contentSignature,
            pointContentSignature: point.contentSignature,
          },
        };
        signed.set(raw.id, delivery);
        await connection.execute(querySql`INSERT INTO progressive_remote_evidence_receipts(sim_job_id,sequence,point_content_signature,
          result_attempt_id,remote_result_id,remote_result_attempt_id,storage_only) VALUES(${jobs[index]}::uuid,1,${point.contentSignature},${raw.id}::uuid,
          ${delivery.remoteResultId}::uuid,${delivery.remoteResultAttemptId}::uuid,false)`);
      }
      for (const [fixture, token] of [
        [trigger, units[1].tokens[0]],
        [precalc, units[0].tokens[1]],
        [full, units[0].tokens[2]],
      ] as const) {
        const [raw] = await connection
          .select()
          .from(resultAttempts)
          .where(eq(resultAttempts.id, fixture.resultAttemptId));
        await connection.execute(querySql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds)
          VALUES(${token}::uuid,${raw.id}::uuid,${analysisContentHash(raw.evidencePayload)},600)`);
      }
      const firstPlanId = randomUUID(),
        fullPlanId = randomUUID();
      for (const unit of units) {
        const planId = unit === units[0] ? firstPlanId : randomUUID();
        await connection.execute(querySql`INSERT INTO progressive_cfd_recovery_plans(id,unit_id,ordinal,parent_attempt_token,parent_job_id,
          diagnostic_attempt_id,diagnostic_signature,scope,reason,recipe) SELECT ${planId}::uuid,${unit.id}::uuid,1,${unit.tokens[0]}::uuid,${jobs[0]}::uuid,
            raw.id,evidence.evidence_signature,'original_sweep','hard_solver',${JSON.stringify(preliminaryRecipe)}::jsonb
          FROM result_attempts raw JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id WHERE raw.id=${trigger.resultAttemptId}::uuid`);
        await connection.execute(
          querySql`INSERT INTO progressive_cfd_recovery_claims(attempt_token,recovery_plan_id) VALUES(${unit.tokens[1]}::uuid,${planId}::uuid)`,
        );
      }
      await connection.execute(querySql`INSERT INTO progressive_cfd_recovery_plans(id,unit_id,ordinal,parent_attempt_token,parent_job_id,
        diagnostic_attempt_id,diagnostic_signature,scope,reason,recipe) SELECT ${fullPlanId}::uuid,${units[0].id}::uuid,2,${units[0].tokens[1]}::uuid,${jobs[1]}::uuid,
          raw.id,evidence.evidence_signature,'original_sweep','accepted_precalc',${JSON.stringify(fullRecipe)}::jsonb
        FROM result_attempts raw JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id WHERE raw.id=${precalc.resultAttemptId}::uuid`);
      await connection.execute(querySql`INSERT INTO progressive_cfd_recovery_claims(attempt_token,recovery_plan_id)
        VALUES(${units[0].tokens[2]}::uuid,${fullPlanId}::uuid)`);
      for (const fixture of [precalc, full]) {
        const delivery = signed.get(fixture.resultAttemptId);
        const uploadId = randomUUID(),
          pointId = randomUUID();
        if (delivery)
          await connection.execute(querySql`INSERT INTO sync_sweep_promise_points(id,promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
          SELECT ${pointId}::uuid,${delivery.promiseId}::uuid,airfoil_id,simulation_preset_revision_id,aoa_deg,'fulfilled'
          FROM result_attempts WHERE id=${fixture.resultAttemptId}::uuid`);
        const archive = await createImportedManifestArchive(fixture, "valid", {
          connection,
          prepareSource: delivery
            ? async ({ manifest, blob }) => {
                await connection.execute(querySql`INSERT INTO sync_brokered_evidence_uploads
            (id,idempotency_key,promise_id,promise_point_id,solver_id,source_instance_id,remote_result_id,remote_result_attempt_id,
              aoa_deg,engine_job_id,engine_case_slug,bucket,object_key,generation,stored_sha256,stored_byte_size,
              tar_sha256,tar_byte_size,manifest_sha256,manifest_byte_size,zstd_level,bundled_file_count,crc32c,state,verified_at)
            VALUES(${uploadId}::uuid,${randomUUID()}::uuid,${delivery.promiseId}::uuid,${pointId}::uuid,${delivery.solverId}::uuid,
              ${delivery.sourceInstanceId},${delivery.remoteResultId}::uuid,${delivery.remoteResultAttemptId}::uuid,-2,${delivery.engineJobId},${delivery.engineCaseSlug},
              ${blob.bucket},${blob.objectKey},${blob.generation},${blob.sha256},${blob.byteSize},${blob.uncompressedTarSha256},${blob.uncompressedTarByteSize},
              ${manifest.sha256},${manifest.byteSize},10,${VERIFIED_RESTART_ARCHIVE_MEMBERS.length},${blob.crc32c},'verified',clock_timestamp())`);
                return {
                  remoteEvidenceUploadId: uploadId,
                  storageBackend: "gcs",
                  bucket: blob.bucket,
                  objectKey: blob.objectKey,
                  generation: blob.generation,
                  crc32c: blob.crc32c,
                  tarSha256: blob.uncompressedTarSha256,
                  tarByteSize: String(blob.uncompressedTarByteSize),
                  manifestSha256: manifest.sha256,
                  manifestByteSize: String(manifest.byteSize),
                };
              }
            : undefined,
        });
        if (delivery)
          await connection.execute(querySql`UPDATE sync_brokered_evidence_uploads SET state='bound',bound_at=clock_timestamp(),
          canonical_result_id=${fixture.resultId}::uuid,canonical_result_attempt_id=${fixture.resultAttemptId}::uuid,canonical_artifact_id=${archive.sourceId}::uuid
          WHERE id=${uploadId}::uuid`);
        if (fixture === full)
          await connection
            .update(results)
            .set({
              status: "pending",
              source: "queued",
              simJobId: null,
              currentResultAttemptId: null,
            })
            .where(eq(results.id, fixture.resultId));
        await refreshPolarCacheForRevision(
          connection,
          airfoilId,
          fixture === precalc
            ? revisions[1].revision.id
            : revisions[2].revision.id,
        );
        expect(
          await discoverMissingResultMediaRepairs(connection, {
            resultId: fixture.resultId,
          }),
        ).toBe(1);
        const claim = await claimNextResultMediaRepair(connection, {
          resultId: fixture.resultId,
        });
        expect(claim?.claimToken).toBeTruthy();
        await repairDefaultMediaForStoredResult({
          db: connection,
          engine: engineWith(),
          resultId: fixture.resultId,
          resultAttemptId: fixture.resultAttemptId,
          heartbeat: async () => undefined,
          repairFence: {
            repairId: claim!.id,
            resultAttemptId: fixture.resultAttemptId,
            claimToken: claim!.claimToken!,
            evidenceSignature: claim!.evidenceSignature,
          },
        });
        expect(
          await completeSatisfiedResultMediaRepair(
            connection,
            claim!.id,
            fixture.resultAttemptId,
            claim!.evidenceSignature,
          ),
        ).toBe(true);
        if (fixture === precalc) {
          await refreshPolarCacheForRevision(
            connection,
            airfoilId,
            revisions[1].revision.id,
          );
          expect(
            (
              await connection
                .select()
                .from(resultClassifications)
                .where(
                  eq(
                    resultClassifications.resultAttemptId,
                    fixture.resultAttemptId,
                  ),
                )
            )[0].state,
          ).toBe("accepted");
          await connection
            .update(results)
            .set({ currentResultAttemptId: fixture.resultAttemptId })
            .where(eq(results.id, fixture.resultId));
        }
      }
      await verify(connection, {
        full,
        precalc,
        trigger,
        campaignId,
        generationId,
        epochId: String(epoch.id),
        unitId: units[0].id,
        token: units[0].tokens[2],
        precalcToken: units[0].tokens[1],
        baseToken: units[0].tokens[0],
        firstPlanId,
        fullPlanId,
        baseJobId: jobs[0],
        precalcJobId: jobs[1],
        fullJobId: jobs[2],
        sourceRevisionId: revisionId,
        fullRevisionId: revisions[2].revision.id,
        precalcRevisionId: revisions[1].revision.id,
      });
      throw restore;
    });
  } catch (error) {
    if (error !== restore) throw error;
  } finally {
    publicConnection.db = previousPublicConnection;
    for (const jobId of jobs)
      rmSync(resolve(MEDIA_ROOT, "jobs", jobId), { recursive: true, force: true });
  }
}

async function obsoleteSteadyRecoveryPlan(connection: DB, campaignId: string) {
  const [plan] = await connection.execute(querySql`INSERT INTO sim_campaign_plan_revisions(campaign_id,revision_number,kind,plan,summary)
    SELECT ${campaignId}::uuid,max(revision_number)+1,'edit','{}','{}' FROM sim_campaign_plan_revisions
    WHERE campaign_id=${campaignId}::uuid RETURNING id`);
  await connection.execute(querySql`UPDATE sim_campaigns SET current_plan_revision_id=${plan.id}::uuid WHERE id=${campaignId}::uuid`);
}

/** These operator calls reserve their own connection and commit short writes.
 * Use the real pool, isolated airfoils and the suite's dependency-ordered
 * cleanup, rather than disguising a rollback connection as a pool. Only the
 * engine/object transports are fixtures; SQL, locks, hashes, archive members,
 * media readback, video probing and polar classification remain real. */
async function createUnselectedMediaFixture(
  label: string,
  unsteady: boolean,
  fault?: "bundle-owner" | "manifest-owner" | "member-owner" | "no-archive" | "no-window",
  failedFast = false,
  setup?: {revisionId:string;aoa:number;chord:number;speed:number;reynolds:number;mach:number;implementationId:string},
) {
  const command = promisify(execFile);
  const digest = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
  const airfoilId = await createAirfoil(`unselected-${label}`);
  const fixtureRevisionId=setup?.revisionId??revisionId;
  const chord=setup?.chord??0.15,speed=setup?.speed??25;
  const engineJobId = failedFast ? randomUUID() : `${PREFIX}-unselected-${label}`;
  const [job] = await db.insert(simJobs).values({ id:failedFast?engineJobId:undefined,airfoilId, bcIds: [bcId],
    simulationPresetRevisionId: fixtureRevisionId, referenceChordM: chord, status: "done",
    engineJobId, completedCases: 1, totalCases: 1, ingestedAt: new Date(), finishedAt: new Date(),
  }).returning();
  const fixture = await createSolvedResult(`unselected-${label}`, { airfoilId, simJobId: job.id,
    engineJobId, unsteady, fidelity: unsteady ? "urans_full" : "rans", classify: false,
    ...(setup ? {revisionId:fixtureRevisionId,aoa:setup.aoa,physical:setup,implementationId:setup.implementationId} : {}),
    restartArchive: false, ...(!unsteady ? { ransHoldCertificate: steadyRecoveryHold() } : {}),
  });
  if (!unsteady) await db.update(resultAttempts).set({ converged: false,
    ...(failedFast ? {validForPolar:false,stalled:true,iterations:1500} : {}) })
    .where(eq(resultAttempts.id, fixture.resultAttemptId));
  const target: UnselectedAttemptMediaTarget = { resultId: fixture.resultId,
    resultAttemptId: fixture.resultAttemptId, expectedClassification: "rejected" };
  const directory = resolve(MEDIA_ROOT, "unselected-archives", fixture.resultAttemptId);
  const sourceDirectory = resolve(directory, "source");
  const files = ["time_directories/2/U", "time_directories/2/p",
    "openfoam/postProcessing/forceCoeffs/0/coefficient.dat", "VTK/case_2/internal.vtu"]
    .map(path => {
      const bytes = Buffer.from(`isolated DB integration fixture ${fixture.resultAttemptId}: ${path}\n`);
      const full = resolve(sourceDirectory, path);
      mkdirSync(dirname(full), { recursive: true });
      writeFileSync(full, bytes);
      return { path, sha256: digest(bytes), byteSize: bytes.length };
    });
  const manifestBytes = Buffer.from(JSON.stringify({ files,
    ...(fault === "no-window" ? {} : { windowStart: 1, windowEnd: 2 }),
  }));
  fixture.manifestSha = digest(manifestBytes);
  writeFileSync(resolve(sourceDirectory, "evidence_manifest.json"), manifestBytes);
  const [manifest] = await db.update(solverEvidenceArtifacts).set({ sha256: fixture.manifestSha,
    byteSize: manifestBytes.length, metadata: { evidenceBase: `evidence/${fixture.resultAttemptId}` },
    ...(fault === "manifest-owner" ? { methodKey: "openfoam.foreign" } : {}),
  }).where(and(eq(solverEvidenceArtifacts.resultAttemptId, fixture.resultAttemptId),
    eq(solverEvidenceArtifacts.kind, "manifest"))).returning();
  const tarPath = resolve(directory, "archive.tar"), storedPath = resolve(directory, "archive.tar.zst");
  await command("tar", ["-cf", tarPath, "-C", sourceDirectory, "evidence_manifest.json", ...files.map(file => file.path)]);
  await command("zstd", ["-q", "-10", "--no-progress", "-f", tarPath, "-o", storedPath]);
  const tarBytes = readFileSync(tarPath), storedBytes = readFileSync(storedPath);
  const crc = new CRC32C();
  crc.update(storedBytes);
  const verifiedAt = new Date();
  // Deliberately above Number.MAX_SAFE_INTEGER: generation pins must retain
  // all decimal digits across verification, rendering and object readback.
  const generation = "9007199254740993123";
  const objectKey = `solver-evidence/v1/sha256/${digest(storedBytes).slice(0, 2)}/${digest(storedBytes)}.tar.zst`;
  const remote: RemoteEvidencePointerPayload = { schemaVersion: 1, format: "tar+zstd",
    bucket: "unselected-attempt-db-test", objectKey, generation,
    storedSha256: digest(storedBytes), storedSize: storedBytes.length,
    tarSha256: digest(tarBytes), tarSize: tarBytes.length, crc32c: crc.toString(), zstdLevel: 10,
    createdAt: verifiedAt.toISOString(),
  };
  const [blob] = await db.insert(solverEvidenceBlobs).values({ backend: "gcs", bucket: remote.bucket,
    objectKey, generation, compression: "zstd", mimeType: "application/zstd", sha256: remote.storedSha256,
    byteSize: remote.storedSize, crc32c: remote.crc32c, uncompressedTarSha256: remote.tarSha256,
    uncompressedTarByteSize: remote.tarSize, verifiedAt, metadata: { archiveFormat: "tar+zstd", zstdLevel: 10 },
  }).returning();
  evidenceBlobIds.push(blob.id);
  const { id: _manifestId, createdAt: _createdAt, ...owner } = manifest;
  const [bundle] = await db.insert(solverEvidenceArtifacts).values({ ...owner,
    methodKey: fault === "bundle-owner" ? "openfoam.foreign" : unsteady ? "openfoam.urans" : "openfoam.rans",
    kind: "engine_bundle", storageKey: objectKey, mimeType: "application/zstd", sha256: remote.storedSha256,
    byteSize: remote.storedSize, metadata: { evidenceBase: `evidence/${fixture.resultAttemptId}` },
  }).returning();
  const [archive] = fault === "no-archive" ? [] : await db.insert(solverEvidenceArchives).values({
    resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId, sourceArtifactId: bundle.id, blobId: blob.id,
  }).returning();
  if (archive) {
    const members = await db.insert(solverEvidenceArtifacts).values(files.map((file, index) => ({ ...owner,
      kind: "field_data" as const, storageKey: `${PREFIX}/unselected/${fixture.resultAttemptId}/${file.path}`,
      engineJobId: fault === "member-owner" && index === 0 ? "foreign-engine-job" : fixture.engineJobId,
      methodKey: unsteady ? "openfoam.urans" : "openfoam.rans", mimeType: "application/octet-stream",
      sha256: file.sha256, byteSize: file.byteSize, metadata: {},
    }))).returning();
    await db.insert(solverEvidenceArtifactMembers).values([
      { archiveId: archive.id, artifactId: manifest.id, memberPath: "evidence_manifest.json" },
      ...members.map((member, index) => ({ archiveId: archive.id, artifactId: member.id, memberPath: files[index].path })),
    ]);
  }
  await db.insert(fieldColorScales).values(["pressure", "velocity_magnitude"].map(field => ({
    airfoilId, simulationPresetRevisionId: fixtureRevisionId, field, renderProfileKey: "default:v1:zoom2",
    vmin: -100, vmax: 100, scalePolicy: "minmax", evidenceSignature: digest(manifestBytes), version: 1, active: true,
  })));
  await refreshPolarCacheForRevision(db, airfoilId, fixtureRevisionId);
  const [quality] = await db.select().from(resultClassifications)
    .where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId));
  expect(quality.state).toBe("rejected");
  expect(quality.reasons).toContain(unsteady ? "missing-urans-video" : "not-converged");
  expect((await db.select().from(results).where(eq(results.id, fixture.resultId)))[0].currentResultAttemptId).toBeNull();

  const expectedVerification: VerifyRemoteEvidenceManifestRequest = { remote,
    manifestBase64: manifestBytes.toString("base64"), manifestSha256: fixture.manifestSha,
    manifestByteSize: manifestBytes.length, manifestMemberSetSha256: manifestMemberSetSha256(parseEvidenceManifest(manifestBytes).memberSet),
    manifestMemberCount: files.length + 1,
  };
  const verify = vi.fn(async (request: VerifyRemoteEvidenceManifestRequest): Promise<VerifyRemoteEvidenceManifestResponse> => {
    expect(request).toEqual(expectedVerification);
    const retained = readFileSync(storedPath);
    expect(digest(retained)).toBe(request.remote.storedSha256);
    expect(retained.length).toBe(request.remote.storedSize);
    const decoded = await command("zstd", ["-q", "-d", "--stdout", storedPath], { encoding: "buffer", maxBuffer: 1_000_000 });
    expect(decoded.stdout).toEqual(tarBytes);
    expect(digest(decoded.stdout)).toBe(request.remote.tarSha256);
    expect(decoded.stdout.length).toBe(request.remote.tarSize);
    for (const member of parseEvidenceManifest(Buffer.from(request.manifestBase64, "base64")).memberSet) {
      const extracted = await command("tar", ["-xOf", tarPath, member.path], { encoding: "buffer", maxBuffer: 1_000_000 });
      expect(digest(extracted.stdout), member.path).toBe(member.sha256);
      expect(extracted.stdout.length, member.path).toBe(member.byteSize);
    }
    const { manifestBase64: _base64, ...proof } = request;
    return { state: "verified", ...proof };
  });
  const extents = vi.fn(async (jobId: string, request: FieldExtentsRequest): Promise<FieldExtentsResponse> => {
    expect(jobId).toBe(engineJobId);
    expect(request).toMatchObject({ case_slug: fixture.caseSlug, source_mode: "archive", remote,
      fields: [...ALL_IMAGE_FIELDS], max_frames: 220, chord, speed, zoom_chords: 2 });
    return { fields: { pressure: { min: -3, max: 2, finite_count: 500 },
      velocity_magnitude: { min: 0, max: 44, finite_count: 500 } }, window_start: 1, window_end: 2 };
  });
  let clip: Buffer | undefined;
  const render = vi.fn(async (jobId: string, request: RenderDefaultMediaRequest): Promise<RenderDefaultMediaResponse> => {
    expect(jobId).toBe(engineJobId);
    expect(request).toMatchObject({ case_slug: fixture.caseSlug, source_mode: "archive", remote, unsteady,
      chord, speed, zoom_chords: 2, scale_version: 1 });
    expect(request.render_profile_key).toMatch(new RegExp(`^attempt-media:v1:${fixture.resultAttemptId}:[0-9a-f]{64}$`));
    if (unsteady && !clip) {
      const clipPath = resolve(directory, "diagnostic.mp4");
      await command("ffmpeg", ["-v", "error", "-nostdin", "-f", "lavfi", "-i", "color=c=black:s=32x32:r=20",
        "-frames:v", "40", "-c:v", "mpeg4", "-threads", "1", "-metadata", `comment=${fixture.resultAttemptId}`, "-y", clipPath]);
      clip = readFileSync(clipPath);
    }
    const artifact = (field: ImageFieldName, kind: "image" | "video", role: "instantaneous" | "mean") => {
      const path = `${request.evidence_base}/scaled_media/${request.render_profile_key!.replace(/[^\w.-]/g, "_")}/v1/${field}-${role}.${kind === "video" ? "mp4" : "png"}`;
      const url = `/jobs/${jobId}/files/cases/${fixture.caseSlug}/${path}`;
      // The PNG is a real one-pixel image. Its ignored trailing fixture tag
      // makes each owned object's content identity unique to this suite.
      const bytes = kind === "video" ? clip! : Buffer.concat([Buffer.from(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=", "base64"),
        Buffer.from(`${fixture.resultAttemptId}:${field}:${role}`)]);
      const full = resolve(MEDIA_ROOT, url.replace("/files/", "/").slice(1));
      mkdirSync(dirname(full), { recursive: true });
      writeFileSync(full, bytes);
      return { field, kind, role, path, url, mime_type: kind === "video" ? "video/mp4" : "image/png",
        sha256: digest(bytes), byte_size: bytes.length };
    };
    const fields = request.fields!;
    return { images: fields.map(field => artifact(field, "image", "instantaneous")),
      mean_images: unsteady ? fields.map(field => artifact(field, "image", "mean")) : [],
      videos: unsteady ? fields.map(field => artifact(field, "video", "instantaneous")) : [],
      scale_version: 1, render_profile_key: request.render_profile_key!, window_start: 1, window_end: 2 };
  });
  const objects = new Map<string, { bytes: Buffer; object: StoredResultMediaObject }>();
  const uploadedHashes = new Set<string>();
  const reads: string[] = [];
  const putFile = vi.fn(async (input: Pick<ResultMediaObjectInput, "localPath" | "mimeType" | "sha256" | "byteSize">) => {
    const object = { ...storedMediaObject(input), bucket: "unselected-attempt-media-db-test", generation };
    const bytes = readFileSync(input.localPath), crc = new CRC32C();
    crc.update(bytes);
    object.crc32c = crc.toString();
    uploadedHashes.add(object.sha256);
    objects.set(object.objectKey, { object, bytes });
    return object;
  });
  const configured = scopedMediaObjectStore({ putFile } as unknown as ResultMediaObjectStore);
  vi.spyOn(Storage.prototype, "bucket").mockImplementation((bucketName: string) => ({
    file: (key: string, options?: { generation?: string }) => {
      const interceptors: Array<{ request(options: { uri: string; qs?: Record<string, unknown> }): unknown }> = [];
      const current = () => {
        const found = objects.get(key);
        if (!found) throw Object.assign(new Error("missing exact media generation"), { code: 404 });
        expect(bucketName).toBe(found.object.bucket);
        expect(options?.generation).toBe(generation);
        if(interceptors.length) {
          let request: unknown = { uri: "https://storage.invalid/exact-generation", qs: { alt: "media" } };
          for (const interceptor of interceptors) request = interceptor.request(request as { uri: string });
          expect(request).toMatchObject({ qs: { generation, alt: "media" }, timeout: 30_000 });
        }
        return found;
      };
      return { interceptors,
        getMetadata: async () => { const { object } = current(); return [{ generation: object.generation,
          size: String(object.byteSize), contentType: object.mimeType, crc32c: object.crc32c,
          metadata:{sha256:object.sha256,byteSize:String(object.byteSize)} }]; },
        createReadStream: (options: unknown) => {
          if((options as {validation?:unknown}).validation===true)expect(options).toEqual({validation:true});
          else expect(options).toEqual({ validation: "crc32c", decompress: false });
          reads.push(key);
          const bytes = current().bytes;
          return Readable.from([bytes.subarray(0, 7), bytes.subarray(7)]);
        },
      };
    },
  }) as unknown as ReturnType<Storage["bucket"]>);
  onTestFinished(async () => {
    configured.restore();
    // Missing-object tests remove the transport's copy, never its cleanup
    // identity. Track every uploaded hash independently of the object map.
    const hashes = [...uploadedHashes];
    if (hashes.length) mediaBlobIds.push(...(await db.select({ id: resultMediaBlobs.id }).from(resultMediaBlobs)
      .where(and(eq(resultMediaBlobs.bucket, "unselected-attempt-media-db-test"), inArray(resultMediaBlobs.sha256, hashes)))).map(row => row.id));
  });
  const engine = { baseUrl: "http://engine.test", computeFieldExtents: extents,
    renderDefaultMedia: render, verifyRemoteEvidenceManifest: verify,
    fileUrl:(id:string,path:string)=>`http://engine.test/jobs/${id}/files/${path}` } as unknown as EngineClient;
  const recover = (mode: "dry-run" | "apply", expectedSignature?: string) => recoverUnselectedAttemptMedia({
    sql, engine, mode, target, manifestBytes, expectedSignature,
  });
  return { ...fixture, jobId: job.id, target, engine, manifestBytes, archiveId: archive?.id,
    blobId: blob.id, manifestId: manifest.id, bundleId: bundle.id, remote, recover, verify, extents, render,
    putFile, objects, reads, setStore: configured.setStore };
}

async function createFirstWakeMediaSetup() {
  const [air]=await db.select().from(mediums).where(eq(mediums.slug,"air"));
  if(!air)throw new Error("First-wake media fixture requires seeded standard air");
  const [flow]=await db.insert(flowConditions).values({slug:PREFIX+'-wake-flow',name:'First-wake media fixture',
    mediumId:air.id,speedMps:30,temperatureK:288.15,pressurePa:101325,density:air.density!,
    dynamicViscosity:air.dynamicViscosity!,kinematicViscosity:air.kinematicViscosity!,mach:30/air.speedOfSound!}).returning();
  const [geometry]=await db.insert(referenceGeometryProfiles).values({slug:PREFIX+'-wake-geometry',name:'First-wake media fixture',
    geometryType:'airfoil_2d',referenceLengthKind:'chord',referenceLengthM:1}).returning();
  const [solver]=await db.insert(solverProfiles).values({slug:PREFIX+'-wake-solver',name:'First-wake media fixture',
    solverImplementationId:OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID,
    turbulenceModel:'kOmegaSST',momentumScheme:'linearUpwind',nIterations:1500,convergenceTolerance:1e-4}).returning();
  Object.assign(firstWakeMediaProfiles,{flow:flow.id,geometry:geometry.id,solver:solver.id});
  const revisions=[];
  for(const compact of [false,true]) {
    const [mesh]=await db.insert(meshProfiles).values({slug:PREFIX+'-wake-mesh-'+compact,name:'First-wake media fixture',
      mesher:compact?FAST_WAKE_MESHER_V1:'blockmesh-cgrid',nSurface:compact?84:130,nRadial:compact?52:80,
      nWake:compact?40:60,targetYPlus:40,farfieldRadiusChords:15,wakeLengthChords:12,spanChords:.1}).returning();
    firstWakeMediaProfiles.meshes.push(mesh.id);
    const [preset]=await db.insert(simulationPresets).values({slug:PREFIX+'-wake-preset-'+compact,name:'First-wake media fixture',
      flowConditionId:flow.id,referenceGeometryProfileId:geometry.id,boundaryProfileId:setupIds.boundary,
      meshProfileId:mesh.id,solverProfileId:solver.id,schedulingProfileId:setupIds.scheduling,
      outputProfileId:setupIds.output,sweepDefinitionId:setupIds.sweep,legacyBoundaryConditionId:bcId,enabled:false}).returning();
    firstWakeMediaProfiles.presets.push(preset.id);
    const resolved=await ensureSimulationPresetRevision(db,preset.id);
    if(!resolved)throw new Error("First-wake immutable fixture setup unavailable");
    revisions.push(resolved);
  }
  const source=revisions[0],execution=revisions[1];
  const recipe:Record<string,unknown>={...progressiveRecipes(source.snapshot).fast,selection:{solver:'simpleFoam',reason:'low_mach_with_sonic_margin',pressureKind:'kinematic'},turbulentPrandtl:null};
  const variant={...recipe,mesh:{...(recipe.mesh as Record<string,unknown>),mesher:FAST_WAKE_MESHER_V1}};
  return {source,execution,recipe,variant};
}

/** Committed real-DB variant of the existing unselected archive/media journey.
 * All report/assignment/point signatures are produced by the actual seal and
 * projection helpers; archive readback authenticates every real fixture byte. */
async function createRetainedFailedFastFixture(label: string, paused = true,
  fault?: "no-archive", firstWake=false, firstWakeAuthority=true) {
  const wake=firstWake?await(firstWakeMediaSetup??=createFirstWakeMediaSetup()):undefined;
  const executionRevisionId=wake?.execution.revision.id??revisionId;
  const sourceRevisionId=wake?.source.revision.id??revisionId;
  const alpha=firstWake?0:6,chord=firstWake?1:.15,speed=firstWake?30:25;
  const fixture = await createUnselectedMediaFixture('retained-fast-'+label,false,fault,true,wake?{
    revisionId:executionRevisionId,aoa:alpha,chord,speed,reynolds:wake.execution.snapshot.derived.reynolds!,mach:wake.execution.snapshot.derived.mach!,
    implementationId:OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID}:undefined);
  const campaignId=randomUUID(),planRevisionId=randomUUID(),generationId=randomUUID(),workId=randomUUID(),unitId=randomUUID(),token=randomUUID();
  const [epoch]=await db.execute(querySql`SELECT id FROM calculation_epochs WHERE current`);
  const [foil]=await db.select().from(airfoils).where(eq(airfoils.id,fixture.airfoilId));
  if(firstWake) {
    foil.points=foil.points.map((p,i)=>({...p,y:i===0?.005:i===foil.points.length-1?-.005:p.y}));
    await db.update(airfoils).set({points:foil.points,pointFormat:'selig'}).where(eq(airfoils.id,foil.id));
  }
  const [revision]=await db.select().from(simulationPresetRevisions).where(eq(simulationPresetRevisions.id,executionRevisionId));
  const snapshot=revision.snapshot as unknown as SimulationSetupSnapshot;
  const target=createAnalysisTarget({airfoilId:fixture.airfoilId,points:foil.points,snapshot,
    material:{...snapshot.material!,speedOfSound:snapshot.material!.speedOfSound??null},
    transition:{model:'fully_turbulent',nCrit:9,upper:0,lower:0},branch:'increasing'});
  const recipe=wake?.recipe??{selection:{solver:'simpleFoam',reason:'low_mach_with_sonic_margin'}};
  const executedRecipe=wake?.variant??recipe;
  const recipeId=analysisContentHash({sourceRevisionId,recipe:executedRecipe});
  await db.execute(querySql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,status)
    VALUES(${campaignId}::uuid,${campaignId},'Retained failed FAST media fixture',${campaignId},${paused?'paused':'active'})`);
  campaignIds.push(campaignId);
  await db.execute(querySql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
    VALUES(${planRevisionId}::uuid,${campaignId}::uuid,1,'initial','{}','{}')`);
  await db.execute(querySql`UPDATE sim_campaigns SET current_plan_revision_id=${planRevisionId}::uuid WHERE id=${campaignId}::uuid`);
  await db.execute(querySql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,stage,status)
    VALUES(${generationId}::uuid,${epoch.id}::uuid,${campaignId}::uuid,${planRevisionId}::uuid,${generationId},${'a'.repeat(64)},2,'active')`);
  await db.execute(querySql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical)
    VALUES(${target.signature},${fixture.airfoilId}::uuid,${JSON.stringify(target.physical)}::jsonb)`);
  await db.execute(querySql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
    VALUES(${generationId}::uuid,${target.signature},${sourceRevisionId}::uuid,ARRAY[${alpha}]::float8[],${JSON.stringify({fast:recipe})}::jsonb)`);
  await db.execute(querySql`INSERT INTO progressive_work(id,generation_id,target_id,stage,state)
    VALUES(${workId}::uuid,${generationId}::uuid,${target.signature},2,'pending')`);
  await db.execute(querySql`INSERT INTO progressive_cfd_execution_recipes(id,source_revision_id,recipe,execution_revision_id)
    VALUES(${recipeId},${sourceRevisionId}::uuid,${JSON.stringify(executedRecipe)}::jsonb,${executionRevisionId}::uuid) ON CONFLICT(id) DO NOTHING`);
  await db.execute(querySql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,
    active_budget_seconds,active_seconds,state,attempts,error)
    VALUES(${unitId}::uuid,${workId}::uuid,${alpha},0,${firstWake?'adaptive':'initial'},${JSON.stringify(recipe)}::jsonb,'original FAST',${firstWake?PROGRESSIVE_COMPUTE_POLICY.version:'retained-media-fixture'},900,${firstWake?30:900},'gap',1,'native failed hold')`);
  await db.execute(querySql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,sim_job_id,started_at,lease_until,outcome,active_seconds,finished_at)
    VALUES(${token}::uuid,${unitId}::uuid,'original FAST owner',${recipeId},${fixture.jobId}::uuid,
      clock_timestamp()-interval '1 hour',clock_timestamp()-interval '30 minutes','failed',${firstWake?30:900},clock_timestamp()-interval '30 minutes')`);
  const solverId=randomUUID(),promiseId=randomUUID(),instance=randomUUID();
  const built=firstWake?buildPolarRequest({airfoil:foil,setup:{...snapshot,solver:{...snapshot.solver,flowSolverFamily:'simpleFoam'}},
    aoaList:[0],wave:1,engineIdentity:OPENCFD_2606_NUMERICS2_ENGINE}).request:undefined;
  const request:PolarRequest={...(built??{}),execution_id:fixture.jobId,airfoil:{name:foil.name,points:target.physical.geometry as [number,number][]},
    chord_lengths:[chord],speeds:[speed],aoa:{angles:[alpha]},solver:{warm_start:true,flow_solver_family:'simpleFoam',force_transient:false,transient_fallback:false,n_iterations:1500,
      ...(built?.solver??{})},
    resources:{case_concurrency:1,case_solver_budget_seconds:900},expected_engine:firstWake?OPENCFD_2606_NUMERICS2_ENGINE:OPENCFD_2606_ENGINE,
    expected_execution_pool:firstWake?FAST_WAKE_POOL:'retained-media-fixture',expected_mesh_recovery_version:firstWake?3:0,expected_solver_budget_version:2,
    ...(firstWake?{fluid:{density:snapshot.flowState.density,kinematic_viscosity:snapshot.flowState.kinematicViscosity}}:{})};
  const scope={executionContract:'progressive-cfd-v1',executionId:fixture.jobId,epochId:epoch.id,generationId,
    targetId:target.signature,stage:2,recipeId,tokens:[token],units:[{unitId,token,alpha,activeBudgetSeconds:900}]};
  const envelope=sealProgressiveRemoteExecution({solverId,promiseId,scope,request});
  await db.execute(querySql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash)
    VALUES(${solverId}::uuid,${instance},'Retained failed fixture',1,1,1,${analysisContentHash(instance)})`);
  await db.execute(querySql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt",status,source_instance_id,request_payload)
    VALUES(${promiseId}::uuid,${solverId}::uuid,${fixture.airfoilId}::uuid,${revisionId}::uuid,1,clock_timestamp(),'fulfilled',${instance},${JSON.stringify({solverId})}::jsonb)`);
  await db.execute(querySql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
    VALUES(${fixture.jobId}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
  onTestFinished(async()=>{
    // These signed fixture edges deliberately restrict job deletion. Remove
    // only this fixture's dispatch before the shared suite deletes its job.
    await db.execute(querySql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${fixture.jobId}::uuid`);
    if(firstWake)await db.delete(simCampaigns).where(eq(simCampaigns.id,campaignId));
    await db.delete(syncSweepPromises).where(eq(syncSweepPromises.id,promiseId));
    await db.delete(registeredRemoteSolvers).where(eq(registeredRemoteSolvers.id,solverId));
  });
  await db.update(simJobs).set({campaignId,requestPayload:{progressive:scope,engineRequest:request,remoteProgressiveExecution:envelope}}).where(eq(simJobs.id,fixture.jobId));
  let reviewSha256:string|undefined,windowId:string|undefined;
  if(firstWake&&firstWakeAuthority) {
    windowId=randomUUID();
    const expiresAt=new Date(Date.now()+3600_000).toISOString();
    const worker={solverId,workerBuild:'retained-media-fixture',cpuCapacity:1,cpuBudget:1};
    const receipt={unitId,workId,targetId:target.signature,alpha:0,sourceRevisionId,recipeId,
      sourceRecipeId:analysisContentHash({sourceRevisionId,recipe}),physicalSha256:analysisContentHash(target.physical),
      sourceSnapshotSha256:analysisContentHash(wake!.source.snapshot),nominationSha256:analysisContentHash({fixture:unitId}),activeBudgetSeconds:900};
    const review={version:1,policy:FIRST_WAKE_POLICY,mesher:FAST_WAKE_MESHER_V1,worker,
      scope:{campaignId,epochId:epoch.id,generationId,planRevisionId,scopeSignature:'a'.repeat(64),solverId,
        unitIds:[unitId],capacity:1,expiresAt},units:[receipt]};
    reviewSha256=analysisContentHash(review);
    await db.execute(querySql`INSERT INTO progressive_first_wake_policies(review_sha256,generation_id,solver_id,review,activated_at,expires_at)
      VALUES(${reviewSha256},${generationId}::uuid,${solverId}::uuid,${JSON.stringify(review)}::jsonb,clock_timestamp()-interval '2 hours',${expiresAt}::timestamptz)`);
    await db.execute(querySql`INSERT INTO progressive_first_wake_grants(unit_id,target_id,work_id,review_sha256,position,recipe_id,receipt,receipt_sha256)
      VALUES(${unitId}::uuid,${target.signature},${workId}::uuid,${reviewSha256},0,${recipeId},${JSON.stringify(receipt)}::jsonb,${analysisContentHash(receipt)})`);
    const plan={...worker,version:7,policy:FIRST_WAKE_POLICY,scopeSignature:'a'.repeat(64),firstWakeReviewSha256:reviewSha256,wakeUnitIds:[unitId],capacity:1};
    await db.execute(querySql`INSERT INTO registered_short_work_only_windows(id,solver_id,plan,plan_sha256,opened_at,expires_at,ended_at)
      VALUES(${windowId}::uuid,${solverId}::uuid,${JSON.stringify(plan)}::jsonb,${analysisContentHash(plan)},
        clock_timestamp()-interval '90 minutes',clock_timestamp()-interval '30 minutes',clock_timestamp()-interval '30 minutes')`);
    await db.execute(querySql`INSERT INTO progressive_first_wake_claims(unit_id,attempt_token,window_id,claimed_at)
      SELECT ${unitId}::uuid,token,${windowId}::uuid,started_at+interval '1 second' FROM progressive_cfd_attempts WHERE token=${token}::uuid`);
    await db.execute(querySql`INSERT INTO progressive_first_wake_disables(review_sha256) VALUES(${reviewSha256})`);
  }
  const stop:EngineExecutionStopProof={version:1,job_id:fixture.jobId,execution_stopped:true,producer_stopped:true,namespace_verified:true,remaining:[],error:null,fence:'terminal_result',observed_at:new Date().toISOString()};
  await db.execute(querySql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
    VALUES(${fixture.jobId}::uuid,${fixture.jobId},${epoch.id}::uuid,${JSON.stringify(stop)}::jsonb,${analysisContentHash(stop)},clock_timestamp())`);
  const runtime={...(firstWake?OPENCFD_2606_NUMERICS2_ENGINE:OPENCFD_2606_ENGINE),build_id:'retained-media-fixture',application_source_sha256:'a'.repeat(64)};
  const result:JobResult={job_id:fixture.jobId,state:'completed',engine:runtime,...(firstWake?{mesh_recovery_version:3}:{}),polars:[{chord,speed,reynolds:snapshot.derived!.reynolds!,mach:snapshot.derived!.mach!,points:[],attempts:[{
    aoa_deg:alpha,case_slug:fixture.caseSlug,cl:.81,cd:.041,cm:-.032,cl_cd:19.75,cl_std:null,cd_std:null,cm_std:null,
    unsteady:false,converged:false,iterations:1500,first_order_fallback:false,strouhal:null,
    method_key:'openfoam.rans',fidelity:'rans',engine:runtime,solver_active_seconds:firstWake?30:900,images:{},
    evidence_artifacts:[{kind:'manifest',path:'evidence/evidence_manifest.json',mime_type:'application/json',sha256:fixture.manifestSha,byte_size:fixture.manifestBytes.length}]
  }]}]};
  const report={version:1 as const,solverId,promiseId,executionId:fixture.jobId,assignmentSignature:envelope.contentSignature,
    sequence:1,status:{job_id:fixture.jobId,state:'completed' as const,total_cases:1,completed_cases:1},result,stopProof:stop};
  const stored=await storeProgressiveRemoteReport(db,{solverId,promiseId,executionId:fixture.jobId,report});
  const [point]=progressiveReportedPointSources(result);
  const projection=projectSignedProgressivePoint(point.point,point.polar,envelope,runtime,result.mesh_recovery_version);
  await db.update(resultAttempts).set({evidencePayload:projection.evidencePayload,firstOrderFallback:projection.firstOrderFallback,
    qualityWarnings:projection.qualityWarnings,error:projection.error,finalResidual:projection.finalResidual,
    yPlusAvg:projection.yPlusAvg,yPlusMax:projection.yPlusMax,nCells:projection.nCells}).where(eq(resultAttempts.id,fixture.resultAttemptId));
  const delivery={solverId,promiseId,engineJobId:fixture.jobId,aoaDeg:alpha,engineCaseSlug:fixture.caseSlug,
    remoteResultId:randomUUID(),remoteResultAttemptId:randomUUID(),resultAttemptId:fixture.resultAttemptId,
    progressiveEvidence:{sequence:1,reportContentSignature:stored.contentSignature,pointContentSignature:point.contentSignature}};
  if(firstWake&&firstWakeAuthority) {
    await db.update(simJobs).set({status:'ingesting',ingestedAt:null,finishedAt:null}).where(eq(simJobs.id,fixture.jobId));
    await db.execute(querySql`UPDATE progressive_cfd_attempts SET outcome='running',finished_at=NULL,lease_until=clock_timestamp()+interval '5 minutes'
      WHERE token=${token}::uuid`);
    await db.execute(querySql`UPDATE progressive_cfd_units SET state='leased',lease_token=${token}::uuid,lease_owner='original FAST owner',
      lease_until=clock_timestamp()+interval '5 minutes' WHERE id=${unitId}::uuid`);
    const previous=process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;process.env.AIRFOILFOAM_DEPLOYMENT_ROLE='hub';
    try {await recordProgressiveRemoteEvidenceReceipt(db,delivery);} finally {
      if(previous===undefined)delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE=previous;
    }
    await db.execute(querySql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp() WHERE token=${token}::uuid`);
    await db.execute(querySql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL WHERE id=${unitId}::uuid`);
    await db.update(simJobs).set({status:'done',ingestedAt:new Date(),finishedAt:new Date()}).where(eq(simJobs.id,fixture.jobId));
  } else {
    await db.execute(querySql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds)
      VALUES(${token}::uuid,${fixture.resultAttemptId}::uuid,${analysisContentHash(projection.evidencePayload)},${firstWake?30:900})`);
    await db.execute(querySql`INSERT INTO progressive_remote_evidence_receipts(sim_job_id,sequence,point_content_signature,result_attempt_id,remote_result_id,remote_result_attempt_id,storage_only)
      VALUES(${fixture.jobId}::uuid,1,${point.contentSignature},${fixture.resultAttemptId}::uuid,${delivery.remoteResultId}::uuid,${delivery.remoteResultAttemptId}::uuid,false)`);
  }
  await db.delete(resultClassifications).where(eq(resultClassifications.resultAttemptId,fixture.resultAttemptId));
  await db.update(results).set({status:'pending',source:'queued',simJobId:null,engineJobId:null,engineCaseSlug:null,
    currentResultAttemptId:null,currentResultInterpretationId:null,currentCanonicalSelectionId:null}).where(eq(results.id,fixture.resultId));
  const path=resolve(MEDIA_ROOT,`${PREFIX}/${'unselected-retained-fast-'+label}/manifest.json`);
  mkdirSync(dirname(path),{recursive:true});writeFileSync(path,fixture.manifestBytes);
  const previousRole=process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;process.env.AIRFOILFOAM_DEPLOYMENT_ROLE='hub';
  onTestFinished(()=>{if(previousRole===undefined)delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE=previousRole;});
  return {...fixture,campaignId,generationId,unitId,workId,token,reviewSha256,windowId,delivery};
}

async function ownRetainedFailedFit(fixture: Awaited<ReturnType<typeof createRetainedFailedFastFixture>>) {
  const prediction=analysisContentHash({fixture:fixture.resultAttemptId});
  await db.execute(querySql`INSERT INTO neuralfoil_predictions(id,epoch_id,target_id,payload)
    SELECT ${prediction},g.epoch_id,w.target_id,'{"kind":"prediction","method":"neuralfoil","cfd_evidence":false,"alpha":[],"coefficients":[]}'::jsonb
    FROM progressive_work w JOIN progressive_generations g ON g.id=w.generation_id WHERE w.id=${fixture.workId}::uuid`);
  await db.execute(querySql`UPDATE progressive_polar_fit_work SET state='leased',lease_token=${randomUUID()}::uuid,
    lease_owner='independent fit owner',lease_until=clock_timestamp()+interval '1 hour' WHERE prediction_id=${prediction}`);
  return prediction;
}

async function releaseRetainedFailedFit(prediction: string) {
  await db.execute(querySql`UPDATE progressive_polar_fit_work SET state='pending',lease_token=NULL,lease_owner=NULL,lease_until=NULL
    WHERE prediction_id=${prediction}`);
}

async function retainFirstWakeFit(fixture: Awaited<ReturnType<typeof createRetainedFailedFastFixture>>,
  owner:'leased'|'ready'|'policy-refresh') {
  const prediction=await ownRetainedFailedFit(fixture);
  if(owner==='leased')return {prediction,model:null};
  const model=analysisContentHash({prediction,kind:'existing-diagnostic-media-test-estimate'});
  await db.execute(querySql`INSERT INTO progressive_polar_models(id,prediction_id,source_signature,request,response)
    VALUES(${model},${prediction},${analysisContentHash({prediction})},'{"fixture":"existing estimate"}',
      '{"estimate":{"alpha":[-1,0,1],"curves":{"composite":{"coefficients":[{"cl":-0.1,"cd":0.01},{"cl":0,"cd":0.009},{"cl":0.1,"cd":0.01}]}}}}')`);
  await db.execute(querySql`UPDATE progressive_polar_fit_work SET state=${owner==='ready'?'ready':'pending'},
    model_id=${owner==='ready'?model:null},policy_refresh_model_id=${owner==='policy-refresh'?model:null},
    policy_refresh_policy_id=${owner==='policy-refresh'?'prior reviewed policy':null},lease_token=NULL,lease_owner=NULL,lease_until=NULL
    WHERE prediction_id=${prediction}`);
  return {prediction,model};
}

async function publishFirstWakeExclusion(
  fixture: Awaited<ReturnType<typeof createRetainedFailedFastFixture>>,
  fault?: "observation"|"history"|"contributor"|"reason"|"wrong-result"|"malformed-exclusions",
) {
  const prediction=await ownRetainedFailedFit(fixture);
  const model=analysisContentHash({prediction,kind:"retained-exclusion",fault:fault??null});
  const [basis]=await db.execute(querySql`SELECT target_id,epoch_id FROM neuralfoil_predictions WHERE id=${prediction}`);
  const reason="rans-unverified-momentum-scheme";
  const observation={
    observation_id:"attempt-"+fixture.resultAttemptId, attempt_id:fixture.resultAttemptId,
    result_id:fault==="wrong-result"?randomUUID():fixture.resultId, target_signature:basis.target_id,
    eligible:false, coefficients:null, standard_error:null, exclusion_reason:reason,
    method:"openfoam_fast",alpha:0,numerical_convergence:"unconverged",
  };
  const request={epoch_id:basis.epoch_id,observations:fault==="observation"?[observation,observation]:[observation],
    histories:fault==="history"?[{observation}]:[]};
  const response={estimate:{prior_prediction_id:prediction,target_signature:basis.target_id,best_method:"neuralfoil",
    excluded:fault==="malformed-exclusions"?{}:[{observation_id:observation.observation_id,reason:fault==="reason"?"different":reason}],
    contributors:fault==="contributor"?[observation]:[]}};
  await db.execute(querySql`INSERT INTO progressive_polar_models(id,prediction_id,source_signature,request,response)
    VALUES(${model},${prediction},${analysisContentHash({prediction})},${JSON.stringify(request)}::jsonb,${JSON.stringify(response)}::jsonb)`);
  await db.execute(querySql`INSERT INTO progressive_polar_model_evidence(model_id,attempt_token,result_attempt_id)
    VALUES(${model},${fixture.token}::uuid,${fixture.resultAttemptId}::uuid)`);
  await db.execute(querySql`UPDATE progressive_polar_fit_work SET state='ready',model_id=${model},
    lease_token=NULL,lease_owner=NULL,lease_until=NULL WHERE prediction_id=${prediction}`);
  await db.execute(querySql`INSERT INTO progressive_model_publications(model_id) VALUES(${model}) ON CONFLICT DO NOTHING`);
  const [proof]=await db.execute(querySql`SELECT ${fixture.resultAttemptId}::uuid=ANY(dependencies) AS bound,allowed
    FROM progressive_model_publications WHERE model_id=${model}`);
  expect(proof?.bound).toBe(true);
  if(!fault)expect(proof?.allowed).toBe(true);
  return {prediction,model};
}

async function retainedFirstWakeProtectedState(fixture: Awaited<ReturnType<typeof createRetainedFailedFastFixture>>) {
  const original=await unselectedMediaScientificState(fixture);
  const {repairs:_repairs,...retained}=original.retained;
  const [authority]=await db.execute(querySql`SELECT
    (SELECT to_jsonb(w) FROM progressive_work w WHERE id=${fixture.workId}::uuid) AS work,
    (SELECT to_jsonb(a) FROM progressive_cfd_attempts a WHERE token=${fixture.token}::uuid) AS attempt,
    (SELECT jsonb_agg(to_jsonb(e)) FROM progressive_cfd_evidence e WHERE e.result_attempt_id=${fixture.resultAttemptId}::uuid) AS evidence,
    (SELECT to_jsonb(p) FROM progressive_first_wake_policies p WHERE review_sha256=${fixture.reviewSha256??''}) AS policy,
    (SELECT to_jsonb(g) FROM progressive_first_wake_grants g WHERE unit_id=${fixture.unitId}::uuid) AS grant,
    (SELECT to_jsonb(c) FROM progressive_first_wake_claims c WHERE unit_id=${fixture.unitId}::uuid) AS claim,
    (SELECT to_jsonb(w) FROM registered_short_work_only_windows w WHERE id=${fixture.windowId??null}::uuid) AS window,
    (SELECT to_jsonb(d) FROM progressive_first_wake_disables d WHERE review_sha256=${fixture.reviewSha256??''}) AS disabled,
    (SELECT jsonb_agg(to_jsonb(fit) ORDER BY fit.prediction_id) FROM progressive_polar_fit_work fit
      JOIN neuralfoil_predictions prediction ON prediction.id=fit.prediction_id
      JOIN progressive_work w ON w.target_id=prediction.target_id WHERE w.id=${fixture.workId}::uuid) AS fits,
    (SELECT jsonb_agg(to_jsonb(model) ORDER BY model.id) FROM progressive_polar_models model
      JOIN neuralfoil_predictions prediction ON prediction.id=model.prediction_id
      JOIN progressive_work w ON w.target_id=prediction.target_id WHERE w.id=${fixture.workId}::uuid) AS models,
    (SELECT jsonb_agg(to_jsonb(publication) ORDER BY publication.model_id) FROM progressive_model_publications publication
      JOIN progressive_polar_models model ON model.id=publication.model_id JOIN neuralfoil_predictions prediction ON prediction.id=model.prediction_id
      JOIN progressive_work w ON w.target_id=prediction.target_id WHERE w.id=${fixture.workId}::uuid) AS publications`);
  return {scientific:original.scientific,retained,authority};
}

async function unselectedMediaScientificState(fixture: Fixture) {
  const scientific = await selectedMediaScientificState(db, fixture);
  const [retained] = await db.execute(querySql`SELECT
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM solver_evidence_artifacts item WHERE item.result_id=${fixture.resultId}::uuid) AS artifacts,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM solver_evidence_archives item WHERE item.result_id=${fixture.resultId}::uuid) AS archives,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.archive_id,item.member_path) FROM solver_evidence_artifact_members item
      JOIN solver_evidence_archives archive ON archive.id=item.archive_id WHERE archive.result_id=${fixture.resultId}::uuid) AS members,
    (SELECT jsonb_agg(to_jsonb(blob) ORDER BY blob.id) FROM solver_evidence_blobs blob
      JOIN solver_evidence_archives archive ON archive.blob_id=blob.id WHERE archive.result_id=${fixture.resultId}::uuid) AS blobs,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM force_history item WHERE item.result_id=${fixture.resultId}::uuid) AS histories,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM sim_jobs item WHERE item.airfoil_id=${fixture.airfoilId}::uuid) AS jobs,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM result_classifications item WHERE item.airfoil_id=${fixture.airfoilId}::uuid) AS classifications,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM field_color_scales item WHERE item.airfoil_id=${fixture.airfoilId}::uuid
      AND item.render_profile_key='default:v1:zoom2') AS public_scales,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM result_media item WHERE item.result_id=${fixture.resultId}::uuid
      AND item.render_profile_key='default:v1:zoom2') AS public_media,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM polar_fit_sets item WHERE item.airfoil_id=${fixture.airfoilId}::uuid) AS fits,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM polar_compatibility_fit_sets item WHERE item.airfoil_id=${fixture.airfoilId}::uuid) AS compatible_fits,
    (SELECT jsonb_agg(to_jsonb(item) ORDER BY item.id) FROM result_media_repairs item WHERE item.result_id=${fixture.resultId}::uuid) AS repairs`);
  return { scientific, retained };
}

async function unselectedMediaRows(fixture: Fixture) {
  return {
    media: await db.select().from(resultMedia).where(eq(resultMedia.resultId, fixture.resultId)).orderBy(resultMedia.id),
    scales: await db.select().from(fieldColorScales).where(eq(fieldColorScales.airfoilId, fixture.airfoilId)).orderBy(fieldColorScales.id),
    extents: await db.select().from(resultFieldExtents).where(eq(resultFieldExtents.resultId, fixture.resultId)).orderBy(resultFieldExtents.id),
    bindings: await db.execute(querySql`SELECT to_jsonb(binding) AS binding,to_jsonb(blob) AS blob
      FROM result_media_storage_bindings binding JOIN result_media media ON media.id=binding.result_media_id
      JOIN result_media_blobs blob ON blob.id=binding.blob_id WHERE media.result_id=${fixture.resultId}::uuid ORDER BY media.id`),
  };
}

/** Reproduce an authentic pre-fix split commit using the unchanged legacy
 * recovery entry point and every source/claim guard supplied by the handler.
 * Only the new accounting callback is absent, as it was in older releases. */
async function withLegacyRetainedMediaCommit(run: () => Promise<void>) {
  const original=unselectedAttemptMediaRecovery.recoverUnselectedAttemptMedia;
  let committed=false;
  const recovery=vi.spyOn(unselectedAttemptMediaRecovery,'recoverUnselectedAttemptMedia').mockImplementation(async opts=>{
    if(opts.mode!=='apply'||committed)return original(opts);
    const {completeRepair:_completion,...legacy}=opts;
    await original(legacy);
    committed=true;
    throw new Error('isolated historical loss after committed diagnostics');
  });
  try {await run();expect(committed).toBe(true);} finally {recovery.mockRestore();}
}

beforeAll(async () => {
  const [medium] = await db
    .insert(mediums)
    .values({
      slug: `${PREFIX}-medium`,
      name: `${PREFIX} medium`,
      phase: "gas",
      density: 1.225,
      viscosityModel: "constant",
      constantDynamicViscosity: 1.8375e-5,
      dynamicViscosity: 1.8375e-5,
      kinematicViscosity: 1.5e-5,
      speedOfSound: 357.14285714285717,
    })
    .returning();
  setupIds.medium = medium.id;
  const [flow] = await db
    .insert(flowConditions)
    .values({
      slug: `${PREFIX}-flow`,
      name: `${PREFIX} flow`,
      mediumId: medium.id,
      speedMps: 25,
      density: 1.225,
      dynamicViscosity: 1.8375e-5,
      kinematicViscosity: 1.5e-5,
      mach: 0.07,
    })
    .returning();
  flowId = flow.id;
  const [reference] = await db
    .insert(referenceGeometryProfiles)
    .values({
      slug: `${PREFIX}-geometry`,
      name: `${PREFIX} geometry`,
      geometryType: "airfoil_2d",
      referenceLengthKind: "chord",
      referenceLengthM: 0.15,
    })
    .returning();
  referenceGeometryId = reference.id;
  const [boundary] = await db
    .insert(boundaryProfiles)
    .values({
      slug: `${PREFIX}-boundary`,
      name: `${PREFIX} boundary`,
    })
    .returning();
  setupIds.boundary = boundary.id;
  const [mesh] = await db
    .insert(meshProfiles)
    .values({ slug: `${PREFIX}-mesh`, name: `${PREFIX} mesh` })
    .returning();
  setupIds.mesh = mesh.id;
  const [solver] = await db
    .insert(solverProfiles)
    .values({ slug: `${PREFIX}-solver`, name: `${PREFIX} solver` })
    .returning();
  setupIds.solver = solver.id;
  const [scheduling] = await db
    .insert(schedulingProfiles)
    .values({
      slug: `${PREFIX}-scheduling`,
      name: `${PREFIX} scheduling`,
    })
    .returning();
  setupIds.scheduling = scheduling.id;
  const [output] = await db
    .insert(outputProfiles)
    .values({ slug: `${PREFIX}-output`, name: `${PREFIX} output` })
    .returning();
  setupIds.output = output.id;
  const [sweep] = await db
    .insert(sweepDefinitions)
    .values({
      slug: `${PREFIX}-sweep`,
      name: `${PREFIX} sweep`,
      aoaList: [6],
    })
    .returning();
  setupIds.sweep = sweep.id;
  const [legacy] = await db
    .insert(boundaryConditions)
    .values({
      slug: `${PREFIX}-legacy`,
      name: `${PREFIX} legacy`,
      mediumId: medium.id,
      reynolds: 250_000,
      referenceChordM: 0.15,
      speedMps: 25,
      density: 1.225,
      dynamicViscosity: 1.8375e-5,
      kinematicViscosity: 1.5e-5,
      mach: 0.07,
      aoaList: [6],
    })
    .returning();
  bcId = legacy.id;
  const [preset] = await db
    .insert(simulationPresets)
    .values({
      slug: `${PREFIX}-preset`,
      name: `${PREFIX} preset`,
      flowConditionId: flow.id,
      referenceGeometryProfileId: reference.id,
      boundaryProfileId: boundary.id,
      meshProfileId: mesh.id,
      solverProfileId: solver.id,
      schedulingProfileId: scheduling.id,
      outputProfileId: output.id,
      sweepDefinitionId: sweep.id,
      legacyBoundaryConditionId: legacy.id,
      enabled: false,
    })
    .returning();
  presetId = preset.id;
  const resolved = await ensureSimulationPresetRevision(db, preset.id);
  if (!resolved) throw new Error("media repair test revision required");
  revisionId = resolved.revision.id;
  if (!resolved.revision.solverImplementationId) {
    throw new Error("media repair test solver implementation required");
  }
  solverImplementationId = resolved.revision.solverImplementationId;
});

afterAll(async () => {
  if (campaignIds.length) {
    await db.delete(simCampaigns).where(inArray(simCampaigns.id, campaignIds));
  }
  const fixtureRevisionIds=[revisionId,...(firstWakeMediaProfiles.presets.length?(await db.select({id:simulationPresetRevisions.id})
    .from(simulationPresetRevisions).where(inArray(simulationPresetRevisions.presetId,firstWakeMediaProfiles.presets))).map(row=>row.id):[])].filter(Boolean);
  if (fixtureRevisionIds.length) {
    await db
      .delete(simUransVerifyQueue)
      .where(inArray(simUransVerifyQueue.revisionId, fixtureRevisionIds));
    await db
      .delete(resultClassifications)
      .where(inArray(resultClassifications.simulationPresetRevisionId, fixtureRevisionIds));
    await db
      .update(results)
      .set({ currentResultAttemptId: null })
      .where(inArray(results.simulationPresetRevisionId, fixtureRevisionIds));
    await db
      .delete(results)
      .where(inArray(results.simulationPresetRevisionId, fixtureRevisionIds));
    await db
      .delete(simJobs)
      .where(inArray(simJobs.simulationPresetRevisionId, fixtureRevisionIds));
  }
  if (evidenceBlobIds.length) {
    await db
      .delete(solverEvidenceBlobs)
      .where(inArray(solverEvidenceBlobs.id, evidenceBlobIds));
  }
  if (mediaBlobIds.length) {
    await db
      .delete(resultMediaBlobs)
      .where(inArray(resultMediaBlobs.id, mediaBlobIds));
  }
  if(nativeSteadyRuntimeIds.length)await db.delete(solverRuntimeBuilds).where(inArray(solverRuntimeBuilds.id,nativeSteadyRuntimeIds));
  if (airfoilIds.length)
    await db.delete(airfoils).where(inArray(airfoils.id, airfoilIds));
  if (categoryIds.length)
    await db.delete(categories).where(inArray(categories.id, categoryIds));
  if(firstWakeMediaProfiles.presets.length)
    await db.delete(simulationPresets).where(inArray(simulationPresets.id,firstWakeMediaProfiles.presets));
  if(firstWakeMediaProfiles.meshes.length)
    await db.delete(meshProfiles).where(inArray(meshProfiles.id,firstWakeMediaProfiles.meshes));
  if(firstWakeMediaProfiles.solver)await db.delete(solverProfiles).where(eq(solverProfiles.id,firstWakeMediaProfiles.solver));
  if(firstWakeMediaProfiles.flow)await db.execute(querySql`DELETE FROM flow_conditions f WHERE id=${firstWakeMediaProfiles.flow}::uuid
    AND NOT EXISTS(SELECT FROM simulation_presets p WHERE p.flow_condition_id=f.id)
    AND NOT EXISTS(SELECT FROM sim_campaign_conditions c WHERE c.flow_condition_id=f.id)`);
  if(firstWakeMediaProfiles.geometry)await db.execute(querySql`DELETE FROM reference_geometry_profiles g WHERE id=${firstWakeMediaProfiles.geometry}::uuid
    AND NOT EXISTS(SELECT FROM simulation_presets p WHERE p.reference_geometry_profile_id=g.id)
    AND NOT EXISTS(SELECT FROM sim_campaign_conditions c WHERE c.reference_geometry_profile_id=g.id)`);
  if (presetId)
    await db
      .delete(simulationPresets)
      .where(eq(simulationPresets.id, presetId));
  if (bcId)
    await db.delete(boundaryConditions).where(eq(boundaryConditions.id, bcId));
  if (flowId)
    await db.delete(flowConditions).where(eq(flowConditions.id, flowId));
  if (referenceGeometryId) {
    await db
      .delete(referenceGeometryProfiles)
      .where(eq(referenceGeometryProfiles.id, referenceGeometryId));
  }
  if (setupIds.boundary)
    await db
      .delete(boundaryProfiles)
      .where(eq(boundaryProfiles.id, setupIds.boundary));
  if (setupIds.mesh)
    await db.delete(meshProfiles).where(eq(meshProfiles.id, setupIds.mesh));
  if (setupIds.solver)
    await db
      .delete(solverProfiles)
      .where(eq(solverProfiles.id, setupIds.solver));
  if (setupIds.scheduling)
    await db
      .delete(schedulingProfiles)
      .where(eq(schedulingProfiles.id, setupIds.scheduling));
  if (setupIds.output)
    await db
      .delete(outputProfiles)
      .where(eq(outputProfiles.id, setupIds.output));
  if (setupIds.sweep)
    await db
      .delete(sweepDefinitions)
      .where(eq(sweepDefinitions.id, setupIds.sweep));
  if (setupIds.medium)
    await db.delete(mediums).where(eq(mediums.id, setupIds.medium));
  await sql.end();
  rmSync(MEDIA_ROOT, { recursive: true, force: true });
  if (previousMediaDir == null) delete process.env.MEDIA_DIR;
  else process.env.MEDIA_DIR = previousMediaDir;
  vi.resetConfig();
});

describe("durable result media repair", () => {
  it.each([false, true])(
    "publishes only the exact repaired original-sweep FULL, with independently accepted PRECALC (remote PRECALC=%s)",
    async (remotePrecalc) => {
      await withOriginalSweepFullMedia(
        remotePrecalc,
        async (connection, context) => {
          const { full, precalc, unitId } = context;
          const [precalcBefore] = await connection
            .select()
            .from(results)
            .where(eq(results.id, precalc.resultId));
          expect(precalcBefore).toMatchObject({
            status: "done",
            simJobId: context.precalcJobId,
            currentResultAttemptId: precalc.resultAttemptId,
          });
          expect(
            (
              await connection
                .select()
                .from(resultClassifications)
                .where(
                  eq(resultClassifications.resultAttemptId, precalc.resultAttemptId),
                )
            )[0].state,
          ).toBe("accepted");
          await connection.execute(
            querySql`UPDATE progressive_cfd_units SET active_seconds=active_seconds+1e-10 WHERE id=${unitId}::uuid`,
          );
          const before = await steadyRecoverySnapshot(
            connection,
            context.fullJobId,
            context.generationId,
          );
          const rawBefore = await connection
            .select()
            .from(resultAttempts)
            .where(
              inArray(resultAttempts.id, [
                full.resultAttemptId,
                precalc.resultAttemptId,
                context.trigger.resultAttemptId,
              ]),
            )
            .orderBy(resultAttempts.id);
          const plans = () =>
            connection.execute(querySql`SELECT to_jsonb(plan) AS plan,to_jsonb(claim) AS claim FROM progressive_cfd_recovery_plans plan
                  JOIN progressive_cfd_recovery_claims claim ON claim.recovery_plan_id=plan.id WHERE plan.unit_id=${unitId}::uuid ORDER BY plan.ordinal`);
          const plansBefore = await plans();
          const [repair] = await connection
            .select()
            .from(resultMediaRepairs)
            .where(eq(resultMediaRepairs.resultId, full.resultId));
          expect(repair).toMatchObject({
            state: "done",
            downstreamFinalizedAt: null,
            resultAttemptId: full.resultAttemptId,
          });
          const publish = (target = connection) =>
            publishRepairedResultAttempt({
              db: target,
              resultId: full.resultId,
              resultAttemptId: full.resultAttemptId,
              repairId: repair.id,
              evidenceSignature: repair.evidenceSignature,
            });
          if (remotePrecalc) {
            const senders =
              await connection.execute(querySql`SELECT solver_id,sim_job_id FROM progressive_remote_dispatches
                    WHERE sim_job_id IN (${context.precalcJobId}::uuid,${context.fullJobId}::uuid)`);
            expect(new Set(senders.map((row) => row.solver_id)).size).toBe(2);
            for (const scenario of [
              "revoked-precalc-sender",
              "active-precalc-promise",
              "changed-precalc-signed-request",
              "cold-precalc-report",
            ]) {
              const restore = new Error(
                `Restore independent PRECALC source ${scenario}`,
              );
              await connection
                .transaction(async (nested) => {
                  const target = nested as unknown as DB;
                  if (scenario === "revoked-precalc-sender")
                    await target.execute(querySql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()
                        WHERE id=(SELECT solver_id FROM progressive_remote_dispatches WHERE sim_job_id=${context.precalcJobId}::uuid)`);
                  else if (scenario === "active-precalc-promise")
                    await target.execute(querySql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour'
                        WHERE id=(SELECT promise_id FROM progressive_remote_dispatches WHERE sim_job_id=${context.precalcJobId}::uuid)`);
                  else if (scenario === "cold-precalc-report") {
                    // Keep the immutable public report. A cold predecessor must wait,
                    // rather than hydrate an archive under publication locks.
                    await target.execute(querySql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
                        SELECT * FROM public.progressive_remote_reports WHERE sim_job_id IN (${context.precalcJobId}::uuid,${context.fullJobId}::uuid)`);
                    await target.execute(querySql`UPDATE progressive_remote_reports SET archived_at=clock_timestamp()
                        WHERE sim_job_id=${context.precalcJobId}::uuid`);
                  } else
                    await target.execute(querySql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{engineRequest,solver,urans_fidelity}','"full"')
                        WHERE id=${context.precalcJobId}::uuid`);
                  expect(await publish(target), scenario).toBe("waiting");
                  expect(
                    (
                      await target
                        .select()
                        .from(results)
                        .where(eq(results.id, full.resultId))
                    )[0].currentResultAttemptId,
                  ).toBeNull();
                  expect(
                    await target.execute(
                      querySql`SELECT successor_unit_id FROM progressive_cfd_evidence_reuses WHERE successor_unit_id=${unitId}::uuid`,
                    ),
                  ).toHaveLength(0);
                  throw restore;
                })
                .catch((error) => {
                  if (error !== restore) throw error;
                });
            }
          }
          expect(await publish()).toBe("published");
          const [cell] = await connection
            .select()
            .from(results)
            .where(eq(results.id, full.resultId));
          expect(cell).toMatchObject({
            status: "done",
            source: "solved",
            regime: "urans",
            fidelity: "urans_full",
            currentResultAttemptId: full.resultAttemptId,
            simJobId: context.fullJobId,
            simulationPresetRevisionId: context.fullRevisionId,
          });
          expect(
            (
              await connection
                .select()
                .from(resultClassifications)
                .where(
                  eq(resultClassifications.resultAttemptId, full.resultAttemptId),
                )
            )[0],
          ).toMatchObject({ state: "accepted", reasons: [] });
          const [parent] = await connection
            .select()
            .from(results)
            .where(eq(results.id, precalc.resultId));
          // Supersession retires the public pointer; the exact PRECALC attempt
          // stays immutable history and must still authorize this FULL's replay.
          expect(parent).toEqual({
            ...precalcBefore,
            currentResultAttemptId: null,
            updatedAt: expect.any(Date),
          });
          const [prior] = await connection
            .select()
            .from(resultClassifications)
            .where(
              eq(resultClassifications.resultAttemptId, precalc.resultAttemptId),
            );
          expect(prior).toMatchObject({
            state: "superseded_by_urans",
            supersededByResultId: full.resultId,
          });
          expect(
            await publish(),
            "An exact replay may follow only this FULL's supersession",
          ).toBe("published");
          expect(
            await finalizeSatisfiedResultMediaRepairs(connection, {
              resultId: full.resultId,
            }),
          ).toMatchObject({ finalized: 1 });
          expect(
            await finalizeSatisfiedResultMediaRepairs(connection, {
              resultId: full.resultId,
            }),
          ).toMatchObject({ finalized: 0 });
          expect(
            (
              await connection
                .select()
                .from(resultMediaRepairs)
                .where(eq(resultMediaRepairs.id, repair.id))
            )[0].downstreamFinalizedAt,
          ).not.toBeNull();
          const replayState = (target: DB) => target.execute(querySql`SELECT
            (SELECT jsonb_agg(to_jsonb(cell) ORDER BY cell.id) FROM results cell
              WHERE cell.airfoil_id=${full.airfoilId}::uuid) AS cells,
            (SELECT jsonb_agg(to_jsonb(raw) ORDER BY raw.id) FROM result_attempts raw
              WHERE raw.airfoil_id=${full.airfoilId}::uuid) AS attempts,
            (SELECT jsonb_agg(to_jsonb(quality) ORDER BY quality.id) FROM result_classifications quality
              WHERE quality.airfoil_id=${full.airfoilId}::uuid) AS classifications,
            (SELECT jsonb_agg(to_jsonb(media) ORDER BY media.id) FROM result_media media
              WHERE media.result_id IN (${full.resultId}::uuid,${precalc.resultId}::uuid)) AS media,
            (SELECT to_jsonb(reuse) FROM progressive_cfd_evidence_reuses reuse
              WHERE reuse.successor_unit_id=${unitId}::uuid) AS reuse,
            (SELECT to_jsonb(unit) FROM progressive_cfd_units unit
              WHERE unit.id=${unitId}::uuid) AS unit,
            (SELECT to_jsonb(work) FROM progressive_work work JOIN progressive_cfd_units unit ON unit.work_id=work.id
              WHERE unit.id=${unitId}::uuid) AS work,
            (SELECT to_jsonb(repair) FROM result_media_repairs repair WHERE repair.id=${repair.id}::uuid) AS repair`);
          for (const scenario of ["foreign-precalc-supersession", "alternate-selected-full"]) {
            const restoredBefore = await replayState(connection);
            const restore = new Error(`Restore published FULL replay ${scenario}`);
            await connection.transaction(async (nested) => {
              const target = nested as unknown as DB;
              if (scenario === "foreign-precalc-supersession") {
                const changed = await target.update(resultClassifications)
                  .set({ supersededByResultId: context.trigger.resultId })
                  .where(eq(resultClassifications.resultAttemptId, precalc.resultAttemptId))
                  .returning({ id: resultClassifications.resultAttemptId });
                expect(changed).toEqual([{ id: precalc.resultAttemptId }]);
              } else {
                await selectAlternateAcceptedMediaAttempt(target, full);
              }
              const beforeRefusal = await replayState(target);
              expect(await publish(target), `Published FULL replay: ${scenario}`).toBe("waiting");
              expect(await replayState(target), scenario).toEqual(beforeRefusal);
              expect(await steadyRecoverySnapshot(target, context.fullJobId, context.generationId), scenario).toEqual(before);
              throw restore;
            }).catch(error => {
              if (error !== restore) throw error;
            });
            expect(await replayState(connection), `Rolled back ${scenario}`).toEqual(restoredBefore);
            expect(await publish(), `Restored published FULL replay: ${scenario}`).toBe("published");
          }
          expect(
            await connection.execute(querySql`SELECT unit.state,reuse.source_attempt_token,reuse.source_result_attempt_id,
                  reuse.source_generation_id,reuse.source_execution_recipe_id,reuse.source_evidence_signature FROM progressive_cfd_units unit
                  JOIN progressive_cfd_evidence_reuses reuse ON reuse.successor_unit_id=unit.id WHERE unit.id=${unitId}::uuid`),
          ).toEqual([
            expect.objectContaining({
              state: "complete",
              source_attempt_token: context.token,
              source_result_attempt_id: full.resultAttemptId,
              source_generation_id: context.generationId,
              source_execution_recipe_id: analysisContentHash({
                sourceRevisionId: context.sourceRevisionId,
                recipe: (plansBefore[1].plan as { recipe: unknown }).recipe,
              }),
              source_evidence_signature: analysisContentHash(
                rawBefore.find((raw) => raw.id === full.resultAttemptId)!
                  .evidencePayload,
              ),
            }),
          ]);
          const videos = await connection
            .select()
            .from(resultMedia)
            .where(
              and(
                eq(resultMedia.resultAttemptId, full.resultAttemptId),
                eq(resultMedia.kind, "video"),
              ),
            );
          expect(videos).toHaveLength(2);
          expect(
            videos.every(
              (video) =>
                video.evidenceSha256 === full.manifestSha &&
                Number(video.byteSize) > 0 &&
                video.colorScaleId &&
                video.sha256,
            ),
          ).toBe(true);
          expect(
            await steadyRecoverySnapshot(
              connection,
              context.fullJobId,
              context.generationId,
            ),
          ).toEqual(before);
          expect(await plans()).toEqual(plansBefore);
          expect(
            await connection
              .select()
              .from(resultAttempts)
              .where(
                inArray(resultAttempts.id, [
                  full.resultAttemptId,
                  precalc.resultAttemptId,
                  context.trigger.resultAttemptId,
                ]),
              )
              .orderBy(resultAttempts.id),
          ).toEqual(rawBefore);
          const app = await steadyRecoveryPublicApi(connection);
          try {
            const [airfoil] = await connection
              .select()
              .from(airfoils)
              .where(eq(airfoils.id, full.airfoilId));
            const response = await app.inject({
              method: "GET",
              url: `/api/airfoils/${airfoil.slug}/sim?resultId=${full.resultId}`,
            });
            expect(response.statusCode, response.body).toBe(200);
            expect(response.json()).toMatchObject({
              resultId: full.resultId,
              status: "solved",
              fidelity: "urans_full",
            });
          } finally {
            await app.close();
          }
        },
      );
    },
    30_000,
  );

  it.each(["lineage", "evidence", "ownership"] as const)(
    "refuses original-sweep FULL publication after exact %s proof changes",
    async (group) => {
      await withOriginalSweepFullMedia(false, async (connection, context) => {
        const { full, precalc, unitId } = context;
        const [repair] = await connection
          .select()
          .from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, full.resultId));
        const scenarios =
          group === "lineage"
            ? [
                "missing-first-claim",
                "targeted-first-plan",
                "point-only-first-trigger",
                "targeted-full-plan",
                "missing-full-claim",
                "wrong-diagnostic",
                "changed-full-recipe",
                "changed-original-angles",
                "changed-precalc-angles",
                "changed-parent-job",
                "changed-physical-profile",
                "changed-local-numerics",
                "missing-base-stop",
                "missing-precalc-stop",
                "extra-charged-attempt",
                "over-budget",
              ]
            : group === "evidence"
              ? [
                  "provisional-precalc",
                  "stale-accepted-precalc",
                  "foreign-precalc-supersession",
                  "precalc-video-provenance",
                  "missing-full-video",
                  "invalid-full",
                  "foreign-full-custody",
                  "revoked-full-sender",
                  "changed-full-signed-request",
                  "missing-full-stop",
                ]
              : [
                  "new-owner",
                  "newer-attempt",
                  "alternate-selected-full",
                  "alternate-selected-precalc",
                  "exclude-full",
                  "defer-precalc",
                  "old-plan",
                  "old-epoch",
                ];
        for (const scenario of scenarios) {
          const restore = new Error(`Restore original-sweep refusal ${scenario}`);
          await connection
            .transaction(async (nested) => {
              const target = nested as unknown as DB;
              const replacePlan = async (
                id: string,
                change: (plan: Record<string, unknown>) => void,
              ) => {
                const [saved] = await target.execute(
                  querySql`SELECT to_jsonb(plan) AS plan FROM progressive_cfd_recovery_plans plan WHERE id=${id}::uuid`,
                );
                const claims = await target.execute(
                  querySql`DELETE FROM progressive_cfd_recovery_claims WHERE recovery_plan_id=${id}::uuid RETURNING *`,
                );
                await target.execute(
                  querySql`DELETE FROM progressive_cfd_recovery_plans WHERE id=${id}::uuid`,
                );
                const plan = { ...(saved.plan as Record<string, unknown>) };
                change(plan);
                await target.execute(
                  querySql`INSERT INTO progressive_cfd_recovery_plans SELECT * FROM jsonb_populate_record(NULL::progressive_cfd_recovery_plans,${JSON.stringify(plan)}::jsonb)`,
                );
                for (const claim of claims)
                  await target.execute(
                    querySql`INSERT INTO progressive_cfd_recovery_claims SELECT * FROM jsonb_populate_record(NULL::progressive_cfd_recovery_claims,${JSON.stringify(claim)}::jsonb)`,
                  );
              };
              if (scenario === "missing-first-claim")
                await target.execute(
                  querySql`DELETE FROM progressive_cfd_recovery_claims WHERE attempt_token=${context.precalcToken}::uuid`,
                );
              else if (scenario === "targeted-first-plan")
                await replacePlan(context.firstPlanId, (plan) => {
                  plan.scope = "targeted";
                });
              else if (scenario === "point-only-first-trigger") {
                // A point-only plan requires a real diagnostic receipt FK.
                // Fault only the reader projection; keep canonical lineage valid.
                const canonicalPlans = () => target.execute(querySql`SELECT to_jsonb(plan) AS plan
                  FROM public.progressive_cfd_recovery_plans plan WHERE parent_job_id IN
                    (${context.baseJobId}::uuid,${context.precalcJobId}::uuid) ORDER BY plan.id`);
                const plansBefore = await canonicalPlans();
                await target.execute(querySql`CREATE TEMP TABLE progressive_cfd_recovery_plans ON COMMIT DROP AS
                  SELECT * FROM public.progressive_cfd_recovery_plans WHERE parent_job_id IN
                    (${context.baseJobId}::uuid,${context.precalcJobId}::uuid)`);
                expect(await target.execute(querySql`UPDATE progressive_cfd_recovery_plans SET diagnostic_attempt_id=NULL,
                  diagnostic_point_content_signature=${"0".repeat(64)} WHERE id=${context.firstPlanId}::uuid RETURNING id`))
                  .toEqual([{ id: context.firstPlanId }]);
                expect(await canonicalPlans()).toEqual(plansBefore);
              }
              else if (scenario === "targeted-full-plan")
                await replacePlan(context.fullPlanId, (plan) => {
                  plan.scope = "targeted";
                });
              else if (scenario === "missing-full-claim")
                await target.execute(
                  querySql`DELETE FROM progressive_cfd_recovery_claims WHERE attempt_token=${context.token}::uuid`,
                );
              else if (scenario === "wrong-diagnostic")
                await replacePlan(context.fullPlanId, (plan) => {
                  plan.diagnostic_attempt_id = context.trigger.resultAttemptId;
                });
              else if (scenario === "changed-full-recipe")
                await replacePlan(context.fullPlanId, (plan) => {
                  plan.recipe = { ...(plan.recipe as object), unapproved: true };
                });
              else if (
                scenario === "changed-original-angles" ||
                scenario === "changed-precalc-angles"
              )
                await target.execute(querySql`UPDATE sim_jobs
                      SET request_payload=jsonb_set(request_payload,'{engineRequest,aoa,angles}','[-1,0]') WHERE id=${scenario === "changed-original-angles" ? context.baseJobId : context.precalcJobId}::uuid`);
              else if (scenario === "changed-parent-job")
                await target
                  .update(simJobs)
                  .set({ parentJobId: context.baseJobId })
                  .where(eq(simJobs.id, context.fullJobId));
              else if (scenario === "changed-physical-profile")
                await target.execute(querySql`UPDATE simulation_preset_revisions SET snapshot=jsonb_set(snapshot,'{flowState,speedMps}','26')
                      WHERE id=${context.precalcRevisionId}::uuid`);
              else if (scenario === "changed-local-numerics")
                await target.execute(querySql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
                      '{engineRequest,solver,transient_max_courant}','9') WHERE id=${context.precalcJobId}::uuid`);
              else if (
                scenario === "missing-base-stop" ||
                scenario === "missing-precalc-stop" ||
                scenario === "missing-full-stop"
              )
                await target.execute(querySql`DELETE FROM progressive_cfd_execution_stops
                      WHERE sim_job_id=${scenario === "missing-base-stop" ? context.baseJobId : scenario === "missing-precalc-stop" ? context.precalcJobId : context.fullJobId}::uuid`);
              else if (scenario === "extra-charged-attempt")
                await target.execute(
                  querySql`UPDATE progressive_cfd_units SET attempts=4 WHERE id=${unitId}::uuid`,
                );
              else if (scenario === "over-budget")
                await target.execute(
                  querySql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds+1 WHERE id=${unitId}::uuid`,
                );
              else if (scenario === "provisional-precalc")
                await target
                  .update(resultClassifications)
                  .set({ state: "needs_urans" })
                  .where(
                    eq(
                      resultClassifications.resultAttemptId,
                      precalc.resultAttemptId,
                    ),
                  );
              else if (scenario === "stale-accepted-precalc") {
                const [raw] = await target
                  .select()
                  .from(resultAttempts)
                  .where(eq(resultAttempts.id, precalc.resultAttemptId));
                const payload = {
                  ...(raw.evidencePayload as object),
                  frame_track: { ...frameTrack, periods_retained: 0 },
                };
                await target.execute(
                  querySql`DELETE FROM progressive_cfd_evidence WHERE result_attempt_id=${precalc.resultAttemptId}::uuid`,
                );
                await target
                  .update(resultAttempts)
                  .set({ evidencePayload: payload })
                  .where(eq(resultAttempts.id, precalc.resultAttemptId));
                await target.execute(querySql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds)
                        VALUES(${context.precalcToken}::uuid,${precalc.resultAttemptId}::uuid,${analysisContentHash(payload)},600)`);
                await replacePlan(context.fullPlanId, (plan) => {
                  plan.diagnostic_signature = analysisContentHash(payload);
                });
              } else if (scenario === "foreign-precalc-supersession")
                await target
                  .update(resultClassifications)
                  .set({
                    state: "superseded_by_urans",
                    supersededByResultId: context.trigger.resultId,
                  })
                  .where(
                    eq(
                      resultClassifications.resultAttemptId,
                      precalc.resultAttemptId,
                    ),
                  );
              else if (scenario === "precalc-video-provenance")
                await target
                  .update(resultMedia)
                  .set({ evidenceSha256: "0".repeat(64) })
                  .where(
                    and(
                      eq(resultMedia.resultAttemptId, precalc.resultAttemptId),
                      eq(resultMedia.kind, "video"),
                    ),
                  );
              else if (scenario === "missing-full-video")
                await target
                  .delete(resultMedia)
                  .where(
                    and(
                      eq(resultMedia.resultAttemptId, full.resultAttemptId),
                      eq(resultMedia.kind, "video"),
                    ),
                  );
              else if (scenario === "invalid-full")
                await target
                  .update(resultAttempts)
                  .set({ validForPolar: false })
                  .where(eq(resultAttempts.id, full.resultAttemptId));
              else if (scenario === "foreign-full-custody") {
                const custody = () => target.execute(querySql`SELECT to_jsonb(upload) AS upload,
                  to_jsonb(promise) AS promise,to_jsonb(point) AS point
                  FROM public.sync_brokered_evidence_uploads upload
                  JOIN sync_sweep_promises promise ON promise.id=upload.promise_id
                  JOIN sync_sweep_promise_points point ON point.id=upload.promise_point_id
                  WHERE upload.engine_job_id=${context.fullJobId} ORDER BY upload.id`);
                const custodyBefore = await custody();
                expect(custodyBefore).toHaveLength(1);
                await expect(
                  target.transaction((tx) =>
                    tx.execute(querySql`UPDATE sync_brokered_evidence_uploads SET remote_result_attempt_id=${randomUUID()}::uuid
                        WHERE engine_job_id=${context.fullJobId}`),
                  ),
                ).rejects.toThrow("brokered evidence binding requires the exact active promise lease");
                // With a live lease the independent immutable-identity guard
                // must still refuse the same retargeting. Both probes roll back.
                await expect(target.transaction(async (tx) => {
                  await tx.execute(querySql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour'
                    WHERE id=(SELECT promise_id FROM progressive_remote_dispatches WHERE sim_job_id=${context.fullJobId}::uuid)`);
                  await tx.execute(querySql`UPDATE sync_sweep_promise_points SET status='active'
                    WHERE id=(SELECT promise_point_id FROM sync_brokered_evidence_uploads WHERE engine_job_id=${context.fullJobId})`);
                  await tx.execute(querySql`UPDATE sync_brokered_evidence_uploads SET remote_result_attempt_id=${randomUUID()}::uuid
                    WHERE engine_job_id=${context.fullJobId}`);
                })).rejects.toThrow("brokered evidence upload immutable identity cannot change");
                expect(await custody()).toEqual(custodyBefore);
                // Preserve the bound public audit row and fault only this reader's isolated view.
                await target.execute(querySql`CREATE TEMP TABLE sync_brokered_evidence_uploads ON COMMIT DROP AS
                        SELECT * FROM public.sync_brokered_evidence_uploads WHERE engine_job_id=${context.fullJobId}`);
                expect(await target.execute(querySql`UPDATE sync_brokered_evidence_uploads SET remote_result_attempt_id=${randomUUID()}::uuid
                  WHERE engine_job_id=${context.fullJobId} RETURNING id`)).toHaveLength(1);
                expect(await custody()).toEqual(custodyBefore);
              } else if (scenario === "revoked-full-sender")
                await target.execute(querySql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()
                      WHERE id=(SELECT solver_id FROM progressive_remote_dispatches WHERE sim_job_id=${context.fullJobId}::uuid)`);
              else if (scenario === "changed-full-signed-request")
                await target.execute(querySql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
                      '{engineRequest,solver,write_images}','["pressure"]') WHERE id=${context.fullJobId}::uuid`);
              else if (scenario === "new-owner")
                await target.execute(querySql`UPDATE progressive_cfd_units SET state='leased',lease_token=gen_random_uuid(),lease_owner='new owner',
                      lease_until=clock_timestamp()+interval '1 hour' WHERE id=${unitId}::uuid`);
              else if (scenario === "newer-attempt")
                await target.execute(querySql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,started_at,outcome)
                      VALUES(gen_random_uuid(),${unitId}::uuid,'new owner',clock_timestamp()+interval '1 hour',clock_timestamp(),'running')`);
              else if (
                scenario === "alternate-selected-full" ||
                scenario === "alternate-selected-precalc"
              ) {
                const fixture =
                  scenario === "alternate-selected-full" ? full : precalc;
                await selectAlternateAcceptedMediaAttempt(target, fixture);
              } else if (
                scenario === "exclude-full" ||
                scenario === "defer-precalc"
              )
                await target.insert(resultReviewVerdicts).values({
                  resultId:
                    scenario === "exclude-full"
                      ? full.resultId
                      : precalc.resultId,
                  verdict: scenario === "exclude-full" ? "exclude" : "defer",
                  reviewer: "fixture",
                });
              else if (scenario === "old-plan")
                await obsoleteSteadyRecoveryPlan(target, context.campaignId);
              else if (scenario === "old-epoch")
                await target.execute(
                  querySql`UPDATE calculation_epochs SET current=false WHERE id=${context.epochId}::uuid`,
                );
              const before = await steadyRecoverySnapshot(
                target,
                context.fullJobId,
                context.generationId,
              );
              const [originalCell] = await target
                .select()
                .from(results)
                .where(eq(results.id, full.resultId));
              const attempts = () => target
                .select()
                .from(resultAttempts)
                .where(inArray(resultAttempts.resultId, [full.resultId, precalc.resultId, context.trigger.resultId]))
                .orderBy(resultAttempts.id);
              const attemptsBefore = await attempts();
              const publication = await publishRepairedResultAttempt({
                db: target,
                resultId: full.resultId,
                resultAttemptId: full.resultAttemptId,
                repairId: repair.id,
                evidenceSignature: repair.evidenceSignature,
              });
              expect(publication, scenario).toBe("waiting");
              expect(await attempts(), scenario).toEqual(attemptsBefore);
              expect(
                (
                  await target
                    .select()
                    .from(results)
                    .where(eq(results.id, full.resultId))
                )[0].currentResultAttemptId,
                scenario,
              ).toBe(originalCell.currentResultAttemptId);
              expect(
                await target.execute(
                  querySql`SELECT successor_unit_id FROM progressive_cfd_evidence_reuses WHERE successor_unit_id=${unitId}::uuid`,
                ),
                scenario,
              ).toHaveLength(0);
              expect(
                await steadyRecoverySnapshot(
                  target,
                  context.fullJobId,
                  context.generationId,
                ),
                scenario,
              ).toEqual(before);
              expect(
                (
                  await target
                    .select()
                    .from(resultMediaRepairs)
                    .where(eq(resultMediaRepairs.id, repair.id))
                )[0].downstreamFinalizedAt,
                scenario,
              ).toBeNull();
              throw restore;
            })
            .catch((error) => {
              if (error !== restore) throw error;
            });
        }
        // A refusal is meaningful only if the unchanged signed execution can
        // still publish after all fault savepoints have rolled back.
        expect(
          await publishRepairedResultAttempt({
            db: connection,
            resultId: full.resultId,
            resultAttemptId: full.resultAttemptId,
            repairId: repair.id,
            evidenceSignature: repair.evidenceSignature,
          }),
          `Restored ${group} proofs`,
        ).toBe("published");
        const [published] = await connection
          .select({ currentResultAttemptId: results.currentResultAttemptId })
          .from(results)
          .where(eq(results.id, full.resultId));
        expect(published.currentResultAttemptId).toBe(full.resultAttemptId);
      });
    },
    30_000,
  );

  it("recovers unclassified ingested precise steady evidence through first archive media repair and regular stable-ID public reads", async () => {
    await withUnclassifiedSteadyRecovery("public-journey", async (connection, { fixtures, jobId, revisionId, scope }) => {
      const before = await steadyRecoverySnapshot(connection, jobId, scope.generationId);
      const app = await steadyRecoveryPublicApi(connection);
      const [airfoil] = await connection.select({ slug: airfoils.slug }).from(airfoils).where(eq(airfoils.id, fixtures[0].airfoilId));
      const read = (fixture: Fixture) => app.inject({ method: "GET", url: `/api/airfoils/${airfoil.slug}/sim?resultId=${fixture.resultId}` });
      const ids = fixtures.map(f => f.resultAttemptId);
      try {
        const sources = await connection.select({ source: solverEvidenceArtifacts }).from(solverEvidenceArchives)
          .innerJoin(solverEvidenceArtifacts, eq(solverEvidenceArtifacts.id, solverEvidenceArchives.sourceArtifactId))
          .where(inArray(solverEvidenceArchives.resultAttemptId, ids));
        expect(sources).toHaveLength(fixtures.length);
        for (const { source } of sources) {
          await expect(connection.transaction(async immutable => {
            await immutable.update(solverEvidenceArtifacts)
              .set({ metadata: { ...source.metadata, unexpectedFixtureMutation: true } })
              .where(eq(solverEvidenceArtifacts.id, source.id));
          })).rejects.toThrow("linked solver evidence artifacts are immutable");
        }
        expect(await connection.select().from(resultClassifications).where(inArray(resultClassifications.resultAttemptId, ids))).toHaveLength(0);
        expect(await connection.select().from(resultMediaRepairs).where(inArray(resultMediaRepairs.resultAttemptId, ids))).toHaveLength(0);
        expect(await connection.select().from(resultMedia).where(inArray(resultMedia.resultAttemptId, ids))).toHaveLength(0);
        for (const fixture of fixtures) expect((await read(fixture)).statusCode).toBe(404);
        expect(await classifyRetainedProgressiveEvidence(connection, { jobIds: [jobId], limit: 1 })).toBe(3);
        const classified = await connection.select().from(resultClassifications)
          .where(inArray(resultClassifications.resultAttemptId, ids)).orderBy(resultClassifications.aoaDeg);
        expect(classified.map(row => row.state),JSON.stringify(classified.map(row=>({state:row.state,reasons:row.reasons})))).toEqual(["accepted", "accepted", "needs_urans"]);
        expect(classified[2].reasons).toContain("missing-rans-hold-certificate");
        expect(await classifyRetainedProgressiveEvidence(connection, { jobIds: [jobId] })).toBe(0);
        const cursor: ResultMediaRepairDiscoveryCursor = {};
        let discovered = 0;
        for (let page = 0; page < fixtures.length; page++)
          discovered += await discoverMissingResultMediaRepairs(connection, { airfoilId: fixtures[0].airfoilId, limit: 1, cursor });
        expect(discovered).toBe(2);
        expect(await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, fixtures[2].resultId))).toHaveLength(0);
        const engine = engineWith();
        const extents = vi.spyOn(engine, "computeFieldExtents");
        const render = vi.spyOn(engine, "renderDefaultMedia");
        for (const fixture of fixtures.slice(0, 2)) {
          const tick = await resultMediaRepairTick(connection, engine, { resultId: fixture.resultId });
          expect(tick).toMatchObject({ claimed: true, finalized: 1 });
          expect(tick.repairedMedia).toBeGreaterThan(0);
          const [archive] = await connection.select({ blob: solverEvidenceBlobs }).from(solverEvidenceArchives)
            .innerJoin(solverEvidenceBlobs, eq(solverEvidenceBlobs.id, solverEvidenceArchives.blobId))
            .where(eq(solverEvidenceArchives.resultAttemptId, fixture.resultAttemptId));
          const extentRequest = extents.mock.calls.find(([id, request]) => id === jobId && request.case_slug === fixture.caseSlug)?.[1];
          expect(extentRequest).toMatchObject({ source_mode: "archive",
            remote: { bucket: archive.blob.bucket, objectKey: archive.blob.objectKey, generation: archive.blob.generation,
              storedSha256: archive.blob.sha256, storedSize: archive.blob.byteSize, tarSha256: archive.blob.uncompressedTarSha256,
              tarSize: archive.blob.uncompressedTarByteSize, crc32c: archive.blob.crc32c } });
          expect(render.mock.calls.find(([id, request]) => id === jobId && request.case_slug === fixture.caseSlug)?.[1])
            .toMatchObject({ unsteady: false, remote: { generation: archive.blob.generation, storedSha256: archive.blob.sha256 } });
          const [cell] = await connection.select().from(results).where(eq(results.id, fixture.resultId));
          expect(cell).toMatchObject({ status: "done", source: "solved", currentResultAttemptId: fixture.resultAttemptId,
            simJobId: jobId, simulationPresetRevisionId: revisionId, regime: "rans", fidelity: "rans" });
          const media = await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, fixture.resultAttemptId));
          expect(media.length).toBeGreaterThan(0);
          expect(media.every(row => row.kind === "image" && row.role === "instantaneous" && row.evidenceSha256 === fixture.manifestSha)).toBe(true);
          for (const row of media) {
            const bytes = readFileSync(resolve(MEDIA_ROOT, row.storageKey));
            expect(bytes.byteLength).toBe(row.byteSize);
            expect(createHash("sha256").update(bytes).digest("hex")).toBe(row.sha256);
          }
          const response = await read(fixture);
          expect(response.statusCode, response.body).toBe(200);
          expect(response.json()).toMatchObject({ resultId: fixture.resultId, status: "solved", fidelity: "rans" });
          expect(response.json().availableFields).toContain("pressure");
          const [manifest] = await connection.select({ id: solverEvidenceArtifacts.id }).from(solverEvidenceArtifacts)
            .where(and(eq(solverEvidenceArtifacts.resultAttemptId, fixture.resultAttemptId), eq(solverEvidenceArtifacts.kind, "manifest")));
          expect(response.json().evidenceArtifacts.some((artifact: { id: string }) => artifact.id === manifest.id)).toBe(true);
          expect(await finalizeSatisfiedResultMediaRepairs(connection, { resultId: fixture.resultId })).toMatchObject({ finalized: 0 });
          expect((await resultMediaRepairTick(connection, engine, { resultId: fixture.resultId })).claimed).toBe(false);
        }
        const renderCount = render.mock.calls.length;
        for (const fixture of fixtures.slice(0, 2)) expect((await read(fixture)).statusCode).toBe(200);
        expect(render).toHaveBeenCalledTimes(renderCount);
        expect((await read(fixtures[2])).statusCode).toBe(404);
        expect(await steadyRecoverySnapshot(connection, jobId, scope.generationId)).toEqual(before);
        const units = await connection.execute(querySql`SELECT unit.state FROM progressive_cfd_units unit
          JOIN progressive_work work ON work.id=unit.work_id WHERE work.generation_id=${scope.generationId}::uuid ORDER BY unit.aoa_deg`);
        expect(units.map(row => row.state)).toEqual(["complete", "complete", "gap"]);
        expect(await connection.execute(querySql`SELECT source_result_attempt_id FROM progressive_cfd_evidence_reuses
          WHERE successor_unit_id IN (${querySql.join(scope.units.map(unit => querySql`${unit.id}::uuid`), querySql`, `)})`)).toHaveLength(2);
        for (const table of ["progressive_cfd_budget_extensions", "progressive_cfd_recovery_plans", "progressive_publication_recoveries"])
          expect(await connection.execute(querySql`SELECT unit_id FROM ${querySql.identifier(table)}
            WHERE unit_id IN (${querySql.join(scope.units.map(unit => querySql`${unit.id}::uuid`), querySql`, `)})`)).toHaveLength(0);
      } finally { await app.close(); }
    }, [steadyRecoveryHold(), steadyRecoveryHold(0.93), null]);
  });

  it("retries precise steady publication after real review-lock contention without rerendering or changing solver allowances", async () => {
    await withUnclassifiedSteadyRecovery("review-lock", async (connection, { fixtures: [fixture], jobId, scope }) => {
      await classifyRetainedProgressiveEvidence(connection, { jobIds: [jobId] });
      const before = await steadyRecoverySnapshot(connection, jobId, scope.generationId);
      let markLocked!: () => void, release!: () => void;
      const locked = new Promise<void>(resolve => { markLocked = resolve; });
      const released = new Promise<void>(resolve => { release = resolve; });
      const blocker = db.transaction(async other => {
        await other.execute(querySql`SELECT pg_advisory_xact_lock(hashtextextended(${`result-review-verdict:${fixture.resultId}`},0))`);
        markLocked();
        await released;
      });
      const engine = engineWith();
      const render = vi.spyOn(engine, "renderDefaultMedia");
      try {
        await Promise.race([locked, blocker]);
        const tick = await resultMediaRepairTick(connection, engine, { resultId: fixture.resultId });
        expect(tick).toMatchObject({ claimed: true, finalized: 0 });
        expect(tick.repairedMedia).toBeGreaterThan(0);
        expect((await connection.select().from(results).where(eq(results.id, fixture.resultId)))[0].currentResultAttemptId).toBeNull();
        expect(await connection.execute(querySql`SELECT successor_unit_id FROM progressive_cfd_evidence_reuses
          WHERE successor_unit_id=${scope.units[0].id}::uuid`)).toHaveLength(0);
      } finally { release(); await blocker; }
      const renders = render.mock.calls.length;
      expect((await resultMediaRepairTick(connection, engine, { resultId: fixture.resultId }))).toMatchObject({ claimed: false, finalized: 1 });
      await expectSteadyRecoveryPublicResult(connection, fixture);
      expect(render).toHaveBeenCalledTimes(renders);
      expect(await steadyRecoverySnapshot(connection, jobId, scope.generationId)).toEqual(before);
      expect(await finalizeSatisfiedResultMediaRepairs(connection, { resultId: fixture.resultId })).toMatchObject({ finalized: 0 });
    });
  });

  it.each(["prepared", "missing-reader", "corrupt-bytes"] as const)(
    "requires authenticated archived signed steady sources prepared before publication (%s)", async scenario => {
      await withUnclassifiedSteadyRecovery(`cold-${scenario}`, async (connection, { fixtures: [fixture], jobId, scope }) => {
        await classifyRetainedProgressiveEvidence(connection, { jobIds: [jobId] });
        expect(await discoverMissingResultMediaRepairs(connection, { resultId: fixture.resultId })).toBe(1);
        const claim = await claimNextResultMediaRepair(connection, { resultId: fixture.resultId });
        await repairDefaultMediaForStoredResult({ db: connection, engine: engineWith(), resultId: fixture.resultId,
          resultAttemptId: fixture.resultAttemptId, heartbeat: async () => undefined, repairFence: {
            repairId: claim!.id, resultAttemptId: fixture.resultAttemptId, claimToken: claim!.claimToken!, evidenceSignature: claim!.evidenceSignature } });
        expect(await completeSatisfiedResultMediaRepair(connection, claim!.id, fixture.resultAttemptId, claim!.evidenceSignature)).toBe(true);
        const objects = new Map<string, Buffer>();
        const generation = String(BigInt(`0x${randomUUID().replaceAll("-", "").slice(0, 12)}`) + 1n);
        const put: Parameters<typeof archiveProgressiveReportBatch>[3] = async (path, local, source, executionId) => {
          const bytes = readFileSync(path);
          const crc = new Storage({ projectId: "steady-recovery-fixture" }).crc32cGenerator();
          crc.update(bytes);
          const identity = { bucket: "steady-recovery-fixture", objectKey: `${source}/${executionId}/${local.sha256}.jsonl.gz`,
            generation, mimeType: "application/gzip" as const, compression: "gzip" as const, archiveFormat: "jsonl" as const,
            storedSha256: local.sha256, storedByteSize: local.byteSize, crc32c: crc.toString(), verifiedAt: new Date() };
          expect(createHash("sha256").update(bytes).digest("hex")).toBe(local.sha256);
          await verifyProgressiveReportArchive(Readable.from([bytes]), identity);
          objects.set(identity.objectKey, bytes);
          return identity;
        };
        expect(await archiveProgressiveReportBatch(connection, "remote", jobId, put)).toBe(1);
        let publishing = false, reads = 0;
        installProgressiveReportArchiveReader(scenario === "missing-reader" ? null : { async read(identity) {
          expect(publishing, "Archived bytes must be read before publication locks").toBe(false);
          expect(identity.generation).toBe(generation);
          reads++;
          const bytes = objects.get(identity.objectKey)!;
          return readProgressiveReportArchiveText(Readable.from([scenario === "corrupt-bytes" ? bytes.subarray(0, bytes.length - 1) : bytes]), identity);
        } });
        const before = await steadyRecoverySnapshot(connection, jobId, scope.generationId);
        const reportBefore = await connection.execute(querySql`SELECT to_jsonb(report) AS report FROM progressive_remote_reports report WHERE sim_job_id=${jobId}::uuid`);
        const publish = () => withPreparedProgressiveRemoteRetention(connection, jobId, {
          async read() { throw new Error("This fixture's attempt is inline; only its signed report is cold"); },
        }, async () => {
          const preparedReads = reads;
          publishing = true;
          try {
            const outcome = await publishRepairedResultAttempt({ db: connection, repairId: claim!.id, resultId: fixture.resultId,
              resultAttemptId: fixture.resultAttemptId, evidenceSignature: claim!.evidenceSignature });
            expect(reads).toBe(preparedReads);
            return outcome;
          } finally { publishing = false; }
        }, [fixture.resultAttemptId]);
        try {
          if (scenario === "prepared") {
            expect(await publish()).toBe("published");
            expect(reads).toBeGreaterThan(0);
            expect((await connection.select().from(results).where(eq(results.id, fixture.resultId)))[0].currentResultAttemptId).toBe(fixture.resultAttemptId);
            await expectSteadyRecoveryPublicResult(connection, fixture);
          } else {
            await expect(publish()).rejects.toThrow();
            expect((await connection.select().from(results).where(eq(results.id, fixture.resultId)))[0].currentResultAttemptId).toBeNull();
            expect(await connection.execute(querySql`SELECT successor_unit_id FROM progressive_cfd_evidence_reuses
              WHERE successor_unit_id=${scope.units[0].id}::uuid`)).toHaveLength(0);
          }
          expect(await steadyRecoverySnapshot(connection, jobId, scope.generationId)).toEqual(before);
          expect(await connection.execute(querySql`SELECT to_jsonb(report) AS report FROM progressive_remote_reports report WHERE sim_job_id=${jobId}::uuid`)).toEqual(reportBefore);
        } finally { installProgressiveReportArchiveReader(null); }
      });
    });

  it.each(["missing", "malformed", "coefficient-mismatch", "legacy-absent"] as const)(
    "keeps unproved steady precise evidence distinct and grants no URANS allowance (%s)", async scenario => {
      const hold = scenario === "legacy-absent" ? undefined : scenario === "missing" ? null
        : scenario === "malformed" ? { ...steadyRecoveryHold(), certified: false }
        : { ...steadyRecoveryHold(), cl: { ...steadyRecoveryHold().cl, mean: 0.82, min_value: 0.82, max_value: 0.82 } };
      await withUnclassifiedSteadyRecovery(`hold-${scenario}`, async (connection, { fixtures: [fixture], jobId, scope }) => {
        const before = await steadyRecoverySnapshot(connection, jobId, scope.generationId);
        await classifyRetainedProgressiveEvidence(connection, { jobIds: [jobId] });
        const [verdict] = await connection.select().from(resultClassifications)
          .where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId));
        if (scenario !== "legacy-absent") expect(verdict.state).toBe("needs_urans");
        expect(await discoverMissingResultMediaRepairs(connection, { resultId: fixture.resultId })).toBe(scenario === "legacy-absent" ? 1 : 0);
        if (scenario === "legacy-absent") {
          const tick = await resultMediaRepairTick(connection, engineWith(), { resultId: fixture.resultId });
          expect(tick.finalized).toBe(0);
        }
        const [cell] = await connection.select().from(results).where(eq(results.id, fixture.resultId));
        expect(cell.currentResultAttemptId).toBeNull();
        expect(await steadyRecoverySnapshot(connection, jobId, scope.generationId)).toEqual(before);
        expect(await connection.execute(querySql`SELECT state,attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units
          WHERE id=${scope.units[0].id}::uuid`)).toEqual([{ state: "gap", attempts: 1, active_seconds: 25200, active_budget_seconds: 32400 }]);
        expect(await connection.execute(querySql`SELECT id FROM progressive_cfd_recovery_plans WHERE unit_id=${scope.units[0].id}::uuid`)).toHaveLength(0);
        expect(await connection.execute(querySql`SELECT unit_id FROM progressive_cfd_budget_extensions WHERE unit_id=${scope.units[0].id}::uuid`)).toHaveLength(0);
      }, [hold]);
    });

  it.each(["old-plan", "old-epoch", "new-owner", "newer-attempt"] as const)(
    "bounds ingested steady classification to current unowned scope (%s)", async scenario => {
      await withUnclassifiedSteadyRecovery(`classification-${scenario}`, async (connection, { fixtures: [fixture], jobId, scope }) => {
        if (scenario === "old-plan") await obsoleteSteadyRecoveryPlan(connection, scope.campaignId);
        else if (scenario === "old-epoch") await connection.execute(querySql`UPDATE calculation_epochs SET current=false WHERE id=${scope.epochId}::uuid`);
        else if (scenario === "new-owner") await connection.execute(querySql`UPDATE progressive_cfd_units SET state='leased',lease_token=gen_random_uuid(),
          lease_owner='competing owner',lease_until=clock_timestamp()+interval '1 hour' WHERE id=${scope.units[0].id}::uuid`);
        else await connection.execute(querySql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,started_at,outcome)
          VALUES(gen_random_uuid(),${scope.units[0].id}::uuid,'newer owner',clock_timestamp()+interval '1 hour',clock_timestamp(),'running')`);
        const cursor: RetainedProgressiveClassificationCursor = {};
        expect(await classifyRetainedProgressiveEvidence(connection, { jobIds: [jobId], cursor, limit: 1 })).toBe(0);
        expect(cursor.afterJobId).toBe(jobId);
        expect(await classifyRetainedProgressiveEvidence(connection, { jobIds: [jobId], cursor, limit: 1 })).toBe(0);
        expect(cursor.afterJobId).toBeUndefined();
        expect(await connection.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId))).toHaveLength(0);
        expect(await discoverMissingResultMediaRepairs(connection, { resultId: fixture.resultId })).toBe(0);
      });
    });

  it.each(["missing-media", "wrong-media", "exclude", "defer", "old-plan", "old-epoch", "newer-raw", "newer-attempt",
    "new-owner", "competing-promise", "live-ingestion", "wrong-condition", "wrong-target", "wrong-recipe", "changed-signed-request",
    "revoked-sender", "unsigned-source", "wrong-receipt", "missing-stop", "changed-stop", "wrong-archive-generation", "missing-archive-member",
    "changed-hold", "stale-classification", "public-disqualification"] as const)(
    "refuses exact steady recovery after guarded proof changes and retains evidence (%s)", async scenario => {
      await withUnclassifiedSteadyRecovery(`refusal-${scenario}`, async (connection, { fixtures: [fixture], jobId, scope }) => {
        await classifyRetainedProgressiveEvidence(connection, { jobIds: [jobId] });
        expect(await discoverMissingResultMediaRepairs(connection, { resultId: fixture.resultId })).toBe(1);
        const claim = await claimNextResultMediaRepair(connection, { resultId: fixture.resultId });
        expect(claim?.claimToken).toBeTruthy();
        await repairDefaultMediaForStoredResult({ db: connection, engine: engineWith(), resultId: fixture.resultId,
          resultAttemptId: fixture.resultAttemptId, heartbeat: async () => undefined, repairFence: {
            repairId: claim!.id, resultAttemptId: fixture.resultAttemptId, claimToken: claim!.claimToken!, evidenceSignature: claim!.evidenceSignature } });
        expect(await completeSatisfiedResultMediaRepair(connection, claim!.id, fixture.resultAttemptId, claim!.evidenceSignature)).toBe(true);
        const unit = scope.units[0];
        if (scenario === "missing-media") await connection.delete(resultMedia).where(eq(resultMedia.resultAttemptId, fixture.resultAttemptId));
        else if (scenario === "wrong-media") await connection.update(resultMedia).set({ evidenceSha256: "f".repeat(64) }).where(eq(resultMedia.resultAttemptId, fixture.resultAttemptId));
        else if (scenario === "exclude" || scenario === "defer") await connection.insert(resultReviewVerdicts).values({ resultId: fixture.resultId, verdict: scenario, reviewer: "fixture" });
        else if (scenario === "old-plan") await obsoleteSteadyRecoveryPlan(connection, scope.campaignId);
        else if (scenario === "old-epoch") await connection.execute(querySql`UPDATE calculation_epochs SET current=false WHERE id=${scope.epochId}::uuid`);
        else if (scenario === "newer-raw") {
          const [raw] = await connection.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId));
          await connection.insert(resultAttempts).values({ ...raw, id: randomUUID(), engineJobId: randomUUID(), createdAt: new Date(Date.now() + 60_000) });
        } else if (scenario === "newer-attempt") await connection.execute(querySql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,started_at,outcome)
          VALUES(gen_random_uuid(),${unit.id}::uuid,'later completed owner',clock_timestamp(),clock_timestamp(),'failed')`);
        else if (scenario === "new-owner") await connection.execute(querySql`UPDATE progressive_cfd_units SET state='leased',lease_token=gen_random_uuid(),
          lease_owner='competing owner',lease_until=clock_timestamp()+interval '1 hour' WHERE id=${unit.id}::uuid`);
        else if (scenario === "competing-promise") await connection.execute(querySql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour'
          WHERE id=(SELECT promise_id FROM progressive_remote_dispatches WHERE sim_job_id=${jobId}::uuid)`);
        else if (scenario === "live-ingestion") await connection.update(simJobs).set({ ingestLeaseToken: "different owner", ingestLeaseExpiresAt: null }).where(eq(simJobs.id, jobId));
        else if (scenario === "wrong-condition") await connection.execute(querySql`UPDATE simulation_preset_revisions SET snapshot=jsonb_set(snapshot,'{flowState,speedMps}','26')
          WHERE id=(SELECT simulation_preset_revision_id FROM result_attempts WHERE id=${fixture.resultAttemptId}::uuid)`);
        else if (scenario === "wrong-target") {
          const [original] = await connection.execute(querySql`SELECT target.physical,target.airfoil_id FROM polar_analysis_targets target
            JOIN progressive_work work ON work.target_id=target.id WHERE work.id=${unit.workId}::uuid`);
          const physical = { ...original.physical as object, changedTarget: true };
          const targetId = analysisContentHash(physical);
          await connection.execute(querySql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical)
            VALUES(${targetId},${original.airfoil_id}::uuid,${JSON.stringify(physical)}::jsonb)`);
          // Register the alternate target before assigning it. The altered job
          // remains a real member of the plan, but no longer matches the signature.
          await connection.execute(querySql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
            SELECT original.generation_id,${targetId},original.revision_id,original.angles,original.recipes
            FROM progressive_generation_targets original JOIN progressive_work work
              ON (work.generation_id,work.target_id)=(original.generation_id,original.target_id)
            WHERE work.id=${unit.workId}::uuid`);
          expect(await connection.execute(querySql`UPDATE progressive_work SET target_id=${targetId}
            WHERE id=${unit.workId}::uuid RETURNING target_id`)).toEqual([{ target_id: targetId }]);
        }
        else if (scenario === "wrong-recipe") {
          // A real immutable unit cannot be changed in place. First prove this
          // and then exercise the read-side check on a mismatched local copy.
          await expect(connection.transaction(tx => tx.execute(querySql`UPDATE progressive_cfd_units
            SET recipe=recipe||'{"changed":true}'::jsonb WHERE id=${unit.id}::uuid`)))
            .rejects.toThrow("numerical recipe are immutable");
          await connection.execute(querySql`CREATE TEMP TABLE progressive_cfd_units ON COMMIT DROP AS
            SELECT unit.* FROM public.progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
            WHERE work.generation_id=${scope.generationId}::uuid`);
          expect(await connection.execute(querySql`UPDATE progressive_cfd_units SET recipe=recipe||'{"changed":true}'::jsonb
            WHERE id=${unit.id}::uuid RETURNING id`)).toEqual([{ id: unit.id }]);
        }
        else if (scenario === "changed-signed-request") await connection.execute(querySql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
          '{engineRequest,solver,force_transient}','true') WHERE id=${jobId}::uuid`);
        else if (scenario === "revoked-sender") await connection.execute(querySql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()
          WHERE id=(SELECT solver_id FROM progressive_remote_dispatches WHERE sim_job_id=${jobId}::uuid)`);
        else if (scenario === "unsigned-source") await connection.execute(querySql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${jobId}::uuid`);
        else if (scenario === "wrong-receipt") {
          const [original] = await connection.execute(querySql`DELETE FROM progressive_remote_evidence_receipts
            WHERE result_attempt_id=${fixture.resultAttemptId}::uuid RETURNING *`);
          await connection.execute(querySql`INSERT INTO progressive_remote_evidence_receipts SELECT * FROM jsonb_populate_record(
            NULL::progressive_remote_evidence_receipts,${JSON.stringify({ ...original, remote_result_attempt_id: randomUUID() })}::jsonb)`);
        }
        else if (scenario === "missing-stop") await connection.execute(querySql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${jobId}::uuid`);
        else if (scenario === "changed-stop") {
          const [original] = await connection.execute(querySql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${jobId}::uuid RETURNING *`);
          await connection.execute(querySql`INSERT INTO progressive_cfd_execution_stops SELECT * FROM jsonb_populate_record(
            NULL::progressive_cfd_execution_stops,${JSON.stringify({ ...original, proof_signature: "0".repeat(64) })}::jsonb)`);
        }
        else if (scenario === "wrong-archive-generation") {
          await expect(connection.transaction(tx => tx.execute(querySql`DELETE FROM sync_brokered_evidence_uploads
            WHERE canonical_result_attempt_id=${fixture.resultAttemptId}::uuid`)))
            .rejects.toThrow("bound brokered evidence upload audit ownership is immutable");
          // Preserve the real audit record. Test the consumer with an isolated
          // view of the same job whose generation differs from its stored blob.
          await connection.execute(querySql`CREATE TEMP TABLE sync_brokered_evidence_uploads ON COMMIT DROP AS
            SELECT * FROM public.sync_brokered_evidence_uploads WHERE engine_job_id=${jobId}`);
          expect(await connection.execute(querySql`UPDATE sync_brokered_evidence_uploads SET generation=generation||'1'
            WHERE canonical_result_attempt_id=${fixture.resultAttemptId}::uuid RETURNING id`)).toHaveLength(1);
        }
        else if (scenario === "missing-archive-member") await connection.execute(querySql`DELETE FROM solver_evidence_artifact_members
          WHERE archive_id IN (SELECT id FROM solver_evidence_archives WHERE result_attempt_id=${fixture.resultAttemptId}::uuid) AND member_path='evidence_manifest.json'`);
        else if (scenario === "changed-hold") await connection.execute(querySql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{rans_hold_certificate,certified}','false')
          WHERE id=${fixture.resultAttemptId}::uuid`);
        else if (scenario === "stale-classification") await connection.update(resultClassifications).set({ state: "needs_urans", reasons: ["missing-rans-hold-certificate"] })
          .where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId));
        else if (scenario === "public-disqualification") {
          // A lone job-scoped point passes. The assembled stored polar has a
          // peak at six degrees, followed by this candidate at eight degrees:
          // the normal public post-stall classifier must downgrade it.
          const [raw] = await connection.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId));
          const [cell] = await connection.select().from(results).where(eq(results.id, fixture.resultId));
          const siblingIds: string[] = [];
          for (const alpha of [0, 1, 2, 3, 4, 5, 6]) {
            const resultId = randomUUID(), attemptId = randomUUID(), engineJobId = randomUUID();
            const cl = alpha === 6 ? 1.4 : 0.2 + alpha * 0.1;
            // These pre-contract siblings have no recorded request/runtime.
            // Keep them independent of the current native candidate's proof.
            await connection.insert(results).values({ ...cell, id: resultId, aoaDeg: alpha, status: "done", source: "solved",
              currentResultAttemptId: null, simJobId: null,solverRuntimeBuildId:null, engineJobId, engineCaseSlug: `stored-${alpha}`,
              chord: 0.15, speed: 25, cl, clCd: cl / 0.041 });
            await connection.insert(resultAttempts).values({ ...raw, id: attemptId, resultId, simJobId: null, engineJobId,
              engineCaseSlug: `stored-${alpha}`,solverRuntimeBuildId:null, aoaDeg: alpha, cl, clCd: cl / 0.041,
              evidencePayload: { ...raw.evidencePayload as object, aoa_deg: alpha, cl, rans_hold_certificate: steadyRecoveryHold(cl) } });
            // A selected result requires a manifest with this exact attempt's
            // engine identity. Cache refresh retires orphaned selections.
            const manifest = JSON.stringify({ engineJobId, aoa: alpha, cl });
            await connection.insert(solverEvidenceArtifacts).values({
              resultId, resultAttemptId: attemptId, airfoilId: fixture.airfoilId, simJobId: null,
              engineJobId, engineCaseSlug: `stored-${alpha}`, methodKey: raw.methodKey,
              solverImplementationId: raw.solverImplementationId, aoaDeg: alpha, kind: "manifest",
              storageKey: `${PREFIX}/${engineJobId}/manifest.json`, mimeType: "application/json",
              sha256: createHash("sha256").update(manifest).digest("hex"), byteSize: Buffer.byteLength(manifest),
              metadata: { evidenceBase: `evidence/${engineJobId}` },
            });
            await connection.update(results).set({ currentResultAttemptId: attemptId }).where(eq(results.id, resultId));
            siblingIds.push(resultId);
          }
          await refreshPolarCacheForRevision(connection, fixture.airfoilId, raw.simulationPresetRevisionId!);
          expect(await connection.select().from(resultClassifications).where(and(
            inArray(resultClassifications.resultId, siblingIds), eq(resultClassifications.state, "accepted")))).toHaveLength(7);
          expect((await connection.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId)))[0].state).toBe("accepted");
        }
        const before = await steadyRecoverySnapshot(connection, jobId, scope.generationId);
        const publication = await publishRepairedResultAttempt({ db: connection, repairId: claim!.id, resultId: fixture.resultId,
          resultAttemptId: fixture.resultAttemptId, evidenceSignature: claim!.evidenceSignature });
        expect(publication, scenario).not.toBe("published");
        expect((await connection.select().from(results).where(eq(results.id, fixture.resultId)))[0].currentResultAttemptId).toBeNull();
        expect(await connection.execute(querySql`SELECT successor_unit_id FROM progressive_cfd_evidence_reuses WHERE successor_unit_id=${unit.id}::uuid`)).toHaveLength(0);
        expect(await steadyRecoverySnapshot(connection, jobId, scope.generationId)).toEqual(before);
        const app = await steadyRecoveryPublicApi(connection);
        try {
          const [airfoil] = await connection.select({ slug: airfoils.slug }).from(airfoils).where(eq(airfoils.id, fixture.airfoilId));
          const response = await app.inject({ method: "GET", url: `/api/airfoils/${airfoil.slug}/sim?resultId=${fixture.resultId}` });
          expect(response.statusCode, response.body).toBe(404);
        } finally { await app.close(); }
      }, [steadyRecoveryHold()], scenario === "public-disqualification" ? 8 : 1);
    });

  it.each(["direct", "needs_urans", "hard_solver", "completion_retry"] as const)("publishes exact repaired pending precise results and closes only gaps or unclaimed completion retries without rewriting failed history (%s)", async (recoveryReason) => {
    const firstAirfoil = await createAirfoil(`precise-media-first-${recoveryReason}`);
    const secondAirfoil = await createAirfoil(`precise-media-second-${recoveryReason}`);
    let sharedCampaign: { id: string; planRevisionId: string } | undefined;
    if (recoveryReason === "direct") {
      const [campaign] = await db.insert(simCampaigns).values({
        slug: `${PREFIX}-publication-contention`,
        name: `${PREFIX} publication contention`,
        idempotencyKey: `${PREFIX}-publication-contention`,
        status: "active",
      }).returning();
      campaignIds.push(campaign.id);
      const [plan] = await db.insert(simCampaignPlanRevisions).values({
        campaignId: campaign.id,
        revisionNumber: 1,
        kind: "initial",
        plan: {},
        summary: {},
      }).returning();
      await db.update(simCampaigns).set({ currentPlanRevisionId: plan.id })
        .where(eq(simCampaigns.id, campaign.id));
      sharedCampaign = { id: campaign.id, planRevisionId: plan.id };
    }
    const jobs: string[] = [];
    for (const airfoilId of [firstAirfoil, secondAirfoil]) {
      const jobId = randomUUID();
      await db.insert(simJobs).values({
        id: jobId,
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        referenceChordM: 0.15,
        status: "done",
        engineJobId: jobId,
        ingestedAt: new Date(),
      });
      jobs.push(jobId);
    }
    const fixtures: Fixture[] = [];
    for (const ordinal of [0, 1, 2]) {
      const owner = ordinal === 0 ? 0 : 1;
      const fixture = await createSolvedResult(`precise-media-${ordinal}-${recoveryReason}`, {
        airfoilId: owner === 0 ? firstAirfoil : secondAirfoil,
        aoa: 18 + ordinal,
        fidelity: "urans_full",
        simJobId: jobs[owner],
        engineJobId: jobs[owner],
      });
      await createImportedManifestArchive(fixture);
      await db
        .update(results)
        .set({
          status: "pending",
          source: "queued",
          simJobId: null,
          engineJobId: null,
          engineCaseSlug: null,
          currentResultAttemptId: null,
          chord: null,
          speed: null,
        })
        .where(eq(results.id, fixture.resultId));
      await discoverMissingResultMediaRepairs(db, { resultId: fixture.resultId });
      fixtures.push(fixture);
    }
    await withRepairedPreciseMediaFixture(
      db,
      fixtures.map((fixture) => fixture.resultAttemptId),
      async (connection, scope) => {
        const history = () =>
          connection.execute(querySql`SELECT token,outcome,error,started_at,finished_at,active_seconds
            FROM progressive_cfd_attempts WHERE unit_id IN (${querySql.join(
              scope.units.map((unit) => querySql`${unit.id}::uuid`),
              querySql`, `,
            )}) ORDER BY token`);
        const budget = () =>
          connection.execute(querySql`SELECT id,attempts,active_seconds,active_budget_seconds,recipe
            FROM progressive_cfd_units WHERE id IN (${querySql.join(
              scope.units.map((unit) => querySql`${unit.id}::uuid`),
              querySql`, `,
            )}) ORDER BY id`);
        const rawBefore = await connection
          .select()
          .from(resultAttempts)
          .where(
            inArray(
              resultAttempts.id,
              [...fixtures.map((fixture) => fixture.resultAttemptId), ...scope.recoveries.map((entry) => entry.diagnosticId)],
            ),
          )
          .orderBy(resultAttempts.id);
        const historyBefore = await history();
        const budgetBefore = await budget();
        const recoveryChain = () => connection.execute(querySql`
          SELECT to_jsonb(plan) AS plan,to_jsonb(claim) AS claim
          FROM progressive_cfd_recovery_plans plan JOIN progressive_cfd_recovery_claims claim ON claim.recovery_plan_id=plan.id
          WHERE plan.unit_id IN (${querySql.join(scope.units.map((entry) => querySql`${entry.id}::uuid`), querySql`, `)}) ORDER BY plan.id,claim.attempt_token`);
        const recoveryBefore = await recoveryChain();
        const signedBefore = await connection.execute(querySql`SELECT to_jsonb(dispatch) AS dispatch,to_jsonb(job) AS job
          FROM progressive_remote_dispatches dispatch JOIN sim_jobs job ON job.id=dispatch.sim_job_id
          WHERE job.campaign_id=${scope.campaignId}::uuid ORDER BY job.id`);
        if (recoveryReason === "completion_retry") {
          expect(await connection.execute(querySql`SELECT state,error FROM progressive_cfd_units
            WHERE id IN (${querySql.join(scope.units.map(u => querySql`${u.id}::uuid`), querySql`, `)})`))
            .toEqual(scope.units.map(() => ({ state: "pending", error: FIRST_COMPLETION_RETRY_ADMITTED })));
          expect(signedBefore).toHaveLength(2);
        }
        for (const fixture of [fixtures[0], fixtures[2], fixtures[1]]) {
          const claim = await claimNextResultMediaRepair(connection, {
            resultId: fixture.resultId,
          });
          expect(claim?.claimToken).toBeTruthy();
          await repairDefaultMediaForStoredResult({
            db: connection,
            engine: fixture === fixtures[1] ? engineWith({
              extents: async () => ({ fields: {
                velocity_magnitude: { min: 0, max: 44, finite_count: 500 },
                pressure: { min: -8, max: 6, finite_count: 500 },
              } }),
            }) : engineWith(),
            resultId: fixture.resultId,
            resultAttemptId: fixture.resultAttemptId,
            heartbeat: async () => undefined,
            repairFence: {
              repairId: claim!.id,
              resultAttemptId: fixture.resultAttemptId,
              claimToken: claim!.claimToken!,
              evidenceSignature: claim!.evidenceSignature,
            },
          });
          expect(
            await completeSatisfiedResultMediaRepair(
              connection,
              claim!.id,
              fixture.resultAttemptId,
              claim!.evidenceSignature,
            ),
          ).toBe(true);
        }
        const candidate = fixtures[0];
        const unit = scope.units.find(
          (entry) => entry.resultAttemptId === candidate.resultAttemptId,
        )!;
        const [repair] = await connection
          .select()
          .from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, candidate.resultId));
        const publish = (target: DB) =>
          publishRepairedResultAttempt({
            db: target,
            repairId: repair.id,
            resultId: candidate.resultId,
            resultAttemptId: candidate.resultAttemptId,
            evidenceSignature: repair.evidenceSignature,
          });
        const withCampaignLock = async (verify: (release: () => void) => Promise<void>) => {
          let markLocked!: () => void;
          let release!: () => void;
          const locked = new Promise<void>((resolve) => { markLocked = resolve; });
          const released = new Promise<void>((resolve) => { release = resolve; });
          const blocker = db.transaction(async (other) => {
            await other.execute(querySql`SET LOCAL lock_timeout='2s'`);
            await other.execute(querySql`SELECT id FROM sim_campaigns
              WHERE id=${scope.campaignId}::uuid FOR NO KEY UPDATE`);
            markLocked();
            await released;
          });
          try {
            await Promise.race([locked, blocker]);
            await verify(release);
          } finally {
            release();
            await blocker;
          }
        };
        if (sharedCampaign) {
          const [initialTimeout] = await connection.execute(querySql`SELECT current_setting('lock_timeout') AS value`);
          for (const timeout of ["0", "50ms", "5s"]) {
            await connection.execute(querySql`SELECT set_config('lock_timeout',${timeout},true)`);
            await withCampaignLock(async () => {
              const started = performance.now();
              expect(await publish(connection), timeout).toBe("waiting");
              const elapsed = performance.now() - started;
              expect(elapsed).toBeGreaterThanOrEqual(timeout === "50ms" ? 40 : 1_900);
              expect(elapsed).toBeLessThan(timeout === "50ms" ? 550 : 2_500);
            });
            const [restored] = await connection.execute(querySql`SELECT current_setting('lock_timeout') AS value`);
            expect(restored.value).toBe(timeout);
            const [unchanged] = await connection.select().from(results).where(eq(results.id, candidate.resultId));
            expect(unchanged.currentResultAttemptId).toBeNull();
            expect(await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, repair.id))).toEqual([repair]);
            expect(await history()).toEqual(historyBefore);
            expect(await budget()).toEqual(budgetBefore);
            expect(await recoveryChain()).toEqual(recoveryBefore);
            expect(await connection.execute(querySql`SELECT successor_unit_id FROM progressive_cfd_evidence_reuses
              WHERE successor_unit_id=${unit.id}::uuid`)).toHaveLength(0);
          }
          await connection.execute(querySql`SELECT set_config('lock_timeout',${String(initialTimeout.value)},true)`);
        }
        for (const scenario of [
          "queued",
          "running",
          "new-job",
          "indefinite-ingestion",
          "missing-progressive-metadata",
          "new-unit-owner",
          "newer-attempt",
          "old-plan",
          "old-epoch",
          "wrong-recipe",
          "changed-payload",
          "missing-stop",
          "wrong-media",
          "invalid-cfd",
          "later-finished-attempt",
          "foreign-owner",
          "stale-selection",
          "wrong-source",
          ...(recoveryReason === "completion_retry" ? ["no-typed-retry", "spent-retry", "budget-exhausted",
            "active-promise", "revoked-sender", "unsigned-source", "foreign-source-receipt", "withdrawn-dispatch", "changed-signed-request"] : []),
        ]) {
          const restore = new Error(`Restore post-media refusal ${scenario}`);
          await connection
            .transaction(async (nested) => {
              const target = nested as unknown as DB;
              if (scenario === "queued" || scenario === "running") {
                await target
                  .update(results)
                  .set({ status: scenario })
                  .where(eq(results.id, candidate.resultId));
              } else if (scenario === "new-job") {
                await target
                  .update(results)
                  .set({ simJobId: jobs[1] })
                  .where(eq(results.id, candidate.resultId));
              } else if (scenario === "new-unit-owner") {
                await target.execute(querySql`UPDATE progressive_cfd_units SET state='leased',lease_token=gen_random_uuid(),
                  lease_owner='new owner',lease_until=clock_timestamp()+interval '1 hour' WHERE id=${unit.id}::uuid`);
              } else if (scenario === "indefinite-ingestion") {
                await target
                  .update(simJobs)
                  .set({
                    ingestLeaseToken: "indefinite competing owner",
                    ingestLeaseExpiresAt: null,
                  })
                  .where(eq(simJobs.id, jobs[0]));
              } else if (scenario === "missing-progressive-metadata") {
                await target.execute(querySql`UPDATE sim_jobs SET request_payload=request_payload-'progressive'
                  WHERE id=${jobs[0]}::uuid`);
                await target
                  .update(results)
                  .set({ status: "done" })
                  .where(eq(results.id, candidate.resultId));
              } else if (scenario === "newer-attempt" || scenario === "later-finished-attempt") {
                await target.execute(querySql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,started_at,outcome)
                  VALUES (gen_random_uuid(),${unit.id}::uuid,'newer owner',clock_timestamp()+interval '1 hour',clock_timestamp(),
                    ${scenario === "newer-attempt" ? "running" : "failed"})`);
              } else if (scenario === "foreign-owner") {
                const generationId = randomUUID(), workId = randomUUID();
                await target.execute(querySql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,stage,status)
                  SELECT ${generationId}::uuid,epoch_id,campaign_id,plan_revision_id,${generationId},scope_signature,3,'active'
                  FROM progressive_generations WHERE id=${scope.generationId}::uuid`);
                await target.execute(querySql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
                  SELECT ${generationId}::uuid,target_id,revision_id,angles,recipes FROM progressive_generation_targets
                  WHERE generation_id=${scope.generationId}::uuid AND target_id=(SELECT target_id FROM progressive_work WHERE id=${unit.workId}::uuid)`);
                await target.execute(querySql`INSERT INTO progressive_work(id,generation_id,target_id,stage,state)
                  SELECT ${workId}::uuid,${generationId}::uuid,target_id,3,'pending' FROM progressive_work WHERE id=${unit.workId}::uuid`);
                await target.execute(querySql`INSERT INTO progressive_cfd_units(work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,
                  active_budget_seconds,state,lease_token,lease_owner,lease_until)
                  SELECT ${workId}::uuid,aoa_deg,0,'precise',recipe,reason,policy_version,active_budget_seconds,'leased',gen_random_uuid(),
                    'foreign cell owner',clock_timestamp()+interval '1 hour' FROM progressive_cfd_units WHERE id=${unit.id}::uuid`);
              } else if (scenario === "stale-selection") {
                const [old] = await target.select().from(resultAttempts).where(eq(resultAttempts.id, candidate.resultAttemptId));
                const otherId = randomUUID();
                await target.insert(resultAttempts).values({ ...old, id: otherId, engineJobId: randomUUID(),
                  createdAt: new Date(old.createdAt.getTime() - 60_000) });
                await target.update(results).set({ currentResultAttemptId: otherId }).where(eq(results.id, candidate.resultId));
              } else if (scenario === "wrong-source") {
                expect(await publishRepairedResultAttempt({ db: target, repairId: repair.id, resultId: candidate.resultId,
                  resultAttemptId: fixtures[1].resultAttemptId, evidenceSignature: repair.evidenceSignature })).toBe("waiting");
                throw restore;
              } else if (scenario === "no-typed-retry") {
                await target.execute(querySql`UPDATE progressive_cfd_units SET error='precise evidence remains unresolved' WHERE id=${unit.id}::uuid`);
              } else if (scenario === "spent-retry") {
                await target.execute(querySql`UPDATE progressive_cfd_units SET attempts=2 WHERE id=${unit.id}::uuid`);
              } else if (scenario === "budget-exhausted") {
                await target.execute(querySql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id=${unit.id}::uuid`);
              } else if (scenario === "active-promise") {
                await target.execute(querySql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour'
                  WHERE id=(SELECT promise_id FROM progressive_remote_dispatches WHERE sim_job_id=${jobs[0]}::uuid)`);
              } else if (scenario === "revoked-sender") {
                await target.execute(querySql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()
                  WHERE id=(SELECT solver_id FROM progressive_remote_dispatches WHERE sim_job_id=${jobs[0]}::uuid)`);
              } else if (scenario === "unsigned-source" || scenario === "foreign-source-receipt") {
                await target.execute(querySql`CREATE TEMP TABLE progressive_remote_evidence_receipts
                  (LIKE public.progressive_remote_evidence_receipts INCLUDING DEFAULTS) ON COMMIT DROP`);
                if (scenario === "foreign-source-receipt") {
                  await target.execute(querySql`INSERT INTO progressive_remote_evidence_receipts SELECT * FROM public.progressive_remote_evidence_receipts`);
                  await target.execute(querySql`UPDATE progressive_remote_evidence_receipts SET point_content_signature=${"0".repeat(64)}
                    WHERE result_attempt_id=${candidate.resultAttemptId}::uuid`);
                }
              } else if (scenario === "changed-signed-request") {
                await target.execute(querySql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
                  '{engineRequest,solver,flow_solver_family}','"simpleFoam"'::jsonb) WHERE id=${jobs[0]}::uuid`);
              } else if (scenario === "withdrawn-dispatch") {
                await target.execute(querySql`CREATE TEMP TABLE progressive_remote_dispatches
                  (LIKE public.progressive_remote_dispatches INCLUDING DEFAULTS) ON COMMIT DROP`);
                await target.execute(querySql`UPDATE sim_jobs SET request_payload=request_payload-'remoteProgressiveExecution'
                  WHERE id=${jobs[0]}::uuid`);
              } else if (scenario === "old-plan") {
                const planId = randomUUID();
                await target.execute(querySql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
                  VALUES (${planId}::uuid,${scope.campaignId}::uuid,2,'edit','{}','{}')`);
                await target.execute(
                  querySql`UPDATE sim_campaigns SET current_plan_revision_id=${planId}::uuid WHERE id=${scope.campaignId}::uuid`,
                );
              } else if (scenario === "old-epoch") {
                await target.execute(
                  querySql`UPDATE calculation_epochs SET current=false WHERE id=${scope.epochId}::uuid`,
                );
              } else if (scenario === "wrong-recipe") {
                await expect(
                  target.transaction(async (immutable) => {
                    await immutable.execute(
                      querySql`UPDATE progressive_cfd_units SET recipe='{"changed":true}'::jsonb WHERE id=${unit.id}::uuid`,
                    );
                  }),
                ).rejects.toThrow("numerical recipe are immutable");
                throw restore;
              } else if (scenario === "changed-payload") {
                await target.execute(
                  querySql`UPDATE result_attempts SET evidence_payload=evidence_payload || '{"changed":true}'::jsonb WHERE id=${candidate.resultAttemptId}::uuid`,
                );
              } else if (scenario === "missing-stop") {
                await target.execute(
                  querySql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${jobs[0]}::uuid`,
                );
              } else if (scenario === "wrong-media") {
                await target
                  .update(resultMedia)
                  .set({ evidenceSha256: "0".repeat(64) })
                  .where(
                    and(
                      eq(resultMedia.resultAttemptId, candidate.resultAttemptId),
                      eq(resultMedia.kind, "video"),
                    ),
                  );
              } else {
                await target
                  .update(resultAttempts)
                  .set({ validForPolar: false, converged: false })
                  .where(eq(resultAttempts.id, candidate.resultAttemptId));
              }
              expect(await publish(target)).toBe("waiting");
              const [cell] = await target
                .select()
                .from(results)
                .where(eq(results.id, candidate.resultId));
              expect(cell.currentResultAttemptId).toBeNull();
              const [unfinished] = await target
                .select()
                .from(resultMediaRepairs)
                .where(eq(resultMediaRepairs.id, repair.id));
              expect(unfinished.downstreamFinalizedAt).toBeNull();
              expect(
                await target.execute(
                  querySql`SELECT successor_unit_id FROM progressive_cfd_evidence_reuses WHERE successor_unit_id=${unit.id}::uuid`,
                ),
              ).toHaveLength(0);
              throw restore;
            })
            .catch((error) => {
              if (error !== restore) throw error;
            });
        }
        const recovery = scope.recoveries.find((entry) => entry.token === unit.token);
        if (recovery) {
          const otherRecovery = scope.recoveries.find((entry) => entry.token !== unit.token)!;
          for (const scenario of ["missing-claim", "foreign-unit", "unapproved-scope", "unapproved-ordinal",
            "changed-plan", "diagnostic-hash", "changed-parent", "changed-parent-base", "foreign-diagnosis",
            "wrong-physical-cell", "material_domain", "deterministic_mesh", "infrastructure",
            "parent-unsettled", "parent-job-running", "missing-parent-stop", "parent-stop-hash", "newer-plan"]) {
            const restore = new Error(`Restore refused recovery proof ${scenario}`);
            await connection.transaction(async (nested) => {
              const target = nested as unknown as DB;
              const [saved] = await target.execute(querySql`SELECT to_jsonb(plan) AS plan
                FROM progressive_cfd_recovery_plans plan WHERE id=${recovery.planId}::uuid`);
              const plan = { ...(saved.plan as Record<string, unknown>) };
              await target.execute(querySql`DELETE FROM progressive_cfd_recovery_claims WHERE attempt_token=${unit.token}::uuid`);
              if (scenario !== "missing-claim" && scenario !== "foreign-unit") {
                await target.execute(querySql`DELETE FROM progressive_cfd_recovery_plans WHERE id=${recovery.planId}::uuid`);
                if (scenario === "unapproved-scope") plan.scope = "original_sweep";
                if (scenario === "unapproved-ordinal") {
                  plan.ordinal = 2; plan.reason = "accepted_precalc"; plan.scope = "original_sweep";
                }
                if (scenario === "changed-plan") plan.recipe = { ...(plan.recipe as object), unapprovedChange: true };
                if (scenario === "diagnostic-hash") plan.diagnostic_signature = "0".repeat(64);
                if (scenario === "changed-parent") plan.parent_job_id = jobs[1];
                if (scenario === "foreign-diagnosis") plan.diagnostic_attempt_id = otherRecovery.diagnosticId;
                if (scenario === "changed-parent-base") {
                  const [execution] = await target.execute(querySql`SELECT execution_recipe_id
                    FROM progressive_cfd_attempts WHERE token=${unit.token}::uuid`);
                  await target.execute(querySql`UPDATE progressive_cfd_attempts SET execution_recipe_id=${execution.execution_recipe_id}
                    WHERE token=${recovery.parentToken}::uuid`);
                  await target.execute(querySql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
                    '{progressive,recipeId}',to_jsonb(${execution.execution_recipe_id}::text)) WHERE id=${recovery.parentJobId}::uuid`);
                }
                if (scenario === "wrong-physical-cell") await target.execute(querySql`UPDATE result_attempts SET aoa_deg=aoa_deg+0.25
                  WHERE id=${recovery.diagnosticId}::uuid`);
                if (["material_domain", "deterministic_mesh", "infrastructure"].includes(scenario)) {
                  const [diagnostic] = await target.execute(querySql`SELECT evidence_payload FROM result_attempts WHERE id=${recovery.diagnosticId}::uuid`);
                  const payload = { ...(diagnostic.evidence_payload as object), failure_disposition: scenario, converged: false };
                  const signature = analysisContentHash(payload);
                  await target.execute(querySql`DELETE FROM progressive_cfd_evidence WHERE result_attempt_id=${recovery.diagnosticId}::uuid`);
                  await target.execute(querySql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(payload)}::jsonb,converged=false
                    WHERE id=${recovery.diagnosticId}::uuid`);
                  await target.execute(querySql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds)
                    VALUES(${recovery.parentToken}::uuid,${recovery.diagnosticId}::uuid,${signature},600)`);
                  plan.diagnostic_signature = signature;
                }
                if (scenario === "parent-unsettled") await target.execute(querySql`UPDATE progressive_cfd_attempts SET outcome='expired'
                  WHERE token=${recovery.parentToken}::uuid`);
                if (scenario === "parent-job-running") await target.execute(querySql`UPDATE sim_jobs SET status='running'
                  WHERE id=${recovery.parentJobId}::uuid`);
                if (scenario === "missing-parent-stop" || scenario === "parent-stop-hash") {
                  const [stopped] = await target.execute(querySql`SELECT to_jsonb(stop) AS stop FROM progressive_cfd_execution_stops stop
                    WHERE sim_job_id=${recovery.parentJobId}::uuid`);
                  await target.execute(querySql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${recovery.parentJobId}::uuid`);
                  if (scenario === "parent-stop-hash") await target.execute(querySql`INSERT INTO progressive_cfd_execution_stops
                    SELECT * FROM jsonb_populate_record(NULL::progressive_cfd_execution_stops,
                      ${JSON.stringify({ ...(stopped.stop as object), proof_signature: "0".repeat(64) })}::jsonb)`);
                }
                await target.execute(querySql`INSERT INTO progressive_cfd_recovery_plans
                  SELECT * FROM jsonb_populate_record(NULL::progressive_cfd_recovery_plans,${JSON.stringify(plan)}::jsonb)`);
                if (scenario === "newer-plan") await target.execute(querySql`INSERT INTO progressive_cfd_recovery_plans
                  SELECT * FROM jsonb_populate_record(NULL::progressive_cfd_recovery_plans,${JSON.stringify({ ...plan,
                    id: randomUUID(), ordinal: 2, reason: "accepted_precalc", scope: "original_sweep", parent_attempt_token: unit.token })}::jsonb)`);
              }
              if (scenario !== "missing-claim") await target.execute(querySql`INSERT INTO progressive_cfd_recovery_claims(attempt_token,recovery_plan_id)
                VALUES(${unit.token}::uuid,${scenario === "foreign-unit" ? otherRecovery.planId : recovery.planId}::uuid)`);
              expect(await publish(target), scenario).toBe("waiting");
              expect(await target.execute(querySql`SELECT successor_unit_id FROM progressive_cfd_evidence_reuses
                WHERE successor_unit_id=${unit.id}::uuid`), scenario).toHaveLength(0);
              const [cell] = await target.select().from(results).where(eq(results.id, candidate.resultId));
              expect(cell.currentResultAttemptId, scenario).toBeNull();
              throw restore;
            }).catch((error) => { if (error !== restore) throw error; });
          }
        }
        let publication: Awaited<ReturnType<typeof publish>> = "waiting";
        if (sharedCampaign) {
          const [publisher] = await connection.execute(querySql`SELECT pg_backend_pid() AS pid,current_setting('lock_timeout') AS timeout`);
          await withCampaignLock(async (release) => {
            let completed = false;
            const pending = publish(connection).finally(() => { completed = true; });
            void pending.catch(() => undefined);
            let waiting = false;
            const deadline = Date.now() + 1_000;
            try {
              while (!completed && Date.now() < deadline) {
                const [activity] = await db.execute(querySql`SELECT EXISTS(SELECT 1 FROM pg_stat_activity
                  WHERE pid=${Number(publisher.pid)} AND wait_event_type='Lock') AS waiting`);
                if (activity.waiting) { waiting = true; break; }
                await new Promise((resolve) => setTimeout(resolve, 10));
              }
              await new Promise((resolve) => setTimeout(resolve, 150));
            } finally {
              release();
              publication = await pending;
            }
            expect(waiting).toBe(true);
          });
          const [restored] = await connection.execute(querySql`SELECT current_setting('lock_timeout') AS value`);
          expect(restored.value).toBe(publisher.timeout);
        } else {
          publication = await publish(connection);
        }
        const [publicationVerdict] = await connection
          .select({
            state: resultClassifications.state,
            reasons: resultClassifications.reasons,
          })
          .from(resultClassifications)
          .where(
            eq(resultClassifications.resultAttemptId, candidate.resultAttemptId),
          );
        expect({ publication, ...publicationVerdict }).toEqual({
          publication: "published",
          state: "accepted",
          reasons: [],
        });
        const parentClassifications = recovery ? await connection.execute(querySql`
          SELECT state,reasons FROM result_classifications WHERE result_attempt_id=${recovery.diagnosticId}::uuid`) : [];
        expect({ publication: await publish(connection), parentClassifications }, JSON.stringify(parentClassifications))
          .toMatchObject({ publication: "published" });
        expect(await connection.execute(querySql`SELECT successor_unit_id FROM progressive_cfd_evidence_reuses
          WHERE successor_unit_id=${unit.id}::uuid`)).toHaveLength(1);
        const [interrupted] = await connection
          .select()
          .from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.id, repair.id));
        expect(interrupted.downstreamFinalizedAt).toBeNull();
        for (const fixture of fixtures) {
          if (fixture === fixtures[2]) {
            const [stale] = await connection.execute(querySql`
              SELECT classification.state,cell.current_result_attempt_id,repair.state AS repair_state,
                repair.downstream_finalized_at,
                (SELECT count(*)::int FROM result_media media JOIN field_color_scales scale
                  ON scale.airfoil_id=cell.airfoil_id AND scale.simulation_preset_revision_id=cell.simulation_preset_revision_id
                  AND scale.field=media.field AND scale.render_profile_key=media.render_profile_key AND scale.active
                  WHERE media.result_attempt_id=${fixture.resultAttemptId}::uuid AND media.color_scale_id<>scale.id) AS stale_media
              FROM results cell JOIN result_classifications classification ON classification.result_attempt_id=${fixture.resultAttemptId}::uuid
              JOIN result_media_repairs repair ON repair.result_id=cell.id WHERE cell.id=${fixture.resultId}::uuid`);
            expect(stale).toMatchObject({ state: "accepted", current_result_attempt_id: null,
              repair_state: "done", downstream_finalized_at: null });
            expect(Number(stale.stale_media)).toBeGreaterThan(0);
            const unfinishedUnit = scope.units.find(entry => entry.resultAttemptId === fixture.resultAttemptId)!;
            for (const scenario of ["new-job", "new-unit-owner", "newer-attempt", "newer-raw", "replaced-repair",
              "finalized", "live-repair", "signature-drift", "invalid-cfd", "exclude", "defer", "old-plan", "old-epoch", "no-stale-media"]) {
              const restore = new Error(`Restore rediscovery refusal ${scenario}`);
              await connection.transaction(async nested => {
                const target = nested as unknown as DB;
                if (scenario === "new-job") {
                  await target.update(results).set({ simJobId: jobs[0] }).where(eq(results.id, fixture.resultId));
                } else if (scenario === "new-unit-owner") {
                  await target.execute(querySql`UPDATE progressive_cfd_units SET state='leased',lease_token=gen_random_uuid(),
                    lease_owner='replacement',lease_until=clock_timestamp()+interval '1 hour' WHERE id=${unfinishedUnit.id}::uuid`);
                } else if (scenario === "newer-attempt") {
                  await target.execute(querySql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,started_at,outcome)
                    VALUES(gen_random_uuid(),${unfinishedUnit.id}::uuid,'replacement',clock_timestamp()+interval '1 hour',clock_timestamp(),'running')`);
                } else if (scenario === "newer-raw") {
                  const [oldRaw] = await target.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId));
                  await target.insert(resultAttempts).values({ ...oldRaw, id: randomUUID(),
                    engineJobId: randomUUID(), createdAt: new Date(Date.now() + 60_000) });
                } else if (scenario === "replaced-repair") {
                  const [oldRaw] = await target.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId));
                  const replacementId = randomUUID();
                  await target.insert(resultAttempts).values({ ...oldRaw, id: replacementId,
                    engineJobId: randomUUID(), createdAt: new Date(oldRaw.createdAt.getTime() - 60_000) });
                  await target.update(resultMediaRepairs).set({ resultAttemptId: replacementId })
                    .where(eq(resultMediaRepairs.resultId, fixture.resultId));
                } else if (scenario === "finalized") {
                  await target.update(resultMediaRepairs).set({ downstreamFinalizedAt: new Date() })
                    .where(eq(resultMediaRepairs.resultId, fixture.resultId));
                } else if (scenario === "live-repair") {
                  await target.update(resultMediaRepairs).set({ state: "running", claimToken: randomUUID(),
                    claimExpiresAt: new Date(Date.now() + 60_000) }).where(eq(resultMediaRepairs.resultId, fixture.resultId));
                } else if (scenario === "signature-drift") {
                  await target.update(resultMediaRepairs).set({ evidenceSignature: "different" })
                    .where(eq(resultMediaRepairs.resultId, fixture.resultId));
                } else if (scenario === "invalid-cfd") {
                  await target.update(resultAttempts).set({ validForPolar: false }).where(eq(resultAttempts.id, fixture.resultAttemptId));
                } else if (scenario === "exclude" || scenario === "defer") {
                  await target.execute(querySql`INSERT INTO result_review_verdicts(result_id,verdict,reviewer)
                    VALUES(${fixture.resultId}::uuid,${scenario},'fixture')`);
                } else if (scenario === "old-plan") {
                  const planId = randomUUID();
                  await target.execute(querySql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
                    VALUES(${planId}::uuid,${scope.campaignId}::uuid,2,'edit','{}','{}')`);
                  await target.execute(querySql`UPDATE sim_campaigns SET current_plan_revision_id=${planId}::uuid WHERE id=${scope.campaignId}::uuid`);
                } else if (scenario === "old-epoch") {
                  await target.execute(querySql`UPDATE calculation_epochs SET current=false WHERE id=${scope.epochId}::uuid`);
                } else {
                  await target.execute(querySql`UPDATE result_media media SET color_scale_id=scale.id FROM field_color_scales scale
                    WHERE media.result_attempt_id=${fixture.resultAttemptId}::uuid AND scale.airfoil_id=${fixture.airfoilId}::uuid
                      AND scale.simulation_preset_revision_id=${revisionId}::uuid AND scale.field=media.field
                      AND scale.render_profile_key=media.render_profile_key AND scale.active`);
                }
                const before = await target.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, fixture.resultId));
                expect(await discoverMissingResultMediaRepairs(target, { resultId: fixture.resultId })).toBe(0);
                expect(await target.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, fixture.resultId))).toEqual(before);
                const [cell] = await target.select().from(results).where(eq(results.id, fixture.resultId));
                expect(cell.currentResultAttemptId).toBeNull();
                throw restore;
              }).catch(error => { if (error !== restore) throw error; });
            }
            const cursor: ResultMediaRepairDiscoveryCursor = {};
            for (let scan = 0; scan < fixtures.length; scan++) {
              await discoverMissingResultMediaRepairs(connection, { airfoilId: fixture.airfoilId, limit: 1, cursor });
            }
            expect((await connection.select().from(resultMediaRepairs)
              .where(eq(resultMediaRepairs.resultId, fixture.resultId)))[0].state).toBe("pending");
          }
          const tick = await resultMediaRepairTick(connection, engineWith(), { resultId: fixture.resultId });
          expect(tick).toMatchObject({ finalized: 1, claimed: fixture === fixtures[2] });
          if (fixture === fixtures[2]) expect(tick.repairedMedia).toBeGreaterThan(0);
          const [cell] = await connection
            .select()
            .from(results)
            .where(eq(results.id, fixture.resultId));
          expect(cell).toMatchObject({
            status: "done",
            currentResultAttemptId: fixture.resultAttemptId,
            chord: null,
            speed: null,
          });
          const [classification] = await connection
            .select()
            .from(resultClassifications)
            .where(
              eq(resultClassifications.resultAttemptId, fixture.resultAttemptId),
            );
          expect(classification.state).toBe("accepted");
          expect(
            (
              await connection
                .select()
                .from(resultMedia)
                .where(eq(resultMedia.resultAttemptId, fixture.resultAttemptId))
            ).some((media) => media.kind === "video"),
          ).toBe(true);
          expect(
            await finalizeSatisfiedResultMediaRepairs(connection, {
              resultId: fixture.resultId,
            }),
          ).toMatchObject({ finalized: 0 });
        }
        expect(await history()).toEqual(historyBefore);
        expect(await budget()).toEqual(budgetBefore);
        expect(await recoveryChain()).toEqual(recoveryBefore);
        expect(await connection.execute(querySql`SELECT to_jsonb(dispatch) AS dispatch,to_jsonb(job) AS job
          FROM progressive_remote_dispatches dispatch JOIN sim_jobs job ON job.id=dispatch.sim_job_id
          WHERE job.campaign_id=${scope.campaignId}::uuid ORDER BY job.id`)).toEqual(signedBefore);
        if (recoveryReason === "completion_retry") {
          expect(budgetBefore.every(row => (row.recipe as { selection: { solver: string } }).selection.solver === "simpleFoam")).toBe(true);
          expect((await connection.select().from(results).where(inArray(results.id, fixtures.map(f => f.resultId))))
            .every(cell => cell.regime === "urans" && cell.fidelity === "urans_full" && cell.methodKey === "openfoam.urans")).toBe(true);
        }
        expect(
          await connection
            .select()
            .from(resultAttempts)
            .where(
              inArray(
                resultAttempts.id,
                [...fixtures.map((fixture) => fixture.resultAttemptId), ...scope.recoveries.map((entry) => entry.diagnosticId)],
              ),
            )
            .orderBy(resultAttempts.id),
        ).toEqual(rawBefore);
        const receipts =
          await connection.execute(querySql`SELECT reuse.source_attempt_token,reuse.source_result_attempt_id,
            reuse.source_execution_recipe_id,attempt.execution_recipe_id,unit.state
            FROM progressive_cfd_evidence_reuses reuse JOIN progressive_cfd_units unit ON unit.id=reuse.successor_unit_id
            JOIN progressive_cfd_attempts attempt ON attempt.token=reuse.source_attempt_token
            JOIN progressive_work work ON work.id=unit.work_id WHERE work.generation_id=${scope.generationId}::uuid`);
        expect(receipts).toHaveLength(3);
        expect(
          receipts.every(
            (receipt) =>
              receipt.state === "complete" && receipt.source_execution_recipe_id === receipt.execution_recipe_id &&
              scope.units.some(
                (entry) =>
                  entry.token === receipt.source_attempt_token &&
                  entry.resultAttemptId === receipt.source_result_attempt_id,
              ),
          ),
        ).toBe(true);
      },
      { recoveryReason: recoveryReason === "needs_urans" || recoveryReason === "hard_solver" ? recoveryReason : undefined,
        parentRans: recoveryReason === "needs_urans" ? {
          runtimeId: await nativeSteadyRuntimeId(),
          prepareArchive: async (target, resultId, resultAttemptId, parentJobId) => {
            const child = fixtures.find(f => f.resultId === resultId);
            if (!child) throw new Error("Missing recovery parent fixture");
            const [raw] = await target.select().from(resultAttempts).where(eq(resultAttempts.id, resultAttemptId));
            const scheme = await nativeSteadySchemeFixture();
            const manifest = Buffer.from(JSON.stringify({ files: [{
              path: "openfoam/system/fvSchemes", role: "dictionary",
              sha256: createHash("sha256").update(scheme).digest("hex"), byteSize: scheme.length,
            }] }));
            const manifestSha = createHash("sha256").update(manifest).digest("hex");
            await target.insert(solverEvidenceArtifacts).values({
              resultId, resultAttemptId, airfoilId: raw.airfoilId, simJobId: parentJobId,
              engineJobId: parentJobId, engineCaseSlug: raw.engineCaseSlug, methodKey: raw.methodKey,
              solverImplementationId: raw.solverImplementationId, solverRuntimeBuildId: raw.solverRuntimeBuildId,
              aoaDeg: raw.aoaDeg, kind: "manifest", storageKey: `${PREFIX}/parent/${resultAttemptId}/manifest.json`,
              mimeType: "application/json", sha256: manifestSha, byteSize: manifest.length, metadata: {},
            });
            await createImportedManifestArchive({ ...child, resultAttemptId, engineJobId: parentJobId, manifestSha },
              "valid", { connection: target, steadyScheme: scheme });
          },
        } : undefined,
        completionRetry: recoveryReason === "completion_retry", campaign: sharedCampaign },
    );
  });

  it("resolves imported manifests only through their exact current archive and rejects conflicting proof", async () => {
    const requests: RenderDefaultMediaRequest[] = [];
    const engine = engineWith({
      render: async (jobId, request) => {
        requests.push(request);
        return completeMediaResponse(jobId, request);
      },
    });
    for (const scenario of [
      "missing-archive",
      "missing-member",
      "wrong-member",
      "wrong-sha",
      "wrong-size",
      "missing-identity",
      "wrong-owner",
      "wrong-kind",
      "unsafe-base",
      "conflicting-base",
      "invalid-base",
    ]) {
      const invalid = await createSolvedResult(`imported-${scenario}`, {
        fidelity: "urans_full",
      });
      if (scenario === "wrong-kind") {
        await expect(createImportedManifestArchive(invalid, scenario)).rejects.toThrow(
          "solver evidence archive source must be an exact owned bundle artifact",
        );
        expect(requests, scenario).toHaveLength(0);
        continue;
      }
      await createImportedManifestArchive(invalid, scenario);
      await expect(
        repairDefaultMediaForStoredResult({
          db,
          engine,
          resultId: invalid.resultId,
          resultAttemptId: invalid.resultAttemptId,
          heartbeat: async () => undefined,
        }),
        scenario,
      ).rejects.toThrow();
      expect(requests, scenario).toHaveLength(0);
    }
    const fixture = await createSolvedResult("imported-manifest", {
      fidelity: "urans_full",
    });
    const archive = await createImportedManifestArchive(fixture);
    const [manifest] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(eq(solverEvidenceArtifacts.id, archive.manifestId));
    const [source] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(eq(solverEvidenceArtifacts.id, archive.sourceId));
    const outcome = await resultMediaRepairTick(db, engine, {
      resultId: fixture.resultId,
    });
    expect(outcome).toMatchObject({ finalized: 1, repairedMedia: 6 });
    expect(requests).toHaveLength(1);
    expect(requests[0].evidence_base).toBe(archive.evidenceBase);
    const storedMedia = await db.select().from(resultMedia)
      .where(eq(resultMedia.resultAttemptId, fixture.resultAttemptId));
    expect(storedMedia.filter((media) => media.kind === "video")).toHaveLength(2);
    expect(storedMedia).toHaveLength(6);
    const [unchanged] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(eq(solverEvidenceArtifacts.id, archive.manifestId));
    const [unchangedSource] = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(eq(solverEvidenceArtifacts.id, archive.sourceId));
    expect(unchanged).toEqual(manifest);
    expect(unchangedSource).toEqual(source);
  });

  it("renders every evidence-backed field in one engine pass per shared scale version", async () => {
    const fixture = await createSolvedResult("batched-field-render", {
      unsteady: false,
      fidelity: "rans",
      regime: "rans",
    });
    const requests: RenderDefaultMediaRequest[] = [];
    const timeoutBudgets: number[] = [];
    const outcome = await resultMediaRepairTick(
      db,
      engineWith({
        extents: async (_jobId, _request, callOptions) => {
          timeoutBudgets.push(callOptions?.timeoutMs ?? 0);
          return {
            fields: {
              velocity_magnitude: { min: 0, max: 44, finite_count: 500 },
              pressure: { min: -3, max: 2, finite_count: 500 },
            },
          };
        },
        render: async (jobId, request, callOptions) => {
          timeoutBudgets.push(callOptions?.timeoutMs ?? 0);
          requests.push(request);
          return completeMediaResponse(jobId, request);
        },
      }),
      { resultId: fixture.resultId },
    );

    expect(outcome.finalized).toBe(1);
    expect(requests).toHaveLength(1);
    expect(timeoutBudgets).toEqual([15 * 60_000, 15 * 60_000]);
    expect(requests[0]?.fields).toEqual(["velocity_magnitude", "pressure"]);
    expect(
      await db
        .select()
        .from(resultMedia)
        .where(eq(resultMedia.resultId, fixture.resultId)),
    ).toHaveLength(2);
  });

  it("reuses a complete exact-manifest extent set without rereading archived VTK frames", async () => {
    const fixture = await createSolvedResult("stored-exact-extents", {
      unsteady: false,
      fidelity: "rans",
      regime: "rans",
    });
    await db.insert(resultFieldExtents).values(
      ALL_IMAGE_FIELDS.map((field, index) => ({
        resultId: fixture.resultId,
        resultAttemptId: fixture.resultAttemptId,
        airfoilId: fixture.airfoilId,
        simulationPresetRevisionId: revisionId,
        field,
        renderProfileKey: "default:v1:zoom2",
        vmin: field === "velocity_magnitude" ? 0 : -(index + 1),
        vmax: index + 2,
        finiteCount: 500 + index,
        sourceTimeStart: 1,
        sourceTimeEnd: 2,
        evidenceSha256: fixture.manifestSha,
      })),
    );
    let extentCalls = 0;
    const outcome = await resultMediaRepairTick(
      db,
      engineWith({
        extents: async () => {
          extentCalls += 1;
          throw new Error("exact stored extents should have been reused");
        },
      }),
      { resultId: fixture.resultId },
    );

    expect(extentCalls).toBe(0);
    expect(outcome.finalized).toBe(1);
    expect(outcome.repairedMedia).toBe(8);
  });

  it("MUST-CATCH: defers default-media rendering while its producing CFD job is still running", async () => {
    const airfoilId = await createAirfoil("active-producer");
    const [job] = await db
      .insert(simJobs)
      .values({
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        referenceChordM: 0.15,
        wave: 2,
        status: "running",
        engineJobId: `${PREFIX}-active-producer-job`,
        totalCases: 1,
        completedCases: 1,
      })
      .returning();
    const fixture = await createSolvedResult("active-producer", {
      airfoilId,
      simJobId: job.id,
    });

    expect(
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
      }),
    ).toBe(0);
    expect(
      await claimNextResultMediaRepair(db, { resultId: fixture.resultId }),
    ).toBeNull();

    await db
      .update(simJobs)
      .set({ status: "done", finishedAt: new Date() })
      .where(eq(simJobs.id, job.id));
    expect(
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
      }),
    ).toBe(1);
    expect(
      await claimNextResultMediaRepair(db, { resultId: fixture.resultId }),
    ).toMatchObject({ resultId: fixture.resultId, state: "running" });
  });

  it("records an extent failure as a bounded retry instead of losing the obligation", async () => {
    const fixture = await createSolvedResult("extent-failure");
    const outcome = await resultMediaRepairTick(
      db,
      engineWith({
        extents: async () => {
          throw new Error("stored VTK extent read failed");
        },
      }),
      { resultId: fixture.resultId },
    );
    expect(outcome.claimed).toBe(true);
    expect(outcome.retrying).toBe(1);
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair.state).toBe("retry_wait");
    expect(repair.attemptCount).toBe(1);
    expect(repair.lastError).toContain("extent read failed");
  });

  it.each(["renderer-failure", "last-video-checksum"])("keeps valid selected media visible until a replacement render commits (%s)", async (failure) => {
    const fixture = await createSolvedResult(`staged-render-failure-${failure}`);
    const storageKey = `jobs/${fixture.engineJobId}/scaled/${fixture.caseSlug}/velocity_magnitude-instantaneous.mp4`;
    const bytes = Buffer.from("previous verified exact-generation video");
    const fullPath = resolve(MEDIA_ROOT, storageKey);
    mkdirSync(dirname(fullPath), { recursive: true });
    writeFileSync(fullPath, bytes);
    const [video] = await db
      .insert(resultMedia)
      .values({
        resultId: fixture.resultId,
        resultAttemptId: fixture.resultAttemptId,
        kind: "video",
        field: "velocity_magnitude",
        role: "instantaneous",
        storageKey,
        mimeType: "video/mp4",
        renderProfileKey: "default:v1:zoom2",
        evidenceSha256: fixture.manifestSha,
        sha256: createHash("sha256").update(bytes).digest("hex"),
        byteSize: bytes.byteLength,
      })
      .returning({ id: resultMedia.id });
    await refreshPolarCacheForRevision(db, fixture.airfoilId, revisionId, {
      afterAttemptClassifications: async (tx) => {
        await tx
          .update(results)
          .set({ currentResultAttemptId: fixture.resultAttemptId })
          .where(eq(results.id, fixture.resultId));
      },
    });

    let videoVisibleDuringRender = false;
    let pointerVisibleDuringRender = false;
    const outcome = await resultMediaRepairTick(
      db,
      engineWith({
        extents: async () => ({
          fields: {
            velocity_magnitude: { min: 0, max: 44, finite_count: 500 },
          },
          window_start: 1,
          window_end: 2,
        }),
        render: async (jobId, request) => {
          const [visibleVideo] = await db
            .select({ id: resultMedia.id })
            .from(resultMedia)
            .where(eq(resultMedia.id, video.id));
          const [visibleResult] = await db
            .select({ currentResultAttemptId: results.currentResultAttemptId })
            .from(results)
            .where(eq(results.id, fixture.resultId));
          videoVisibleDuringRender = visibleVideo?.id === video.id;
          pointerVisibleDuringRender =
            visibleResult?.currentResultAttemptId === fixture.resultAttemptId;
          if (failure === "renderer-failure") throw new Error("replacement renderer unavailable");
          const response = completeMediaResponse(jobId, request);
          expect(response.videos.length).toBeGreaterThan(0);
          response.videos[response.videos.length - 1].sha256 = "0".repeat(64);
          return response;
        },
      }),
      { resultId: fixture.resultId },
    );

    expect(outcome.retrying).toBe(1);
    expect(videoVisibleDuringRender).toBe(true);
    expect(pointerVisibleDuringRender).toBe(true);
    expect(
      await db
        .select({ id: resultMedia.id })
        .from(resultMedia)
        .where(eq(resultMedia.id, video.id)),
    ).toEqual([{ id: video.id }]);
    const [selected] = await db
      .select({ currentResultAttemptId: results.currentResultAttemptId })
      .from(results)
      .where(eq(results.id, fixture.resultId));
    expect(selected.currentResultAttemptId).toBe(fixture.resultAttemptId);
  });

  it("refuses default-media repair when stored physical scale is missing or zero", async () => {
    const fixture = await createSolvedResult("invalid-render-setup");
    const [revision] = await db.select().from(simulationPresetRevisions)
      .where(eq(simulationPresetRevisions.id, revisionId));
    const referenceGeometry = revision.snapshot.referenceGeometry as Record<string, unknown>;
    const flowState = revision.snapshot.flowState as Record<string, unknown>;
    let renderCalls = 0;
    const engine = engineWith({
      extents: async () => {
        renderCalls += 1;
        throw new Error("Invalid physical setup must not reach the engine");
      },
      render: async (jobId, request) => {
        renderCalls += 1;
        return completeMediaResponse(jobId, request);
      },
    });

    for (const scenario of ["missing", "zero-chord", "zero-speed", "string-speed", "chord-conflict", "speed-conflict", "foreign-revision"]) {
      const restore = new Error(`Restore ${scenario} physical context`);
      await db.transaction(async (rawTransaction) => {
        const transaction = rawTransaction as unknown as DB;
        await transaction.update(results).set({ chord: null, speed: null, currentResultAttemptId: null })
          .where(eq(results.id, fixture.resultId));
        if (scenario === "foreign-revision") {
          const [foreign] = await transaction.insert(simulationPresetRevisions).values({
            ...revision, id: undefined, revisionNumber: revision.revisionNumber + 1,
            signatureHash: createHash("sha256").update(`${PREFIX}:foreign-render-revision`).digest("hex"),
            isCanonicalPhysics: false, isCanonicalMethod: false,
          }).returning();
          await transaction.update(resultAttempts).set({ simulationPresetRevisionId: foreign.id })
            .where(eq(resultAttempts.id, fixture.resultAttemptId));
        } else if (scenario.endsWith("conflict")) {
          await transaction.update(results).set(scenario === "chord-conflict" ? { chord: 1 } : { speed: 0 })
            .where(eq(results.id, fixture.resultId));
        } else {
          await transaction.update(simulationPresetRevisions).set({ snapshot: scenario === "missing" ? {} : {
            ...revision.snapshot,
            referenceGeometry: { ...referenceGeometry, referenceLengthM: scenario === "zero-chord" ? 0 : referenceGeometry.referenceLengthM },
            flowState: { ...flowState, speedMps: scenario === "zero-speed" ? 0 : scenario === "string-speed" ? "25" : flowState.speedMps },
          } }).where(eq(simulationPresetRevisions.id, revisionId));
        }
        const before = await transaction.select().from(results).where(eq(results.id, fixture.resultId));
        const attemptsBefore = await transaction.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId));
        await expect(repairDefaultMediaForStoredResult({ db: transaction, engine, resultId: fixture.resultId,
          resultAttemptId: fixture.resultAttemptId, heartbeat: async () => undefined })).rejects.toThrow(
          scenario === "foreign-revision" ? "does not own the result's immutable setup"
            : scenario.endsWith("conflict") ? "physical scale conflicts with immutable setup"
            : "has invalid reference chord or flow speed",
        );
        expect(await transaction.select().from(results).where(eq(results.id, fixture.resultId))).toEqual(before);
        expect(await transaction.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId))).toEqual(attemptsBefore);
        throw restore;
      }).catch((error) => { if (error !== restore) throw error; });
    }
    expect(renderCalls).toBe(0);
  });

  it("rejects a successful-but-empty render response", async () => {
    const fixture = await createSolvedResult("empty-render");
    await resultMediaRepairTick(
      db,
      engineWith({
        render: async (_jobId, request) => ({
          images: [],
          mean_images: [],
          videos: [],
          scale_version: request.scale_version ?? 1,
          render_profile_key: request.render_profile_key ?? "default:v1:zoom2",
        }),
      }),
      { resultId: fixture.resultId },
    );
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair.state).toBe("retry_wait");
    expect(repair.lastError).toContain("missing instantaneous image");
    expect(
      await db
        .select()
        .from(resultMedia)
        .where(eq(resultMedia.resultId, fixture.resultId)),
    ).toHaveLength(0);
  });

  it.each(["first-image", "last-image", "last-mean", "last-video"])("rejects renderer metadata whose checksum does not match stored bytes (%s)", async (corrupt) => {
    const fixture = await createSolvedResult(`checksum-mismatch-${corrupt}`);
    await resultMediaRepairTick(
      db,
      engineWith({
        render: async (jobId, request) => {
          const response = completeMediaResponse(jobId, request);
          const artifacts = corrupt === "last-mean" ? response.mean_images
            : corrupt === "last-video" ? response.videos : response.images;
          const artifact = artifacts[corrupt === "first-image" ? 0 : artifacts.length - 1];
          expect(artifact, "the corruption must hit a real rendered artifact").toBeDefined();
          artifact.sha256 = "0".repeat(64);
          return response;
        },
      }),
      { resultId: fixture.resultId },
    );
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair.state).toBe("retry_wait");
    expect(repair.lastError).toContain("checksum mismatch");
    expect(
      await db
        .select()
        .from(resultMedia)
        .where(eq(resultMedia.resultId, fixture.resultId)),
    ).toHaveLength(0);
  });

  it("fences a delayed renderer after newer evidence replaces its claim", async () => {
    const fixture = await createSolvedResult("stale-renderer");
    const newerManifestSha = "c".repeat(64);
    let invalidated = false;
    const outcome = await resultMediaRepairTick(
      db,
      engineWith({
        render: async (jobId, request) => {
          const response = completeMediaResponse(jobId, request);
          if (!invalidated) {
            invalidated = true;
            await db.insert(solverEvidenceArtifacts).values({
              resultId: fixture.resultId,
              airfoilId: fixture.airfoilId,
              engineJobId: fixture.engineJobId,
              engineCaseSlug: fixture.caseSlug,
              aoaDeg: 6,
              kind: "manifest",
              storageKey: `${PREFIX}/stale-renderer/new-manifest.json`,
              mimeType: "application/json",
              sha256: newerManifestSha,
              byteSize: 513,
              metadata: { evidenceBase: "evidence/stale-renderer-new" },
              createdAt: new Date(Date.now() + 1_000),
            });
            await db
              .update(resultMediaRepairs)
              .set({
                state: "pending",
                evidenceSignature: `${fixture.engineJobId}:${fixture.caseSlug}:${newerManifestSha}`,
                claimToken: null,
                claimedAt: null,
                claimExpiresAt: null,
              })
              .where(eq(resultMediaRepairs.resultId, fixture.resultId));
          }
          return response;
        },
      }),
      { resultId: fixture.resultId },
    );
    expect(outcome.claimed).toBe(true);
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair.state).toBe("pending");
    expect(repair.evidenceSignature).toContain(newerManifestSha);
    expect(
      await db
        .select()
        .from(resultMedia)
        .where(eq(resultMedia.resultId, fixture.resultId)),
    ).toHaveLength(0);
  });

  it("keeps exact repaired media as history but cannot publish over a requeued cell", async () => {
    const fixture = await createSolvedResult("requeued-during-extents");
    const outcome = await resultMediaRepairTick(
      db,
      engineWith({
        extents: async () => {
          await db
            .update(results)
            .set({ status: "pending", source: "queued" })
            .where(eq(results.id, fixture.resultId));
          return {
            fields: {
              velocity_magnitude: { min: 0, max: 50, finite_count: 500 },
            },
          };
        },
      }),
      { resultId: fixture.resultId },
    );
    expect(outcome.claimed).toBe(true);
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair.state).toBe("done");
    expect(repair.lastError).toBeNull();
    expect(
      await db
        .select()
        .from(resultFieldExtents)
        .where(eq(resultFieldExtents.resultId, fixture.resultId)),
    ).toHaveLength(1);
    expect(
      await db
        .select()
        .from(resultMedia)
        .where(eq(resultMedia.resultId, fixture.resultId)),
    ).toHaveLength(3);
    const [cell] = await db
      .select({
        status: results.status,
        source: results.source,
        currentAttemptId: results.currentResultAttemptId,
      })
      .from(results)
      .where(eq(results.id, fixture.resultId));
    expect(cell).toEqual({
      status: "pending",
      source: "queued",
      currentAttemptId: null,
    });
  });

  it("does not let an old crash-finalizer settle a newer evidence signature", async () => {
    const fixture = await createSolvedResult("stale-finalizer");
    await discoverMissingResultMediaRepairs(db, { resultId: fixture.resultId });
    const [observed] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    const newerSignature = `${fixture.engineJobId}:${fixture.caseSlug}:${"d".repeat(64)}`;
    await db
      .update(resultMediaRepairs)
      .set({ evidenceSignature: newerSignature, state: "pending" })
      .where(eq(resultMediaRepairs.id, observed.id));

    expect(
      await completeSatisfiedResultMediaRepair(
        db,
        observed.id,
        fixture.resultAttemptId,
        observed.evidenceSignature,
      ),
    ).toBe(false);
    const [current] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.id, observed.id));
    expect(current.state).toBe("pending");
    expect(current.evidenceSignature).toBe(newerSignature);
  });

  it("serializes crash finalization with a concurrently attached current manifest", async () => {
    const fixture = await createSolvedResult("manifest-finalize-lock");
    expect(
      (
        await resultMediaRepairTick(db, engineWith(), {
          resultId: fixture.resultId,
        })
      ).finalized,
    ).toBe(1);
    const [repair] = await db
      .update(resultMediaRepairs)
      .set({
        state: "pending",
        completedAt: null,
        downstreamFinalizedAt: null,
      })
      .where(eq(resultMediaRepairs.resultId, fixture.resultId))
      .returning();

    let releaseWriter!: () => void;
    let writerLocked!: () => void;
    const release = new Promise<void>((resolve) => {
      releaseWriter = resolve;
    });
    const locked = new Promise<void>((resolve) => {
      writerLocked = resolve;
    });
    const newerManifestSha = "f".repeat(64);
    const writer = db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as DB;
      await acquireResultEvidenceLock(tx, fixture.resultId);
      writerLocked();
      await release;
      await tx.insert(solverEvidenceArtifacts).values({
        resultId: fixture.resultId,
        resultAttemptId: fixture.resultAttemptId,
        airfoilId: fixture.airfoilId,
        engineJobId: fixture.engineJobId,
        engineCaseSlug: fixture.caseSlug,
        aoaDeg: 6,
        kind: "manifest",
        storageKey: `${PREFIX}/manifest-finalize-lock/new-manifest.json`,
        mimeType: "application/json",
        sha256: newerManifestSha,
        byteSize: 640,
        metadata: { evidenceBase: "evidence/manifest-finalize-lock-new" },
      });
    });
    await locked;

    let completionSettled = false;
    const completion = completeSatisfiedResultMediaRepair(
      db,
      repair.id,
      fixture.resultAttemptId,
      repair.evidenceSignature,
    ).then((value) => {
      completionSettled = true;
      return value;
    });
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(completionSettled).toBe(false);

    releaseWriter();
    await writer;
    expect(await completion).toBe(false);
    const [current] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.id, repair.id));
    expect(current.state).toBe("pending");
  });

  it("locks an artifact's existing result owner before adding a distinct shared-byte association", async () => {
    const fixture = await createSolvedResult("artifact-conflict-lock");
    const storageKey = `${PREFIX}/artifact-conflict-lock/manifest.json`;

    let releaseOwner!: () => void;
    let ownerLocked!: () => void;
    const release = new Promise<void>((resolve) => {
      releaseOwner = resolve;
    });
    const locked = new Promise<void>((resolve) => {
      ownerLocked = resolve;
    });
    const owner = db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as DB;
      await acquireResultEvidenceLock(tx, fixture.resultId);
      ownerLocked();
      await release;
    });
    await locked;

    let associationSettled = false;
    const association = withEvidenceArtifactWriteLocks(
      db,
      {
        storageKey,
        sha256: fixture.manifestSha,
        incomingResultId: null,
      },
      async (tx) => {
        await tx.insert(solverEvidenceArtifacts).values({
          resultId: null,
          airfoilId: fixture.airfoilId,
          engineJobId: `${fixture.engineJobId}-shared-owner`,
          engineCaseSlug: `${fixture.caseSlug}-shared-owner`,
          aoaDeg: 6,
          kind: "manifest",
          storageKey,
          mimeType: "application/json",
          sha256: fixture.manifestSha,
          byteSize: 512,
          metadata: { evidenceBase: "evidence/shared-byte-association" },
        });
      },
    ).then(() => {
      associationSettled = true;
    });

    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(associationSettled).toBe(false);

    releaseOwner();
    await owner;
    await association;
    const artifacts = await db
      .select({ resultId: solverEvidenceArtifacts.resultId })
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.storageKey, storageKey),
          eq(solverEvidenceArtifacts.sha256, fixture.manifestSha),
        ),
      );
    expect(artifacts).toHaveLength(2);
    expect(artifacts.map((artifact) => artifact.resultId)).toEqual(
      expect.arrayContaining([fixture.resultId, null]),
    );
  });

  it("binds repair to the current solve manifest, not a newer timestamp from an old job", async () => {
    const fixture = await createSolvedResult("manifest-job-scope");
    await db.insert(solverEvidenceArtifacts).values({
      resultId: fixture.resultId,
      airfoilId: fixture.airfoilId,
      engineJobId: `${fixture.engineJobId}-old-other-job`,
      engineCaseSlug: fixture.caseSlug,
      aoaDeg: 6,
      kind: "manifest",
      storageKey: `${PREFIX}/manifest-job-scope/foreign-manifest.json`,
      mimeType: "application/json",
      sha256: "e".repeat(64),
      byteSize: 700,
      metadata: { evidenceBase: "evidence/foreign-old-job" },
      createdAt: new Date(Date.now() + 60_000),
    });

    await discoverMissingResultMediaRepairs(db, { resultId: fixture.resultId });
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair.evidenceSignature).toBe(
      `${fixture.engineJobId}:${fixture.caseSlug}:${fixture.manifestSha}`,
    );
  });

  it("rejects an extent response that silently drops a prior evidence-backed field", async () => {
    const fixture = await createSolvedResult("partial-extents");
    await db.insert(resultFieldExtents).values({
      resultId: fixture.resultId,
      resultAttemptId: fixture.resultAttemptId,
      airfoilId: fixture.airfoilId,
      simulationPresetRevisionId: revisionId,
      field: "pressure",
      vmin: -2,
      vmax: 2,
      finiteCount: 100,
      evidenceSha256: fixture.manifestSha,
    });
    let renderCalls = 0;
    await resultMediaRepairTick(
      db,
      engineWith({
        extents: async () => ({
          fields: {
            velocity_magnitude: { min: 0, max: 30, finite_count: 100 },
          },
        }),
        render: async (jobId, request) => {
          renderCalls++;
          return completeMediaResponse(jobId, request);
        },
      }),
      { resultId: fixture.resultId },
    );
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair.lastError).toContain(
      "omitted prior evidence-backed fields: pressure",
    );
    expect(renderCalls).toBe(0);
  });

  it("removes fields from superseded evidence without requiring them from the new manifest", async () => {
    const fixture = await createSolvedResult("superseded-field");
    await db.insert(resultFieldExtents).values({
      resultId: fixture.resultId,
      airfoilId: fixture.airfoilId,
      simulationPresetRevisionId: revisionId,
      field: "pressure",
      vmin: -9,
      vmax: 9,
      finiteCount: 100,
      evidenceSha256: "old-manifest-sha",
    });
    const outcome = await resultMediaRepairTick(
      db,
      engineWith({
        extents: async () => ({
          fields: {
            velocity_magnitude: { min: 0, max: 30, finite_count: 100 },
          },
        }),
      }),
      { resultId: fixture.resultId },
    );
    expect(outcome.finalized).toBe(1);
    const extents = await db
      .select()
      .from(resultFieldExtents)
      .where(
        and(
          eq(resultFieldExtents.resultId, fixture.resultId),
          eq(resultFieldExtents.resultAttemptId, fixture.resultAttemptId),
        ),
      );
    expect(extents.map((row) => row.field)).toEqual(["velocity_magnitude"]);
    expect(extents[0]?.evidenceSha256).toBe(fixture.manifestSha);

    const historicalExtents = await db
      .select()
      .from(resultFieldExtents)
      .where(
        and(
          eq(resultFieldExtents.resultId, fixture.resultId),
          eq(resultFieldExtents.evidenceSha256, "old-manifest-sha"),
        ),
      );
    expect(historicalExtents).toHaveLength(1);
  });

  it("does not mistake custom-profile artifacts for complete default media", async () => {
    const fixture = await createSolvedResult("custom-is-not-default");
    await db.insert(resultFieldExtents).values({
      resultId: fixture.resultId,
      resultAttemptId: fixture.resultAttemptId,
      airfoilId: fixture.airfoilId,
      simulationPresetRevisionId: revisionId,
      field: "pressure",
      renderProfileKey: "default:v1:zoom2",
      vmin: -2,
      vmax: 2,
      finiteCount: 100,
      evidenceSha256: fixture.manifestSha,
    });
    await db.insert(resultMedia).values([
      {
        resultId: fixture.resultId,
        resultAttemptId: fixture.resultAttemptId,
        field: "pressure",
        kind: "image",
        role: "instantaneous",
        storageKey: `${PREFIX}/custom/pressure.png`,
        mimeType: "image/png",
        renderProfileKey: "custom:v1",
      },
      {
        resultId: fixture.resultId,
        resultAttemptId: fixture.resultAttemptId,
        field: "pressure",
        kind: "image",
        role: "mean",
        storageKey: `${PREFIX}/custom/pressure-mean.png`,
        mimeType: "image/png",
        renderProfileKey: "custom:v1",
      },
      {
        resultId: fixture.resultId,
        resultAttemptId: fixture.resultAttemptId,
        field: "pressure",
        kind: "video",
        role: "instantaneous",
        storageKey: `${PREFIX}/custom/pressure.mp4`,
        mimeType: "video/mp4",
        renderProfileKey: "custom:v1",
      },
    ]);

    let renderCalls = 0;
    const sourceModes: Array<"auto" | "archive" | undefined> = [];
    const outcome = await resultMediaRepairTick(
      db,
      engineWith({
        extents: async (_jobId, request) => {
          sourceModes.push(request.source_mode);
          return {
            fields: {
              velocity_magnitude: { min: 0, max: 44, finite_count: 500 },
              pressure: { min: -3, max: 2, finite_count: 500 },
            },
            window_start: 1,
            window_end: 2,
          };
        },
        render: async (jobId, request) => {
          renderCalls++;
          sourceModes.push(request.source_mode);
          return completeMediaResponse(jobId, request);
        },
      }),
      { resultId: fixture.resultId },
    );
    expect(outcome.finalized).toBe(1);
    expect(renderCalls).toBeGreaterThan(0);
    expect(sourceModes.length).toBeGreaterThan(1);
    expect(sourceModes.every((mode) => mode === "archive")).toBe(true);
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair.state).toBe("done");
    const stored = await db
      .select()
      .from(resultMedia)
      .where(
        and(
          eq(resultMedia.resultId, fixture.resultId),
          eq(resultMedia.resultAttemptId, fixture.resultAttemptId),
          eq(resultMedia.renderProfileKey, "default:v1:zoom2"),
        ),
      );
    expect(stored.length).toBeGreaterThan(0);
    expect(
      stored.every((row) => row.evidenceSha256 === fixture.manifestSha),
    ).toBe(true);

    const custom = await db
      .select()
      .from(resultMedia)
      .where(
        and(
          eq(resultMedia.resultId, fixture.resultId),
          eq(resultMedia.resultAttemptId, fixture.resultAttemptId),
          eq(resultMedia.renderProfileKey, "custom:v1"),
        ),
      );
    expect(custom).toHaveLength(3);
  });

  it.each([true, false])("MUST-CATCH: renders a brokered result from its exact GCS generation (valid CFD: %s)", async (validForPolar) => {
    const fixture = await createSolvedResult(`brokered-gcs-render-${validForPolar}`);
    await db.update(results).set({ chord: null, speed: null, currentResultAttemptId: null })
      .where(eq(results.id, fixture.resultId));
    await db.update(resultAttempts).set({ validForPolar, converged: validForPolar }).where(eq(resultAttempts.id, fixture.resultAttemptId));
    const [rawBefore] = await db.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId));
    const pointers: Array<RemoteEvidencePointerPayload | undefined> = [];
    const contexts: Array<{ chord: number; speed: number }> = [];
    const outcome = await resultMediaRepairTick(
      db,
      engineWith({
        extents: async (_jobId, request) => {
          pointers.push(request.remote);
          contexts.push({ chord: request.chord, speed: request.speed });
          return {
            fields: {
              pressure: { min: -3, max: 2, finite_count: 500 },
            },
            window_start: 1,
            window_end: 2,
          };
        },
        render: async (jobId, request) => {
          pointers.push(request.remote);
          contexts.push({ chord: request.chord, speed: request.speed });
          const [unpublished] = await db.select().from(results).where(eq(results.id, fixture.resultId));
          expect(unpublished).toMatchObject({ chord: null, speed: null, currentResultAttemptId: null });
          return completeMediaResponse(jobId, request);
        },
      }),
      { resultId: fixture.resultId },
    );

    expect(outcome.finalized).toBe(1);
    expect(contexts.length).toBeGreaterThan(1);
    expect(contexts.every((context) => context.chord === 0.15 && context.speed === 25)).toBe(true);
    const [published] = await db.select().from(results).where(eq(results.id, fixture.resultId));
    expect(published).toMatchObject({ chord: null, speed: null,
      currentResultAttemptId: validForPolar ? fixture.resultAttemptId : null });
    expect(await db.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId))).toEqual([rawBefore]);
    const [classified] = await db.select().from(resultClassifications)
      .where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId));
    expect(classified.state).toBe(validForPolar ? "accepted" : "rejected");
    const media = await db.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, fixture.resultAttemptId));
    expect(media.some((row) => row.kind === "video" && row.evidenceSha256 === fixture.manifestSha)).toBe(true);
    expect(pointers.length).toBeGreaterThan(1);
    expect(pointers.every(Boolean)).toBe(true);
    expect(
      new Set(pointers.map((pointer) => JSON.stringify(pointer))).size,
    ).toBe(1);
    expect(pointers[0]).toMatchObject({
      schemaVersion: 1,
      format: "tar+zstd",
      bucket: "exact-restart-test",
      objectKey: `solver-evidence/v1/sha256/cc/${"c".repeat(64)}.tar.zst`,
      storedSha256: "c".repeat(64),
      storedSize: 4096,
      tarSha256: "d".repeat(64),
      tarSize: 8192,
      crc32c: "AAAAAA==",
      zstdLevel: 10,
    });
    expect(pointers[0]?.generation).toMatch(/^[1-9][0-9]{0,19}$/);
    expect(Number.isNaN(Date.parse(pointers[0]?.createdAt ?? ""))).toBe(false);
  });

  it("self-heals a crash after media commit and enqueues exactly one verification", async () => {
    const fixture = await createSolvedResult("crash-after-commit");
    await discoverMissingResultMediaRepairs(db, { resultId: fixture.resultId });
    const claim = await claimNextResultMediaRepair(db, {
      resultId: fixture.resultId,
    });
    expect(claim).not.toBeNull();
    await repairDefaultMediaForStoredResult({
      db,
      engine: engineWith(),
      resultId: fixture.resultId,
      resultAttemptId: fixture.resultAttemptId,
      heartbeat: async () => undefined,
      repairFence: {
        repairId: claim!.id,
        resultAttemptId: fixture.resultAttemptId,
        claimToken: claim!.claimToken!,
        evidenceSignature: claim!.evidenceSignature,
      },
    });
    const [stillRunning] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(stillRunning.state).toBe("running");

    const first = await finalizeSatisfiedResultMediaRepairs(db, {
      resultId: fixture.resultId,
    });
    const second = await finalizeSatisfiedResultMediaRepairs(db, {
      resultId: fixture.resultId,
    });
    expect(first.finalized).toBe(1);
    expect(second.finalized).toBe(0);
    const [settled] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(settled.state).toBe("done");
    const [classification] = await db
      .select()
      .from(resultClassifications)
      .where(eq(resultClassifications.resultId, fixture.resultId));
    expect(classification.state).toBe("accepted");
    const verifyRows = await db
      .select()
      .from(simUransVerifyQueue)
      .where(eq(simUransVerifyQueue.precalcResultId, fixture.resultId));
    expect(verifyRows).toHaveLength(1);
  });

  it("MUST-CATCH: reopens row-complete media after migration proves its local source absent", async () => {
    const fixture = await createSolvedResult("missing-migration-source", {
      unsteady: false,
      fidelity: "urans_precalc",
      regime: "rans",
    });
    expect(
      (
        await resultMediaRepairTick(db, engineWith(), {
          resultId: fixture.resultId,
        })
      ).finalized,
    ).toBe(1);
    const [media] = await db
      .select()
      .from(resultMedia)
      .where(eq(resultMedia.resultId, fixture.resultId))
      .limit(1);
    rmSync(resolve(MEDIA_ROOT, media.storageKey), { force: true });
    await db.insert(resultMediaStorageUploads).values({
      resultMediaId: media.id,
      state: "retry_wait",
      attemptCount: 1,
      nextAttemptAt: new Date(Date.now() + 6 * 60 * 60_000),
      error: `${RESULT_MEDIA_LOCAL_BYTES_UNAVAILABLE_MARKER}: ${media.storageKey}`,
    });

    expect(
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
      }),
    ).toBe(1);
    const [reopened] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(reopened).toMatchObject({ state: "pending", attemptCount: 0 });
  });

  it("MUST-CATCH: finalizes repaired media from verified objects after local reclaim", async () => {
    const fixture = await createSolvedResult("object-bound-finalization");
    await discoverMissingResultMediaRepairs(db, { resultId: fixture.resultId });
    const claim = await claimNextResultMediaRepair(db, {
      resultId: fixture.resultId,
    });
    expect(claim).not.toBeNull();
    await repairDefaultMediaForStoredResult({
      db,
      engine: engineWith(),
      resultId: fixture.resultId,
      resultAttemptId: fixture.resultAttemptId,
      heartbeat: async () => undefined,
      repairFence: {
        repairId: claim!.id,
        resultAttemptId: fixture.resultAttemptId,
        claimToken: claim!.claimToken!,
        evidenceSignature: claim!.evidenceSignature,
      },
    });
    const mediaRows = await db
      .select()
      .from(resultMedia)
      .where(eq(resultMedia.resultId, fixture.resultId));
    for (const [index, media] of mediaRows.entries()) {
      const full = resolve(MEDIA_ROOT, media.storageKey);
      await bindResultMediaObject(
        db,
        {
          resultMediaId: media.id,
          localStorageKey: media.storageKey,
          localPath: full,
          mimeType: media.mimeType,
          sha256: media.sha256!,
          byteSize: media.byteSize!,
        },
        {
          backend: "gcs",
          bucket: "media-repair-test-bucket",
          objectKey: `solver-media/v1/sha256/${media.sha256!.slice(0, 2)}/${media.sha256}`,
          generation: String(123456800 + index),
          mimeType: media.mimeType,
          sha256: media.sha256!,
          byteSize: media.byteSize!,
          crc32c: "AAAAAA==",
          verifiedAt: new Date(),
        },
      );
      rmSync(full, { force: true });
    }
    const bindings = await db
      .select({ blobId: resultMediaStorageBindings.blobId })
      .from(resultMediaStorageBindings)
      .where(
        inArray(
          resultMediaStorageBindings.resultMediaId,
          mediaRows.map((media) => media.id),
        ),
      );
    mediaBlobIds.push(...bindings.map((binding) => binding.blobId));

    expect(
      await finalizeSatisfiedResultMediaRepairs(db, {
        resultId: fixture.resultId,
      }),
    ).toMatchObject({ finalized: 1 });
    const [settled] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(settled.state).toBe("done");
  });

  it("MUST-CATCH: late trusted media publishes the exact blocked FULL attempt behind the PRECALC replace guard", async () => {
    const fixture = await createSolvedResult("final-replace-guard", {
      fidelity: "urans_precalc",
    });
    const preliminaryRepair = await resultMediaRepairTick(db, engineWith(), {
      resultId: fixture.resultId,
    });
    expect(preliminaryRepair.finalized).toBe(1);
    const [verify] = await db
      .select()
      .from(simUransVerifyQueue)
      .where(eq(simUransVerifyQueue.precalcResultId, fixture.resultId));
    expect(verify).toBeTruthy();
    const [selectedPreliminary] = await db
      .select({ currentResultAttemptId: results.currentResultAttemptId })
      .from(results)
      .where(eq(results.id, fixture.resultId));
    expect(selectedPreliminary.currentResultAttemptId).toBe(
      fixture.resultAttemptId,
    );

    const [job] = await db
      .insert(simJobs)
      .values({
        airfoilId: fixture.airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        campaignId: null,
        jobKind: "verify",
        referenceChordM: 0.15,
        wave: 2,
        status: "done",
        engineJobId: `${PREFIX}-final-replace-guard-job`,
        methodKey: "openfoam.urans",
        solverImplementationId,
        totalCases: 1,
        completedCases: 1,
        submittedAt: new Date(),
        finishedAt: new Date(),
        requestPayload: {
          aoas: [6],
          uransFidelity: "full",
          verifyQueueItemId: verify.id,
          verifyPrecalcResultAttemptId: fixture.resultAttemptId,
          verifyPrecalc: { cl: 0.81, cd: 0.041, cm: -0.032 },
        },
      })
      .returning();

    const insertFullAttempt = async (
      label: string,
      coefficients: { cl: number; cd: number; cm: number },
    ) => {
      const engineJobId = `${PREFIX}-${label}-job`;
      const engineCaseSlug = `${label}-case`;
      const manifestSha = createHash("sha256")
        .update(`${PREFIX}:${label}:manifest`)
        .digest("hex");
      const [attempt] = await db
        .insert(resultAttempts)
        .values({
          resultId: fixture.resultId,
          airfoilId: fixture.airfoilId,
          bcId,
          simulationPresetRevisionId: revisionId,
          aoaDeg: 6,
          simJobId: job.id,
          engineJobId,
          engineCaseSlug,
          methodKey: "openfoam.urans",
          solverImplementationId,
          status: "done",
          source: "solved",
          regime: "urans",
          validForPolar: false,
          ...coefficients,
          clCd: coefficients.cl / coefficients.cd,
          clStd: 0.02,
          cdStd: 0.002,
          cmStd: 0.001,
          stalled: true,
          unsteady: true,
          converged: true,
          strouhal: 0.17,
          evidencePayload: {
            fidelity: "urans_full",
            frame_track: frameTrack,
            force_history: {
              t: [0, 0.1, 0.2, 0.3],
              cl: [
                coefficients.cl - 0.01,
                coefficients.cl + 0.01,
                coefficients.cl - 0.005,
                coefficients.cl + 0.005,
              ],
              cd: [
                coefficients.cd - 0.001,
                coefficients.cd + 0.001,
                coefficients.cd - 0.0005,
                coefficients.cd + 0.0005,
              ],
              cm: [
                coefficients.cm - 0.001,
                coefficients.cm + 0.001,
                coefficients.cm - 0.0005,
                coefficients.cm + 0.0005,
              ],
            },
          },
          solvedAt: new Date(),
        })
        .returning();
      await db.insert(solverEvidenceArtifacts).values({
        resultId: fixture.resultId,
        resultAttemptId: attempt.id,
        airfoilId: fixture.airfoilId,
        simJobId: job.id,
        engineJobId,
        engineCaseSlug,
        methodKey: "openfoam.urans",
        solverImplementationId,
        aoaDeg: 6,
        kind: "manifest",
        storageKey: `${PREFIX}/${label}/manifest.json`,
        mimeType: "application/json",
        sha256: manifestSha,
        byteSize: 512,
        metadata: { evidenceBase: `evidence/${label}` },
      });
      await db.insert(forceHistory).values({
        resultId: fixture.resultId,
        resultAttemptId: attempt.id,
        t: [0, 0.1, 0.2, 0.3],
        cl: [
          coefficients.cl - 0.01,
          coefficients.cl + 0.01,
          coefficients.cl - 0.005,
          coefficients.cl + 0.005,
        ],
        cd: [
          coefficients.cd - 0.001,
          coefficients.cd + 0.001,
          coefficients.cd - 0.0005,
          coefficients.cd + 0.0005,
        ],
        cm: [
          coefficients.cm - 0.001,
          coefficients.cm + 0.001,
          coefficients.cm - 0.0005,
          coefficients.cm + 0.0005,
        ],
      });
      return attempt;
    };

    const target = await insertFullAttempt("final-replace-guard-target", {
      cl: 0.82,
      cd: 0.042,
      cm: -0.033,
    });
    const unrelated = await insertFullAttempt("final-replace-guard-unrelated", {
      cl: 0.9,
      cd: 0.06,
      cm: -0.04,
    });
    await refreshPolarCacheForRevision(db, fixture.airfoilId, revisionId);
    const rejected = await db
      .select({
        id: resultClassifications.resultAttemptId,
        state: resultClassifications.state,
        reasons: resultClassifications.reasons,
      })
      .from(resultClassifications)
      .where(
        inArray(resultClassifications.resultAttemptId, [
          target.id,
          unrelated.id,
        ]),
      );
    expect(rejected).toHaveLength(2);
    expect(
      rejected.every(
        (row) =>
          row.state === "rejected" &&
          row.reasons.includes("missing-urans-video"),
      ),
    ).toBe(true);
    await db
      .update(simUransVerifyQueue)
      .set({
        state: "pending",
        simJobId: null,
        freshAttemptCount: 1,
        continuationAttemptCount: 0,
        latestResultAttemptId: target.id,
        lastOutcome: "media_repair_pending",
        lastError: "missing-urans-video",
      })
      .where(eq(simUransVerifyQueue.id, verify.id));

    expect(
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
      }),
    ).toBe(1);
    const [exactRepair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(exactRepair).toMatchObject({
      resultAttemptId: target.id,
      state: "pending",
    });
    await db
      .update(resultMediaRepairs)
      .set({
        state: "blocked",
        attemptCount: 3,
        maxAttempts: 3,
        lastError: "automatic render recovery exhausted",
      })
      .where(eq(resultMediaRepairs.id, exactRepair.id));
    expect(
      await blockFinalUransVerificationAfterMediaRepair(
        db,
        target.id,
        "automatic render recovery exhausted",
      ),
    ).toBe(1);
    const [blockedVerify] = await db
      .select()
      .from(simUransVerifyQueue)
      .where(eq(simUransVerifyQueue.id, verify.id));
    expect(blockedVerify).toMatchObject({
      state: "blocked",
      lastOutcome: "final_recovery_exhausted",
    });

    // A later trusted artifact import/render can complete the exact immutable
    // attempt without consuming another automatic renderer claim.
    await repairDefaultMediaForStoredResult({
      db,
      engine: engineWith(),
      resultId: fixture.resultId,
      resultAttemptId: target.id,
      heartbeat: async () => undefined,
    });

    const outcome = await resultMediaRepairTick(db, engineWith(), {
      resultId: fixture.resultId,
    });
    expect(outcome.finalized).toBe(1);
    const [selectedFinal] = await db
      .select({ currentResultAttemptId: results.currentResultAttemptId })
      .from(results)
      .where(eq(results.id, fixture.resultId));
    expect(selectedFinal.currentResultAttemptId).toBe(target.id);
    const [supersededPreliminary] = await db
      .select({ state: resultClassifications.state })
      .from(resultClassifications)
      .where(
        eq(resultClassifications.resultAttemptId, fixture.resultAttemptId),
      );
    expect(supersededPreliminary.state).toBe("superseded_by_urans");
    const [settledVerify] = await db
      .select()
      .from(simUransVerifyQueue)
      .where(eq(simUransVerifyQueue.id, verify.id));
    expect(settledVerify).toMatchObject({
      state: "done",
      verifyResultId: fixture.resultId,
      latestResultAttemptId: target.id,
      lastOutcome: "accepted",
      lastError: null,
    });
    const [resolvedIncident] = await db
      .select()
      .from(simSolverIncidents)
      .where(eq(simSolverIncidents.verifyQueueId, verify.id));
    expect(resolvedIncident).toMatchObject({
      status: "resolved",
      resultAttemptId: target.id,
    });
    expect(resolvedIncident.resolvedAt).toBeInstanceOf(Date);
    expect(
      await db
        .select({ id: resultMedia.id })
        .from(resultMedia)
        .where(eq(resultMedia.resultAttemptId, unrelated.id)),
    ).toHaveLength(0);
    expect(
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
      }),
    ).toBe(0);
  });

  it("satisfies a blocked PRECALC obligation after verified media makes its real attempt accepted", async () => {
    const fixture = await createBlockedPrecalcFixture(
      "precalc-obligation-media-success",
    );
    const outcome = await resultMediaRepairTick(db, engineWith(), {
      resultId: fixture.resultId,
    });
    expect(outcome.finalized).toBe(1);

    const [resultClassification] = await db
      .select({ state: resultClassifications.state })
      .from(resultClassifications)
      .where(eq(resultClassifications.resultId, fixture.resultId));
    const [attemptClassification] = await db
      .select({ state: resultClassifications.state })
      .from(resultClassifications)
      .where(
        eq(resultClassifications.resultAttemptId, fixture.resultAttemptId),
      );
    expect(resultClassification.state).toBe("accepted");
    expect(attemptClassification.state).toBe("accepted");

    const [obligation] = await db
      .select()
      .from(simPrecalcObligations)
      .where(eq(simPrecalcObligations.id, fixture.obligationId));
    expect(obligation).toMatchObject({
      state: "satisfied",
      attemptCount: 1,
      latestSimJobId: fixture.jobId,
      sourceResultId: fixture.resultId,
      sourceResultAttemptId: fixture.resultAttemptId,
      lastOutcome: "accepted",
      lastError: null,
    });
    const ledger = await db
      .select()
      .from(simPrecalcObligationAttempts)
      .where(
        eq(simPrecalcObligationAttempts.obligationId, fixture.obligationId),
      );
    expect(ledger).toHaveLength(1);
    expect(ledger[0]).toMatchObject({
      attemptNumber: 1,
      state: "accepted",
      outcome: "accepted",
      resultAttemptId: fixture.resultAttemptId,
      error: null,
    });
    expect(
      await db
        .select({ id: simJobs.id })
        .from(simJobs)
        .where(eq(simJobs.airfoilId, fixture.airfoilId)),
    ).toEqual([{ id: fixture.jobId }]);

    // Re-running downstream finalization is a no-op: no second ledger row,
    // no solver job, and no attempt-budget mutation.
    expect(
      (
        await finalizeSatisfiedResultMediaRepairs(db, {
          resultId: fixture.resultId,
        })
      ).finalized,
    ).toBe(0);
    expect(
      await db
        .select({ id: simPrecalcObligationAttempts.id })
        .from(simPrecalcObligationAttempts)
        .where(
          eq(simPrecalcObligationAttempts.obligationId, fixture.obligationId),
        ),
    ).toHaveLength(1);
  });

  it("MUST-CATCH: satisfies a no-shedding preliminary URANS obligation stored with the physical RANS regime", async () => {
    const fixture = await createNoSheddingBlockedPrecalcFixture(
      "no-shedding-precalc-settlement",
    );

    const satisfaction = await satisfyPrecalcObligationFromAcceptedResult(
      db,
      fixture.resultId,
    );
    expect(satisfaction).toMatchObject({
      obligationId: fixture.obligationId,
      resultAttemptId: fixture.resultAttemptId,
      changed: true,
    });
    const [obligation] = await db
      .select()
      .from(simPrecalcObligations)
      .where(eq(simPrecalcObligations.id, fixture.obligationId));
    expect(obligation).toMatchObject({
      state: "satisfied",
      sourceResultId: fixture.resultId,
      sourceResultAttemptId: fixture.resultAttemptId,
      lastOutcome: "accepted",
      lastError: null,
    });
  });

  it("keeps the physical PRECALC obligation blocked when media repair exhausts", async () => {
    const fixture = await createBlockedPrecalcFixture(
      "precalc-obligation-media-exhausted",
    );
    const failingEngine = engineWith({
      extents: async () => {
        throw new Error("raw evidence unavailable for media repair");
      },
    });
    for (let attempt = 1; attempt <= 3; attempt++) {
      await resultMediaRepairTick(db, failingEngine, {
        resultId: fixture.resultId,
      });
      if (attempt < 3) {
        await db
          .update(resultMediaRepairs)
          .set({ nextAttemptAt: new Date(0) })
          .where(eq(resultMediaRepairs.resultId, fixture.resultId));
      }
    }
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair).toMatchObject({
      state: "blocked",
      attemptCount: 3,
    });
    expect(repair.lastError).toContain("raw evidence unavailable");

    const [obligation] = await db
      .select()
      .from(simPrecalcObligations)
      .where(eq(simPrecalcObligations.id, fixture.obligationId));
    expect(obligation).toMatchObject({
      state: "blocked",
      attemptCount: 1,
      sourceResultAttemptId: fixture.resultAttemptId,
      lastOutcome: "rejected_exhausted",
      lastError: "missing-urans-video",
    });
    const [ledger] = await db
      .select()
      .from(simPrecalcObligationAttempts)
      .where(
        eq(simPrecalcObligationAttempts.obligationId, fixture.obligationId),
      );
    expect(ledger).toMatchObject({
      state: "rejected",
      outcome: "rejected_exhausted",
      resultAttemptId: fixture.resultAttemptId,
    });
    const [classification] = await db
      .select({ state: resultClassifications.state })
      .from(resultClassifications)
      .where(
        eq(resultClassifications.resultAttemptId, fixture.resultAttemptId),
      );
    expect(classification.state).toBe("rejected");
    expect(
      await db
        .select({ id: simJobs.id })
        .from(simJobs)
        .where(eq(simJobs.airfoilId, fixture.airfoilId)),
    ).toEqual([{ id: fixture.jobId }]);
  });

  it("withdraws a selected URANS generation when crash-recovered video bytes are missing", async () => {
    const fixture = await createSolvedResult("crash-byte-loss");
    await discoverMissingResultMediaRepairs(db, { resultId: fixture.resultId });
    const claim = await claimNextResultMediaRepair(db, {
      resultId: fixture.resultId,
    });
    expect(claim?.claimToken).toBeTruthy();
    await repairDefaultMediaForStoredResult({
      db,
      engine: engineWith({
        extents: async () => ({
          fields: {
            velocity_magnitude: { min: 0, max: 44, finite_count: 500 },
          },
          window_start: 1,
          window_end: 2,
        }),
      }),
      resultId: fixture.resultId,
      resultAttemptId: fixture.resultAttemptId,
      heartbeat: async () => undefined,
      repairFence: {
        repairId: claim!.id,
        resultAttemptId: fixture.resultAttemptId,
        claimToken: claim!.claimToken!,
        evidenceSignature: claim!.evidenceSignature,
      },
    });
    await refreshPolarCacheForRevision(db, fixture.airfoilId, revisionId, {
      afterAttemptClassifications: async (tx) => {
        await tx
          .update(results)
          .set({ currentResultAttemptId: fixture.resultAttemptId })
          .where(eq(results.id, fixture.resultId));
      },
    });
    const [selectedBeforeLoss] = await db
      .select({ currentResultAttemptId: results.currentResultAttemptId })
      .from(results)
      .where(eq(results.id, fixture.resultId));
    const [classificationBeforeLoss] = await db
      .select({ state: resultClassifications.state })
      .from(resultClassifications)
      .where(
        eq(resultClassifications.resultAttemptId, fixture.resultAttemptId),
      );
    const [fitBeforeLoss] = await db
      .select({ id: polarFitSets.id })
      .from(polarFitSets)
      .where(
        and(
          eq(polarFitSets.airfoilId, fixture.airfoilId),
          eq(polarFitSets.simulationPresetRevisionId, revisionId),
          eq(polarFitSets.isCurrent, true),
        ),
      );
    const [compatibilityBeforeLoss] = await db
      .select({ id: polarCompatibilityFitSets.id })
      .from(polarCompatibilityFitSets)
      .where(
        and(
          eq(polarCompatibilityFitSets.airfoilId, fixture.airfoilId),
          eq(polarCompatibilityFitSets.isCurrent, true),
        ),
      );
    expect(selectedBeforeLoss.currentResultAttemptId).toBe(
      fixture.resultAttemptId,
    );
    expect(classificationBeforeLoss.state).toBe("accepted");
    const [stored] = await db
      .select()
      .from(resultMedia)
      .where(
        and(
          eq(resultMedia.resultId, fixture.resultId),
          eq(resultMedia.resultAttemptId, fixture.resultAttemptId),
          eq(resultMedia.kind, "video"),
          eq(resultMedia.role, "instantaneous"),
        ),
      )
      .limit(1);
    expect(stored).toBeTruthy();
    rmSync(resolve(MEDIA_ROOT, stored.storageKey), { force: true });

    const finalized = await finalizeSatisfiedResultMediaRepairs(db, {
      resultId: fixture.resultId,
    });
    expect(finalized.finalized).toBe(0);
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair.state).toBe("retry_wait");
    expect(repair.lastError).toContain("not readable on the shared volume");
    expect(
      await db.select().from(resultMedia).where(eq(resultMedia.id, stored.id)),
    ).toHaveLength(0);
    const [withdrawn] = await db
      .select({ currentResultAttemptId: results.currentResultAttemptId })
      .from(results)
      .where(eq(results.id, fixture.resultId));
    const [rejectedAttempt] = await db
      .select({
        state: resultClassifications.state,
        reasons: resultClassifications.reasons,
      })
      .from(resultClassifications)
      .where(
        eq(resultClassifications.resultAttemptId, fixture.resultAttemptId),
      );
    const [retiredFit] = await db
      .select({ isCurrent: polarFitSets.isCurrent })
      .from(polarFitSets)
      .where(eq(polarFitSets.id, fitBeforeLoss.id));
    const [retiredCompatibility] = await db
      .select({ isCurrent: polarCompatibilityFitSets.isCurrent })
      .from(polarCompatibilityFitSets)
      .where(eq(polarCompatibilityFitSets.id, compatibilityBeforeLoss.id));
    expect(withdrawn.currentResultAttemptId).toBeNull();
    expect(rejectedAttempt.state).toBe("rejected");
    expect(rejectedAttempt.reasons).toContain("missing-urans-video");
    expect(retiredFit.isCurrent).toBe(false);
    expect(retiredCompatibility.isCurrent).toBe(false);
  });

  describe("selected-only operator media correction", () => {
    // Reproduce the original four payload producers: SQL column names in
    // before/queued/blocked, Drizzle property names and ISO Dates in started.
    // Immutable receipt timestamps are supplied at INSERT, never rewritten.
    async function legacyAdmissionGrant(connection:DB,fixture:Fixture,retained:0|6,opts:{
      error?:string; fresh?:boolean; omit?:string; forged?:string;
      emptyScales?:'retained-v1'|'empty-v2'; failedV1?:boolean; claimCreatedExtents?:boolean;
      edit?:(event:string,payload:Record<string,unknown>)=>void;
    }={}) {
      const at=new Date(opts.fresh?Date.now():Date.parse('2026-12-16T16:00:00Z'));
      const start=new Date(at.getTime()+1000),finish=new Date(at.getTime()+2000);
      await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),
        inArray(resultMedia.field,retained===0?[...ALL_IMAGE_FIELDS]:ALL_IMAGE_FIELDS.slice(6))));
      const originalScales=await connection.select().from(fieldColorScales).where(and(
        eq(fieldColorScales.airfoilId,fixture.airfoilId),eq(fieldColorScales.simulationPresetRevisionId,revisionId)));
      const retainedRows=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId));
      const claimExtents=opts.claimCreatedExtents?await connection.select().from(resultFieldExtents)
        .where(eq(resultFieldExtents.resultAttemptId,fixture.resultAttemptId)):[];
      if (opts.emptyScales) {
        expect(retained).toBe(opts.emptyScales==='retained-v1'?6:0);
        expect(originalScales).toHaveLength(8);
        // The signed preflight really has no media or scales. Recreate only
        // the historical claim's cohort, keeping real file bytes and ids.
        await connection.delete(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId));
        await connection.delete(fieldColorScales).where(eq(fieldColorScales.airfoilId,fixture.airfoilId));
        if (opts.claimCreatedExtents) {
          expect(claimExtents).toHaveLength(8);
          await connection.delete(resultFieldExtents).where(eq(resultFieldExtents.resultAttemptId,fixture.resultAttemptId));
        } else await connection.update(resultFieldExtents).set({createdAt:new Date(at.getTime()-500),updatedAt:new Date(at.getTime()-500)})
          .where(eq(resultFieldExtents.resultAttemptId,fixture.resultAttemptId));
      }
      const {repair,targets}=await blockSelectedMediaRecovery(connection,fixture);
      const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
      const receiptId=randomUUID();
      const kind='selected-result-media-only-v1';
      const append=async(event:'before'|'queued'|'started'|'blocked',payload:Record<string,unknown>,createdAt:Date)=>{
        if (opts.omit===event) return;
        const document=JSON.parse(JSON.stringify(payload)) as Record<string,unknown>;
        opts.edit?.(event,document);
        await connection.insert(resultMediaRecoveryReceipts).values({id:event==='before'?receiptId:randomUUID(),
          recoveryReceiptId:event==='before'?null:receiptId,repairId:repair.id,resultId:fixture.resultId,
          resultAttemptId:fixture.resultAttemptId,event,payload:document,
          signature:opts.forged===event?'f'.repeat(64):analysisContentHash(document),createdAt});
      };
      await append('before',{kind,scopeSignature:preview.scopeSignature,manifest:preview.manifest[0]},at);
      await connection.insert(resultMediaSelectedRecoveryGrants).values({id:receiptId,repairId:repair.id,
        resultId:fixture.resultId,resultAttemptId:fixture.resultAttemptId,createdAt:at,updatedAt:at});
      await connection.update(resultMediaRepairs).set({state:'pending',selectedRecoveryReceiptId:receiptId,
        lastError:null,nextAttemptAt:at,updatedAt:at}).where(eq(resultMediaRepairs.id,repair.id));
      const snapshot=async()=>{
        const [row]=await connection.execute(querySql`SELECT to_jsonb(repair) AS repair FROM result_media_repairs repair WHERE id=${repair.id}::uuid`);
        return row.repair;
      };
      await append('queued',{kind,repair:await snapshot()},at);
      const [claim]=await connection.update(resultMediaRepairs).set({state:'running',claimToken:randomUUID(),
        claimedAt:start,claimExpiresAt:new Date(start.getTime()+600_000),updatedAt:start})
        .where(eq(resultMediaRepairs.id,repair.id)).returning();
      await connection.update(resultMediaSelectedRecoveryGrants).set({attemptCount:1,updatedAt:start})
        .where(eq(resultMediaSelectedRecoveryGrants.id,receiptId));
      await append('started',{repair:claim,additionalAttemptsSpent:1},start);
      if (opts.emptyScales) {
        expect(preview.manifest[0].scales).toEqual([]);
        expect(preview.manifest[0].media).toEqual([]);
        expect(preview.manifest[0].extents).toHaveLength(opts.claimCreatedExtents?0:8);
        if (claimExtents.length) await connection.insert(resultFieldExtents).values(claimExtents.map(extent=>({
          ...extent,createdAt:new Date(start.getTime()+50),updatedAt:new Date(start.getTime()+50),
        })));
        await connection.insert(fieldColorScales).values(originalScales.map(scale=>({...scale,version:1,
          active:retained===6,status:retained===6?'active' as const:opts.failedV1?'failed' as const:'rebalancing' as const,
          failureReason:opts.failedV1?'Selected media recovery refused: solver admission is busy':null,
          renderAttempts:opts.failedV1?1:0,createdAt:new Date(start.getTime()+100),
          activatedAt:retained===6?new Date(start.getTime()+200):null})));
        if (retainedRows.length) await connection.insert(resultMedia).values(retainedRows.map(row=>({
          ...row,createdAt:new Date(start.getTime()+300),
        })));
      }
      await connection.update(resultMediaRepairs).set({state:'blocked',claimToken:null,claimedAt:null,claimExpiresAt:null,
        lastError:opts.error??'Selected media recovery refused: solver admission is busy',nextAttemptAt:finish,updatedAt:finish})
        .where(eq(resultMediaRepairs.id,repair.id));
      await append('blocked',{repair:await snapshot(),additionalAttemptsSpent:1},finish);
      if (opts.emptyScales==='empty-v2') await connection.insert(fieldColorScales).values(originalScales.map(scale=>({
        ...scale,id:randomUUID(),version:2,active:true,status:'active' as const,failureReason:null,renderAttempts:0,
        createdAt:new Date(finish.getTime()+100),activatedAt:new Date(finish.getTime()+200),
      })));
      return {receiptId,repair};
    }

    it.each([
      {retained:0},{retained:6},{retained:6,emptyScales:'retained-v1'},{retained:0,emptyScales:'empty-v2'},
      {retained:0,emptyScales:'empty-v2',failedV1:true},
      {retained:6,emptyScales:'retained-v1',claimCreatedExtents:true},
      {retained:0,emptyScales:'empty-v2',claimCreatedExtents:true},
    ] as const)('explicitly resumes genuine prepatch admission failure ($retained/8, $emptyScales, $failedV1), preserving its grant and bytes',async scenario=>{
      const {retained}=scenario,emptyScales='emptyScales' in scenario?scenario.emptyScales:undefined;
      const failedV1='failedV1' in scenario?scenario.failedV1:undefined;
      const claimCreatedExtents='claimCreatedExtents' in scenario?scenario.claimCreatedExtents:undefined;
      await withSelectedMediaRecovery(`legacy-admission-${retained}-${emptyScales??'pinned'}-${failedV1??false}-${claimCreatedExtents??false}`,false,async(connection,fixture,engine)=>{
        const {receiptId,repair}=await legacyAdmissionGrant(connection,fixture,retained,{emptyScales,failedV1,claimCreatedExtents});
        const scientific=await selectedMediaScientificState(connection,fixture);
        const original=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        const bytes=original.map(row=>readFileSync(resolve(MEDIA_ROOT,row.storageKey)));
        const receipts=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id)).orderBy(resultMediaRecoveryReceipts.id);
        const render=vi.spyOn(engine,'renderDefaultMedia');
        // Explicit grant ids alone retain the old terminal behavior.
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]}))
          .toMatchObject({claimed:0,completed:0,retrying:0,blocked:0});
        expect(render).not.toHaveBeenCalled();
        const preview=await resumeLegacySelectedResultMediaRepair(connection,{recoveryReceiptId:receiptId,mode:'dry-run'});
        expect(preview.retainedMedia).toHaveLength(retained);
        if (emptyScales) {
          expect(preview.emptyScalePin).toMatchObject({kind:retained===6?'claim-created-v1-retained-six':'claim-created-unactivated-v1-empty-v2'});
          expect(preview.emptyScalePin!.cohort).toHaveLength(retained===6?8:16);
          expect(preview.emptyScalePin!.activeScales).toHaveLength(8);
          expect(preview.emptyScalePin!.extents).toHaveLength(8);
          expect(preview.emptyScalePin!.extentOrigin).toBe(claimCreatedExtents?'claim-created':'signed-preflight');
        } else expect(preview.emptyScalePin).toBeUndefined();
        await expect(resumeLegacySelectedResultMediaRepair(connection,{recoveryReceiptId:receiptId,mode:'apply',expectedSignature:'0'.repeat(64)}))
          .rejects.toThrow('preview changed');
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        const outcome=await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:true});
        expect(outcome).toMatchObject({claimed:1,completed:1,repairedMedia:8-retained,retrying:0,blocked:0,refused:[]});
        expect(render).toHaveBeenCalledTimes(1);
        expect([...(render.mock.calls[0][1].fields??[])].sort()).toEqual([...ALL_IMAGE_FIELDS.slice(retained)].sort());
        for (const [index,row] of original.entries()) {
          expect((await connection.select().from(resultMedia).where(eq(resultMedia.id,row.id)))[0]).toEqual(row);
          expect(readFileSync(resolve(MEDIA_ROOT,row.storageKey))).toEqual(bytes[index]);
        }
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0])
          .toMatchObject({state:'done',attemptCount:3,maxAttempts:3,claimToken:null,selectedRecoveryReceiptId:receiptId});
        expect(await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.resultAttemptId,fixture.resultAttemptId)))
          .toMatchObject([{id:receiptId,repairId:repair.id,attemptCount:1}]);
        const after=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id));
        expect(after.filter(row=>receipts.some(prior=>prior.id===row.id)).sort((a,b)=>a.id.localeCompare(b.id))).toEqual(receipts);
        expect(after.filter(row=>(row.payload as {phase?:string}).phase==='legacy_admission_resume')).toHaveLength(1);
        if (emptyScales) expect(after.find(row=>(row.payload as {phase?:string}).phase==='legacy_admission_resume')!.payload)
          .toMatchObject({emptyScalePin:preview.emptyScalePin});
        expect(after.every(row=>analysisContentHash(row.payload)===row.signature)).toBe(true);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(scientific);
        await expectSelectedMediaBytes(connection,fixture,false);
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:true}))
          .toMatchObject({claimed:0,completed:0});
        expect(render).toHaveBeenCalledTimes(1);
      });
    });

    it.each([undefined,'retained-v1','empty-v2'] as const)('keeps the same legacy allowance through typed contention and never refunds a later genuine renderer failure (%s)',async emptyScales=>{
      await withSelectedMediaRecovery(`legacy-admission-then-failure-${emptyScales??'pinned'}`,false,async(connection,fixture,engine)=>{
        const {receiptId,repair}=await legacyAdmissionGrant(connection,fixture,emptyScales==='empty-v2'?0:6,{emptyScales});
        const scientific=await selectedMediaScientificState(connection,fixture);
        const render=vi.spyOn(engine,'renderDefaultMedia').mockRejectedValueOnce(new SelectedResultMediaRepairContentionError(receiptId));
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:true}))
          .toMatchObject({claimed:1,completed:0,retrying:1,blocked:0});
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(0);
        await connection.update(resultMediaRepairs).set({nextAttemptAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        // Even the exact historical text from a new untyped failure is spent.
        render.mockRejectedValue(new Error('Selected media recovery refused: solver admission is busy'));
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]}))
          .toMatchObject({claimed:1,completed:0,retrying:0,blocked:1});
        const [blocked]=await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id));
        expect(blocked).toMatchObject({state:'blocked',attemptCount:3,maxAttempts:3,claimToken:null,claimExpiresAt:null});
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:true}))
          .toMatchObject({claimed:0,completed:0,retrying:0});
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0]).toEqual(blocked);
        const receipts=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id));
        expect(receipts.filter(row=>row.event==='blocked')).toHaveLength(1);
        expect(receipts.filter(row=>(row.payload as {phase?:string}).phase==='blocked_after_legacy_admission_resume')).toHaveLength(1);
        expect(render).toHaveBeenCalledTimes(2);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(scientific);
      });
    });

    it.each(['retained-v1','empty-v2'] as const)('restarts %s with the same signed cohort and allowance after repeated typed contention',async emptyScales=>{
      await withSelectedMediaRecovery(`legacy-empty-restart-${emptyScales}`,false,async(connection,fixture,engine)=>{
        const retained=emptyScales==='retained-v1'?6:0;
        const {receiptId,repair}=await legacyAdmissionGrant(connection,fixture,retained,{emptyScales,claimCreatedExtents:true});
        const scientific=await selectedMediaScientificState(connection,fixture);
        const original=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        const bytes=original.map(row=>readFileSync(resolve(MEDIA_ROOT,row.storageKey)));
        const scales=await connection.select().from(fieldColorScales).where(eq(fieldColorScales.airfoilId,fixture.airfoilId)).orderBy(fieldColorScales.id);
        vi.spyOn(engine,'renderDefaultMedia').mockRejectedValue(new SelectedResultMediaRepairContentionError(receiptId));
        for (let wait=0;wait<2;wait++) {
          expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:wait===0}))
            .toMatchObject({claimed:1,completed:0,retrying:1,blocked:0});
          expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(0);
          await connection.update(resultMediaRepairs).set({nextAttemptAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        }
        // A new runner/engine reads the immutable resume receipt; it does not
        // receive the preview or permission to create another allowance.
        const restarted=engineWith(),render=vi.spyOn(restarted,'renderDefaultMedia'),extents=vi.spyOn(restarted,'computeFieldExtents');
        expect(await repairSelectedResultMediaRepairs(connection,restarted,{recoveryReceiptIds:[receiptId]}))
          .toMatchObject({claimed:1,completed:1,repairedMedia:8-retained,retrying:0,blocked:0,refused:[]});
        expect(render).toHaveBeenCalledTimes(1);
        expect(extents).not.toHaveBeenCalled();
        for (const [index,row] of original.entries()) {
          expect((await connection.select().from(resultMedia).where(eq(resultMedia.id,row.id)))[0]).toEqual(row);
          expect(readFileSync(resolve(MEDIA_ROOT,row.storageKey))).toEqual(bytes[index]);
        }
        expect(await connection.select().from(fieldColorScales).where(eq(fieldColorScales.airfoilId,fixture.airfoilId)).orderBy(fieldColorScales.id)).toEqual(scales);
        const receipts=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id));
        expect(receipts.filter(row=>(row.payload as {phase?:string}).phase==='legacy_admission_resume')).toHaveLength(1);
        expect(receipts.filter(row=>(row.payload as {phase?:string}).phase==='admission_wait')).toHaveLength(2);
        expect(receipts.filter(row=>row.event==='completed')).toHaveLength(1);
        expect(await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.resultAttemptId,fixture.resultAttemptId)))
          .toMatchObject([{id:receiptId,attemptCount:1}]);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(scientific);
        await expectSelectedMediaBytes(connection,fixture,false);
      });
    });

    it('reverifies the six claim-created v1 image bytes after a restart before claiming the same allowance',async()=>{
      await withSelectedMediaRecovery('legacy-empty-retained-readback',false,async(connection,fixture,engine)=>{
        const {receiptId,repair}=await legacyAdmissionGrant(connection,fixture,6,{emptyScales:'retained-v1'});
        vi.spyOn(engine,'renderDefaultMedia').mockRejectedValueOnce(new SelectedResultMediaRepairContentionError(receiptId));
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:true}))
          .toMatchObject({claimed:1,completed:0,retrying:1,blocked:0});
        await connection.update(resultMediaRepairs).set({nextAttemptAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        const original=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        expect(original).toHaveLength(6);
        const path=resolve(MEDIA_ROOT,original[0].storageKey),bytes=readFileSync(path);
        const receipts=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id)).orderBy(resultMediaRecoveryReceipts.id);
        const restarted=engineWith(),render=vi.spyOn(restarted,'renderDefaultMedia');
        try {
          writeFileSync(path,Buffer.alloc(bytes.length,33));
          expect(await repairSelectedResultMediaRepairs(connection,restarted,{recoveryReceiptIds:[receiptId]}))
            .toMatchObject({claimed:0,completed:0,retrying:0,blocked:0,refused:[{recoveryReceiptId:receiptId}]});
          expect(render).not.toHaveBeenCalled();
          expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(0);
          expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(original);
          expect(await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id)).orderBy(resultMediaRecoveryReceipts.id)).toEqual(receipts);
        } finally {writeFileSync(path,bytes);}
        expect(await repairSelectedResultMediaRepairs(connection,restarted,{recoveryReceiptIds:[receiptId]}))
          .toMatchObject({claimed:1,completed:1,repairedMedia:2,refused:[]});
        expect(render).toHaveBeenCalledTimes(1);
        expect(await connection.select().from(resultMedia).where(inArray(resultMedia.id,original.map(row=>row.id))).orderBy(resultMedia.id)).toEqual(original);
        expect(readFileSync(path)).toEqual(bytes);
        await expectSelectedMediaBytes(connection,fixture,false);
      });
    });

    it.each(['retained-v1','empty-v2'] as const)('binds %s scale identities, provenance and observed extent timestamps into the dry-run CAS',async emptyScales=>{
      await withSelectedMediaRecovery(`legacy-empty-cas-${emptyScales}`,false,async(connection,fixture)=>{
        const {receiptId,repair}=await legacyAdmissionGrant(connection,fixture,emptyScales==='retained-v1'?6:0,{emptyScales});
        for (const scope of ['v1-created','active-activated','extent-observed'] as const) {
          const preview=await resumeLegacySelectedResultMediaRepair(connection,{recoveryReceiptId:receiptId,mode:'dry-run'});
          if (scope==='v1-created') await connection.execute(querySql`UPDATE field_color_scales SET "createdAt"="createdAt"+interval '1 microsecond'
            WHERE airfoil_id=${fixture.airfoilId}::uuid AND version=1`);
          if (scope==='active-activated') await connection.execute(querySql`UPDATE field_color_scales SET "activatedAt"="activatedAt"+interval '1 microsecond'
            WHERE airfoil_id=${fixture.airfoilId}::uuid AND active`);
          if (scope==='extent-observed') await connection.execute(querySql`UPDATE result_field_extents SET "updatedAt"="updatedAt"+interval '1 microsecond'
            WHERE result_attempt_id=${fixture.resultAttemptId}::uuid`);
          await expect(resumeLegacySelectedResultMediaRepair(connection,{recoveryReceiptId:receiptId,mode:'apply',expectedSignature:preview.scopeSignature}))
            .rejects.toThrow('preview changed');
          expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
          expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0].state).toBe('blocked');
        }
      });
    });

    it.each((['retained-v1','empty-v2'] as const).flatMap(emptyScales=>([
      'forged','partial-v1','extra-field','extra-version','foreign-source','changed-extent','missing-extent','scale-policy',
      'v1-before-claim','v1-after-block-microsecond','activation','older-media','actual-pin','partial-preflight','extent-before-claim','extent-after-scale',
    ] as const).map(fault=>({emptyScales,fault}))))('refuses $emptyScales with $fault before restoring or rendering',async({emptyScales,fault})=>{
      await withSelectedMediaRecovery(`legacy-empty-refuse-${emptyScales}-${fault}`,false,async(connection,fixture,engine)=>{
        const {receiptId,repair}=await legacyAdmissionGrant(connection,fixture,emptyScales==='retained-v1'?6:0,{
          emptyScales,forged:fault==='forged'?'before':undefined,
          claimCreatedExtents:fault==='extent-before-claim'||fault==='extent-after-scale',
          edit:(event,payload)=>{
            if (event==='before' && fault==='partial-preflight') {
              const manifest=payload.manifest as {extents:unknown[]};
              manifest.extents=manifest.extents.slice(0,7);
            }
          },
        });
        const [v1]=await connection.select().from(fieldColorScales).where(and(eq(fieldColorScales.airfoilId,fixture.airfoilId),eq(fieldColorScales.version,1)));
        if (fault==='partial-v1') await connection.delete(fieldColorScales).where(eq(fieldColorScales.id,v1.id));
        if (fault==='extra-field'||fault==='extra-version') await connection.insert(fieldColorScales).values({
          ...v1,id:randomUUID(),active:false,field:fault==='extra-field'?'unknown-field':v1.field,version:fault==='extra-version'?3:1,
        });
        if (fault==='foreign-source') await connection.update(fieldColorScales).set({evidenceSignature:'f'.repeat(24)}).where(eq(fieldColorScales.id,v1.id));
        if (fault==='changed-extent') await connection.update(resultFieldExtents).set({finiteCount:499})
          .where(and(eq(resultFieldExtents.resultAttemptId,fixture.resultAttemptId),eq(resultFieldExtents.field,v1.field)));
        if (fault==='missing-extent') await connection.delete(resultFieldExtents)
          .where(and(eq(resultFieldExtents.resultAttemptId,fixture.resultAttemptId),eq(resultFieldExtents.field,v1.field)));
        if (fault==='extent-before-claim'||fault==='extent-after-scale') await connection.update(resultFieldExtents).set({
          createdAt:new Date(fault==='extent-before-claim'?'2026-12-16T16:00:00.900Z':'2026-12-16T16:00:01.150Z'),
        }).where(and(eq(resultFieldExtents.resultAttemptId,fixture.resultAttemptId),eq(resultFieldExtents.field,v1.field)));
        if (fault==='scale-policy') await connection.update(fieldColorScales).set({scalePolicy:'minmax'}).where(eq(fieldColorScales.id,v1.id));
        if (fault==='v1-before-claim') await connection.update(fieldColorScales).set({createdAt:new Date('2026-12-16T16:00:00Z')}).where(eq(fieldColorScales.id,v1.id));
        if (fault==='v1-after-block-microsecond') await connection.execute(querySql`UPDATE field_color_scales SET "createdAt"='2026-12-16T16:00:02.000001Z'::timestamptz
          WHERE id=${v1.id}::uuid`);
        if (fault==='activation') await connection.update(fieldColorScales).set({activatedAt:new Date(emptyScales==='retained-v1'
          ?'2026-12-16T16:00:02.001Z':'2026-12-16T16:00:01.200Z')}).where(eq(fieldColorScales.id,v1.id));
        if (fault==='actual-pin') {
          const [scale]=await connection.execute(querySql`SELECT id,field,version,vmin,vmax,scale_policy,evidence_signature,status
            FROM field_color_scales WHERE airfoil_id=${fixture.airfoilId}::uuid AND active ORDER BY field LIMIT 1`);
          const payload={kind:'selected-result-media-only-v1',phase:'scale_pinned',scale};
          await connection.insert(resultMediaRecoveryReceipts).values({repairId:repair.id,resultId:fixture.resultId,
            resultAttemptId:fixture.resultAttemptId,event:'started',recoveryReceiptId:receiptId,payload,
            signature:analysisContentHash(payload),createdAt:new Date('2026-12-16T16:00:02.200Z')});
        }
        if (fault==='older-media') {
          if (emptyScales==='retained-v1') await connection.update(resultMedia).set({createdAt:new Date('2026-12-16T15:00:00Z')})
            .where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId));
          else await connection.insert(resultMedia).values({resultId:fixture.resultId,resultAttemptId:fixture.resultAttemptId,
            kind:'image',role:'instantaneous',field:v1.field,storageKey:`${PREFIX}/older-${receiptId}.png`,mimeType:'image/png',
            colorScaleId:v1.id,colorScaleVersion:1,scaleVmin:v1.vmin,scaleVmax:v1.vmax,scalePolicy:v1.scalePolicy,
            evidenceSha256:fixture.manifestSha,sha256:'f'.repeat(64),byteSize:1,engineUrl:'http://engine.test/older',
            createdAt:new Date('2026-12-16T15:00:00Z')});
        }
        const unchanged={
          repair:await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)),
          grant:await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)),
          media:await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id),
          receipts:await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id)).orderBy(resultMediaRecoveryReceipts.id),
          scientific:await selectedMediaScientificState(connection,fixture),
        };
        const render=vi.spyOn(engine,'renderDefaultMedia'),extents=vi.spyOn(engine,'computeFieldExtents');
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:true}))
          .toMatchObject({claimed:0,completed:0,retrying:0,blocked:0,refused:[{recoveryReceiptId:receiptId}]});
        expect(render).not.toHaveBeenCalled();
        expect(extents).not.toHaveBeenCalled();
        expect(await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id))).toEqual(unchanged.repair);
        expect(await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId))).toEqual(unchanged.grant);
        expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(unchanged.media);
        expect(await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id)).orderBy(resultMediaRecoveryReceipts.id)).toEqual(unchanged.receipts);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(unchanged.scientific);
      });
    });

    it.each(['partial-v2','foreign-v2','policy-v2','early-v2','unactivated-v2','mixed-v1','unrelated-v1-failure'] as const)(
      'refuses a zero-media successor with %s',async fault=>{
      await withSelectedMediaRecovery(`legacy-empty-v2-refuse-${fault}`,false,async(connection,fixture,engine)=>{
        const {receiptId}=await legacyAdmissionGrant(connection,fixture,0,{emptyScales:'empty-v2'});
        const [v1]=await connection.select().from(fieldColorScales).where(and(eq(fieldColorScales.airfoilId,fixture.airfoilId),eq(fieldColorScales.version,1)));
        const [v2]=await connection.select().from(fieldColorScales).where(and(eq(fieldColorScales.airfoilId,fixture.airfoilId),eq(fieldColorScales.version,2)));
        if (fault==='partial-v2') await connection.delete(fieldColorScales).where(eq(fieldColorScales.id,v2.id));
        if (fault==='foreign-v2') await connection.update(fieldColorScales).set({evidenceSignature:'f'.repeat(24)}).where(eq(fieldColorScales.id,v2.id));
        if (fault==='policy-v2') await connection.update(fieldColorScales).set({scalePolicy:'minmax'}).where(eq(fieldColorScales.id,v2.id));
        if (fault==='early-v2') await connection.update(fieldColorScales).set({createdAt:new Date('2026-12-16T16:00:01.900Z')}).where(eq(fieldColorScales.id,v2.id));
        if (fault==='unactivated-v2') await connection.update(fieldColorScales).set({activatedAt:null}).where(eq(fieldColorScales.id,v2.id));
        if (fault==='mixed-v1') await connection.update(fieldColorScales).set({status:'failed',renderAttempts:1,
          failureReason:'Selected media recovery refused: solver admission is busy'}).where(eq(fieldColorScales.id,v1.id));
        if (fault==='unrelated-v1-failure') await connection.update(fieldColorScales).set({status:'failed',renderAttempts:1,
          failureReason:'renderer failed'}).where(and(eq(fieldColorScales.airfoilId,fixture.airfoilId),eq(fieldColorScales.version,1)));
        const render=vi.spyOn(engine,'renderDefaultMedia');
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:true}))
          .toMatchObject({claimed:0,completed:0,retrying:0,blocked:0,refused:[{recoveryReceiptId:receiptId}]});
        expect(render).not.toHaveBeenCalled();
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId))).toEqual([]);
      });
    });

    it.each((['retained-v1','empty-v2'] as const).flatMap(emptyScales=>(['cohort-time','extent-content','extra-version'] as const)
      .map(fault=>({emptyScales,fault}))))('rechecks $emptyScales after restart and refuses $fault drift before spending its grant',async({emptyScales,fault})=>{
      await withSelectedMediaRecovery(`legacy-empty-pin-${emptyScales}-${fault}`,false,async(connection,fixture,engine)=>{
        const {receiptId,repair}=await legacyAdmissionGrant(connection,fixture,emptyScales==='retained-v1'?6:0,{emptyScales});
        const render=vi.spyOn(engine,'renderDefaultMedia').mockRejectedValueOnce(new SelectedResultMediaRepairContentionError(receiptId));
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:true}))
          .toMatchObject({claimed:1,completed:0,retrying:1,blocked:0});
        await connection.update(resultMediaRepairs).set({nextAttemptAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        if (fault==='cohort-time') await connection.execute(querySql`UPDATE field_color_scales SET "createdAt"="createdAt"+interval '1 microsecond'
          WHERE airfoil_id=${fixture.airfoilId}::uuid AND version=1`);
        if (fault==='extent-content') await connection.update(resultFieldExtents).set({finiteCount:499}).where(eq(resultFieldExtents.resultAttemptId,fixture.resultAttemptId));
        if (fault==='extra-version') {
          const [v1]=await connection.select().from(fieldColorScales).where(and(eq(fieldColorScales.airfoilId,fixture.airfoilId),eq(fieldColorScales.version,1)));
          await connection.insert(fieldColorScales).values({...v1,id:randomUUID(),version:3,active:false});
        }
        const media=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        const receipts=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id)).orderBy(resultMediaRecoveryReceipts.id);
        const restarted=engineWith(),renderAfter=vi.spyOn(restarted,'renderDefaultMedia');
        expect(await repairSelectedResultMediaRepairs(connection,restarted,{recoveryReceiptIds:[receiptId]}))
          .toMatchObject({claimed:0,completed:0,retrying:0,blocked:0,refused:[{recoveryReceiptId:receiptId}]});
        expect(render).toHaveBeenCalledTimes(1);
        expect(renderAfter).not.toHaveBeenCalled();
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(0);
        expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(media);
        expect(await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id)).orderBy(resultMediaRecoveryReceipts.id)).toEqual(receipts);
        await expect(completeSelectedResultMediaRepair(connection,receiptId)).rejects.toThrow('legacy admission');
      });
    });

    it.each(['retained-v1','empty-v2'] as const)('fences %s dormant/active cohort drift after upload and before publication',async emptyScales=>{
      await withSelectedMediaRecovery(`legacy-empty-upload-${emptyScales}`,false,async(connection,fixture,engine,setStore)=>{
        const {receiptId,repair}=await legacyAdmissionGrant(connection,fixture,emptyScales==='retained-v1'?6:0,{emptyScales});
        const scientific=await selectedMediaScientificState(connection,fixture);
        const media=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        let changed:Promise<unknown>|undefined;
        const store={putFile:vi.fn(async(input:ResultMediaObjectInput)=>{
          const object=storedMediaObject(input);
          changed??=connection.execute(querySql`UPDATE field_color_scales SET "createdAt"="createdAt"+interval '1 microsecond'
            WHERE airfoil_id=${fixture.airfoilId}::uuid AND version=1`);
          await changed;
          return object;
        })} as unknown as ResultMediaObjectStore;
        setStore(store);
        const render=vi.spyOn(engine,'renderDefaultMedia');
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:true}))
          .toMatchObject({claimed:1,completed:0,retrying:0,blocked:1,refused:[{recoveryReceiptId:receiptId}]});
        expect(render).toHaveBeenCalledTimes(1);
        expect(store.putFile).toHaveBeenCalled();
        expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(media);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(scientific);
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0]).toMatchObject({state:'blocked',claimToken:null,attemptCount:3,maxAttempts:3});
        const receipts=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id));
        expect(receipts.filter(row=>row.event==='completed')).toEqual([]);
        expect(receipts.filter(row=>(row.payload as {phase?:string}).phase==='blocked_after_legacy_admission_resume')).toHaveLength(1);
        await expect(completeSelectedResultMediaRepair(connection,receiptId)).rejects.toThrow('legacy admission');
      });
    });

    it.each(['forged-before','forged-queued','forged-started','forged-blocked','missing-queued','missing-started','missing-blocked','wrong-started-shape','extra-phase',
      'wrong-owner','wrong-scale-pins','lookalike','renderer','fresh-exact','live-lease','expired-lease','scale-drift','media-scale-drift','media-profile-drift','checksum','byte-size'] as const)(
      'refuses legacy admission %s before claiming, rendering or publishing',async scenario=>{
      await withSelectedMediaRecovery(`legacy-refusal-${scenario}`,false,async(connection,fixture,engine)=>{
        const forged=scenario.startsWith('forged-')?scenario.slice(7):undefined;
        const {receiptId,repair}=await legacyAdmissionGrant(connection,fixture,6,{
          forged,omit:scenario.startsWith('missing-')?scenario.slice(8):undefined,fresh:scenario==='fresh-exact',
          error:scenario==='lookalike'?'renderer: Selected media recovery refused: solver admission is busy':scenario==='renderer'?'renderer failed':undefined,
          edit:(event,payload)=>{
            if (event==='started' && scenario==='wrong-started-shape') payload.repair={...(payload.repair as object),claim_token:randomUUID()};
            if (event==='started' && scenario==='extra-phase') payload.phase='admission_wait';
            if (event==='before' && scenario==='wrong-owner') (payload.manifest as Record<string,unknown>).resultAttemptId=randomUUID();
            if (event==='before' && scenario==='wrong-scale-pins') (payload.manifest as Record<string,unknown>).scales=[];
          },
        });
        if (scenario==='live-lease') await connection.update(resultMediaRepairs).set({claimToken:randomUUID(),
          claimExpiresAt:new Date(Date.now()+60_000)}).where(eq(resultMediaRepairs.id,repair.id));
        if (scenario==='expired-lease') await connection.update(resultMediaRepairs).set({claimToken:randomUUID(),
          claimExpiresAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        if (scenario==='scale-drift') await connection.update(fieldColorScales).set({evidenceSignature:'f'.repeat(64)})
          .where(eq(fieldColorScales.airfoilId,fixture.airfoilId));
        const original=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        if (scenario==='media-scale-drift') await connection.update(resultMedia).set({scaleVmax:999}).where(eq(resultMedia.id,original[0].id));
        if (scenario==='media-profile-drift') await connection.update(resultMedia).set({renderProfileKey:'custom:keep'})
          .where(eq(resultMedia.id,original[0].id));
        const path=resolve(MEDIA_ROOT,original[0].storageKey),bytes=readFileSync(path);
        if (scenario==='checksum') writeFileSync(path,Buffer.alloc(bytes.length,33));
        if (scenario==='byte-size') writeFileSync(path,bytes.subarray(1));
        const unchanged={repair:await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)),
          grant:await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)),
          media:await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id),
          receipts:await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id)).orderBy(resultMediaRecoveryReceipts.id),
          scientific:await selectedMediaScientificState(connection,fixture)};
        const render=vi.spyOn(engine,'renderDefaultMedia'),extents=vi.spyOn(engine,'computeFieldExtents');
        try {
          const outcome=await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId],resumeLegacyAdmissionCollisions:true});
          expect(outcome).toMatchObject({claimed:0,completed:0,retrying:0,blocked:0});
          if (scenario!=='live-lease') expect(outcome.refused).toHaveLength(1);
          expect(render).not.toHaveBeenCalled();
          expect(extents).not.toHaveBeenCalled();
          expect(await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id))).toEqual(unchanged.repair);
          expect(await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId))).toEqual(unchanged.grant);
          expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(unchanged.media);
          expect(await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id)).orderBy(resultMediaRecoveryReceipts.id)).toEqual(unchanged.receipts);
          expect(await selectedMediaScientificState(connection,fixture)).toEqual(unchanged.scientific);
        } finally {writeFileSync(path,bytes);}
      });
    });

    it('retries real admission contention on separate connections and resumes with the same receipt',async()=>{
      const receiptId=randomUUID();
      let markLocked!:()=>void,release!:()=>void;
      const locked=new Promise<void>(resolve=>{markLocked=resolve;});
      const released=new Promise<void>(resolve=>{release=resolve;});
      let blockerPid:unknown;
      const blocker=db.transaction(async tx=>{
        await tx.execute(querySql`SELECT pg_advisory_xact_lock(hashtextextended('progressive-cfd-admission',0))`);
        const [backend]=await tx.execute(querySql`SELECT pg_backend_pid() AS pid`);
        blockerPid=backend.pid;
        markLocked();
        await released;
      });
      onTestFinished(async()=>{release();await blocker;});
      const write=vi.fn(async(tx:DB)=>{
        const [row]=await tx.execute(querySql`SELECT 42 AS value`);
        return row.value;
      });
      try {
        await Promise.race([locked,blocker]);
        const [caller]=await db.execute(querySql`SELECT pg_backend_pid() AS pid`);
        expect(caller.pid).not.toBe(blockerPid);
        const transactions=vi.spyOn(db,'transaction');
        for (let round=0;round<2;round++) {
          const attempts=transactions.mock.calls.length;
          const error=await withResultMediaRepairTransaction(db,receiptId,write).catch(error=>error);
          expect(error).toBeInstanceOf(SelectedResultMediaRepairContentionError);
          expect(error).toMatchObject({recoveryReceiptId:receiptId});
          expect(transactions.mock.calls.length-attempts).toBeGreaterThan(1);
          expect(write).not.toHaveBeenCalled();
        }
      } finally {release();await blocker;}
      await expect(withResultMediaRepairTransaction(db,receiptId,write)).resolves.toBe(42);
      expect(write).toHaveBeenCalledTimes(1);
    });

    it('does not turn a real row-lock timeout after admission into a refundable admission retry',async()=>{
      const fixture=await createSolvedResult('selected-row-lock',{unsteady:false,fidelity:'rans',ransHoldCertificate:steadyRecoveryHold()});
      let markLocked!:()=>void,release!:()=>void;
      const locked=new Promise<void>(resolve=>{markLocked=resolve;});
      const released=new Promise<void>(resolve=>{release=resolve;});
      const blocker=db.transaction(async tx=>{
        await tx.execute(querySql`SELECT id FROM results WHERE id=${fixture.resultId}::uuid FOR UPDATE`);
        markLocked();
        await released;
      });
      onTestFinished(async()=>{release();await blocker;});
      const write=vi.fn((tx:DB)=>tx.execute(querySql`SELECT id FROM results WHERE id=${fixture.resultId}::uuid FOR UPDATE`));
      try {
        await Promise.race([locked,blocker]);
        const error=await withResultMediaRepairTransaction(db,randomUUID(),async tx=>await write(tx)).catch(error=>error);
        expect(error).not.toBeInstanceOf(SelectedResultMediaRepairContentionError);
        expect([error?.code,error?.cause?.code]).toContain('55P03');
        expect(write).toHaveBeenCalledTimes(1);
      } finally {release();await blocker;}
    });

    it.each([false,true])('preserves one grant through repeated mid-scope admission waits and prolonged contention (new scale: %s)',async missingScale=>{
      await withSelectedMediaRecovery(`repeated-admission-${missingScale}`,false,async(connection,fixture,engine)=>{
        await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,'pressure')));
        if (missingScale) {
          await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,ALL_IMAGE_FIELDS[0])));
          await connection.delete(fieldColorScales).where(and(eq(fieldColorScales.airfoilId,fixture.airfoilId),eq(fieldColorScales.field,ALL_IMAGE_FIELDS[0])));
        }
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const before=await selectedMediaScientificState(connection,fixture);
        const mediaBefore=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        const [beforeReceipt]=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.id,receiptId));
        let contending=false,interrupt=true,collisions=0;
        const fenced=selectedMediaAdmissionFaults(connection,()=>{
          if (contending) {collisions++;throw new SelectedResultMediaRepairContentionError(receiptId);}
        });
        const render=vi.spyOn(engine,'renderDefaultMedia').mockImplementation(async(job,request)=>{
          const response=completeMediaResponse(job,request);
          contending=interrupt;
          return response;
        });
        for (let round=0;round<2;round++) {
          const collisionsBefore=collisions;
          expect(await repairSelectedResultMediaRepairs(fenced,engine,{recoveryReceiptIds:[receiptId]}))
            .toMatchObject({claimed:1,completed:0,retrying:1,blocked:0});
          expect(collisions-collisionsBefore).toBeGreaterThan(1);
          const [waiting]=await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id));
          expect(waiting).toMatchObject({state:'retry_wait',attemptCount:3,maxAttempts:3,claimToken:null,claimedAt:null,
            claimExpiresAt:null,completedAt:null,downstreamFinalizedAt:null,selectedRecoveryReceiptId:receiptId});
          expect(waiting.nextAttemptAt.getTime()).toBeGreaterThan(waiting.updatedAt.getTime());
          expect((await connection.select().from(resultMediaSelectedRecoveryGrants)
            .where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(0);
          // A restart while admission remains busy must not claim, render,
          // append another grant, or spend the ordinary exhausted allowance.
          expect(await repairSelectedResultMediaRepairs(fenced,engine,{recoveryReceiptIds:[receiptId]}))
            .toMatchObject({claimed:0,completed:0,retrying:1,blocked:0});
          expect(render).toHaveBeenCalledTimes(round+1);
          expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0]).toEqual(waiting);
          expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(mediaBefore);
          expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
          contending=false;
          await connection.update(resultMediaRepairs).set({nextAttemptAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        }
        interrupt=false;
        expect(await repairSelectedResultMediaRepairs(fenced,engine,{recoveryReceiptIds:[receiptId]}))
          .toMatchObject({claimed:1,completed:1,retrying:0,blocked:0,refused:[]});
        expect(render).toHaveBeenCalledTimes(3);
        expect(await connection.select().from(resultMediaSelectedRecoveryGrants)
          .where(eq(resultMediaSelectedRecoveryGrants.resultAttemptId,fixture.resultAttemptId)))
          .toMatchObject([{id:receiptId,repairId:repair.id,attemptCount:1}]);
        const receipts=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id));
        expect(receipts.find(row=>row.id===receiptId)).toEqual(beforeReceipt);
        expect(receipts.filter(row=>row.event==='completed')).toHaveLength(1);
        expect(receipts.filter(row=>row.event==='blocked')).toEqual([]);
        expect(receipts.filter(row=>(row.payload as {phase?:string}).phase==='admission_wait')).toHaveLength(2);
        expect(receipts.filter(row=>(row.payload as {phase?:string}).phase==='scale_pinned')).toHaveLength(missingScale?1:0);
        expect(receipts.every(row=>analysisContentHash(row.payload)===row.signature)).toBe(true);
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0])
          .toMatchObject({state:'done',attemptCount:3,maxAttempts:3,claimToken:null,selectedRecoveryReceiptId:receiptId});
        await expectSelectedMediaBytes(connection,fixture,false);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
      });
    });

    it('waits after media registration and completes the same expired grant only after verifying its bytes',async()=>{
      await withSelectedMediaRecovery('admission-after-registration',true,async(connection,fixture,engine)=>{
        await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,'pressure')));
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const before=await selectedMediaScientificState(connection,fixture);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        const claim=(await claimSelectedResultMediaRepair(connection,receiptId))!;
        const render=vi.spyOn(engine,'renderDefaultMedia');
        await repairDefaultMediaForStoredResult({db:connection,engine,resultId:fixture.resultId,resultAttemptId:fixture.resultAttemptId,
          heartbeat:async()=>undefined,repairFence:{repairId:repair.id,resultAttemptId:fixture.resultAttemptId,claimToken:claim.claimToken!,
            evidenceSignature:claim.evidenceSignature,selectedRecoveryReceiptId:receiptId}});
        await expectSelectedMediaBytes(connection,fixture,true);
        await connection.update(resultMediaRepairs).set({claimExpiresAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        const registered=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        const [waiting]=await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id));
        let contending=true;
        const fenced=selectedMediaAdmissionFaults(connection,()=>{
          if (contending) throw new SelectedResultMediaRepairContentionError(receiptId);
        });
        for (let round=0;round<2;round++) {
          expect(await repairSelectedResultMediaRepairs(fenced,engine,{recoveryReceiptIds:[receiptId]}))
            .toMatchObject({claimed:0,completed:0,retrying:1,blocked:0});
          expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0]).toEqual(waiting);
          expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(registered);
        }
        contending=false;
        expect(await repairSelectedResultMediaRepairs(fenced,engine,{recoveryReceiptIds:[receiptId]}))
          .toMatchObject({claimed:0,completed:1,retrying:0,blocked:0,refused:[]});
        expect(render).toHaveBeenCalledTimes(1);
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        await expectSelectedMediaBytes(connection,fixture,true);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
      });
    });

    it.each([
      {kind:'renderer',reason:'renderer failed'},
      {kind:'lookalike',reason:'Selected media recovery waiting: solver admission is busy'},
      {kind:'foreign-grant',reason:'Selected media recovery waiting: solver admission is busy'},
      {kind:'mixed-registration',reason:'replacement upload failed'},
    ] as const)('still caps a genuine failure after admission refund ($kind)',async({kind,reason})=>{
      await withSelectedMediaRecovery(`capped-${kind}`,false,async(connection,fixture,engine,setStore)=>{
        await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,'pressure')));
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const before=await selectedMediaScientificState(connection,fixture);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        const claim=(await claimSelectedResultMediaRepair(connection,receiptId))!;
        expect(await failSelectedResultMediaRepair(connection,claim,new SelectedResultMediaRepairContentionError(receiptId))).toBe('retry_wait');
        await connection.update(resultMediaRepairs).set({nextAttemptAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        const render=vi.spyOn(engine,'renderDefaultMedia');
        if (kind==='mixed-registration') {
          let uploads=0;
          setStore({putFile:async(input:ResultMediaObjectInput)=>{
            storedMediaObject(input);
            if (++uploads===2) throw new Error(reason);
            throw new SelectedResultMediaRepairContentionError(receiptId);
          }} as unknown as ResultMediaObjectStore);
        } else render.mockRejectedValue(kind==='foreign-grant'
          ?new SelectedResultMediaRepairContentionError(randomUUID()):new Error(reason));
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]}))
          .toMatchObject({claimed:1,completed:0,retrying:0,blocked:1,refused:[{recoveryReceiptId:receiptId,reason}]});
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]}))
          .toMatchObject({claimed:0,completed:0,retrying:0});
        expect(render).toHaveBeenCalledTimes(1);
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0])
          .toMatchObject({state:'blocked',attemptCount:3,maxAttempts:3,claimToken:null,selectedRecoveryReceiptId:receiptId,lastError:reason});
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        expect(await claimSelectedResultMediaRepair(connection,receiptId)).toBeNull();
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
      });
    });

    it.each(['expiry','owner','pinned-scale','new-scale'] as const)(
      'fences %s drift after upload without refunding or changing solver evidence',async scenario=>{
      await withSelectedMediaRecovery(`upload-drift-${scenario}`,false,async(connection,fixture,engine,setStore)=>{
        const driftField=ALL_IMAGE_FIELDS[0];
        await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,'pressure')));
        if (scenario==='new-scale') {
          await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,driftField)));
          await connection.delete(fieldColorScales).where(and(eq(fieldColorScales.airfoilId,fixture.airfoilId),eq(fieldColorScales.field,driftField)));
        }
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const before=await selectedMediaScientificState(connection,fixture);
        const mediaBefore=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        expect(preview.manifest[0].scales.some(scale=>scale.field===driftField)).toBe(scenario!=='new-scale');
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        const [beforeReceipt]=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.id,receiptId));
        let changed:Promise<unknown>|undefined;
        let originalClaim:typeof resultMediaRepairs.$inferSelect|undefined;
        const replacementToken=randomUUID();
        const store={putFile:vi.fn(async(input:ResultMediaObjectInput)=>{
          const object=storedMediaObject(input);
          changed??=(async()=>{
            [originalClaim]=await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id));
            expect(originalClaim).toMatchObject({state:'running',selectedRecoveryReceiptId:receiptId});
            if (scenario==='expiry') {
              // This expiry is after transaction start but before the write.
              // now() would wrongly admit it inside the rollback fixture.
              await connection.execute(querySql`UPDATE result_media_repairs SET claim_expires_at=clock_timestamp()
                WHERE id=${repair.id}::uuid`);
              const [clock]=await connection.execute(querySql`SELECT claim_expires_at>now() AS after_begin,
                claim_expires_at<=clock_timestamp() AS expired FROM result_media_repairs WHERE id=${repair.id}::uuid`);
              expect(clock).toMatchObject({after_begin:true,expired:true});
            } else if (scenario==='owner') {
              await connection.update(resultMediaRepairs).set({claimToken:replacementToken}).where(eq(resultMediaRepairs.id,repair.id));
            } else {
              // Registration independently checks numeric bounds. Change the
              // evidence signature to exercise the receipt's full scale pin.
              await connection.update(fieldColorScales).set({evidenceSignature:'f'.repeat(64)}).where(and(
                eq(fieldColorScales.airfoilId,fixture.airfoilId),eq(fieldColorScales.field,driftField),eq(fieldColorScales.active,true)));
            }
          })();
          await changed;
          return object;
        })} as unknown as ResultMediaObjectStore;
        setStore(store);
        const render=vi.spyOn(engine,'renderDefaultMedia');
        const outcome=await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]});
        expect(store.putFile).toHaveBeenCalled();
        expect(render).toHaveBeenCalledTimes(1);
        expect(outcome).toMatchObject({claimed:1,completed:0,retrying:0,blocked:scenario==='expiry'||scenario==='owner'?0:1});
        expect(outcome.refused).toHaveLength(1);
        expect(outcome.refused[0].reason).toContain(scenario==='expiry'||scenario==='owner'
          ?'lease/evidence fence lost':'pinned color scale changed');
        expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(mediaBefore);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
        if (scenario==='expiry'||scenario==='owner') {
          expect(originalClaim).toBeDefined();
          expect(await renewResultMediaRepairClaim(connection,originalClaim!)).toBe(false);
          expect(await failSelectedResultMediaRepair(connection,originalClaim!,new SelectedResultMediaRepairContentionError(receiptId))).toBeNull();
          expect(await completeSelectedResultMediaRepair(connection,receiptId,originalClaim!.claimToken!)).toBe(false);
          if (scenario==='expiry') expect(await failSelectedResultMediaRepair(connection,originalClaim!,
            new SelectedResultMediaRepairContentionError(receiptId),{expired:true})).toBe('blocked');
          else expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0])
            .toMatchObject({state:'running',claimToken:replacementToken});
        }
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        const receipts=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id));
        expect(receipts.find(row=>row.id===receiptId)).toEqual(beforeReceipt);
        expect(receipts.filter(row=>row.event==='completed'||(row.payload as {phase?:string}).phase==='admission_wait')).toEqual([]);
        const pins=receipts.filter(row=>(row.payload as {phase?:string}).phase==='scale_pinned');
        expect(pins).toHaveLength(scenario==='new-scale'?1:0);
        if (scenario==='new-scale') expect(pins[0].payload).toMatchObject({phase:'scale_pinned',scale:{field:driftField}});
        expect(receipts.every(row=>analysisContentHash(row.payload)===row.signature)).toBe(true);
      });
    });

    it.each(['checksum','byte-size'] as const)('requires exact %s proof after reacquiring the same grant',async corrupt=>{
      await withSelectedMediaRecovery(`reacquired-${corrupt}`,true,async(connection,fixture,engine)=>{
        await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,'pressure')));
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const before=await selectedMediaScientificState(connection,fixture);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        const first=(await claimSelectedResultMediaRepair(connection,receiptId))!;
        const render=vi.spyOn(engine,'renderDefaultMedia');
        const repairWith=(claim:typeof first)=>repairDefaultMediaForStoredResult({db:connection,engine,
          resultId:fixture.resultId,resultAttemptId:fixture.resultAttemptId,heartbeat:async()=>undefined,
          repairFence:{repairId:repair.id,resultAttemptId:fixture.resultAttemptId,claimToken:claim.claimToken!,
            evidenceSignature:claim.evidenceSignature,selectedRecoveryReceiptId:receiptId}});
        await repairWith(first);
        await expectSelectedMediaBytes(connection,fixture,true);
        expect(await failSelectedResultMediaRepair(connection,first,new SelectedResultMediaRepairContentionError(receiptId))).toBe('retry_wait');
        await connection.update(resultMediaRepairs).set({nextAttemptAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        const second=(await claimSelectedResultMediaRepair(connection,receiptId))!;
        expect(second.claimToken).not.toBe(first.claimToken);
        expect(second).toMatchObject({id:repair.id,selectedRecoveryReceiptId:receiptId,attemptCount:3,maxAttempts:3});
        expect(await renewResultMediaRepairClaim(connection,first)).toBe(false);
        expect(await failSelectedResultMediaRepair(connection,first,new SelectedResultMediaRepairContentionError(receiptId))).toBeNull();
        expect(await completeSelectedResultMediaRepair(connection,receiptId,first.claimToken!)).toBe(false);
        const media=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        const video=media.filter(row=>row.kind==='video').at(-1)!;
        expect(video).toBeDefined();
        const path=resolve(MEDIA_ROOT,video.storageKey),bytes=readFileSync(path);
        const damaged=Buffer.from(bytes);
        damaged[damaged.length-1]^=1;
        writeFileSync(path,corrupt==='checksum'?damaged:bytes.subarray(0,bytes.length-1));
        await expect(verifyStoredDefaultMediaForResult(connection,fixture.resultId,fixture.resultAttemptId,{selectedRecoveryReceiptId:receiptId}))
          .rejects.toThrow(corrupt==='checksum'?'checksum mismatch':'byte-size mismatch');
        expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(media);
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0])
          .toMatchObject({state:'running',claimToken:second.claimToken,completedAt:null,downstreamFinalizedAt:null});
        expect(await connection.select().from(resultMediaRecoveryReceipts).where(and(
          eq(resultMediaRecoveryReceipts.recoveryReceiptId,receiptId),eq(resultMediaRecoveryReceipts.event,'completed')))).toEqual([]);
        await repairWith(second);
        await expect(verifyStoredDefaultMediaForResult(connection,fixture.resultId,fixture.resultAttemptId,{selectedRecoveryReceiptId:receiptId}))
          .resolves.toBe(ALL_IMAGE_FIELDS.length*3);
        expect(await completeSelectedResultMediaRepair(connection,receiptId,second.claimToken!)).toBe(true);
        expect(render).toHaveBeenCalledTimes(2);
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        await expectSelectedMediaBytes(connection,fixture,true);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
      });
    });

    it.each(["accepted-rans","provisional-rans","accepted-urans"])("repairs %s without publication or coefficient/selection changes",async kind=>{
      await withSelectedMediaRecovery(kind,kind==='accepted-urans',async(connection,fixture,engine)=>{
        if (kind==='provisional-rans') await connection.update(resultClassifications).set({state:'needs_urans',reasons:['steady-flow-unreliable']})
          .where(eq(resultClassifications.resultAttemptId,fixture.resultAttemptId));
        await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),
          eq(resultMedia.field,'pressure'),eq(resultMedia.kind,'image'),eq(resultMedia.role,'instantaneous')));
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const before=await selectedMediaScientificState(connection,fixture);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        expect(preview).toMatchObject({eligible:1,requeued:0,recoveryReceiptIds:[]});
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0]).toEqual(repair);
        await expect(requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:'0'.repeat(64)})).rejects.toThrow('preview changed');
        const applied=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        const [receiptId]=applied.recoveryReceiptIds;
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0])
          .toMatchObject({state:'pending',attemptCount:3,maxAttempts:3,selectedRecoveryReceiptId:receiptId});
        expect(await claimNextResultMediaRepair(connection,{resultId:fixture.resultId})).toBeNull();
        expect(await finalizeSatisfiedResultMediaRepairs(connection,{resultId:fixture.resultId})).toMatchObject({finalized:0,dirtyLanes:[]});
        await expect(publishRepairedResultAttempt({db:connection,resultId:fixture.resultId,resultAttemptId:fixture.resultAttemptId,
          repairId:repair.id,evidenceSignature:repair.evidenceSignature})).rejects.toThrow('cannot publish or classify');
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]}))
          .toMatchObject({claimed:1,completed:1,blocked:0,refused:[]});
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0])
          .toMatchObject({state:'done',attemptCount:3,maxAttempts:3});
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        const receipts=await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id));
        expect(receipts.map(row=>row.event).sort()).toEqual(['before','completed','queued','started']);
        expect(receipts.every(row=>analysisContentHash(row.payload)===row.signature)).toBe(true);
        await expect(connection.transaction(async tx=>{ await tx.update(resultMediaRecoveryReceipts).set({signature:'f'.repeat(64)})
          .where(eq(resultMediaRecoveryReceipts.id,receiptId)); })).rejects.toThrow();
        if (kind === 'accepted-rans') {
          const queued = receipts.find(row => row.event === 'queued')!;
          await expect(connection.transaction(async tx => {
            await tx.delete(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.id, queued.id));
          })).rejects.toThrow('recovery history is immutable');
          await expect(connection.transaction(async tx => {
            await tx.update(resultMediaSelectedRecoveryGrants).set({repairId: randomUUID()})
              .where(eq(resultMediaSelectedRecoveryGrants.id, receiptId));
          })).rejects.toThrow('grant identity is immutable');
          for (const [parent, owner] of [[queued.id, repair.id], [receiptId, randomUUID()]]) {
            await expect(connection.transaction(async tx => {
              await tx.execute(querySql`INSERT INTO result_media_recovery_receipts(
                recovery_receipt_id, repair_id, result_id, result_attempt_id, event, payload, signature)
                SELECT ${parent}::uuid, ${owner}::uuid, result_id, result_attempt_id, 'started', payload, signature
                FROM result_media_recovery_receipts WHERE id = ${queued.id}::uuid`);
            })).rejects.toThrow('exact before receipt');
          }
          // Check both enabled BEFORE TRUNCATE guards without locking or
          // attempting to truncate the shared fixture's tables.
          const guards = await connection.execute(querySql`SELECT tgname FROM pg_trigger
            WHERE tgrelid IN ('public.result_media_recovery_receipts'::regclass,
              'public.result_media_selected_recovery_grants'::regclass)
              AND tgfoid = 'public.reject_result_media_recovery_history_mutation()'::regprocedure
              AND tgtype = 34 AND tgenabled IN ('O','A') ORDER BY tgname`);
          expect(guards.map(row => row.tgname)).toEqual([
            'result_media_recovery_receipts_no_truncate',
            'result_media_selected_recovery_grants_no_truncate',
          ]);
        }
        const render=vi.spyOn(engine,'renderDefaultMedia');
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({claimed:0,completed:0});
        expect(render).not.toHaveBeenCalled();
        await expect(requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature})).rejects.toThrow('refused');
      });
    });

    it('pins every member before apply and refuses selection, verdict, physical, archive or ownership drift',async()=>{
      await withSelectedMediaRecovery('refusals',false,async(connection,fixture)=>{
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        for (const invalid of [[],[targets[0],targets[0]],Array.from({length:9},()=>({...targets[0],resultId:randomUUID()})),
          [{...targets[0],expectedError:'media-repair result '+fixture.resultId+' has no valid flow speed'}],
          [{...targets[0],archiveId:randomUUID()}]])
          await expect(requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets:invalid})).rejects.toThrow('Invalid selected');
        const restore=new Error('rollback selected recovery refusal');
        for (const scenario of ['selection','angle','verdict','setup','archive','signature','live-claim','spent-count','live-job','scale']) {
          await expect(connection.transaction(async rawTx=>{
            const tx=rawTx as unknown as DB;
            if (scenario==='selection') await tx.update(results).set({currentResultAttemptId:null}).where(eq(results.id,fixture.resultId));
            else if (scenario==='angle') await tx.update(results).set({aoaDeg:6.25}).where(eq(results.id,fixture.resultId));
            else if (scenario==='verdict') await tx.insert(resultReviewVerdicts).values({resultId:fixture.resultId,verdict:'exclude',reviewer:'test'});
            else if (scenario==='setup') await tx.update(simulationPresetRevisions).set({snapshot:{}}).where(eq(simulationPresetRevisions.id,revisionId));
            else if (scenario==='archive') await tx.update(solverEvidenceArchives).set({state:'superseded',supersededAt:new Date()})
              .where(eq(solverEvidenceArchives.resultAttemptId,fixture.resultAttemptId));
            else if (scenario==='signature') await tx.update(resultMediaRepairs).set({evidenceSignature:'changed'}).where(eq(resultMediaRepairs.id,repair.id));
            else if (scenario==='live-claim') await tx.update(resultMediaRepairs).set({state:'running',claimToken:randomUUID(),claimExpiresAt:new Date(Date.now()+60_000)})
              .where(eq(resultMediaRepairs.id,repair.id));
            else if (scenario==='spent-count') await tx.update(resultMediaRepairs).set({attemptCount:2}).where(eq(resultMediaRepairs.id,repair.id));
            else if (scenario==='live-job') await tx.insert(simJobs).values({airfoilId:fixture.airfoilId,bcIds:[bcId],simulationPresetRevisionId:revisionId,
              referenceChordM:0.15,status:'running',engineJobId:randomUUID()});
            else await tx.update(fieldColorScales).set({vmax:100}).where(eq(fieldColorScales.airfoilId,fixture.airfoilId));
            const unchanged=await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id));
            await expect(requeueSelectedResultMediaRepairs(tx,{mode:'apply',targets,expectedSignature:preview.scopeSignature}),scenario).rejects.toThrow('refused');
            expect(await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id))).toEqual(unchanged);
            expect(await tx.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id))).toEqual([]);
            throw restore;
          })).rejects.toBe(restore);
        }
        const otherResultId=randomUUID();
        const other={...targets[0],resultId:otherResultId,resultAttemptId:randomUUID(),
          expectedError:`media-repair result ${otherResultId} has no valid reference chord`};
        await expect(requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets:[targets[0],other],expectedSignature:preview.scopeSignature})).rejects.toThrow('refused');
        expect(await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.repairId,repair.id))).toEqual([]);
      });
    });

    it('keeps the original 3/3 count and prevents re-grants across old, cutoff and future times',async()=>{
      await withSelectedMediaRecovery('replay-times',false,async(connection,fixture)=>{
        await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,'pressure')));
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const cutoff=Date.parse(RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF);
        const times=['2000-01-01T00:00:00Z',new Date(cutoff-1).toISOString(),new Date(cutoff).toISOString(),
          new Date(cutoff+1).toISOString(),'2099-01-01T00:00:00Z'];
        const restore=new Error('rollback selected timestamp case');
        for (const blockedAt of times) await expect(connection.transaction(async rawTx=>{
          const tx=rawTx as unknown as DB;
          await tx.execute(querySql`UPDATE result_media_repairs SET "updatedAt"=${blockedAt}::timestamptz WHERE id=${repair.id}::uuid`);
          if (Date.parse(blockedAt)>=cutoff) {
            await expect(requeueSelectedResultMediaRepairs(tx,{mode:'dry-run',targets})).rejects.toThrow('cutoff');
          } else {
            const preview=await requeueSelectedResultMediaRepairs(tx,{mode:'dry-run',targets});
            const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(tx,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
            const engine=engineWith({render:async()=>{throw new Error('one bounded operator render failed');}});
            expect(await repairSelectedResultMediaRepairs(tx,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({claimed:1,blocked:1,completed:0});
            expect((await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0])
              .toMatchObject({state:'blocked',attemptCount:3,maxAttempts:3});
            for (const replayAt of times) {
              // Even restoring old mutable queue fields cannot erase the
              // durable before receipt or create another operator allowance.
              await tx.execute(querySql`UPDATE result_media_repairs SET selected_recovery_receipt_id=NULL,
                last_error=${targets[0].expectedError},"updatedAt"=${replayAt}::timestamptz WHERE id=${repair.id}::uuid`);
              await expect(requeueSelectedResultMediaRepairs(tx,{mode:'dry-run',targets})).rejects.toThrow('cutoff or previous grant');
              expect((await tx.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
            }
            // Normal queue retirement/recreation cannot reset the immutable
            // attempt's allowance, even when the new queue id is different.
            await tx.delete(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id));
            await tx.insert(resultMediaRepairs).values({...repair,id:randomUUID(),selectedRecoveryReceiptId:null,
              updatedAt:new Date(cutoff-1),lastError:targets[0].expectedError});
            await expect(requeueSelectedResultMediaRepairs(tx,{mode:'dry-run',targets})).rejects.toThrow('previous grant');
          }
          throw restore;
        })).rejects.toBe(restore);
      });
    });

    it('refunds only a proven storage wait and never spends the original three attempts',async()=>{
      await withSelectedMediaRecovery('storage-wait',false,async(connection,fixture,engine,setStore)=>{
        await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,'pressure')));
        const media=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId));
        const store={putFile:vi.fn(async(input:ResultMediaObjectInput)=>storedMediaObject(input))} as unknown as ResultMediaObjectStore;
        setStore(store);
        for (const row of media) {
          const input={resultMediaId:row.id,localStorageKey:row.storageKey,localPath:resolve(MEDIA_ROOT,row.storageKey),
            mimeType:row.mimeType,sha256:row.sha256!,byteSize:row.byteSize!};
          await bindResultMediaObject(connection,input,storedMediaObject(input));
        }
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const before=await selectedMediaScientificState(connection,fixture);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        const render=vi.spyOn(engine,'renderDefaultMedia');
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({claimed:1,retrying:1,blocked:0});
        expect(render).not.toHaveBeenCalled();
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(0);
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0])
          .toMatchObject({state:'retry_wait',attemptCount:3,maxAttempts:3});
        await connection.execute(querySql`UPDATE result_media_storage_bindings SET state='reclaimed',reclaimed_at=clock_timestamp()
          WHERE result_media_id IN (${querySql.join(media.map(row=>querySql`${row.id}::uuid`),querySql`,`)})`);
        await connection.update(resultMediaRepairs).set({nextAttemptAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({claimed:1,completed:1,blocked:0});
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
      });
    });

    it.each([false,true])('replaces only verified selected stale-scale media (unsteady: %s)',async unsteady=>{
      await withSelectedMediaRecovery(`stale-${unsteady}`,unsteady,async(connection,fixture,_preparedEngine,setStore)=>{
        const store={putFile:vi.fn(async(input:ResultMediaObjectInput)=>storedMediaObject(input))} as unknown as ResultMediaObjectStore;
        setStore(store);
        const oldMedia=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        for (const row of oldMedia) {
          const input={resultMediaId:row.id,localStorageKey:row.storageKey,localPath:resolve(MEDIA_ROOT,row.storageKey),
            mimeType:row.mimeType,sha256:row.sha256!,byteSize:row.byteSize!};
          await bindResultMediaObject(connection,input,storedMediaObject(input));
        }
        const second=await createSolvedResult(`selected-scale-sibling-${unsteady}`,{connection,airfoilId:fixture.airfoilId,aoa:7,
          unsteady:false,fidelity:'rans',ransHoldCertificate:steadyRecoveryHold()});
        const engine=engineWith({extents:async()=>({fields:Object.fromEntries(ALL_IMAGE_FIELDS.map(field=>[
          field,{min:field==='pressure'?-8:0,max:field==='velocity_magnitude'?60:12,finite_count:500},
        ])),window_start:1,window_end:2})});
        expect(await resultMediaRepairTick(connection,engine,{resultId:second.resultId})).toMatchObject({finalized:1});
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture,RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR);
        await expect(requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets})).rejects.toThrow('storage proof');
        await connection.execute(querySql`UPDATE result_media_storage_bindings SET state='reclaimed',reclaimed_at=clock_timestamp()
          WHERE result_media_id IN (${querySql.join(oldMedia.map(row=>querySql`${row.id}::uuid`),querySql`,`)})`);
        const before=await selectedMediaScientificState(connection,fixture);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        const restore=new Error('rollback failed selected upload');
        await expect(connection.transaction(async rawTx=>{
          const tx=rawTx as unknown as DB;
          const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(tx,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
          setStore({putFile:async()=>{throw new Error('replacement upload failed');}} as unknown as ResultMediaObjectStore);
          try {
            expect(await repairSelectedResultMediaRepairs(tx,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({claimed:1,blocked:1,completed:0});
            expect(await tx.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(oldMedia);
            expect(await selectedMediaScientificState(tx,fixture)).toEqual(before);
          } finally {setStore(store);}
          throw restore;
        })).rejects.toBe(restore);
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({claimed:1,completed:1,blocked:0});
        const active=await connection.select().from(fieldColorScales).where(and(eq(fieldColorScales.airfoilId,fixture.airfoilId),eq(fieldColorScales.active,true)));
        const media=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId));
        expect(media).toHaveLength(ALL_IMAGE_FIELDS.length*(unsteady?3:1));
        expect(media.every(row=>row.colorScaleId===active.find(scale=>scale.field===row.field)?.id)).toBe(true);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0]).toMatchObject({attemptCount:3,maxAttempts:3,state:'done'});
      });
    });

    it('preserves selected presentation and verdicts when explicit byte verification fails',async()=>{
      await withSelectedMediaRecovery('corrupt-selected',false,async(connection,fixture)=>{
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const before=await selectedMediaScientificState(connection,fixture);
        const media=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        writeFileSync(resolve(MEDIA_ROOT,media[0].storageKey),'corrupt selected presentation');
        await expect(verifyStoredDefaultMediaForResult(connection,fixture.resultId,fixture.resultAttemptId,{selectedRecoveryReceiptId:receiptId})).rejects.toThrow();
        expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(media);
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0]).toMatchObject({state:'pending',attemptCount:3,maxAttempts:3});
      });
    });

    it('releases ordinary media repair for a later selected attempt while retaining the old grant',async()=>{
      await withSelectedMediaRecovery('next-generation',false,async(connection,fixture,engine)=>{
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({completed:1});
        const [raw]=await connection.select().from(resultAttempts).where(eq(resultAttempts.id,fixture.resultAttemptId));
        const nextId=randomUUID(),nextEngine=`${raw.engineJobId}-next`;
        await connection.insert(resultAttempts).values({...raw,id:nextId,engineJobId:nextEngine,createdAt:new Date()});
        const [manifest]=await connection.select().from(solverEvidenceArtifacts).where(and(
          eq(solverEvidenceArtifacts.resultAttemptId,fixture.resultAttemptId),eq(solverEvidenceArtifacts.kind,'manifest')));
        await connection.insert(solverEvidenceArtifacts).values({...manifest,id:randomUUID(),resultAttemptId:nextId,engineJobId:nextEngine});
        const [quality]=await connection.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId,fixture.resultAttemptId));
        await connection.insert(resultClassifications).values({...quality,id:randomUUID(),resultAttemptId:nextId});
        await connection.update(results).set({currentResultAttemptId:nextId,engineJobId:nextEngine}).where(eq(results.id,fixture.resultId));
        expect(await discoverMissingResultMediaRepairs(connection,{resultId:fixture.resultId})).toBe(1);
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0])
          .toMatchObject({resultAttemptId:nextId,selectedRecoveryReceiptId:null,attemptCount:0,maxAttempts:3,state:'pending'});
        expect(await claimNextResultMediaRepair(connection,{resultId:fixture.resultId})).toMatchObject({resultAttemptId:nextId,attemptCount:1});
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({claimed:0,completed:0});
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0])
          .toMatchObject({resultAttemptId:fixture.resultAttemptId,attemptCount:0});
        expect((await connection.select().from(resultMediaRecoveryReceipts).where(eq(resultMediaRecoveryReceipts.id,receiptId)))[0].event).toBe('before');
      });
    });

    it('preserves real solver-work attempts, active-time budgets, signed evidence and public identity',async()=>{
      const configured=scopedMediaObjectStore(null);
      try {
        await withUnclassifiedSteadyRecovery('selected-operator-budget',async(connection,{fixtures:[fixture],jobId,scope})=>{
          await classifyRetainedProgressiveEvidence(connection,{jobIds:[jobId]});
          const engine=engineWith({extents:async()=>({fields:Object.fromEntries(ALL_IMAGE_FIELDS.map(field=>[
            field,{min:field==='pressure'?-3:0,max:field==='velocity_magnitude'?44:2,finite_count:500},
          ]))})});
          expect(await resultMediaRepairTick(connection,engine,{resultId:fixture.resultId})).toMatchObject({finalized:1});
          await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,'pressure')));
          const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
          const before=await steadyRecoverySnapshot(connection,jobId,scope.generationId);
          const scientific=await selectedMediaScientificState(connection,fixture);
          const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
          const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
          expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({claimed:1,completed:1,blocked:0});
          expect(await steadyRecoverySnapshot(connection,jobId,scope.generationId)).toEqual(before);
          expect(await selectedMediaScientificState(connection,fixture)).toEqual(scientific);
          expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id)))[0]).toMatchObject({attemptCount:3,maxAttempts:3});
          await expectSteadyRecoveryPublicResult(connection,fixture);
        });
      } finally {configured.restore();}
    });

    it('finishes a crash after media commit without another render or publication',async()=>{
      await withSelectedMediaRecovery('crash-after-media',false,async(connection,fixture,engine)=>{
        await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,'pressure')));
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const before=await selectedMediaScientificState(connection,fixture);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        const claim=(await claimSelectedResultMediaRepair(connection,receiptId))!;
        await repairDefaultMediaForStoredResult({db:connection,engine,resultId:fixture.resultId,resultAttemptId:fixture.resultAttemptId,
          heartbeat:async()=>undefined,repairFence:{repairId:repair.id,resultAttemptId:fixture.resultAttemptId,claimToken:claim.claimToken!,
            evidenceSignature:claim.evidenceSignature,selectedRecoveryReceiptId:receiptId}});
        await connection.update(resultMediaRepairs).set({claimExpiresAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
        expect(await finalizeSatisfiedResultMediaRepairs(connection,{resultId:fixture.resultId})).toMatchObject({finalized:0});
        const render=vi.spyOn(engine,'renderDefaultMedia');
        expect(await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({claimed:0,completed:1,blocked:0});
        expect(render).not.toHaveBeenCalled();
        expect(await selectedMediaScientificState(connection,fixture)).toEqual(before);
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants).where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
      });
    });

    it('fences expired renderers and refuses to restore a selection that drifts during rendering',async()=>{
      await withSelectedMediaRecovery('renderer-fences',false,async(connection,fixture,engine)=>{
        await connection.delete(resultMedia).where(and(eq(resultMedia.resultAttemptId,fixture.resultAttemptId),eq(resultMedia.field,'pressure')));
        const {targets,repair}=await blockSelectedMediaRecovery(connection,fixture);
        const preview=await requeueSelectedResultMediaRepairs(connection,{mode:'dry-run',targets});
        const restore=new Error('rollback expired selected renderer');
        await expect(connection.transaction(async rawTx=>{
          const tx=rawTx as unknown as DB;
          const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(tx,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
          const claim=(await claimSelectedResultMediaRepair(tx,receiptId))!;
          expect(await failSelectedResultMediaRepair(tx,{...claim,claimToken:randomUUID()},'wrong owner')).toBeNull();
          await tx.update(resultMediaRepairs).set({claimExpiresAt:new Date(0)}).where(eq(resultMediaRepairs.id,repair.id));
          const engine=engineWith(),render=vi.spyOn(engine,'renderDefaultMedia');
          expect(await repairSelectedResultMediaRepairs(tx,engine,{recoveryReceiptIds:[receiptId]})).toMatchObject({claimed:0,blocked:1});
          expect(render).not.toHaveBeenCalled();
          expect(await claimSelectedResultMediaRepair(tx,receiptId)).toBeNull();
          expect(await completeSelectedResultMediaRepair(tx,receiptId,claim.claimToken!)).toBe(false);
          throw restore;
        })).rejects.toBe(restore);
        const {recoveryReceiptIds:[receiptId]}=await requeueSelectedResultMediaRepairs(connection,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
        const before=await selectedMediaScientificState(connection,fixture);
        const mediaBefore=await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id);
        let selectionChangedAt: typeof results.$inferSelect.updatedAt | undefined;
        const render=vi.spyOn(engine,'renderDefaultMedia').mockImplementation(async(job,request)=>{
          // The simulated selection change also writes updatedAt. Fence every
          // subsequent field against that exact database write.
          const [changed]=await connection.update(results).set({currentResultAttemptId:null})
            .where(eq(results.id,fixture.resultId)).returning({updatedAt:results.updatedAt});
          selectionChangedAt=changed.updatedAt;
          return completeMediaResponse(job,request);
        });
        const outcome=await repairSelectedResultMediaRepairs(connection,engine,{recoveryReceiptIds:[receiptId]});
        expect(render).toHaveBeenCalled();
        expect(outcome,outcome.refused.map(item=>item.reason).join(', ')).toMatchObject({claimed:1,blocked:1,completed:0});
        const reason='Selected media recovery refused: selected point, verdict, archive or settled ownership changed';
        expect(outcome.refused).toEqual([{recoveryReceiptId:receiptId,reason}]);
        const [stopped]=await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id));
        expect(stopped).toMatchObject({state:'blocked',claimToken:null,attemptCount:3,maxAttempts:3,
          selectedRecoveryReceiptId:receiptId,lastError:reason});
        expect((await connection.select().from(resultMediaSelectedRecoveryGrants)
          .where(eq(resultMediaSelectedRecoveryGrants.id,receiptId)))[0].attemptCount).toBe(1);
        const after=await selectedMediaScientificState(connection,fixture);
        expect(selectionChangedAt).toBeDefined();
        expect(after).toEqual({...before,rows:[{...before.rows[0],currentResultAttemptId:null,updatedAt:selectionChangedAt}]});
        expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId)).orderBy(resultMedia.id)).toEqual(mediaBefore);
      });
    });
  });

  it("fences concurrent and stale owners, then blocks after three attempts without rediscovery", async () => {
    const fixture = await createSolvedResult("claim-fencing");
    const t0 = new Date("2026-07-11T00:00:00.000Z");
    await discoverMissingResultMediaRepairs(db, {
      resultId: fixture.resultId,
      now: t0,
    });
    const [a, b] = await Promise.all([
      claimNextResultMediaRepair(db, {
        resultId: fixture.resultId,
        now: t0,
        leaseMs: 30_000,
      }),
      claimNextResultMediaRepair(db, {
        resultId: fixture.resultId,
        now: t0,
        leaseMs: 30_000,
      }),
    ]);
    const first = a ?? b;
    expect([a, b].filter(Boolean)).toHaveLength(1);
    expect(first).not.toBeNull();

    const t1 = new Date(t0.getTime() + 31_000);
    expect(await renewResultMediaRepairClaim(db, first!, { now: t1 })).toBe(
      false,
    );
    expect(
      (await healExpiredResultMediaRepairClaims(db, { now: t1 })).retrying,
    ).toBe(1);
    const second = await claimNextResultMediaRepair(db, {
      resultId: fixture.resultId,
      now: t1,
    });
    expect(second?.claimToken).not.toBe(first?.claimToken);
    expect(
      await failClaimedResultMediaRepair(db, first!, "stale owner", {
        now: t1,
        backoffMs: 0,
      }),
    ).toBeNull();
    const [ownedBySecond] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(ownedBySecond.state).toBe("running");
    expect(ownedBySecond.claimToken).toBe(second?.claimToken);

    expect(
      await failClaimedResultMediaRepair(db, second!, "attempt two", {
        now: t1,
        backoffMs: 0,
      }),
    ).toBe("retry_wait");
    const third = await claimNextResultMediaRepair(db, {
      resultId: fixture.resultId,
      now: new Date(t1.getTime() + 1),
    });
    expect(third?.attemptCount).toBe(3);
    expect(
      await failClaimedResultMediaRepair(
        db,
        third!,
        "raw evidence unavailable",
        {
          now: new Date(t1.getTime() + 2),
        },
      ),
    ).toBe("blocked");
    expect(
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
      }),
    ).toBe(0);
    expect(
      await claimNextResultMediaRepair(db, { resultId: fixture.resultId }),
    ).toBeNull();
    const [blocked] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(blocked.state).toBe("blocked");
    expect(blocked.attemptCount).toBe(3);
    expect(blocked.lastError).toContain("raw evidence unavailable");
  });

  it.each(["render-timeout", "physical-context"])("reopens only repairs exhausted by superseded media failures (%s)", async (failureKind) => {
    if (failureKind === "physical-context") {
      const fixtures: Fixture[] = [];
      const targets: LegacyResultMediaPhysicalRecoveryTarget[] = [];
      for (const ordinal of [1, 2, 3]) {
        const label = `legacy-physical-${ordinal}`;
        const airfoilId = await createAirfoil(label);
        const [job] = await db.insert(simJobs).values({ airfoilId, bcIds: [bcId], simulationPresetRevisionId: revisionId,
          referenceChordM: 0.15, status: "done", engineJobId: `${PREFIX}-${label}-job` }).returning();
        const fixture = await createSolvedResult(label, { airfoilId, simJobId: job.id, fidelity: "urans_full" });
        const archived = await createVerifiedRestartArchiveFixture(db, { resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId });
        evidenceBlobIds.push(archived.blobId);
        fixtures.push(fixture);
        await db.update(results).set({ status: "pending", source: "queued", simJobId: ordinal === 2 ? null : job.id,
          engineJobId: null, engineCaseSlug: null, chord: null, speed: null, currentResultAttemptId: null })
          .where(eq(results.id, fixture.resultId));
        await discoverMissingResultMediaRepairs(db, { resultId: fixture.resultId });
        const [repair] = await db.update(resultMediaRepairs).set({ state: "blocked", attemptCount: 3,
          lastError: `media-repair result ${fixture.resultId} has no valid ${ordinal === 2 ? "flow speed" : "reference chord"}` })
          .where(eq(resultMediaRepairs.resultId, fixture.resultId)).returning();
        const [archive] = await db.select().from(solverEvidenceArchives)
          .where(and(eq(solverEvidenceArchives.resultAttemptId, fixture.resultAttemptId), eq(solverEvidenceArchives.state, "current")));
        targets.push({ resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId, repairId: repair.id,
          revisionId, archiveId: archive.id, evidenceSignature: repair.evidenceSignature });
      }
      const scope = { targets, expectedCount: 3, expectedSignature: analysisContentHash({
        version: 1, kind: "legacy-media-physical-context", targets, expectedCount: 3,
      }) };
      const repairIds = targets.map((target) => target.repairId);
      const resultIds = targets.map((target) => target.resultId);
      const attemptIds = targets.map((target) => target.resultAttemptId);
      const before = await db.select().from(resultMediaRepairs).where(inArray(resultMediaRepairs.id, repairIds)).orderBy(resultMediaRepairs.id);
      const rawBefore = await db.select().from(resultAttempts).where(inArray(resultAttempts.id, attemptIds)).orderBy(resultAttempts.id);
      const resultsBefore = await db.select().from(results).where(inArray(results.id, resultIds)).orderBy(results.id);
      for (const malformed of [{ ...scope, expectedSignature: "0".repeat(64) }, { ...scope, expectedCount: 2 }, { ...scope, targets: [] }])
        await expect(requeueLegacyResultMediaPhysicalContext(db, { ...malformed, mode: "apply" })).rejects.toThrow("Invalid pinned");
      expect(await requeueLegacyResultMediaPhysicalContext(db, { ...scope, mode: "dry-run" })).toMatchObject({ eligible: 3, requeued: 0 });
      expect(await db.select().from(resultMediaRepairs).where(inArray(resultMediaRepairs.id, repairIds)).orderBy(resultMediaRepairs.id)).toEqual(before);
      for (const scenario of ["invalid-snapshot", "quarantine-invalid-state", "new-owner", "competing-job", "queued-cell", "running-cell", "active-ingest", "signature-drift", "already-queued", "live-claim", "other-rejection", "superseded-archive", "new-reader-error"]) {
        const restore = new Error(`Restore recovery refusal ${scenario}`);
        await db.transaction(async (rawTransaction) => {
          const transaction = rawTransaction as unknown as DB;
          const target = targets[0];
          if (scenario === "invalid-snapshot") {
            await transaction.update(simulationPresetRevisions).set({ snapshot: {} }).where(eq(simulationPresetRevisions.id, revisionId));
          } else if (scenario === "quarantine-invalid-state") {
            await transaction.execute(querySql`CREATE TEMP TABLE solver_evidence_orphan_quarantines
              (engine_job_id text,engine_case_slug text) ON COMMIT DROP`);
            await transaction.execute(querySql`INSERT INTO solver_evidence_orphan_quarantines
              VALUES (${fixtures[0].engineJobId},${fixtures[0].caseSlug})`);
          } else if (scenario === "competing-job") {
            const [owner] = await transaction.insert(simJobs).values({ airfoilId: fixtures[0].airfoilId, bcIds: [bcId],
              simulationPresetRevisionId: revisionId, referenceChordM: 0.15, status: "running", engineJobId: randomUUID() }).returning();
            await transaction.update(results).set({ simJobId: owner.id }).where(eq(results.id, target.resultId));
          } else if (scenario === "queued-cell" || scenario === "running-cell") {
            await transaction.update(results).set({ status: scenario === "queued-cell" ? "queued" : "running" })
              .where(eq(results.id, target.resultId));
          } else if (scenario === "active-ingest") {
            const original = rawBefore.find((attempt) => attempt.id === target.resultAttemptId)!;
            await transaction.update(simJobs).set({ ingestLeaseToken: "competing-ingestion", ingestLeaseExpiresAt: new Date(Date.now() + 60_000) })
              .where(eq(simJobs.id, original.simJobId!));
          } else if (scenario === "new-owner") {
            const original = rawBefore.find((attempt) => attempt.id === target.resultAttemptId)!;
            const [owner] = await transaction.insert(simJobs).values({ airfoilId: original.airfoilId, bcIds: [bcId],
              simulationPresetRevisionId: revisionId, referenceChordM: 0.15, status: "done", engineJobId: randomUUID() }).returning();
            const [replacement] = await transaction.insert(resultAttempts).values({ ...original, id: randomUUID(),
              simJobId: owner.id, engineJobId: owner.engineJobId }).returning();
            await transaction.update(results).set({ currentResultAttemptId: replacement.id }).where(eq(results.id, target.resultId));
          } else if (scenario === "other-rejection") {
            await transaction.update(resultClassifications).set({ reasons: ["missing-urans-video", "solver-error"] })
              .where(eq(resultClassifications.resultAttemptId, target.resultAttemptId));
          } else if (scenario === "superseded-archive") {
            await transaction.update(solverEvidenceArchives).set({ state: "superseded", supersededAt: new Date() })
              .where(eq(solverEvidenceArchives.id, target.archiveId));
          } else {
            await transaction.update(resultMediaRepairs).set(scenario === "new-reader-error" ? { lastError: `media-repair immutable setup ${revisionId} has invalid reference chord or flow speed` }
              : scenario === "signature-drift" ? { evidenceSignature: "changed-source" }
              : scenario === "already-queued" ? { state: "pending", attemptCount: 0 }
                : { state: "running", claimToken: randomUUID(), claimExpiresAt: new Date(Date.now() + 60_000) })
              .where(eq(resultMediaRepairs.id, target.repairId));
          }
          const unchanged = await transaction.select().from(resultMediaRepairs).where(inArray(resultMediaRepairs.id, repairIds)).orderBy(resultMediaRepairs.id);
          await expect(requeueLegacyResultMediaPhysicalContext(transaction, { ...scope, mode: "apply" })).rejects.toThrow("Pinned legacy media repair");
          expect(await transaction.select().from(resultMediaRepairs).where(inArray(resultMediaRepairs.id, repairIds)).orderBy(resultMediaRepairs.id)).toEqual(unchanged);
          throw restore;
        }).catch((error) => { if (error !== restore) throw error; });
      }
      expect(await requeueLegacyResultMediaPhysicalContext(db, { ...scope, mode: "apply" })).toMatchObject({ eligible: 3, requeued: 3 });
      expect(await db.select().from(resultAttempts).where(inArray(resultAttempts.id, attemptIds)).orderBy(resultAttempts.id)).toEqual(rawBefore);
      expect(await db.select().from(results).where(inArray(results.id, resultIds)).orderBy(results.id)).toEqual(resultsBefore);
      expect((await db.select().from(resultMediaRepairs).where(inArray(resultMediaRepairs.id, repairIds))).every(repair =>
        repair.state === "pending" && repair.attemptCount === 0 && repair.maxAttempts === 3 && repair.lastError === null)).toBe(true);
      await expect(requeueLegacyResultMediaPhysicalContext(db, { ...scope, mode: "apply" })).rejects.toThrow("Pinned legacy media repair");
      for (const fixture of fixtures) {
        expect(await resultMediaRepairTick(db, engineWith(), { resultId: fixture.resultId })).toMatchObject({ finalized: 0 });
        const [published] = await db.select().from(results).where(eq(results.id, fixture.resultId));
        expect(published).toMatchObject({ status: "pending", chord: null, speed: null, currentResultAttemptId: null });
        const [classification] = await db.select().from(resultClassifications)
          .where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId));
        expect(classification.state).toBe("accepted");
        const [unfinished] = await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, fixture.resultId));
        expect(unfinished.downstreamFinalizedAt).toBeNull();
        expect((await db.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, fixture.resultAttemptId)))
          .some(media => media.kind === "video")).toBe(true);
      }
      return;
    }
    const timedOut = await createSolvedResult("legacy-render-timeout");
    const genuineFailure = await createSolvedResult("genuine-render-failure");
    for (const fixture of [timedOut, genuineFailure]) {
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
      });
      await db
        .update(resultMediaRepairs)
        .set({
          state: "blocked",
          attemptCount: 3,
          lastError:
            fixture.resultId === timedOut.resultId
              ? "render-default-media timed out after 120000 ms"
              : "evidence manifest contains no VTK files",
        })
        .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    }

    expect(await requeueLegacyResultMediaRenderTimeouts(db)).toBe(1);
    const rows = await db
      .select({
        resultId: resultMediaRepairs.resultId,
        state: resultMediaRepairs.state,
        attemptCount: resultMediaRepairs.attemptCount,
        lastError: resultMediaRepairs.lastError,
      })
      .from(resultMediaRepairs)
      .where(
        inArray(resultMediaRepairs.resultId, [
          timedOut.resultId,
          genuineFailure.resultId,
        ]),
      );
    expect(
      rows.find((row) => row.resultId === timedOut.resultId),
    ).toMatchObject({ state: "pending", attemptCount: 0, lastError: null });
    expect(
      rows.find((row) => row.resultId === genuineFailure.resultId),
    ).toMatchObject({
      state: "blocked",
      attemptCount: 3,
      lastError: "evidence manifest contains no VTK files",
    });
  }, 30_000);

  it("keeps one live-campaign lane fresh while backlog order remains available", async () => {
    const background = await createSolvedResult("claim-priority-background", {
      unsteady: false,
      fidelity: "rans",
      regime: "rans",
    });
    const campaignOlder = await createSolvedResult(
      "claim-priority-campaign-older",
      {
        unsteady: false,
        fidelity: "rans",
        regime: "rans",
      },
    );
    const campaignNewest = await createSolvedResult(
      "claim-priority-campaign-newest",
      {
        unsteady: false,
        fidelity: "rans",
        regime: "rans",
      },
    );
    const [campaign] = await db
      .insert(simCampaigns)
      .values({
        slug: `${PREFIX}-media-claim-priority`,
        name: `${PREFIX} media claim priority`,
        idempotencyKey: `${PREFIX}-media-claim-priority-key`,
        priority: 9,
        status: "active",
      })
      .returning();
    campaignIds.push(campaign.id);
    const [plan] = await db
      .insert(simCampaignPlanRevisions)
      .values({
        campaignId: campaign.id,
        revisionNumber: 1,
        kind: "initial",
        plan: {},
        summary: {},
      })
      .returning();
    await db
      .update(simCampaigns)
      .set({ currentPlanRevisionId: plan.id })
      .where(eq(simCampaigns.id, campaign.id));
    await db.insert(simCampaignAirfoils).values([
      {
        campaignId: campaign.id,
        airfoilId: campaignOlder.airfoilId,
      },
      {
        campaignId: campaign.id,
        airfoilId: campaignNewest.airfoilId,
      },
    ]);
    const [condition] = await db
      .insert(simCampaignConditions)
      .values({
        campaignId: campaign.id,
        ord: 1,
        flowConditionId: flowId,
        referenceGeometryProfileId: referenceGeometryId,
        presetId,
        simulationPresetRevisionId: revisionId,
        reynolds: 250_000,
        mach: 0.07,
        introducedInPlanRevisionId: plan.id,
      })
      .returning();
    await db.insert(simCampaignPoints).values(
      [campaignOlder, campaignNewest].map((fixture) => ({
        campaignId: campaign.id,
        conditionId: condition.id,
        airfoilId: fixture.airfoilId,
        aoaDeg: 6,
        revisionId,
        planRevisionNumber: 1,
        state: "terminal" as const,
        resultId: fixture.resultId,
        resultAttemptId: fixture.resultAttemptId,
      })),
    );

    const now = new Date();
    await db
      .update(resultAttempts)
      .set({ solvedAt: new Date(now.getTime() - 2 * 60 * 60_000) })
      .where(eq(resultAttempts.id, campaignOlder.resultAttemptId));
    for (const fixture of [background, campaignOlder, campaignNewest]) {
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
        now,
      });
    }
    await db
      .update(resultMediaRepairs)
      .set({ nextAttemptAt: new Date(now.getTime() - 60 * 60_000) })
      .where(eq(resultMediaRepairs.resultId, background.resultId));

    const candidates = [
      background.resultId,
      campaignOlder.resultId,
      campaignNewest.resultId,
    ];
    const newestClaim = await claimNextResultMediaRepair(db, {
      resultIds: candidates,
      now,
      preferNewestLive: true,
    });
    expect(newestClaim?.resultId).toBe(campaignNewest.resultId);

    const backlogClaim = await claimNextResultMediaRepair(db, {
      resultIds: candidates,
      now,
    });
    expect(backlogClaim?.resultId).toBe(campaignOlder.resultId);
  });

  it("prioritizes a result with no loadable media ahead of available rescaling work", async () => {
    const available = await createSolvedResult("claim-priority-available", {
      unsteady: false,
      fidelity: "rans",
      regime: "rans",
    });
    const unavailable = await createSolvedResult("claim-priority-unavailable", {
      unsteady: false,
      fidelity: "rans",
      regime: "rans",
    });
    await db.insert(resultMedia).values({
      resultId: available.resultId,
      resultAttemptId: available.resultAttemptId,
      kind: "image",
      field: "velocity_magnitude",
      role: "instantaneous",
      storageKey: `${PREFIX}/claim-priority-available/velocity.png`,
      mimeType: "image/png",
      evidenceSha256: available.manifestSha,
      sha256: "a".repeat(64),
      byteSize: 1024,
    });
    const now = new Date();
    for (const fixture of [available, unavailable]) {
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
        now,
      });
    }
    await db
      .update(resultMediaRepairs)
      .set({ nextAttemptAt: new Date(now.getTime() - 60 * 60_000) })
      .where(eq(resultMediaRepairs.resultId, available.resultId));

    const claimed = await claimNextResultMediaRepair(db, {
      resultIds: [available.resultId, unavailable.resultId],
      preferUnavailable: true,
      now,
    });
    expect(claimed?.resultId).toBe(unavailable.resultId);
  });

  it("serializes claims that would mutate one shared scale scope", async () => {
    const airfoilId = await createAirfoil("parallel-scale-scope");
    const first = await createSolvedResult("parallel-scale-scope-a", {
      airfoilId,
      aoa: 1,
      unsteady: false,
      fidelity: "rans",
      regime: "rans",
    });
    const sameScope = await createSolvedResult("parallel-scale-scope-b", {
      airfoilId,
      aoa: 2,
      unsteady: false,
      fidelity: "rans",
      regime: "rans",
    });
    const independent = await createSolvedResult("parallel-scale-scope-c", {
      aoa: 3,
      unsteady: false,
      fidelity: "rans",
      regime: "rans",
    });
    for (const fixture of [first, sameScope, independent]) {
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
      });
    }
    const candidates = [
      first.resultId,
      sameScope.resultId,
      independent.resultId,
    ];
    const claimedFirst = await claimNextResultMediaRepair(db, {
      resultIds: candidates,
    });
    expect([first.resultId, sameScope.resultId]).toContain(
      claimedFirst?.resultId,
    );
    const claimedSecond = await claimNextResultMediaRepair(db, {
      resultIds: candidates,
    });
    expect(claimedSecond?.resultId).toBe(independent.resultId);
    expect(
      await claimNextResultMediaRepair(db, {
        resultIds: [first.resultId, sameScope.resultId],
      }),
    ).toBeNull();
  });

  describe("recently ingested result media discovery", () => {
    // A historical window isolates the unscoped worker entry point from other
    // suites sharing the dev database. Every row below rolls back together.
    const now = new Date("2001-02-03T12:00:00.000Z");
    const at = (offsetMs: number) => new Date(now.getTime() + offsetMs);

    async function withDiscovery(
      label: string,
      verify: (connection: DB, airfoilId: string) => Promise<void>,
    ) {
      const restore = new Error(`restore recent media discovery ${label}`);
      await db.transaction(async transaction => {
        const connection = transaction as unknown as DB;
        const airfoilId = await createAirfoil(`recent-${label}`, connection);
        await verify(connection, airfoilId);
        throw restore;
      }).catch(error => { if (error !== restore) throw error; });
    }

    async function freshResult(
      connection: DB,
      airfoilId: string,
      label: string,
      options: Parameters<typeof createSolvedResult>[1] & {
        ingestedAt?: Date;
        archive?: boolean;
        archiveScenario?: string;
        beforeArchive?: (fixture: Fixture) => Promise<void>;
      } = {},
    ) {
      let jobId = options.simJobId;
      if (!jobId) {
        const engineJobId = randomUUID();
        const [job] = await connection.insert(simJobs).values({
          id: engineJobId, engineJobId,
          airfoilId, bcIds: [bcId], simulationPresetRevisionId: revisionId,
          referenceChordM: 0.15, status: "done", ingestedAt: options.ingestedAt ?? at(-1_000),
        }).returning({ id: simJobs.id });
        jobId = job.id;
      }
      const fixture = await createSolvedResult(`recent-${label}`, {
        unsteady: false, fidelity: "rans", regime: "rans", ...options,
        connection, airfoilId, simJobId: jobId, engineJobId: jobId,
      });
      await options.beforeArchive?.(fixture);
      if (options.archive !== false) {
        await createImportedManifestArchive(fixture, options.archiveScenario ?? "valid", { connection });
      }
      return { ...fixture, jobId };
    }

    async function scientificState(connection: DB, airfoilId: string) {
      return {
        results: await connection.select().from(results).where(eq(results.airfoilId, airfoilId)).orderBy(results.id),
        attempts: await connection.select().from(resultAttempts).where(eq(resultAttempts.airfoilId, airfoilId)).orderBy(resultAttempts.id),
        classifications: await connection.select().from(resultClassifications)
          .where(eq(resultClassifications.airfoilId, airfoilId)).orderBy(resultClassifications.id),
        artifacts: await connection.select().from(solverEvidenceArtifacts)
          .where(eq(solverEvidenceArtifacts.airfoilId, airfoilId)).orderBy(solverEvidenceArtifacts.id),
        archives: await connection.select({ archive: solverEvidenceArchives, blob: solverEvidenceBlobs })
          .from(solverEvidenceArchives).innerJoin(results, eq(results.id, solverEvidenceArchives.resultId))
          .innerJoin(solverEvidenceBlobs, eq(solverEvidenceBlobs.id, solverEvidenceArchives.blobId))
          .where(eq(results.airfoilId, airfoilId)).orderBy(solverEvidenceArchives.id),
      };
    }

    it("discovers newly ingested remote campaign output within a minute without catalog maintenance", async () => {
      await withDiscovery("remote-campaign", async (connection, airfoilId) => {
        const fixture = await freshResult(connection, airfoilId, "remote-campaign");
        const [promise] = await connection.insert(syncSweepPromises).values({
          airfoilId, simulationPresetRevisionId: revisionId, aoaCount: 1,
          sourceInstanceId: "recent-media-upstream-fixture", expiresAt: at(3_600_000),
        }).returning();
        await connection.update(simJobs).set({ requestPayload: {
          remoteSolver: true, syncPromiseId: promise.id,
          executionContract: "progressive-cfd-v1", progressiveExecutionId: fixture.engineJobId,
        } }).where(eq(simJobs.id, fixture.jobId));
        const before = await scientificState(connection, airfoilId);

        expect(await discoverRecentlyIngestedResultMediaRepairs(connection, { now: at(15_000) })).toBe(1);
        const [repair] = await connection.select().from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, fixture.resultId));
        expect(repair).toMatchObject({
          resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId, state: "pending",
          evidenceSignature: `${fixture.engineJobId}:${fixture.caseSlug}:${fixture.manifestSha}`,
          attemptCount: 0, maxAttempts: 3, claimToken: null, downstreamFinalizedAt: null,
        });
        expect(repair.nextAttemptAt).toEqual(at(15_000));
        expect(repair.updatedAt).toEqual(at(15_000));
        expect(await discoverRecentlyIngestedResultMediaRepairs(connection, { now: at(30_000) })).toBe(0);
        expect((await connection.select().from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, fixture.resultId)))[0]).toEqual(repair);
        expect(await scientificState(connection, airfoilId)).toEqual(before);
        expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultId, fixture.resultId))).toEqual([]);
      });
    });

    it("continues past ineligible heads while refreshing newly finished work and preserving the catalog position", async () => {
      await withDiscovery("ineligible-head", async (connection, airfoilId) => {
        const suffix = randomUUID().slice(9);
        const id = (ordinal: number) => `${ordinal.toString(16).padStart(8, "0")}-${suffix}`;
        const first = await freshResult(connection, airfoilId, "head-a", { resultId: id(3), aoa: 3, archive: false });
        const second = await freshResult(connection, airfoilId, "head-b", {
          simJobId: first.jobId, resultId: id(2), aoa: 2, archive: false,
        });
        const tail = await freshResult(connection, airfoilId, "head-tail", { simJobId: first.jobId, resultId: id(1), aoa: 1 });
        const cursor: ResultMediaRepairDiscoveryCursor = { afterResultId: randomUUID(), throughResultId: randomUUID() };
        const catalogBefore = structuredClone(cursor);
        const recentCursor: RecentlyIngestedResultMediaRepairCursor = {};
        const discover = (offsetMs: number) => discoverMissingResultMediaRepairs(connection, {
          airfoilId, now: at(offsetMs), limit: 1, cursor, recentCursor,
        });

        expect(await discover(0)).toBe(0);
        expect(recentCursor.after).toMatchObject({ jobId: first.jobId, resultId: first.resultId });
        expect(await discover(15_000)).toBe(0);
        expect(recentCursor.after).toMatchObject({ jobId: first.jobId, resultId: second.resultId });
        expect(recentCursor.checkHeadNext).toBe(true);
        const continuation = structuredClone(recentCursor.after);
        const fresh = await freshResult(connection, airfoilId, "new-head", { aoa: 4, ingestedAt: at(20_000) });
        expect(await discover(30_000)).toBe(1);
        expect(recentCursor.after).toEqual(continuation);
        expect(recentCursor.checkHeadNext).toBe(false);
        expect(await discover(45_000)).toBe(1);
        const repairs = await connection.select().from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, fresh.resultId));
        expect(repairs).toHaveLength(1);
        expect(repairs[0]).toMatchObject({ resultAttemptId: fresh.resultAttemptId, attemptCount: 0, maxAttempts: 3 });
        expect((await connection.select().from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, tail.resultId)))[0]).toMatchObject({ resultAttemptId: tail.resultAttemptId });
        expect(await connection.select().from(resultMediaRepairs)
          .where(inArray(resultMediaRepairs.resultId, [first.resultId, second.resultId]))).toEqual([]);
        expect(cursor).toEqual(catalogBefore);
      });
    });

    it("retains the worker entry point's own cursor across ticks with an ineligible head", async () => {
      await withDiscovery("worker-cursor", async (connection, airfoilId) => {
        const suffix = randomUUID().slice(9);
        const id = (ordinal: number) => `${ordinal.toString(16).padStart(8, "0")}-${suffix}`;
        const head = await freshResult(connection, airfoilId, "worker-head", { resultId: id(3), aoa: 3, archive: false });
        await freshResult(connection, airfoilId, "worker-middle", { simJobId: head.jobId, resultId: id(2), aoa: 2, archive: false });
        const tail = await freshResult(connection, airfoilId, "worker-tail", { simJobId: head.jobId, resultId: id(1), aoa: 1 });
        const discoveries = [];
        for (const offset of [0, 15_000, 30_000, 45_000]) {
          discoveries.push(await discoverRecentlyIngestedResultMediaRepairs(connection, { now: at(offset), discoveryLimit: 1 }));
        }
        expect(discoveries).toEqual([0, 0, 0, 1]);
        expect((await connection.select().from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, tail.resultId)))[0]).toMatchObject({ resultAttemptId: tail.resultAttemptId });
        expect(await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, head.resultId))).toEqual([]);
      });
    });

    it("bounds empty job pages at 32 and retains timestamp precision when reaching an older eligible job", async () => {
      await withDiscovery("job-page", async (connection, airfoilId) => {
        const suffix = randomUUID().slice(9);
        const id = (ordinal: number) => `${ordinal.toString(16).padStart(8, "0")}-${suffix}`;
        await connection.insert(simJobs).values(Array.from({ length: 33 }, (_, index) => ({
          id: id(index + 1), engineJobId: id(index + 1), airfoilId, bcIds: [bcId], simulationPresetRevisionId: revisionId,
          referenceChordM: 0.15, status: "done" as const, ingestedAt: at(-1_000),
        })));
        const target = await freshResult(connection, airfoilId, "job-page-target", { simJobId: id(1) });
        await connection.execute(querySql`UPDATE sim_jobs SET "ingestedAt"='2001-02-03 11:59:59.123456+00'::timestamptz
          WHERE airfoil_id=${airfoilId}::uuid`);
        const [stamp] = await connection.execute(querySql`SELECT "ingestedAt"::text AS value FROM sim_jobs WHERE id=${id(2)}::uuid`);
        const recentCursor: RecentlyIngestedResultMediaRepairCursor = {};
        expect(await discoverMissingResultMediaRepairs(connection, { airfoilId, now, limit: 1_000, recentCursor })).toBe(0);
        expect(recentCursor).toEqual({ after: { ingestedAt: stamp.value, jobId: id(2) }, checkHeadNext: false });
        expect(String(stamp.value)).toContain(".123456");
        expect(await discoverMissingResultMediaRepairs(connection, { airfoilId, now, limit: 1_000, recentCursor })).toBe(1);
        expect(recentCursor).toEqual({});
        expect((await connection.select().from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, target.resultId)))[0]).toMatchObject({ resultAttemptId: target.resultAttemptId });
      });
    });

    it.each([false, true])("bounds a full result page at 256 and preserves its eligible tail (page has archive proof: %s)", async pageHasProof => {
      await withDiscovery(`result-page-${pageHasProof}`, async (connection, airfoilId) => {
        const suffix = randomUUID().slice(9);
        const id = (ordinal: number) => `${ordinal.toString(16).padStart(8, "0")}-${suffix}`;
        const template = await freshResult(connection, airfoilId, "result-page-template", {
          resultId: id(257), aoa: 2.57, cl: 0.357, archive: false,
        });
        const [cell] = await connection.select().from(results).where(eq(results.id, template.resultId));
        const [attempt] = await connection.select().from(resultAttempts).where(eq(resultAttempts.id, template.resultAttemptId));
        const [manifest] = await connection.select().from(solverEvidenceArtifacts)
          .where(and(eq(solverEvidenceArtifacts.resultAttemptId, template.resultAttemptId), eq(solverEvidenceArtifacts.kind, "manifest")));
        const copies = Array.from({ length: 256 }, (_, index) => ({
          resultId: id(index + 1), resultAttemptId: randomUUID(), aoa: (index + 1) / 100,
          caseSlug: `${template.caseSlug}-${index + 1}`,
        }));
        await connection.insert(results).values(copies.map(copy => ({
          ...cell, id: copy.resultId, currentResultAttemptId: null,
          currentResultInterpretationId: null, currentCanonicalSelectionId: null, aoaDeg: copy.aoa,
          cl: 0.1 + copy.aoa * 0.1, clCd: (0.1 + copy.aoa * 0.1) / 0.041, engineCaseSlug: copy.caseSlug,
        })));
        await connection.insert(resultAttempts).values(copies.map(copy => ({
          ...attempt, id: copy.resultAttemptId, resultId: copy.resultId, aoaDeg: copy.aoa,
          cl: 0.1 + copy.aoa * 0.1, clCd: (0.1 + copy.aoa * 0.1) / 0.041, engineCaseSlug: copy.caseSlug,
        })));
        await connection.insert(solverEvidenceArtifacts).values(copies.map(copy => ({
          ...manifest, id: randomUUID(), resultId: copy.resultId, resultAttemptId: copy.resultAttemptId,
          aoaDeg: copy.aoa, engineCaseSlug: copy.caseSlug, storageKey: `${PREFIX}/recent-page/${copy.resultAttemptId}/manifest.json`,
        })));
        await refreshPolarCacheForRevision(connection, airfoilId, revisionId);
        const pageAttemptIds = [template, ...copies].map(fixture => fixture.resultAttemptId);
        // The classifier stores separate attempt and canonical-result rows.
        // Discovery eligibility belongs to each exact selected attempt.
        const classifications = await connection.select().from(resultClassifications)
          .where(and(eq(resultClassifications.airfoilId, airfoilId),
            inArray(resultClassifications.resultAttemptId, pageAttemptIds)));
        expect(classifications).toHaveLength(257);
        expect(classifications.map(row => row.resultAttemptId).sort()).toEqual([...pageAttemptIds].sort());
        expect(classifications.every(row => row.state === "accepted")).toBe(true);
        await connection.execute(querySql`UPDATE results r SET current_result_attempt_id=attempt.id
          FROM result_attempts attempt WHERE attempt.result_id=r.id AND r.airfoil_id=${airfoilId}::uuid`);
        const tail = { ...template, ...copies[0] };
        const tailArchive = await createImportedManifestArchive(tail, "valid", { connection });
        if (pageHasProof) {
          const [source] = await connection.select().from(solverEvidenceArtifacts).where(eq(solverEvidenceArtifacts.id, tailArchive.sourceId));
          const [archive] = await connection.select().from(solverEvidenceArchives).where(eq(solverEvidenceArchives.id, tailArchive.archiveId));
          const manifests = await connection.select().from(solverEvidenceArtifacts)
            .where(and(eq(solverEvidenceArtifacts.airfoilId, airfoilId), eq(solverEvidenceArtifacts.kind, "manifest")));
          const owners = [template, ...copies.slice(1)].map(fixture => ({ ...fixture, sourceId: randomUUID(), archiveId: randomUUID() }));
          // Use the same imported-manifest representation as the existing
          // archive fixture; a stale local evidenceBase must not conflict
          // with the exact archived source when its owner is rendered later.
          await connection.update(solverEvidenceArtifacts).set({
            storageKey: `sync-imports/${template.manifestSha}.json`,
            metadata: { sourceInstanceId: "exact-import-source" },
          }).where(and(eq(solverEvidenceArtifacts.kind, "manifest"),
            inArray(solverEvidenceArtifacts.resultAttemptId, owners.map(owner => owner.resultAttemptId))));
          await connection.insert(solverEvidenceArtifacts).values(owners.map(owner => ({
            ...source, id: owner.sourceId, resultId: owner.resultId, resultAttemptId: owner.resultAttemptId,
            engineCaseSlug: owner.caseSlug,
            aoaDeg: owner.resultId === template.resultId ? 2.57 : copies.find(copy => copy.resultId === owner.resultId)!.aoa,
          })));
          await connection.insert(solverEvidenceArchives).values(owners.map(owner => ({
            ...archive, id: owner.archiveId, resultId: owner.resultId, resultAttemptId: owner.resultAttemptId, sourceArtifactId: owner.sourceId,
          })));
          await connection.insert(solverEvidenceArtifactMembers).values(owners.map(owner => ({
            archiveId: owner.archiveId, artifactId: manifests.find(manifest => manifest.resultAttemptId === owner.resultAttemptId)!.id,
            memberPath: "evidence_manifest.json",
          })));
        }
        const before = await scientificState(connection, airfoilId);
        const recentCursor: RecentlyIngestedResultMediaRepairCursor = {};
        expect(await discoverMissingResultMediaRepairs(connection, { airfoilId, now, limit: 1_000, recentCursor })).toBe(pageHasProof ? 256 : 0);
        expect(recentCursor.after).toMatchObject({ jobId: template.jobId, resultId: id(2) });
        expect(await discoverMissingResultMediaRepairs(connection, { airfoilId, now, limit: 1_000, recentCursor })).toBe(1);
        expect(recentCursor).toEqual({});
        const repairs = await connection.select({ repair: resultMediaRepairs }).from(resultMediaRepairs)
          .innerJoin(results, eq(results.id, resultMediaRepairs.resultId)).where(eq(results.airfoilId, airfoilId));
        expect(repairs).toHaveLength(pageHasProof ? 257 : 1);
        expect(repairs.find(row => row.repair.resultId === tail.resultId)?.repair)
          .toMatchObject({ resultId: tail.resultId, resultAttemptId: tail.resultAttemptId });
        expect(await scientificState(connection, airfoilId)).toEqual(before);
      });
    });

    it("keeps an unverified upload out of canonical evidence and recent media discovery", async () => {
      await withDiscovery("proof-unverified", async (connection, airfoilId) => {
        const fixture = await freshResult(connection, airfoilId, "proof-unverified", { archive: false, aoa: 2 });
        const sourceInstanceId = `recent-media-unverified-${randomUUID()}`;
        const [solver] = await connection.insert(registeredRemoteSolvers).values({
          instanceId: sourceInstanceId, instanceName: "Unverified media fixture",
          authTokenHash: analysisContentHash(sourceInstanceId),
        }).returning();
        const [promise] = await connection.insert(syncSweepPromises).values({
          airfoilId, simulationPresetRevisionId: revisionId, aoaCount: 1,
          registeredSolverId: solver.id, sourceInstanceId,
          requestPayload: { solverId: solver.id }, expiresAt: new Date(Date.now() + 3_600_000),
        }).returning();
        const [point] = await connection.insert(syncSweepPromisePoints).values({
          promiseId: promise.id, airfoilId, simulationPresetRevisionId: revisionId, aoaDeg: 2,
        }).returning();
        const [manifest] = await connection.select().from(solverEvidenceArtifacts).where(and(
          eq(solverEvidenceArtifacts.resultAttemptId, fixture.resultAttemptId),
          eq(solverEvidenceArtifacts.kind, "manifest"),
        ));
        const storedSha = createHash("sha256").update(fixture.resultAttemptId).digest("hex");
        // Pending uploads permit a null verification timestamp; canonical
        // solverEvidenceBlobs require verification before they can be stored.
        const [upload] = await connection.insert(syncBrokeredEvidenceUploads).values({
          idempotencyKey: randomUUID(), promiseId: promise.id, promisePointId: point.id,
          solverId: solver.id, sourceInstanceId,
          remoteResultId: fixture.resultId, remoteResultAttemptId: fixture.resultAttemptId,
          aoaDeg: 2, engineJobId: fixture.engineJobId, engineCaseSlug: fixture.caseSlug,
          bucket: "exact-import-test",
          objectKey: `solver-evidence/v1/sha256/${storedSha.slice(0, 2)}/${storedSha}.tar.zst`,
          storedSha256: storedSha, storedByteSize: 4096,
          tarSha256: "d".repeat(64), tarByteSize: 8192,
          manifestSha256: manifest.sha256, manifestByteSize: manifest.byteSize,
          zstdLevel: 10, bundledFileCount: VERIFIED_RESTART_ARCHIVE_MEMBERS.length,
          state: "requested", verifiedAt: null,
        }).returning();
        expect(upload).toMatchObject({ state: "requested", verifiedAt: null, canonicalArtifactId: null });
        const before = await scientificState(connection, airfoilId);
        expect(before.results[0].currentResultAttemptId).toBe(fixture.resultAttemptId);
        expect(before.classifications.filter(row => row.resultAttemptId !== null)).toEqual([
          expect.objectContaining({ resultAttemptId: fixture.resultAttemptId, state: "accepted" }),
        ]);
        await expect(connection.transaction(transaction => createImportedManifestArchive(fixture, "valid", {
          connection: transaction as unknown as DB,
          prepareSource: async () => ({ remoteEvidenceUploadId: upload.id }),
        }))).rejects.toThrow("brokered evidence artifact lacks a verified upload");
        expect(await connection.select().from(solverEvidenceArchives)
          .where(eq(solverEvidenceArchives.resultAttemptId, fixture.resultAttemptId))).toEqual([]);
        expect(await discoverMissingResultMediaRepairs(connection, { airfoilId, now, recentCursor: {} })).toBe(0);
        expect(await connection.select().from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, fixture.resultId))).toEqual([]);
        expect(await scientificState(connection, airfoilId)).toEqual(before);
        expect(await connection.select().from(syncBrokeredEvidenceUploads)
          .where(eq(syncBrokeredEvidenceUploads.id, upload.id))).toEqual([upload]);
      });
    });

    it.each(["missing-archive", "missing-member", "wrong-member", "wrong-owner", "wrong-sha", "wrong-size"])(
      "requires exact verified archived manifest proof before discovering recent output (%s)", async archiveScenario => {
        await withDiscovery(`proof-${archiveScenario}`, async (connection, airfoilId) => {
          const fixture = await freshResult(connection, airfoilId, `proof-${archiveScenario}`, { archiveScenario });
          const before = await scientificState(connection, airfoilId);
          expect((await connection.select().from(results).where(eq(results.id, fixture.resultId)))[0]
            .currentResultAttemptId).toBe(fixture.resultAttemptId);
          const recentCursor: RecentlyIngestedResultMediaRepairCursor = {};
          expect(await discoverMissingResultMediaRepairs(connection, { airfoilId, now, recentCursor })).toBe(0);
          expect(await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, fixture.resultId))).toEqual([]);
          expect(await scientificState(connection, airfoilId)).toEqual(before);
        });
      },
    );

    it.each(["running", "not-ingested", "expired-window", "future-ingestion", "live-ingestion", "indefinite-ingestion", "unselected", "rejected", "wrong-manifest-aoa", "ambiguous-manifest"])(
      "keeps ineligible evidence out of recent discovery without changing it (%s)", async scenario => {
        await withDiscovery(`eligibility-${scenario}`, async (connection, airfoilId) => {
          const fixture = await freshResult(connection, airfoilId, `eligibility-${scenario}`, {
            ...(scenario === "rejected" ? { unsteady: true, fidelity: "urans_full" as const, regime: "urans" as const } : {}),
            beforeArchive: async fixture => {
              if (scenario === "wrong-manifest-aoa") await connection.update(solverEvidenceArtifacts).set({ aoaDeg: 7 })
                .where(eq(solverEvidenceArtifacts.resultAttemptId, fixture.resultAttemptId));
              if (scenario === "ambiguous-manifest") {
                const [manifest] = await connection.select().from(solverEvidenceArtifacts)
                  .where(and(eq(solverEvidenceArtifacts.resultAttemptId, fixture.resultAttemptId), eq(solverEvidenceArtifacts.kind, "manifest")));
                await connection.insert(solverEvidenceArtifacts).values({
                  ...manifest, id: randomUUID(), engineCaseSlug: "different-case",
                  storageKey: `${PREFIX}/ambiguous-recent/${fixture.resultAttemptId}/manifest.json`,
                });
              }
            },
          });
          if (scenario === "running") await connection.update(simJobs).set({ status: "running" }).where(eq(simJobs.id, fixture.jobId));
          if (scenario === "not-ingested") await connection.update(simJobs).set({ ingestedAt: null }).where(eq(simJobs.id, fixture.jobId));
          if (scenario === "expired-window") await connection.update(simJobs).set({ ingestedAt: at(-86_400_001) }).where(eq(simJobs.id, fixture.jobId));
          if (scenario === "future-ingestion") await connection.update(simJobs).set({ ingestedAt: at(1) }).where(eq(simJobs.id, fixture.jobId));
          if (scenario === "live-ingestion" || scenario === "indefinite-ingestion") await connection.update(simJobs).set({
            ingestLeaseToken: "fixture-ingest-owner", ingestLeaseExpiresAt: scenario === "live-ingestion" ? new Date(Date.now() + 60_000) : null,
          }).where(eq(simJobs.id, fixture.jobId));
          if (scenario === "unselected") await connection.update(results).set({ currentResultAttemptId: null }).where(eq(results.id, fixture.resultId));
          if (scenario === "rejected") expect((await connection.select().from(resultClassifications)
            .where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId)))[0].state).toBe("rejected");
          const before = await scientificState(connection, airfoilId);
          expect(await discoverMissingResultMediaRepairs(connection, { airfoilId, now, recentCursor: {} })).toBe(0);
          expect(await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, fixture.resultId))).toEqual([]);
          expect(await scientificState(connection, airfoilId)).toEqual(before);
        });
      },
    );

    it.each(["failed-job", "cancelled-job", "window-boundary", "expired-ingest-lease", "provisional-rans", "campaign-job"])(
      "preserves genuine output eligibility without granting more solver or repair work (%s)", async scenario => {
        await withDiscovery(`eligible-${scenario}`, async (connection, airfoilId) => {
          const fixture = await freshResult(connection, airfoilId, `eligible-${scenario}`, {
            ...(scenario === "provisional-rans" ? { ransHoldCertificate: null } : {}),
          });
          if (scenario === "provisional-rans") expect((await connection.select().from(resultClassifications)
            .where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId)))[0].state).toBe("needs_urans");
          if (scenario === "campaign-job") {
            const [campaign] = await connection.insert(simCampaigns).values({
              slug: `${PREFIX}-recent-campaign`, name: "Recent media campaign fixture",
              idempotencyKey: `${PREFIX}-recent-campaign`, status: "active",
            }).returning();
            await connection.update(simJobs).set({ campaignId: campaign.id }).where(eq(simJobs.id, fixture.jobId));
          }
          if (scenario === "failed-job") await connection.update(simJobs).set({ status: "failed" }).where(eq(simJobs.id, fixture.jobId));
          if (scenario === "cancelled-job") await connection.update(simJobs).set({ status: "cancelled" }).where(eq(simJobs.id, fixture.jobId));
          if (scenario === "window-boundary") await connection.update(simJobs).set({ ingestedAt: at(-86_400_000) }).where(eq(simJobs.id, fixture.jobId));
          if (scenario === "expired-ingest-lease") await connection.update(simJobs).set({
            ingestLeaseToken: "expired-fixture-owner", ingestLeaseExpiresAt: new Date(0),
          }).where(eq(simJobs.id, fixture.jobId));
          const before = await scientificState(connection, airfoilId);
          expect(await discoverMissingResultMediaRepairs(connection, { airfoilId, now, recentCursor: {} })).toBe(1);
          expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, fixture.resultId)))[0])
            .toMatchObject({ resultAttemptId: fixture.resultAttemptId, attemptCount: 0, maxAttempts: 3, state: "pending",
              backgroundOwner: scenario !== "campaign-job" });
          expect(await scientificState(connection, airfoilId)).toEqual(before);
        });
      },
    );

    it("preserves every existing repair state, retry allowance, deadline and claim while enrolling new work", async () => {
      await withDiscovery("existing-owners", async (connection, airfoilId) => {
        const fixtures = [];
        for (const [index, state] of ["pending", "running", "retry_wait", "blocked", "done"].entries()) {
          const fixture = await freshResult(connection, airfoilId, `existing-${state}`, { aoa: index });
          fixtures.push(fixture);
          await connection.insert(resultMediaRepairs).values({
            resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId, state,
            evidenceSignature: `${fixture.engineJobId}:${fixture.caseSlug}:${fixture.manifestSha}`,
            attemptCount: state === "blocked" ? 3 : 1, maxAttempts: 3,
            nextAttemptAt: at(3_600_000), lastError: `retained ${state} history`,
            ...(state === "running" ? { claimToken: randomUUID(), claimedAt: now, claimExpiresAt: at(3_600_000) } : {}),
            ...(state === "done" ? { completedAt: now, downstreamFinalizedAt: now } : {}),
          });
        }
        const ids = fixtures.map(fixture => fixture.resultId);
        const before = await connection.select().from(resultMediaRepairs)
          .where(inArray(resultMediaRepairs.resultId, ids)).orderBy(resultMediaRepairs.id);
        const fresh = await freshResult(connection, airfoilId, "existing-fresh", { aoa: 5 });
        expect(await discoverRecentlyIngestedResultMediaRepairs(connection, { now })).toBe(1);
        expect(await discoverRecentlyIngestedResultMediaRepairs(connection, { now: at(15_000) })).toBe(0);
        expect(await connection.select().from(resultMediaRepairs)
          .where(inArray(resultMediaRepairs.resultId, ids)).orderBy(resultMediaRepairs.id)).toEqual(before);
        expect((await connection.select().from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, fresh.resultId)))[0]).toMatchObject({ attemptCount: 0, maxAttempts: 3 });
      });
    });

    it("retries a failed recent page without advancing either cursor and keeps exact repair discovery independent", async () => {
      await withDiscovery("page-retry", async (connection, airfoilId) => {
        const fixture = await freshResult(connection, airfoilId, "page-retry");
        const exact = await freshResult(connection, airfoilId, "exact-unselected", {
          aoa: 7, unsteady: true, fidelity: "urans_full", regime: "urans",
        });
        const failure = new Error("recent media discovery interrupted");
        const dialect = new PgDialect();
        const interrupted = { execute: async (statement: Parameters<DB["execute"]>[0]) => {
          const query = typeof statement === "string" ? statement : dialect.sqlToQuery(statement.getSQL()).sql;
          if (query.includes("INSERT INTO result_media_repairs")) throw failure;
          return connection.execute(statement);
        } } as unknown as DB;
        const cursor: ResultMediaRepairDiscoveryCursor = { afterResultId: randomUUID(), throughResultId: randomUUID() };
        const catalogBefore = structuredClone(cursor);
        const recentCursor: RecentlyIngestedResultMediaRepairCursor = {};
        await expect(discoverMissingResultMediaRepairs(interrupted, { airfoilId, now, limit: 1, recentCursor, cursor })).rejects.toBe(failure);
        expect(recentCursor).toEqual({});
        expect(cursor).toEqual(catalogBefore);
        expect(await discoverMissingResultMediaRepairs(connection, { airfoilId, now, limit: 1, recentCursor, cursor })).toBe(1);
        const recentBefore = structuredClone(recentCursor);
        expect(await discoverMissingResultMediaRepairs(connection, { resultId: exact.resultId, now, recentCursor, cursor })).toBe(1);
        expect(recentCursor).toEqual(recentBefore);
        expect(cursor).toEqual(catalogBefore);
        for (const target of [fixture, exact]) expect((await connection.select().from(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, target.resultId)))[0]).toMatchObject({ resultAttemptId: target.resultAttemptId });
      });
    });

    it.each(["result", "airfoil"] as const)("retires delivered work only within the exact requested %s scope", async scope => {
      await withDiscovery(`delivered-${scope}`, async (connection, airfoilId) => {
        const otherAirfoilId = await createAirfoil(`recent-delivered-other-${scope}`, connection);
        const inside = await freshResult(connection, airfoilId, `delivered-inside-${scope}`);
        const outside = await freshResult(connection, otherAirfoilId, `delivered-outside-${scope}`);
        const running = await freshResult(connection, airfoilId, `delivered-running-${scope}`, { aoa: 7 });
        const otherGeneration = await freshResult(connection, airfoilId, `delivered-generation-${scope}`, { aoa: 8 });
        const targets = [inside, outside, running, otherGeneration];
        // Match these catalog jobs' background ownership so scoped discovery
        // tests retirement without also upgrading the undelivered generation.
        for (const fixture of targets) {
          await connection.insert(resultMediaRepairs).values({
            resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId,
            evidenceSignature: `${fixture.engineJobId}:${fixture.caseSlug}:${fixture.manifestSha}`,
            backgroundOwner: true,
            state: fixture === running ? "running" : "retry_wait", attemptCount: 2, maxAttempts: 3,
            lastError: "retained delivery history", nextAttemptAt: at(3_600_000),
            ...(fixture === running ? { claimToken: randomUUID(), claimedAt: now, claimExpiresAt: at(3_600_000) } : {}),
          });
          const [promise] = await connection.insert(syncSweepPromises).values({
            airfoilId: fixture.airfoilId, simulationPresetRevisionId: revisionId, aoaCount: 1, expiresAt: at(3_600_000),
          }).returning();
          let deliveredAttemptId = fixture.resultAttemptId;
          let deliveredJobId = fixture.jobId;
          if (fixture === otherGeneration) {
            const [raw] = await connection.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId));
            const [job] = await connection.select().from(simJobs).where(eq(simJobs.id, fixture.jobId));
            deliveredJobId = randomUUID();
            const engineJobId = randomUUID();
            await connection.insert(simJobs).values({ ...job, id: deliveredJobId, engineJobId });
            deliveredAttemptId = randomUUID();
            // A second generation solves the same physical cell in a separate
            // job; one job cannot own duplicate attempts for that cell/regime.
            const [deliveredAttempt] = await connection.insert(resultAttempts).values({
              ...raw, id: deliveredAttemptId, simJobId: deliveredJobId, engineJobId,
            }).returning();
            expect(deliveredAttempt).toMatchObject({ resultId: fixture.resultId, aoaDeg: raw.aoaDeg,
              regime: raw.regime, simJobId: deliveredJobId, engineJobId });
            expect(deliveredAttempt.simJobId).not.toBe(fixture.jobId);
          }
          const [raw] = await connection.select().from(resultAttempts).where(eq(resultAttempts.id, deliveredAttemptId));
          await connection.insert(syncRemoteResultDeliveries).values({
            promiseId: promise.id, simJobId: deliveredJobId, resultId: fixture.resultId,
            resultAttemptId: deliveredAttemptId, aoaDeg: raw.aoaDeg!, generationKey: deliveredAttemptId,
            state: fixture === outside ? "superseded" : "delivered", deliveredAt: now,
          });
        }
        const retainedIds = [outside, running, otherGeneration].map(fixture => fixture.resultId);
        const retainedBefore = await connection.select().from(resultMediaRepairs)
          .where(inArray(resultMediaRepairs.resultId, retainedIds)).orderBy(resultMediaRepairs.id);
        const before = await scientificState(connection, airfoilId);
        expect(await discoverMissingResultMediaRepairs(connection, {
          now, ...(scope === "result" ? { resultId: inside.resultId } : { airfoilId }),
        })).toBe(0);
        expect(await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, inside.resultId))).toEqual([]);
        expect(await connection.select().from(resultMediaRepairs)
          .where(inArray(resultMediaRepairs.resultId, retainedIds)).orderBy(resultMediaRepairs.id)).toEqual(retainedBefore);
        expect(await scientificState(connection, airfoilId)).toEqual(before);
      });
    });
  });

  it("does not let an unchanged blocked prefix consume the discovery limit", async () => {
    const airfoilId = await createAirfoil("starvation");
    const blockedA = await createSolvedResult("starvation-a", {
      airfoilId,
      aoa: 1,
    });
    const blockedB = await createSolvedResult("starvation-b", {
      airfoilId,
      aoa: 2,
    });
    const target = await createSolvedResult("starvation-target", {
      airfoilId,
      aoa: 3,
    });
    for (const fixture of [blockedA, blockedB]) {
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
      });
      await db
        .update(resultMediaRepairs)
        .set({ state: "blocked", attemptCount: 3, lastError: "permanent" })
        .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    }
    expect(
      await discoverMissingResultMediaRepairs(db, { airfoilId, limit: 1 }),
    ).toBe(1);
    const [targetRepair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, target.resultId));
    expect(targetRepair?.state).toBe("pending");
  });

  it("rotates bounded discovery past empty/blocked prefixes and revisits newly eligible evidence", async () => {
    const airfoilId = await createAirfoil("discovery-cycle");
    const suffix = randomUUID().slice(9);
    const id = (ordinal: number) => `${ordinal.toString(16).padStart(8, "0")}-${suffix}`;
    const [producer] = await db.insert(simJobs).values({
      airfoilId, bcIds: [bcId], simulationPresetRevisionId: revisionId,
      referenceChordM: 0.15, status: "running",
    }).returning();
    const make = (ordinal: number, simJobId?: string) => createSolvedResult(`discovery-cycle-${ordinal}`, {
      airfoilId, resultId: id(ordinal), aoa: ordinal, simJobId,
      unsteady: false, fidelity: "rans", regime: "rans",
    });
    const deferred = await make(1, producer.id);
    const blocked = await make(3);
    const complete = await make(4);
    const target = await make(5);
    const tail = await make(6);
    await discoverMissingResultMediaRepairs(db, { resultId: blocked.resultId });
    const [blockedBefore] = await db.update(resultMediaRepairs)
      .set({ state: "blocked", attemptCount: 3, lastError: "permanent" })
      .where(eq(resultMediaRepairs.resultId, blocked.resultId)).returning();
    expect((await resultMediaRepairTick(db, engineWith(), { resultId: complete.resultId })).finalized).toBe(1);
    const attemptIds = [deferred, blocked, complete, target, tail].map((fixture) => fixture.resultAttemptId);
    const rawBefore = await db.select().from(resultAttempts)
      .where(inArray(resultAttempts.id, attemptIds)).orderBy(resultAttempts.id);
    const cursor: ResultMediaRepairDiscoveryCursor = {};
    const discoverPage = () => discoverMissingResultMediaRepairs(db, { airfoilId, limit: 1, cursor });

    expect(await discoverPage()).toBe(0);
    expect(cursor).toEqual({ afterResultId: id(1), throughResultId: id(6) });
    expect(await discoverPage()).toBe(0);
    expect(cursor.afterResultId).toBe(id(3));
    await db.update(simJobs).set({ status: "done" }).where(eq(simJobs.id, producer.id));
    // Neither new rows behind the cursor nor a growing tail can prevent the
    // pinned cycle from finishing. Both enter the following complete cycle.
    const insertedBehind = await make(2);
    const insertedAhead = await make(7);
    for (const expected of [0, 1, 1]) expect(await discoverPage()).toBe(expected);
    expect(cursor).toEqual({});
    const lateIds = [deferred, insertedBehind, insertedAhead].map((fixture) => fixture.resultId);
    expect(await db.select().from(resultMediaRepairs).where(inArray(resultMediaRepairs.resultId, lateIds))).toHaveLength(0);
    for (const expected of [1, 1, 0, 0, 0, 0, 1]) expect(await discoverPage()).toBe(expected);
    expect(cursor).toEqual({});
    const lateRepairs = await db.select().from(resultMediaRepairs).where(inArray(resultMediaRepairs.resultId, lateIds));
    expect(lateRepairs).toHaveLength(3);
    for (const fixture of [deferred, insertedBehind, insertedAhead]) {
      expect(lateRepairs.find((repair) => repair.resultId === fixture.resultId)).toMatchObject({
        state: "pending", resultAttemptId: fixture.resultAttemptId,
        evidenceSignature: `${fixture.engineJobId}:${fixture.caseSlug}:${fixture.manifestSha}`,
      });
    }
    expect((await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, blocked.resultId)))[0]).toEqual(blockedBefore);
    expect((await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, complete.resultId)))[0].state).toBe("done");
    expect(await db.select().from(resultAttempts).where(inArray(resultAttempts.id, attemptIds)).orderBy(resultAttempts.id)).toEqual(rawBefore);
  });

  it("bounds scanned rows even when no result has discoverable evidence", async () => {
    const airfoilId = await createAirfoil("discovery-empty-pages");
    const suffix = randomUUID().slice(9);
    const id = (ordinal: number) => `${ordinal.toString(16).padStart(8, "0")}-${suffix}`;
    await db.insert(results).values(Array.from({ length: 257 }, (_, index) => ({
      id: id(index + 1), airfoilId, bcId, simulationPresetRevisionId: revisionId,
      aoaDeg: index / 10 - 12.8, status: "pending" as const, source: "queued" as const,
    })));
    const cursor: ResultMediaRepairDiscoveryCursor = {};
    expect(await discoverMissingResultMediaRepairs(db, { airfoilId, limit: 1_000, cursor })).toBe(0);
    expect(cursor).toEqual({ afterResultId: id(256), throughResultId: id(257) });
    // Deleting an unattempted terminal key cannot strand the cursor forever.
    await db.delete(results).where(eq(results.id, id(257)));
    expect(await discoverMissingResultMediaRepairs(db, { airfoilId, limit: 1_000, cursor })).toBe(0);
    expect(cursor).toEqual({});
  });

  it("keeps the discovery position unchanged on failure and retries the same page", async () => {
    const airfoilId = await createAirfoil("discovery-page-retry");
    const suffix = randomUUID().slice(9);
    const id = (ordinal: number) => `${ordinal.toString(16).padStart(8, "0")}-${suffix}`;
    const first = await createSolvedResult("discovery-page-retry-a", { airfoilId, resultId: id(1), aoa: 1 });
    const second = await createSolvedResult("discovery-page-retry-b", { airfoilId, resultId: id(2), aoa: 2 });
    const failure = new Error("discovery connection interrupted");
    const dialect = new PgDialect();
    const interrupted = {
      execute: async (statement: Parameters<DB["execute"]>[0]) => {
        const query = typeof statement === "string" ? statement : dialect.sqlToQuery(statement.getSQL()).sql;
        if (query.includes("INSERT INTO result_media_repairs")) throw failure;
        return db.execute(statement);
      },
    } as unknown as DB;
    const cursor: ResultMediaRepairDiscoveryCursor = {};
    await expect(discoverMissingResultMediaRepairs(interrupted, { airfoilId, limit: 1, cursor })).rejects.toBe(failure);
    expect(cursor).toEqual({});
    expect(await discoverMissingResultMediaRepairs(db, { airfoilId, limit: 1, cursor })).toBe(1);
    expect(cursor).toEqual({ afterResultId: id(1), throughResultId: id(2) });
    expect((await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, first.resultId)))[0])
      .toMatchObject({ state: "pending", resultAttemptId: first.resultAttemptId });
    expect(await discoverMissingResultMediaRepairs(db, { resultId: second.resultId, cursor })).toBe(1);
    expect(cursor).toEqual({ afterResultId: id(1), throughResultId: id(2) });
    expect(await discoverMissingResultMediaRepairs(db, { airfoilId, limit: 1, cursor })).toBe(0);
    expect(cursor).toEqual({});
  });

  it("bounds completion checks and rotates beyond repairs with incomplete media", async () => {
    const suffix = randomUUID().slice(9);
    const id = (ordinal: number) => `${ordinal.toString(16).padStart(8, "0")}-${suffix}`;
    const fixtures: Fixture[] = [];
    for (const ordinal of [1, 2, 3]) {
      fixtures.push(await createSolvedResult(`completion-page-${ordinal}`, {
        resultId: id(ordinal), unsteady: false, fidelity: "rans", regime: "rans",
      }));
    }
    await discoverMissingResultMediaRepairs(db, { resultId: fixtures[0].resultId });
    await db.update(resultMediaRepairs).set({ state: "blocked", attemptCount: 3 })
      .where(eq(resultMediaRepairs.resultId, fixtures[0].resultId));
    for (const fixture of fixtures.slice(1)) {
      expect((await resultMediaRepairTick(db, engineWith(), { resultId: fixture.resultId })).finalized).toBe(1);
      await db.update(resultMediaRepairs).set({ downstreamFinalizedAt: null })
        .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    }
    const resultIds = fixtures.map((fixture) => fixture.resultId);
    const before = await db.select().from(resultMediaRepairs)
      .where(inArray(resultMediaRepairs.resultId, resultIds)).orderBy(resultMediaRepairs.id);
    const cursor: ResultMediaRepairDiscoveryCursor = {};
    const next = () => satisfiedResultMediaRepairs(db, { resultIds, limit: 1, cursor });
    expect(await next()).toEqual([]);
    expect(cursor).toEqual({ afterResultId: id(1), throughResultId: id(3) });
    expect((await next()).map((repair) => repair.resultId)).toEqual([id(2)]);
    expect(cursor.afterResultId).toBe(id(2));
    // An exact renderer follow-up neither scans unrelated work nor advances
    // the background completion cursor.
    expect((await satisfiedResultMediaRepairs(db, { resultId: id(3), cursor }))
      .map((repair) => repair.resultId)).toEqual([id(3)]);
    expect(cursor.afterResultId).toBe(id(2));
    const failure = new Error("completion query interrupted");
    const dialect = new PgDialect();
    const interrupted = {
      execute: async (statement: Parameters<DB["execute"]>[0]) => {
        const query = typeof statement === "string" ? statement : dialect.sqlToQuery(statement.getSQL()).sql;
        if (query.includes("SELECT repair.id,")) throw failure;
        return db.execute(statement);
      },
    } as unknown as DB;
    await expect(satisfiedResultMediaRepairs(interrupted, { resultIds, limit: 1, cursor })).rejects.toBe(failure);
    expect(cursor.afterResultId).toBe(id(2));
    expect((await next()).map((repair) => repair.resultId)).toEqual([id(3)]);
    expect(cursor).toEqual({});
    expect(await db.select().from(resultMediaRepairs)
      .where(inArray(resultMediaRepairs.resultId, resultIds)).orderBy(resultMediaRepairs.id)).toEqual(before);
  });

  it("preserves background provenance when a catalog result is linked to a campaign before discovery", async () => {
    const airfoilId = await createAirfoil("background-linked");
    const [job] = await db
      .insert(simJobs)
      .values({
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        campaignId: null,
        referenceChordM: 0.15,
        wave: 2,
        status: "done",
        totalCases: 1,
        completedCases: 1,
        requestPayload: null,
      })
      .returning();
    const fixture = await createSolvedResult("background-linked", {
      airfoilId,
      simJobId: job.id,
    });

    const [campaign] = await db
      .insert(simCampaigns)
      .values({
        slug: `${PREFIX}-background-linked-campaign`,
        name: `${PREFIX} background linked campaign`,
        idempotencyKey: `${PREFIX}-background-linked-key`,
      })
      .returning();
    campaignIds.push(campaign.id);
    const [plan] = await db
      .insert(simCampaignPlanRevisions)
      .values({
        campaignId: campaign.id,
        revisionNumber: 1,
        kind: "initial",
        plan: {},
        summary: {},
      })
      .returning();
    await db
      .update(simCampaigns)
      .set({ currentPlanRevisionId: plan.id })
      .where(eq(simCampaigns.id, campaign.id));
    await db
      .insert(simCampaignAirfoils)
      .values({ campaignId: campaign.id, airfoilId });
    const [condition] = await db
      .insert(simCampaignConditions)
      .values({
        campaignId: campaign.id,
        ord: 1,
        flowConditionId: flowId,
        referenceGeometryProfileId: referenceGeometryId,
        presetId,
        simulationPresetRevisionId: revisionId,
        reynolds: 250_000,
        mach: 0.07,
        introducedInPlanRevisionId: plan.id,
      })
      .returning();
    await db.insert(simCampaignPoints).values({
      campaignId: campaign.id,
      conditionId: condition.id,
      airfoilId,
      aoaDeg: 6,
      revisionId,
      planRevisionNumber: 1,
      state: "terminal",
      resultId: fixture.resultId,
    });

    expect(
      await discoverMissingResultMediaRepairs(db, {
        resultId: fixture.resultId,
      }),
    ).toBe(1);
    const [repair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, fixture.resultId));
    expect(repair.backgroundOwner).toBe(true);
  });

  describe("unpublished shared-scale repair cohort", () => {
    const narrowFields = {
      velocity_magnitude: { min: 0, max: 44, finite_count: 500 },
      pressure: { min: -3, max: 2, finite_count: 500 },
    };
    const wideFields = {
      ...narrowFields,
      pressure: { min: -8, max: 6, finite_count: 500 },
    };

    async function createCohort(label: string, retainProducingJob = false) {
      const airfoilId = await createAirfoil(label);
      const [producer] = await db.insert(simJobs).values({
        airfoilId,
        bcIds: [bcId],
        simulationPresetRevisionId: revisionId,
        referenceChordM: 0.15,
        status: "done",
        ingestedAt: new Date(),
      }).returning({ id: simJobs.id });
      const first = await createSolvedResult(`${label}-a`, { airfoilId, aoa: 19 });
      const second = await createSolvedResult(`${label}-b`, { airfoilId, aoa: 20, simJobId: producer.id });
      await db.update(results).set({ status: "pending", currentResultAttemptId: null })
        .where(inArray(results.id, [first.resultId, second.resultId]));
      if (!retainProducingJob) {
        await db.update(results).set({ simJobId: null }).where(eq(results.id, second.resultId));
      }
      for (const fixture of [first, second]) {
        expect(await discoverMissingResultMediaRepairs(db, { resultId: fixture.resultId })).toBe(1);
        await db.insert(resultFieldExtents).values(
          Object.entries(fixture === first ? narrowFields : wideFields).map(([field, extent]) => ({
            resultId: fixture.resultId,
            resultAttemptId: fixture.resultAttemptId,
            airfoilId,
            simulationPresetRevisionId: revisionId,
            field,
            renderProfileKey: "default:v1:zoom2",
            vmin: extent.min,
            vmax: extent.max,
            finiteCount: extent.finite_count,
            sourceTimeStart: 1,
            sourceTimeEnd: 2,
            evidenceSha256: fixture.manifestSha,
          })),
        );
      }
      return { first, second, airfoilId, producingJobId: producer.id };
    }

    async function renderOwned(
      connection: DB,
      fixture: Fixture,
      fields: typeof narrowFields,
    ) {
      const claim = await claimNextResultMediaRepair(connection, { resultId: fixture.resultId });
      expect(claim?.claimToken).toBeTruthy();
      const requests: RenderDefaultMediaRequest[] = [];
      await repairDefaultMediaForStoredResult({
        db: connection,
        engine: engineWith({
          extents: async () => ({ fields, window_start: 1, window_end: 2 }),
          render: async (jobId, request) => {
            requests.push(request);
            return completeMediaResponse(jobId, request);
          },
        }),
        resultId: fixture.resultId,
        resultAttemptId: fixture.resultAttemptId,
        heartbeat: async () => undefined,
        repairFence: {
          repairId: claim!.id,
          resultAttemptId: fixture.resultAttemptId,
          claimToken: claim!.claimToken!,
          evidenceSignature: claim!.evidenceSignature,
        },
      });
      expect(await completeSatisfiedResultMediaRepair(
        connection, claim!.id, fixture.resultAttemptId, claim!.evidenceSignature,
      )).toBe(true);
      expect(requests).toHaveLength(1);
      return { claim: claim!, request: requests[0]! };
    }

    const activeScales = (connection: DB, airfoilId: string) => connection
      .select({
        id: fieldColorScales.id,
        field: fieldColorScales.field,
        version: fieldColorScales.version,
        signature: fieldColorScales.evidenceSignature,
        vmin: fieldColorScales.vmin,
        vmax: fieldColorScales.vmax,
      })
      .from(fieldColorScales)
      .where(and(eq(fieldColorScales.airfoilId, airfoilId), eq(fieldColorScales.active, true)))
      .orderBy(fieldColorScales.field);

    async function reopenMissingMedia(connection: DB, fixture: Fixture, repairId: string, signature: string) {
      await connection.delete(resultMedia).where(and(
        eq(resultMedia.resultAttemptId, fixture.resultAttemptId),
        eq(resultMedia.field, "pressure"),
        eq(resultMedia.kind, "image"),
        eq(resultMedia.role, "instantaneous"),
      ));
      expect(await invalidateSatisfiedResultMediaRepair(
        connection, repairId, fixture.resultAttemptId, signature, "fixture: missing stored pressure image",
      )).toBe("retry_wait");
    }

    it.each([false, true])("keeps the same scale for unpublished A to B to A across accepted unfinished repairs (retained producing job: %s)", async (retainProducingJob) => {
      const cohort = await createCohort(`stable-unpublished-scale-${retainProducingJob}`, retainProducingJob);
      const attemptIds = [cohort.first.resultAttemptId, cohort.second.resultAttemptId];
      const attemptsBefore = await db.select().from(resultAttempts)
        .where(inArray(resultAttempts.id, attemptIds)).orderBy(resultAttempts.id);
      const first = await renderOwned(db, cohort.first, narrowFields);
      expect(first.request.scales.pressure).toEqual({ vmin: -8, vmax: 8 });
      const scales = await activeScales(db, cohort.airfoilId);
      expect(scales.map((scale) => scale.version)).toEqual([1, 1]);
      await refreshPolarCacheForRevision(db, cohort.airfoilId, revisionId);
      const [acceptedFirst] = await db.select({ state: resultClassifications.state })
        .from(resultClassifications).where(eq(resultClassifications.resultAttemptId, cohort.first.resultAttemptId));
      expect(acceptedFirst.state).toBe("accepted");
      const second = await renderOwned(db, cohort.second, wideFields);
      expect(second.request.scales).toEqual(first.request.scales);
      expect(await activeScales(db, cohort.airfoilId)).toEqual(scales);
      await refreshPolarCacheForRevision(db, cohort.airfoilId, revisionId);
      await reopenMissingMedia(db, cohort.first, first.claim.id, first.claim.evidenceSignature);
      const repeated = await renderOwned(db, cohort.first, narrowFields);
      expect(repeated.request.scales).toEqual(first.request.scales);
      expect(repeated.request.scale_version).toBe(first.request.scale_version);
      expect(await activeScales(db, cohort.airfoilId)).toEqual(scales);
      expect(await db.select().from(resultAttempts)
        .where(inArray(resultAttempts.id, attemptIds)).orderBy(resultAttempts.id)).toEqual(attemptsBefore);
      expect(await db.select({ pointer: results.currentResultAttemptId }).from(results)
        .where(inArray(results.id, [cohort.first.resultId, cohort.second.resultId]))).toEqual([
        { pointer: null }, { pointer: null },
      ]);
      expect(await db.select({ finalized: resultMediaRepairs.downstreamFinalizedAt })
        .from(resultMediaRepairs).where(inArray(resultMediaRepairs.resultId, [cohort.first.resultId, cohort.second.resultId]))).toEqual([
        { finalized: null }, { finalized: null },
      ]);
    });

    it("drops excluded replaced removed or mismatched siblings without restricting historical caller renders", async () => {
      const cohort = await createCohort("invalidated-unpublished-scale", true);
      const first = await renderOwned(db, cohort.first, narrowFields);
      const initialScales = await activeScales(db, cohort.airfoilId);
      const [siblingAttempt] = await db.select().from(resultAttempts)
        .where(eq(resultAttempts.id, cohort.second.resultAttemptId));
      const newerAttempt = async (connection: DB) => {
        const [replacementJob] = await connection.insert(simJobs).values({
          airfoilId: cohort.airfoilId,
          bcIds: [bcId],
          simulationPresetRevisionId: revisionId,
          referenceChordM: 0.15,
          status: "done",
          ingestedAt: new Date(),
        }).returning({ id: simJobs.id });
        const [replacement] = await connection.insert(resultAttempts).values({
          ...siblingAttempt,
          id: randomUUID(),
          simJobId: replacementJob.id,
          engineCaseSlug: `${siblingAttempt.engineCaseSlug}-replacement`,
          createdAt: new Date(siblingAttempt.createdAt.getTime() + 1_000),
        }).returning({ id: resultAttempts.id });
        return replacement.id;
      };
      const scenarios: Array<{ name: string; mutate: (connection: DB) => Promise<unknown> }> = [
        { name: "excluded", mutate: (connection) => connection.insert(resultReviewVerdicts).values({
          resultId: cohort.second.resultId, verdict: "exclude", reviewer: PREFIX,
        }) },
        { name: "replaced repair", mutate: async (connection) => connection.update(resultMediaRepairs)
          .set({ resultAttemptId: await newerAttempt(connection) })
          .where(eq(resultMediaRepairs.resultId, cohort.second.resultId)) },
        { name: "newer source", mutate: newerAttempt },
        { name: "removed repair", mutate: (connection) => connection.delete(resultMediaRepairs)
          .where(eq(resultMediaRepairs.resultId, cohort.second.resultId)) },
        { name: "mismatched signature", mutate: (connection) => connection.update(resultMediaRepairs)
          .set({ evidenceSignature: "other-source" }).where(eq(resultMediaRepairs.resultId, cohort.second.resultId)) },
        { name: "mismatched extent", mutate: (connection) => connection.update(resultFieldExtents)
          .set({ evidenceSha256: "f".repeat(64) }).where(eq(resultFieldExtents.resultId, cohort.second.resultId)) },
        { name: "other profile", mutate: (connection) => connection.update(resultFieldExtents)
          .set({ renderProfileKey: "other:v1" }).where(eq(resultFieldExtents.resultId, cohort.second.resultId)) },
        { name: "other rejection", mutate: (connection) => connection.update(resultClassifications)
          .set({ reasons: ["missing-urans-video", "missing-frame-track"] })
          .where(eq(resultClassifications.resultAttemptId, cohort.second.resultAttemptId)) },
        { name: "superseded", mutate: (connection) => connection.update(resultClassifications)
          .set({ state: "superseded_by_urans" }).where(eq(resultClassifications.resultAttemptId, cohort.second.resultAttemptId)) },
        { name: "finalized", mutate: (connection) => connection.update(resultMediaRepairs)
          .set({ state: "done", downstreamFinalizedAt: new Date() })
          .where(eq(resultMediaRepairs.resultId, cohort.second.resultId)) },
        { name: "blocked", mutate: (connection) => connection.update(resultMediaRepairs)
          .set({ state: "blocked" }).where(eq(resultMediaRepairs.resultId, cohort.second.resultId)) },
        { name: "new cell owner", mutate: (connection) => connection.update(results)
          .set({ status: "running" }).where(eq(results.id, cohort.second.resultId)) },
        { name: "different producing job", mutate: async (connection) => {
          const [otherJob] = await connection.insert(simJobs).values({
            airfoilId: cohort.airfoilId, bcIds: [bcId], simulationPresetRevisionId: revisionId,
            referenceChordM: 0.15, status: "done", ingestedAt: new Date(),
          }).returning({ id: simJobs.id });
          return connection.update(results).set({ simJobId: otherJob.id })
            .where(eq(results.id, cohort.second.resultId));
        } },
        { name: "live producing job", mutate: (connection) => connection.update(simJobs)
          .set({ status: "running" }).where(eq(simJobs.id, cohort.producingJobId)) },
        { name: "active ingest owner", mutate: (connection) => connection.update(simJobs)
          .set({ ingestLeaseToken: randomUUID(), ingestLeaseExpiresAt: new Date(Date.now() + 60_000) })
          .where(eq(simJobs.id, cohort.producingJobId)) },
      ];
      for (const scenario of scenarios) {
        const rollback = new Error(`rollback ${scenario.name}`);
        await db.transaction(async (rawTx) => {
          const connection = rawTx as unknown as DB;
          await scenario.mutate(connection);
          await reopenMissingMedia(connection, cohort.first, first.claim.id, first.claim.evidenceSignature);
          const rendered = await renderOwned(connection, cohort.first, narrowFields);
          expect(rendered.request.scales.pressure, scenario.name).toEqual({ vmin: -3, vmax: 3 });
          const scales = await activeScales(connection, cohort.airfoilId);
          expect(scales.find((scale) => scale.field === "pressure")?.version, scenario.name).toBe(2);
          expect(scales.find((scale) => scale.field === "velocity_magnitude"), scenario.name)
            .toEqual(initialScales.find((scale) => scale.field === "velocity_magnitude"));
          throw rollback;
        }).catch((error) => {
          if (error !== rollback) throw error;
        });
      }
      await db.insert(resultReviewVerdicts).values({
        resultId: cohort.second.resultId, verdict: "exclude", reviewer: PREFIX,
      });
      const historical = await renderOwned(db, cohort.second, wideFields);
      expect(historical.request.scales.pressure).toEqual({ vmin: -8, vmax: 8 });
      expect(await db.select({ pointer: results.currentResultAttemptId }).from(results)
        .where(eq(results.id, cohort.second.resultId))).toEqual([{ pointer: null }]);
    }, 30_000);
  });

  it("re-scales one claimed result at a time and reopens siblings on the old scale", async () => {
    const airfoilId = await createAirfoil("scale-fence");
    const first = await createSolvedResult("scale-fence-a", {
      airfoilId,
      aoa: 1,
    });
    expect(
      (
        await resultMediaRepairTick(db, engineWith(), {
          resultId: first.resultId,
        })
      ).finalized,
    ).toBe(1);

    const second = await createSolvedResult("scale-fence-b", {
      airfoilId,
      aoa: 2,
    });
    const renderRequests: RenderDefaultMediaRequest[] = [];
    const secondOutcome = await resultMediaRepairTick(
      db,
      engineWith({
        extents: async () => ({
          fields: {
            // Velocity keeps v1 while pressure advances to v2. The repair
            // must still hydrate and read the archive once for both fields.
            velocity_magnitude: { min: 0, max: 44, finite_count: 500 },
            pressure: { min: -8, max: 6, finite_count: 500 },
          },
        }),
        render: async (jobId, request) => {
          renderRequests.push(request);
          return completeMediaResponse(jobId, request);
        },
      }),
      { resultId: second.resultId },
    );
    expect(secondOutcome.finalized).toBe(1);
    expect(renderRequests).toHaveLength(1);
    expect(renderRequests[0]?.fields).toEqual([
      "velocity_magnitude",
      "pressure",
    ]);
    const [secondRepair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, second.resultId));
    expect(secondRepair.state).toBe("done");

    // Activating B's wider shared scale makes A's media stale. Discovery
    // reopens A under its own token instead of writing A under B's claim.
    expect(
      await discoverMissingResultMediaRepairs(db, { resultId: first.resultId }),
    ).toBe(1);
    const [firstRepair] = await db
      .select()
      .from(resultMediaRepairs)
      .where(eq(resultMediaRepairs.resultId, first.resultId));
    expect(firstRepair.state).toBe("pending");
    const before = await db.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, first.resultAttemptId)).orderBy(resultMedia.id);
    let injected = false;
    const racingEngine = engineWith({ render: async (job, request) => {
      // Storage can bind the preceding media AFTER the repair's early storage
      // preflight. The conditional update must report that miss explicitly.
      for (const media of before) {
        const input = { resultMediaId: media.id, localStorageKey: media.storageKey,
          localPath: resolve(MEDIA_ROOT, media.storageKey), mimeType: media.mimeType, sha256: media.sha256!, byteSize: media.byteSize! };
        await bindResultMediaObject(db, input, storedMediaObject(input));
      }
      injected = true;
      return completeMediaResponse(job, request);
    } });
    expect(await resultMediaRepairTick(db, racingEngine, { resultId: first.resultId }))
      .toMatchObject({ claimed: true, retrying: 1, repairedMedia: 0, blocked: 0 });
    expect(injected).toBe(true);
    expect(await db.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, first.resultAttemptId)).orderBy(resultMedia.id)).toEqual(before);
    expect((await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, firstRepair.id)))[0])
      .toMatchObject({ state: "retry_wait", attemptCount: 0, maxAttempts: 3 });
    const bindings = await db.select().from(resultMediaStorageBindings).where(inArray(resultMediaStorageBindings.resultMediaId, before.map(media => media.id)));
    mediaBlobIds.push(...bindings.map(binding => binding.blobId));
  });

  it.each([false, true])("waits for reclaim and recovers exactly one stale RANS presentation through public reads (already selected: %s)", async selected => {
    const store = { putFile: vi.fn(async (input: ResultMediaObjectInput) => storedMediaObject(input)) } as unknown as ResultMediaObjectStore;
    const configured = scopedMediaObjectStore(store);
    try {
      await withUnclassifiedSteadyRecovery(`reclaimed-scale-${selected}`, async (connection, { fixtures: [first, second], jobId, scope }) => {
        await classifyRetainedProgressiveEvidence(connection, { jobIds: [jobId] });
        const sourceBefore = await steadyRecoverySnapshot(connection, jobId, scope.generationId);
        const narrow = Object.fromEntries(ALL_IMAGE_FIELDS.map(field => [field, {
          min: field === "pressure" ? -3 : 0, max: field === "velocity_magnitude" ? 39.35855 : 2, finite_count: 500,
        }])) as NonNullable<FieldExtentsResponse["fields"]>;
        const wide = { ...narrow, velocity_magnitude: { min: 0, max: 41.70438, finite_count: 500 },
          pressure: { min: -8, max: 6, finite_count: 500 }, turbulent_viscosity: { min: 0, max: 4, finite_count: 500 } };
        const engine = engineWith({
          extents: async (_job, request) => ({ fields: request.case_slug === second.caseSlug ? wide : narrow }),
          render: async (job, request) => completeMediaResponse(job, { ...request, case_slug: `${request.case_slug}/v${request.scale_version}` }),
        });
        const render = vi.spyOn(engine, "renderDefaultMedia");
        if (selected) {
          expect(await resultMediaRepairTick(connection, engine, { resultId: first.resultId })).toMatchObject({ finalized: 1, repairedMedia: 8 });
        } else {
          expect(await discoverMissingResultMediaRepairs(connection, { resultId: first.resultId })).toBe(1);
          const claim = (await claimNextResultMediaRepair(connection, { resultId: first.resultId }))!;
          await repairDefaultMediaForStoredResult({ db: connection, engine, resultId: first.resultId, resultAttemptId: first.resultAttemptId,
            heartbeat: async () => undefined, repairFence: { repairId: claim.id, resultAttemptId: claim.resultAttemptId,
              evidenceSignature: claim.evidenceSignature, claimToken: claim.claimToken! } });
          expect(await completeSatisfiedResultMediaRepair(connection, claim.id, claim.resultAttemptId, claim.evidenceSignature)).toBe(true);
        }
        const oldMedia = await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, first.resultAttemptId)).orderBy(resultMedia.id);
        const oldBindings = await connection.select().from(resultMediaStorageBindings)
          .where(inArray(resultMediaStorageBindings.resultMediaId, oldMedia.map(row => row.id))).orderBy(resultMediaStorageBindings.resultMediaId);
        const oldBlobs = await connection.select().from(resultMediaBlobs).where(inArray(resultMediaBlobs.id, oldBindings.map(row => row.blobId))).orderBy(resultMediaBlobs.id);
        expect(oldMedia).toHaveLength(8);
        expect(oldBindings).toHaveLength(8);
        expect(oldBindings.every(row => row.state === "pending")).toBe(true);
        expect(await resultMediaRepairTick(connection, engine, { resultId: second.resultId })).toMatchObject({ finalized: 1, repairedMedia: 8 });
        expect((await pinReclaimedScaleRepair(connection, first)).staleMedia).toHaveLength(3);

        const renderCount = render.mock.calls.length;
        for (let turn = 0; turn < 4; turn++) {
          if (turn) await connection.update(resultMediaRepairs).set({ nextAttemptAt: new Date(0) }).where(eq(resultMediaRepairs.resultId, first.resultId));
          expect(await resultMediaRepairTick(connection, engine, { resultId: first.resultId }))
            .toMatchObject({ claimed: true, retrying: 1, blocked: 0, repairedMedia: 0 });
          const [waiting] = await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId, first.resultId));
          expect(waiting).toMatchObject({ state: "retry_wait", attemptCount: 0, maxAttempts: 3, claimToken: null });
          expect(waiting.nextAttemptAt.getTime() - waiting.updatedAt.getTime()).toBeGreaterThanOrEqual(RESULT_MEDIA_REPAIR_STORAGE_RETRY_MS - 1000);
          expect((await repairNextResultMediaClaim(connection, engine, { resultId: first.resultId })).claimed).toBe(false);
        }
        expect(render).toHaveBeenCalledTimes(renderCount);
        await connection.update(resultMediaRepairs).set({ nextAttemptAt: new Date(0) }).where(eq(resultMediaRepairs.resultId, first.resultId));
        const waitingClaim = (await claimNextResultMediaRepair(connection, { resultId: first.resultId }))!;
        expect(await deferClaimedResultMediaRepairForStorage(connection, { ...waitingClaim, claimToken: randomUUID() })).toBeNull();
        expect(await deferClaimedResultMediaRepairForStorage(connection, { ...waitingClaim, evidenceSignature: "foreign evidence" })).toBeNull();
        expect(await deferClaimedResultMediaRepairForStorage(connection, { ...waitingClaim, attemptCount: waitingClaim.attemptCount + 1 })).toBeNull();
        const expired = new Error("rollback expired storage claim");
        await expect(connection.transaction(async rawTx => {
          const tx = rawTx as unknown as DB;
          await tx.update(resultMediaRepairs).set({ claimExpiresAt: new Date(0) }).where(eq(resultMediaRepairs.id, waitingClaim.id));
          expect(await deferClaimedResultMediaRepairForStorage(tx, waitingClaim)).toBeNull();
          throw expired;
        })).rejects.toBe(expired);
        expect(await deferClaimedResultMediaRepairForStorage(connection, waitingClaim)).toBe("retry_wait");
        expect(await deferClaimedResultMediaRepairForStorage(connection, waitingClaim)).toBeNull();
        expect(await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, first.resultAttemptId)).orderBy(resultMedia.id)).toEqual(oldMedia);
        expect(await connection.select().from(resultMediaStorageBindings).where(inArray(resultMediaStorageBindings.resultMediaId, oldMedia.map(row => row.id)))
          .orderBy(resultMediaStorageBindings.resultMediaId)).toEqual(oldBindings);
        const unrelated = await createSolvedResult(`unrelated-reclaim-${selected}`, { connection, unsteady: false, regime: "rans", fidelity: "rans" });
        expect(await resultMediaRepairTick(connection, engineWith(), { resultId: unrelated.resultId })).toMatchObject({ claimed: true, finalized: 1 });

        // Recreate the historical release's exhausted state before the real
        // storage dependency transition; the corrective helper changes no bytes.
        await connection.execute(querySql`UPDATE result_media_repairs SET state='blocked',attempt_count=3,max_attempts=3,
          last_error=${RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR},
          "createdAt"=${RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF}::timestamptz-interval '2 seconds',
          "updatedAt"=${RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF}::timestamptz-interval '1 second'
          WHERE result_id=${first.resultId}::uuid`);
        const beforeReclaim = pinnedScaleRepair([await pinReclaimedScaleRepair(connection, first)]);
        await expect(requeueReclaimedRansScaleRepairs(connection, { ...beforeReclaim, mode: "dry-run" })).rejects.toThrow("media refused");
        // Put only this fixture's eight bindings first in the existing bounded
        // reclaim queue; never unlink another fixture's presentation files.
        await connection.update(resultMediaStorageBindings).set({ createdAt: new Date("1900-01-01T00:00:00Z") })
          .where(inArray(resultMediaStorageBindings.resultMediaId, oldMedia.map(row => row.id)));
        expect(await processResultMediaLocalReclaims(connection, { limit: 8, concurrency: 2, mediaRoot: MEDIA_ROOT })).toBe(8);
        const target = await pinReclaimedScaleRepair(connection, first);
        const pinned = pinnedScaleRepair([target]);
        const beforeApply = await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, target.repairId));
        const selectedBefore = await connection.select().from(results).where(eq(results.id, first.resultId));
        const reclaimedBindings = await connection.select().from(resultMediaStorageBindings)
          .where(inArray(resultMediaStorageBindings.resultMediaId, oldMedia.map(row => row.id))).orderBy(resultMediaStorageBindings.resultMediaId);
        expect(await requeueReclaimedRansScaleRepairs(connection, { ...pinned, mode: "dry-run" })).toMatchObject({ eligible: 1, requeued: 0 });
        expect(await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, target.repairId))).toEqual(beforeApply);

        const restore = new Error("rollback scale recovery refusal");
        if (selected) await expect(connection.transaction(async rawTx=>{
          const tx=rawTx as unknown as DB;
          const targets=[{resultId:first.resultId,resultAttemptId:first.resultAttemptId,expectedError:RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR}];
          const preview=await requeueSelectedResultMediaRepairs(tx,{mode:'dry-run',targets});
          await requeueSelectedResultMediaRepairs(tx,{mode:'apply',targets,expectedSignature:preview.scopeSignature});
          for (const blockedAt of [target.blockedAt,'2000-01-01T00:00:00Z']) {
            // Restore every legacy mutable gate. Its otherwise-valid signed
            // source and reclaim proof still cannot spend a second allowance.
            await tx.execute(querySql`UPDATE result_media_repairs SET state='blocked',selected_recovery_receipt_id=NULL,
              attempt_count=3,max_attempts=3,last_error=${RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR},"updatedAt"=${blockedAt}::timestamptz
              WHERE id=${target.repairId}::uuid`);
            const legacyPins=pinnedScaleRepair([await pinReclaimedScaleRepair(tx,first)]);
            const unchanged=await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,target.repairId));
            await expect(requeueReclaimedRansScaleRepairs(tx,{...legacyPins,mode:'apply'})).rejects.toThrow('source refused');
            await expect(requeueSelectedResultMediaRepairs(tx,{mode:'dry-run',targets})).rejects.toThrow('previous grant');
            expect(await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,target.repairId))).toEqual(unchanged);
          }
          throw restore;
        })).rejects.toBe(restore);
        const refusals: Array<{ name: string; mutate: (tx: DB) => Promise<unknown> }> = [
          { name: "different failure", mutate: tx => tx.update(resultMediaRepairs).set({ lastError: "raw archive corrupt" }).where(eq(resultMediaRepairs.id, target.repairId)) },
          { name: "remaining slot already granted", mutate: tx => tx.update(resultMediaRepairs).set({ attemptCount: 2 }).where(eq(resultMediaRepairs.id, target.repairId)) },
          { name: "block at cutoff", mutate: tx => tx.update(resultMediaRepairs)
              .set({ updatedAt: new Date(RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF) }).where(eq(resultMediaRepairs.id, target.repairId)) },
          { name: "block after cutoff", mutate: tx => tx.update(resultMediaRepairs)
              .set({ updatedAt: new Date() }).where(eq(resultMediaRepairs.id, target.repairId)) },
          { name: "old plan", mutate: tx => obsoleteSteadyRecoveryPlan(tx, scope.campaignId) },
          { name: "old epoch", mutate: tx => tx.execute(querySql`UPDATE calculation_epochs SET current=false WHERE id=${scope.epochId}::uuid`) },
          { name: "live ingestion", mutate: tx => tx.update(simJobs).set({ ingestLeaseToken: randomUUID(), ingestLeaseExpiresAt: new Date(Date.now() + 60_000) })
              .where(eq(simJobs.id, jobId)) },
          { name: "changed signed request", mutate: tx => tx.execute(querySql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
              '{engineRequest,solver,force_transient}','true') WHERE id=${jobId}::uuid`) },
          { name: "revoked sender", mutate: tx => tx.execute(querySql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()
              WHERE id=(SELECT solver_id FROM progressive_remote_dispatches WHERE sim_job_id=${jobId}::uuid)`) },
          { name: "missing stop", mutate: tx => tx.execute(querySql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${jobId}::uuid`) },
          { name: "changed stop proof", mutate: async tx => {
            const [stop] = await tx.execute(querySql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${jobId}::uuid RETURNING *`);
            await tx.execute(querySql`INSERT INTO progressive_cfd_execution_stops SELECT * FROM jsonb_populate_record(
              NULL::progressive_cfd_execution_stops,${JSON.stringify({ ...stop, proof_signature: "0".repeat(64) })}::jsonb)`);
          } },
          { name: "wrong receipt owner", mutate: async tx => {
            const [receipt] = await tx.execute(querySql`DELETE FROM progressive_remote_evidence_receipts WHERE result_attempt_id=${first.resultAttemptId}::uuid RETURNING *`);
            await tx.execute(querySql`INSERT INTO progressive_remote_evidence_receipts SELECT * FROM jsonb_populate_record(
              NULL::progressive_remote_evidence_receipts,${JSON.stringify({ ...receipt, remote_result_attempt_id: randomUUID() })}::jsonb)`);
          } },
          { name: "active unit", mutate: tx => tx.execute(querySql`UPDATE progressive_cfd_units SET state='leased',lease_token=${randomUUID()}::uuid,
              lease_owner='competing owner',lease_until=clock_timestamp()+interval '1 minute' WHERE id=${scope.units[0].id}::uuid`) },
          { name: "queued canonical cell", mutate: tx => tx.update(results).set({ status: "queued" }).where(eq(results.id, first.resultId)) },
          { name: "invalid classification", mutate: tx => tx.update(resultClassifications).set({ state: "needs_urans", reasons: ["missing-rans-hold-certificate"] })
              .where(eq(resultClassifications.resultAttemptId, first.resultAttemptId)) },
          { name: "unreclaimed stale binding", mutate: tx => tx.update(resultMediaStorageBindings).set({ state: "pending", reclaimedAt: null })
              .where(eq(resultMediaStorageBindings.resultMediaId, target.staleMedia[0].mediaId)) },
          { name: "reclaim predates block", mutate: tx => tx.update(resultMediaStorageBindings).set({ reclaimedAt: new Date(0) })
              .where(eq(resultMediaStorageBindings.resultMediaId, target.staleMedia[0].mediaId)) },
          { name: "other missing media", mutate: tx => tx.delete(resultMedia).where(eq(resultMedia.id,
              oldMedia.find(row => !target.staleMedia.some(stale => stale.mediaId === row.id))!.id)) },
          { name: "other corrupt media identity", mutate: tx => tx.update(resultMedia).set({ sha256: "e".repeat(64) }).where(eq(resultMedia.id, oldMedia[0].id)) },
          { name: "failed active scale", mutate: tx => tx.update(fieldColorScales).set({ status: "failed" }).where(eq(fieldColorScales.id, target.staleMedia[0].activeColorScaleId)) },
        ];
        for (const refusal of refusals) {
          await expect(connection.transaction(async rawTx => {
            const tx = rawTx as unknown as DB;
            await refusal.mutate(tx);
            // ORM updates stamp updatedAt. Keep the legacy block timestamp
            // for domain guards; cutoff cases deliberately retain their new one.
            if (!refusal.name.startsWith("block ")) await tx.execute(querySql`UPDATE result_media_repairs
              SET "updatedAt"=${target.blockedAt}::timestamptz WHERE id=${target.repairId}::uuid`);
            // Re-pin timestamps so refusal tests reach the actual domain guard.
            const changedPins = pinnedScaleRepair([await pinReclaimedScaleRepair(tx, first)]);
            const unchanged = await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, target.repairId));
            await expect(requeueReclaimedRansScaleRepairs(tx, { ...changedPins, mode: "apply" }), refusal.name).rejects.toThrow();
            expect(await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, target.repairId)), refusal.name).toEqual(unchanged);
            throw restore;
          })).rejects.toBe(restore);
        }
        for (const mutated of [
          { ...target, archiveId: randomUUID() },
          { ...target, archiveGeneration: String(BigInt(target.archiveGeneration) + 1n) },
          { ...target, evidenceSignature: `${target.evidenceSignature}-changed` },
          { ...target, staleMedia: target.staleMedia.slice(1) },
          { ...target, staleMedia: target.staleMedia.map((media, index) => index ? media : { ...media, blobId: randomUUID() }) },
          { ...target, staleMedia: target.staleMedia.map((media, index) => index ? media : { ...media, activeColorScaleId: randomUUID() }) },
          { ...target, staleMedia: target.staleMedia.map((media, index) => index ? media : { ...media, activeVmax: media.activeVmax + 1 }) },
        ]) await expect(requeueReclaimedRansScaleRepairs(connection, { ...pinnedScaleRepair([mutated]), mode: "apply" })).rejects.toThrow("refused");
        await expect(requeueReclaimedRansScaleRepairs(connection, { ...pinned, expectedSignature: "0".repeat(64), mode: "apply" })).rejects.toThrow("Invalid pinned");
        for (const invalid of [[], [target, target], Array.from({ length: 17 }, () => ({ ...target, resultId: randomUUID() }))])
          await expect(requeueReclaimedRansScaleRepairs(connection, { ...pinnedScaleRepair(invalid), mode: "apply" })).rejects.toThrow("Invalid pinned");

        // The single refunded slot is still terminal on renderer failure.
        // Recreate the same error and a new completed reclaim dependency so
        // only the frozen cutoff, rather than a different failure, stops replay.
        await expect(connection.transaction(async rawTx => {
          const tx = rawTx as unknown as DB;
          await requeueReclaimedRansScaleRepairs(tx, { ...pinned, mode: "apply" });
          const failure = engineWith({ render: async () => { throw new Error(RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR); } });
          expect(await resultMediaRepairTick(tx, failure, { resultId: first.resultId })).toMatchObject({ blocked: 1 });
          expect((await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, target.repairId)))[0])
            .toMatchObject({ state: "blocked", attemptCount: 3, maxAttempts: 3 });
          expect(await discoverMissingResultMediaRepairs(tx, { resultId: first.resultId })).toBe(0);
          expect((await repairNextResultMediaClaim(tx, failure, { resultId: first.resultId })).claimed).toBe(false);
          await tx.execute(querySql`UPDATE result_media_storage_bindings SET reclaimed_at=clock_timestamp()
            WHERE result_media_id IN (${querySql.join(oldMedia.map(row => querySql`${row.id}::uuid`),querySql`,`)})`);
          await expect(requeueReclaimedRansScaleRepairs(tx, { ...pinnedScaleRepair([await pinReclaimedScaleRepair(tx, first)]), mode: "apply" })).rejects.toThrow("source refused");
          throw restore;
        })).rejects.toBe(restore);

        // A genuine storage dependency does not spend the one refunded slot.
        await expect(connection.transaction(async rawTx => {
          const tx = rawTx as unknown as DB;
          await requeueReclaimedRansScaleRepairs(tx, { ...pinned, mode: "apply" });
          await tx.update(resultMediaStorageBindings).set({ state: "pending", reclaimedAt: null })
            .where(eq(resultMediaStorageBindings.resultMediaId, oldMedia[0].id));
          expect(await resultMediaRepairTick(tx, engine, { resultId: first.resultId })).toMatchObject({ retrying: 1, repairedMedia: 0 });
          expect((await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, target.repairId)))[0])
            .toMatchObject({ state: "retry_wait", attemptCount: 2, maxAttempts: 3 });
          expect(await tx.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, first.resultAttemptId)).orderBy(resultMedia.id)).toEqual(oldMedia);
          throw restore;
        })).rejects.toBe(restore);

        configured.setStore({ putFile: async () => { throw new Error("replacement object upload failed"); } } as unknown as ResultMediaObjectStore);
        try {
          await expect(connection.transaction(async rawTx => {
            const tx = rawTx as unknown as DB;
            await requeueReclaimedRansScaleRepairs(tx, { ...pinned, mode: "apply" });
            expect(await resultMediaRepairTick(tx, engine, { resultId: first.resultId })).toMatchObject({ blocked: 1, repairedMedia: 0 });
            expect(await tx.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, first.resultAttemptId)).orderBy(resultMedia.id)).toEqual(oldMedia);
            expect(await tx.select().from(resultMediaStorageBindings).where(inArray(resultMediaStorageBindings.resultMediaId, oldMedia.map(row => row.id)))
              .orderBy(resultMediaStorageBindings.resultMediaId)).toEqual(reclaimedBindings);
            expect(await tx.select().from(results).where(eq(results.id, first.resultId))).toEqual(selectedBefore);
            throw restore;
          })).rejects.toBe(restore);
        } finally { configured.setStore(store); }

        expect(await requeueReclaimedRansScaleRepairs(connection, { ...pinned, mode: "apply" })).toMatchObject({ requeued: 1 });
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, target.repairId)))[0])
          .toMatchObject({ state: "pending", attemptCount: 2, maxAttempts: 3 });
        expect(await connection.select().from(results).where(eq(results.id, first.resultId))).toEqual(selectedBefore);
        expect(await connection.select().from(resultMediaStorageBindings).where(inArray(resultMediaStorageBindings.resultMediaId, oldMedia.map(row => row.id)))
          .orderBy(resultMediaStorageBindings.resultMediaId)).toEqual(reclaimedBindings);
        await expect(requeueReclaimedRansScaleRepairs(connection, { ...pinned, mode: "apply" })).rejects.toThrow("source refused");
        expect(await resultMediaRepairTick(connection, engine, { resultId: first.resultId })).toMatchObject({ finalized: 1, repairedMedia: 8, blocked: 0 });
        const active = await connection.select().from(fieldColorScales).where(and(eq(fieldColorScales.airfoilId, first.airfoilId), eq(fieldColorScales.active, true)));
        const finalMedia = await connection.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, first.resultAttemptId));
        expect(finalMedia).toHaveLength(8);
        expect(finalMedia.every(media => media.colorScaleId === active.find(scale => scale.field === media.field)?.id)).toBe(true);
        expect((await connection.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, target.repairId)))[0])
          .toMatchObject({ state: "done", attemptCount: 3, maxAttempts: 3 });
        expect(await connection.select().from(resultMediaBlobs).where(inArray(resultMediaBlobs.id, oldBindings.map(row => row.blobId))).orderBy(resultMediaBlobs.id)).toEqual(oldBlobs);
        expect(await steadyRecoverySnapshot(connection, jobId, scope.generationId)).toEqual(sourceBefore);
        await expectSteadyRecoveryPublicResult(connection, first);
        await expectSteadyRecoveryPublicResult(connection, second);
        const rendersBeforeRead = render.mock.calls.length;
        expect((await resultMediaRepairTick(connection, engine, { resultId: first.resultId })).claimed).toBe(false);
        expect(render).toHaveBeenCalledTimes(rendersBeforeRead);

        // A new solved point can widen the scale after this correction has
        // completed. Even with a fresh 3/3 block and a later reclaim that meet
        // every old proof, this completed-to-reclaimed cycle gets no new slot.
        await expect(connection.transaction(async rawTx => {
          const tx = rawTx as unknown as DB;
          const third = await createSolvedResult(`fresh-reclaim-cycle-${selected}`, { connection: tx,
            airfoilId: first.airfoilId, revisionId: active[0].simulationPresetRevisionId, aoa: 3,
            unsteady: false, regime: "rans", fidelity: "rans", ransHoldCertificate: steadyRecoveryHold() });
          const wider = { ...wide, velocity_magnitude: { min: 0, max: 60, finite_count: 500 },
            pressure: { min: -12, max: 12, finite_count: 500 }, turbulent_viscosity: { min: 0, max: 8, finite_count: 500 } };
          expect(await resultMediaRepairTick(tx, engineWith({ extents: async () => ({ fields: wider }) }), { resultId: third.resultId }))
            .toMatchObject({ finalized: 1, repairedMedia: 8 });
          await tx.execute(querySql`UPDATE result_media_repairs SET state='blocked',attempt_count=3,max_attempts=3,
            last_error=${RESULT_MEDIA_REPAIR_INCOMPLETE_ERROR},completed_at=NULL,downstream_finalized_at=NULL,"updatedAt"=clock_timestamp()
            WHERE id=${target.repairId}::uuid`);
          await tx.execute(querySql`UPDATE result_media_storage_bindings SET state='reclaimed',reclaimed_at=clock_timestamp()
            WHERE result_media_id IN (${querySql.join(finalMedia.map(row => querySql`${row.id}::uuid`),querySql`,`)})`);
          const cycleTarget = await pinReclaimedScaleRepair(tx, first);
          expect(cycleTarget.staleMedia).toHaveLength(3);
          expect(Date.parse(cycleTarget.blockedAt)).toBeGreaterThanOrEqual(Date.parse(RECLAIMED_RANS_SCALE_REPAIR_LEGACY_CUTOFF));
          const unchanged = await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, target.repairId));
          await expect(requeueReclaimedRansScaleRepairs(tx, { ...pinnedScaleRepair([cycleTarget]), mode: "apply" })).rejects.toThrow("source refused");
          expect(await tx.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, target.repairId))).toEqual(unchanged);
          throw restore;
        })).rejects.toBe(restore);
      }, [steadyRecoveryHold(), steadyRecoveryHold(0.93)]);
    } finally { configured.restore(); }
  }, 120_000);

  it("FALSE-POSITIVE GUARD: a no-shedding PRECALC result needs exact stills, not an invented transient video", async () => {
    const fixture = await createSolvedResult("no-shedding", {
      unsteady: false,
      fidelity: "urans_precalc",
      regime: "rans",
    });
    const unsteadyFlags: boolean[] = [];
    const outcome = await resultMediaRepairTick(
      db,
      engineWith({
        render: async (jobId, request) => {
          unsteadyFlags.push(Boolean(request.unsteady));
          return completeMediaResponse(jobId, request);
        },
      }),
      { resultId: fixture.resultId },
    );
    expect(outcome.finalized).toBe(1);
    expect(unsteadyFlags.length).toBeGreaterThan(0);
    expect(unsteadyFlags.every((flag) => flag === false)).toBe(true);
    const videos = await db
      .select()
      .from(resultMedia)
      .where(
        and(
          eq(resultMedia.resultId, fixture.resultId),
          eq(resultMedia.kind, "video"),
        ),
      );
    expect(videos).toHaveLength(0);
  });
});

describe("rejected callback nonmutating storage verification", () => {
  type ByteItem = rejectedMediaCallback.RejectedMediaCallbackByteItem;
  type StorageReader = Parameters<typeof settleRejectedMedia>[0]["mediaStore"];

  async function storageProbe() {
    const fixture = await createSolvedResult(`rejected-callback-bytes-${randomUUID()}`, {
      unsteady: false, fidelity: "rans", regime: "rans", classify: false,
    });
    const bytes = Buffer.from("isolated preserved rejected-attempt image bytes", "utf8");
    const item: ByteItem = { id: randomUUID(), storageKey: `jobs/${randomUUID()}/scaled/pressure.png`,
      sha256: createHash("sha256").update(bytes).digest("hex"), byteSize: bytes.byteLength, mimeType: "image/png" };
    await db.insert(resultMedia).values({ id: item.id, resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId,
      kind: "image", field: "pressure", role: "instantaneous", storageKey: item.storageKey, mimeType: item.mimeType,
      sha256: item.sha256, byteSize: item.byteSize });
    const snapshot = () => db.execute(querySql`SELECT to_jsonb(cell) AS cell,to_jsonb(raw) AS raw,
      (SELECT jsonb_agg(to_jsonb(media) ORDER BY media.id) FROM result_media media WHERE media.result_id=cell.id) AS media,
      (SELECT jsonb_agg(to_jsonb(quality) ORDER BY quality.id) FROM result_classifications quality
        WHERE quality.result_id=cell.id OR quality.result_attempt_id=raw.id) AS classifications
      FROM results cell JOIN result_attempts raw ON raw.result_id=cell.id
      WHERE cell.id=${fixture.resultId}::uuid AND raw.id=${fixture.resultAttemptId}::uuid`);
    const before = await snapshot();
    const unchanged = async () => { expect(await snapshot()).toEqual(before); };
    const target = { repairId: randomUUID(), resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId,
      unitId: randomUUID(), jobId: randomUUID(), mode: "dry-run" as const };
    const response = () => ({ stream: Readable.from([bytes.subarray(0, 7), bytes.subarray(7)]),
      size: bytes.byteLength, mime: "image/png" });
    const mediaStore = {
      stream: vi.fn(async (_key: string) => response()),
      streamStoredMedia: vi.fn(async (_identity: Parameters<StorageReader["streamStoredMedia"]>[0]) => response()),
    };
    const binding = vi.spyOn(mediaObjectStorage, "loadResultMediaObjectBinding").mockResolvedValue(null);
    const boundary = new Error("isolated byte verification boundary complete");
    let measured: ReadonlyArray<rejectedMediaCallback.RejectedMediaCallbackByteProof> | undefined;
    // The full persisted operation is covered in campaign-profile-enrollment.
    // Stop this supporting storage test exactly at the byte-proof boundary;
    // no fabricated settlement receipt or scientific result is returned.
    const callback = vi.spyOn(rejectedMediaCallback, "settleRejectedMediaCallback")
      .mockImplementation(async (connection, options) => {
        expect(connection).toBe(db);
        measured = await options.verifyBytes([item]);
        throw boundary;
      });
    const blob: StoredResultMediaObject = { backend: "gcs", bucket: "isolated-callback-fixture",
      objectKey: `media/${item.sha256}.png`, generation: "314159", mimeType: item.mimeType,
      sha256: item.sha256, byteSize: item.byteSize, crc32c: "ImIEBA==", verifiedAt: new Date() };
    const pin = () => binding.mockResolvedValue({ localStorageKey: item.storageKey, state: "reclaimed", blob });
    const run = () => settleRejectedMedia({ db, mediaStore }, target);
    return { bytes, item, target, mediaStore, binding, boundary, callback, blob, pin, run, unchanged, measured: () => measured };
  }

  it.each([false, true])("measures actual bytes and uses the exact pinned object generation when present (pinned: %s)", async pinned => {
    const probe = await storageProbe();
    if (pinned) probe.pin();
    await expect(probe.run()).rejects.toBe(probe.boundary);
    expect(probe.measured()).toEqual([{ id: probe.item.id, sha256: probe.item.sha256, byteSize: probe.bytes.byteLength }]);
    expect(probe.callback).toHaveBeenCalledTimes(1);
    if (pinned) {
      expect(probe.mediaStore.streamStoredMedia).toHaveBeenCalledTimes(1);
      expect(probe.mediaStore.streamStoredMedia).toHaveBeenCalledWith(probe.blob);
      expect(probe.mediaStore.stream).not.toHaveBeenCalled();
    } else {
      expect(probe.mediaStore.stream).toHaveBeenCalledTimes(1);
      expect(probe.mediaStore.stream).toHaveBeenCalledWith(probe.item.storageKey);
      expect(probe.mediaStore.streamStoredMedia).not.toHaveBeenCalled();
    }
    await probe.unchanged();
  });

  it.each(["missing", "wrong-checksum", "truncated", "too-long", "wrong-size", "wrong-mime", "interrupted", "non-byte-chunk"] as const)(
    "refuses %s preserved bytes without returning a successful attestation or falling back to local bytes", async fault => {
    const probe = await storageProbe();
    probe.pin();
    const reader = probe.mediaStore.streamStoredMedia;
    if (fault === "missing") reader.mockRejectedValue(new Error("synthetic provider failure ?signature=must-stay-private"));
    else {
      let stream = Readable.from([probe.bytes]);
      if (fault === "wrong-checksum") stream = Readable.from([Buffer.alloc(probe.bytes.byteLength, 0x78)]);
      if (fault === "truncated") stream = Readable.from([probe.bytes.subarray(1)]);
      if (fault === "too-long") stream = Readable.from([probe.bytes, Buffer.from("extra")]);
      if (fault === "non-byte-chunk") stream = Readable.from([probe.bytes.toString("utf8")], { objectMode: true });
      if (fault === "interrupted") stream = Readable.from((async function* () {
        yield probe.bytes.subarray(0, 7);
        throw new Error("synthetic interrupted object stream ?signature=must-stay-private");
      })());
      reader.mockResolvedValue({ stream, size: fault === "wrong-size" ? probe.bytes.byteLength + 1 : probe.bytes.byteLength,
        mime: fault === "wrong-mime" ? "application/octet-stream" : "image/png" });
    }
    await expect(probe.run()).rejects.toThrow(/^Rejected media settlement refused: stored bytes are unavailable or could not be authenticated$/);
    expect(probe.measured()).toBeUndefined();
    expect(reader).toHaveBeenCalledTimes(1);
    expect(reader).toHaveBeenCalledWith(probe.blob);
    expect(probe.mediaStore.stream).not.toHaveBeenCalled();
    await probe.unchanged();
  });

  it.each(["local-key", "checksum", "size", "mime", "generation", "crc32c"] as const)(
    "refuses a changed pinned storage %s before opening any bytes", async fault => {
    const probe = await storageProbe();
    const blob = { ...probe.blob };
    if (fault === "checksum") blob.sha256 = "f".repeat(64);
    if (fault === "size") blob.byteSize += 1;
    if (fault === "mime") blob.mimeType = "image/jpeg";
    if (fault === "generation") blob.generation = "";
    if (fault === "crc32c") blob.crc32c = "";
    probe.binding.mockResolvedValue({ localStorageKey: fault === "local-key" ? `${probe.item.storageKey}.different` : probe.item.storageKey,
      state: "reclaimed", blob });
    await expect(probe.run()).rejects.toThrow(/^Rejected media settlement refused: stored bytes are unavailable or could not be authenticated$/);
    expect(probe.measured()).toBeUndefined();
    expect(probe.mediaStore.stream).not.toHaveBeenCalled();
    expect(probe.mediaStore.streamStoredMedia).not.toHaveBeenCalled();
    await probe.unchanged();
  });

  it.each(["jobs/../outside.png", "jobs//empty.png", "/jobs/absolute.png", "jobs/encoded%2fpath.png", "jobs/file.png?signature=private"])(
    "refuses noncanonical storage keys before reading (%s)", async storageKey => {
    const probe = await storageProbe();
    probe.item.storageKey = storageKey;
    await expect(probe.run()).rejects.toThrow("canonical managed storage key");
    expect(probe.binding).not.toHaveBeenCalled();
    expect(probe.mediaStore.stream).not.toHaveBeenCalled();
    expect(probe.mediaStore.streamStoredMedia).not.toHaveBeenCalled();
    await probe.unchanged();
  });

  it("requires a reviewed apply hash before delegating or reading bytes", async () => {
    const probe = await storageProbe();
    for (const expectedProofHash of [undefined, "", "not-a-hash"]) {
      await expect(settleRejectedMedia({ db, mediaStore: probe.mediaStore }, {
        ...probe.target, mode: "apply", expectedProofHash,
      })).rejects.toThrow("reviewed preview's proof hash");
    }
    expect(probe.callback).not.toHaveBeenCalled();
    expect(probe.binding).not.toHaveBeenCalled();
    expect(probe.mediaStore.stream).not.toHaveBeenCalled();
    expect(probe.mediaStore.streamStoredMedia).not.toHaveBeenCalled();
    await probe.unchanged();
  });
});

describe("unselected attempt diagnostic media recovery", () => {
  it.each([false, true])("previews and stores exact rejected evidence without changing scientific or public state (URANS=%s)", async unsteady => {
    const fixture = await createUnselectedMediaFixture(`complete-${unsteady}`, unsteady);
    const before = await unselectedMediaScientificState(fixture), rowsBefore = await unselectedMediaRows(fixture);
    const preview = await fixture.recover("dry-run");
    expect(preview).toMatchObject({ mode: "dry-run", idempotent: false, media: [], plan: {
      kind: "unselected-attempt-media-only-v1", target: fixture.target, archiveId: fixture.archiveId,
      blobId: fixture.blobId, remote: fixture.remote, manifestSha256: fixture.manifestSha,
      manifestByteSize: fixture.manifestBytes.length, simulationPresetRevisionId: revisionId,
      chord: 0.15, speed: 25, unsteady, windowStart: 1, windowEnd: 2,
    } });
    const { signature, ...unsigned } = preview.plan;
    expect(signature).toBe(analysisContentHash(unsigned));
    expect(preview.plan.fields.map(row => row.field).sort()).toEqual(["pressure", "velocity_magnitude"]);
    expect(preview.plan.unavailableFields).toEqual(ALL_IMAGE_FIELDS.filter(field => field !== "pressure" && field !== "velocity_magnitude"));
    expect(fixture.verify).toHaveBeenCalledTimes(1);
    expect(fixture.render).not.toHaveBeenCalled();
    expect(fixture.putFile).not.toHaveBeenCalled();
    expect(await unselectedMediaRows(fixture)).toEqual(rowsBefore);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);

    const applied = await fixture.recover("apply", signature);
    const count = unsteady ? 6 : 2;
    expect(applied).toMatchObject({ mode: "apply", plan: preview.plan, idempotent: false });
    expect(applied.media).toHaveLength(count);
    const stored = await unselectedMediaRows(fixture);
    expect(stored.media).toHaveLength(count);
    expect(stored.extents).toHaveLength(2);
    expect(stored.bindings).toHaveLength(count);
    const scales = stored.scales.filter(row => row.renderProfileKey === preview.plan.renderProfileKey);
    expect(scales).toHaveLength(2);
    for (const field of preview.plan.fields) {
      const scale = scales.find(row => row.field === field.field)!;
      expect(scale).toMatchObject({ airfoilId: fixture.airfoilId, simulationPresetRevisionId: revisionId,
        version: 1, active: true, status: "active", vmin: field.vmin, vmax: field.vmax, scalePolicy: field.policy });
      expect(JSON.parse(scale.evidenceSignature)).toMatchObject({ kind: preview.plan.kind, signature,
        target: fixture.target, archiveId: fixture.archiveId, blobId: fixture.blobId, remote: fixture.remote,
        manifestSha256: fixture.manifestSha, manifestByteSize: fixture.manifestBytes.length, revisionId, field });
      expect(stored.extents.find(row => row.field === field.field)).toMatchObject({
        resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId, evidenceSha256: fixture.manifestSha,
        renderProfileKey: preview.plan.renderProfileKey, vmin: field.extent.min, vmax: field.extent.max,
        finiteCount: field.extent.finite_count, sourceTimeStart: 1, sourceTimeEnd: 2,
      });
      const expectedRoles = unsteady ? ["image:instantaneous", "image:mean", "video:instantaneous"] : ["image:instantaneous"];
      expect(stored.media.filter(row => row.field === field.field).map(row => `${row.kind}:${row.role}`).sort())
        .toEqual([...expectedRoles].sort());
      for (const media of stored.media.filter(row => row.field === field.field)) {
        expect(media).toMatchObject({ resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId,
          evidenceSha256: fixture.manifestSha, renderProfileKey: preview.plan.renderProfileKey,
          colorScaleId: scale.id, colorScaleVersion: 1, scaleVmin: field.vmin, scaleVmax: field.vmax, scalePolicy: field.policy });
        const bytes = readFileSync(resolve(MEDIA_ROOT, media.storageKey));
        expect(bytes.length).toBe(media.byteSize);
        expect(createHash("sha256").update(bytes).digest("hex")).toBe(media.sha256);
        if (media.kind === "video") expect(media).toMatchObject({ frameCount: 40, durationS: 2, width: 32, height: 32 });
      }
    }
    expect(fixture.putFile).toHaveBeenCalledTimes(count);
    expect(fixture.reads).toHaveLength(count);
    expect(stored.bindings.every(row => (row.blob as { generation: string }).generation === fixture.remote.generation)).toBe(true);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    const replay = await fixture.recover("apply", signature);
    expect(replay).toMatchObject({ idempotent: true, plan: preview.plan });
    expect(replay.media.map(row => row.id).sort()).toEqual(applied.media.map(row => row.id).sort());
    expect(fixture.render).toHaveBeenCalledTimes(1);
    expect(fixture.putFile).toHaveBeenCalledTimes(count);
    expect(fixture.reads).toHaveLength(count * 2);
    expect(await unselectedMediaRows(fixture)).toEqual(stored);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    const evidence = await readPolarAttemptEvidenceForConsumerProof(db, fixture.airfoilId, revisionId, fixture.jobId);
    expect(evidence).toHaveLength(1);
    expect(classifyPolarEvidence(evidence).classifications[0].state).toBe("rejected");
    const [fit] = await db.select().from(polarFitSets).where(and(eq(polarFitSets.airfoilId, fixture.airfoilId), eq(polarFitSets.isCurrent, true)));
    expect(fit).toMatchObject({ acceptedPointCount: 0, provisionalPointCount: 0, ldmax: null, clmax: null, cdmin: null });
  });

  it("keeps diagnostic URANS video out of accepted polar evidence while recognizing genuine default video", async () => {
    const fixture = await createUnselectedMediaFixture("polar-video-fence", true);
    const before = await unselectedMediaScientificState(fixture);
    const preview = await fixture.recover("dry-run");
    await fixture.recover("apply", preview.plan.signature);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    const evidence = await readPolarAttemptEvidenceForConsumerProof(db, fixture.airfoilId, revisionId, fixture.jobId);
    expect(evidence).toHaveLength(1);
    expect(evidence[0]).toMatchObject({ resultId: fixture.resultId, resultAttemptId: fixture.resultAttemptId,
      hasForceHistory: true, hasVideo: false, converged: true, regime: "urans" });
    expect(classifyPolarEvidence(evidence).classifications[0]).toMatchObject({ state: "rejected", reasons: ["missing-urans-video"] });
    await refreshPolarCacheForRevision(db, fixture.airfoilId, revisionId);
    const [quality] = await db.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId));
    expect(quality).toMatchObject({ state: "rejected", reasons: ["missing-urans-video"] });
    expect((await db.select().from(results).where(eq(results.id, fixture.resultId)))[0].currentResultAttemptId).toBeNull();
    const fits = await db.select().from(polarFitSets).where(and(eq(polarFitSets.airfoilId, fixture.airfoilId), eq(polarFitSets.isCurrent, true)));
    expect(fits).toHaveLength(1);
    expect(fits[0]).toMatchObject({ acceptedPointCount: 0, provisionalPointCount: 0,
      ldmax: null, clmax: null, cdmin: null, cd0: null, cm0: null });
    const compatible = await db.select().from(polarCompatibilityFitSets).where(and(
      eq(polarCompatibilityFitSets.airfoilId, fixture.airfoilId), eq(polarCompatibilityFitSets.isCurrent, true)));
    for (const fit of compatible) expect(fit).toMatchObject({ acceptedPointCount: 0, ldmax: null, clmax: null });
    const [points] = await db.execute(querySql`SELECT count(*)::int AS count FROM polar_fit_points point
      JOIN polar_fit_sets fit ON fit.id=point.fit_set_id WHERE fit.airfoil_id=${fixture.airfoilId}::uuid AND fit.is_current`);
    expect(points.count).toBe(0);
    // Precision control: the same real, fully probed clip in an ordinary
    // solver profile still meets the video gate. Diagnostic exclusion must
    // not disable legitimate URANS evidence or change its force proof.
    const [video] = await db.select().from(resultMedia).where(and(eq(resultMedia.resultAttemptId, fixture.resultAttemptId), eq(resultMedia.kind, "video")));
    const [scale] = await db.select().from(fieldColorScales).where(and(eq(fieldColorScales.airfoilId, fixture.airfoilId),
      eq(fieldColorScales.field, video.field!), eq(fieldColorScales.renderProfileKey, "default:v1:zoom2")));
    const storageKey = `${video.storageKey}.ordinary-solver`;
    writeFileSync(resolve(MEDIA_ROOT, storageKey), readFileSync(resolve(MEDIA_ROOT, video.storageKey)));
    await db.insert(resultMedia).values({ ...video, id: randomUUID(), storageKey, renderProfileKey: "default:v1:zoom2",
      colorScaleId: scale.id, colorScaleVersion: scale.version, scaleVmin: scale.vmin, scaleVmax: scale.vmax, scalePolicy: scale.scalePolicy });
    const ordinary = await readPolarAttemptEvidenceForConsumerProof(db, fixture.airfoilId, revisionId, fixture.jobId);
    expect(ordinary[0]).toMatchObject({ hasForceHistory: true, hasVideo: true });
    expect(classifyPolarEvidence(ordinary).classifications[0]).toMatchObject({ state: "accepted", reasons: [] });
  });

  it("keeps a different accepted generation selected while recovering rejected history at the same physical cell", async () => {
    const fixture = await createUnselectedMediaFixture("preserve-selected-sibling", false);
    const [raw] = await db.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId));
    const [job] = await db.select().from(simJobs).where(eq(simJobs.id, fixture.jobId));
    const selectedId = randomUUID(), selectedJobId = randomUUID(), engineJobId = `${fixture.engineJobId}-accepted`;
    await db.insert(simJobs).values({ ...job, id: selectedJobId, engineJobId });
    // A separate immutable solve with its own owner and the existing valid
    // RANS hold certificate. Acceptance is earned through the real classifier
    // before installing the test's selected projection, as in createSolvedResult.
    await db.insert(resultAttempts).values({ ...raw, id: selectedId, simJobId: selectedJobId, engineJobId,
      converged: true, createdAt: new Date(raw.createdAt.getTime() + 1_000) });
    const [manifest] = await db.select().from(solverEvidenceArtifacts).where(eq(solverEvidenceArtifacts.id, fixture.manifestId));
    const storageKey = `${manifest.storageKey}.accepted-sibling`;
    mkdirSync(dirname(resolve(MEDIA_ROOT, storageKey)), { recursive: true });
    writeFileSync(resolve(MEDIA_ROOT, storageKey), fixture.manifestBytes);
    await db.insert(solverEvidenceArtifacts).values({ ...manifest, id: randomUUID(), resultAttemptId: selectedId,
      simJobId: selectedJobId, engineJobId, storageKey });
    await refreshPolarCacheForRevision(db, fixture.airfoilId, revisionId);
    expect((await db.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId, selectedId)))[0].state).toBe("accepted");
    await db.update(results).set({ currentResultAttemptId: selectedId, simJobId: selectedJobId, engineJobId,
      converged: true, status: "done", source: "solved" }).where(eq(results.id, fixture.resultId));
    await refreshPolarCacheForRevision(db, fixture.airfoilId, revisionId);
    const [fit] = await db.select().from(polarFitSets).where(and(eq(polarFitSets.airfoilId, fixture.airfoilId), eq(polarFitSets.isCurrent, true)));
    expect(fit.acceptedPointCount).toBe(1);
    const before = await unselectedMediaScientificState(fixture);
    const preview = await fixture.recover("dry-run");
    expect((await fixture.recover("apply", preview.plan.signature)).media).toHaveLength(2);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    const [current] = await db.select().from(results).where(eq(results.id, fixture.resultId));
    expect(current).toMatchObject({ currentResultAttemptId: selectedId, simJobId: selectedJobId, engineJobId,
      status: "done", source: "solved", converged: true });
    await expect(recoverUnselectedAttemptMedia({ sql, engine: fixture.engine, mode: "dry-run",
      target: { ...fixture.target, resultAttemptId: selectedId }, manifestBytes: fixture.manifestBytes }))
      .rejects.toThrow("attempt is selected");
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
  });

  it("also preserves a genuinely provisional RANS verdict and its unselected pointer", async () => {
    const fixture = await createUnselectedMediaFixture("provisional-rans", false);
    const [attempt] = await db.select().from(resultAttempts).where(eq(resultAttempts.id, fixture.resultAttemptId));
    await db.update(resultAttempts).set({ converged: true,
      evidencePayload: { ...(attempt.evidencePayload as Record<string, unknown>), rans_hold_certificate: null } })
      .where(eq(resultAttempts.id, fixture.resultAttemptId));
    await refreshPolarCacheForRevision(db, fixture.airfoilId, revisionId);
    expect((await db.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId)))[0].state).toBe("needs_urans");
    fixture.target.expectedClassification = "needs_urans";
    const before = await unselectedMediaScientificState(fixture);
    const preview = await fixture.recover("dry-run");
    expect((await fixture.recover("apply", preview.plan.signature)).media).toHaveLength(2);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
  });

  it.each(["bundle-owner", "manifest-owner", "member-owner", "no-archive"] as const)(
    "refuses %s without replacing or guessing any evidence owner", async fault => {
      const fixture = await createUnselectedMediaFixture(fault, false, fault);
      const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
      await expect(fixture.recover("dry-run")).rejects.toThrow(/refused:.*(attempt is selected|provenance is incomplete)/);
      expect(fixture.verify).not.toHaveBeenCalled();
      expect(fixture.render).not.toHaveBeenCalled();
      expect(fixture.putFile).not.toHaveBeenCalled();
      expect(await unselectedMediaRows(fixture)).toEqual(rows);
      expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    });

  it.each(["missing", "extra"] as const)("refuses a %s archive member instead of weakening manifest proof", async fault => {
    const fixture = await createUnselectedMediaFixture(`member-${fault}`, false);
    if (fault === "missing") await db.delete(solverEvidenceArtifactMembers).where(and(
      eq(solverEvidenceArtifactMembers.archiveId, fixture.archiveId!), eq(solverEvidenceArtifactMembers.memberPath, "time_directories/2/U")));
    else {
      const [source] = await db.select().from(solverEvidenceArtifacts).where(eq(solverEvidenceArtifacts.id, fixture.manifestId));
      const [extra] = await db.insert(solverEvidenceArtifacts).values({ ...source, id: randomUUID(), kind: "field_data",
        storageKey: `${source.storageKey}.unlisted`, sha256: createHash("sha256").update("unlisted").digest("hex"), byteSize: 8 }).returning();
      await db.insert(solverEvidenceArtifactMembers).values({ archiveId: fixture.archiveId!, artifactId: extra.id, memberPath: "unlisted.bin" });
    }
    const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
    await expect(fixture.recover("dry-run")).rejects.toThrow("manifest members do not match the exact archive associations");
    expect(fixture.verify).not.toHaveBeenCalled();
    expect(fixture.extents).not.toHaveBeenCalled();
    expect(await unselectedMediaRows(fixture)).toEqual(rows);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
  });

  it.each(["result", "attempt", "classification", "manifest-size", "manifest-checksum"] as const)(
    "refuses a wrong exact %s pin before rendering", async fault => {
      const fixture = await createUnselectedMediaFixture(`pin-${fault}`, false);
      const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
      const target = { ...fixture.target };
      if (fault === "result") target.resultId = randomUUID();
      if (fault === "attempt") target.resultAttemptId = randomUUID();
      if (fault === "classification") target.expectedClassification = "needs_urans";
      const bytes = Buffer.from(fixture.manifestBytes);
      if (fault === "manifest-checksum") bytes[bytes.length - 2] ^= 1;
      await expect(recoverUnselectedAttemptMedia({ sql, engine: fixture.engine, mode: "dry-run", target,
        manifestBytes: fault === "manifest-size" ? bytes.subarray(0, -1) : bytes })).rejects.toThrow(/refused:.*(attempt is selected|manifest bytes do not match)/);
      expect(fixture.verify).not.toHaveBeenCalled();
      expect(fixture.render).not.toHaveBeenCalled();
      expect(await unselectedMediaRows(fixture)).toEqual(rows);
      expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    });

  it.each(["generation", "stored-hash", "tar-size", "manifest-hash", "member-set", "member-count"] as const)(
    "rejects a verifier response which changes its %s proof", async fault => {
      const fixture = await createUnselectedMediaFixture(`verifier-${fault}`, false);
      const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
      const verify = fixture.verify.getMockImplementation()!;
      fixture.verify.mockImplementationOnce(async request => {
        const response = await verify(request);
        if (fault === "generation") response.remote = { ...response.remote, generation: "9007199254740993124" };
        if (fault === "stored-hash") response.remote = { ...response.remote, storedSha256: "f".repeat(64) };
        if (fault === "tar-size") response.remote = { ...response.remote, tarSize: response.remote.tarSize + 1 };
        if (fault === "manifest-hash") response.manifestSha256 = "f".repeat(64);
        if (fault === "member-set") response.manifestMemberSetSha256 = "f".repeat(64);
        if (fault === "member-count") response.manifestMemberCount--;
        return response;
      });
      await expect(fixture.recover("dry-run")).rejects.toThrow("archive verifier did not prove the exact generation and complete manifest");
      expect(fixture.extents).not.toHaveBeenCalled();
      expect(fixture.render).not.toHaveBeenCalled();
      expect(await unselectedMediaRows(fixture)).toEqual(rows);
      expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    });

  it.each(["signature", "verdict", "projection", "public-scale", "archive"] as const)(
    "refuses an apply with stale %s and leaves the new state intact", async fault => {
      const fixture = await createUnselectedMediaFixture(`stale-${fault}`, false);
      const preview = await fixture.recover("dry-run");
      if (fault === "verdict") await db.update(resultClassifications).set({ reasons: ["concurrent diagnostic verdict"] })
        .where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId));
      if (fault === "projection") await db.update(results).set({ status: "pending", source: "queued" }).where(eq(results.id, fixture.resultId));
      if (fault === "public-scale") await db.update(fieldColorScales).set({ vmax: 101 }).where(and(
        eq(fieldColorScales.airfoilId, fixture.airfoilId), eq(fieldColorScales.field, "pressure")));
      if (fault === "archive") await db.update(solverEvidenceArchives).set({ state: "superseded", supersededAt: new Date() })
        .where(eq(solverEvidenceArchives.id, fixture.archiveId!));
      const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
      await expect(fixture.recover("apply", fault === "signature" ? "0".repeat(64) : preview.plan.signature))
        .rejects.toThrow(fault === "archive" ? "attempt is selected" : "dry-run signature changed");
      expect(fixture.render).not.toHaveBeenCalled();
      expect(fixture.putFile).not.toHaveBeenCalled();
      expect(await unselectedMediaRows(fixture)).toEqual(rows);
      expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    });

  it("refuses an occupied capped repair row without changing its allowance or claims", async () => {
    const fixture = await createUnselectedMediaFixture("occupied-repair", false);
    const preview = await fixture.recover("dry-run");
    const [repair] = await db.insert(resultMediaRepairs).values({ resultId: fixture.resultId,
      resultAttemptId: fixture.resultAttemptId, state: "blocked", evidenceSignature: fixture.manifestSha,
      attemptCount: 3, maxAttempts: 3, lastError: "terminal genuine solver/media failure" }).returning();
    const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
    await expect(fixture.recover("apply", preview.plan.signature)).rejects.toThrow("already has a repair row");
    expect((await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id, repair.id)))[0]).toEqual(repair);
    expect(fixture.render).not.toHaveBeenCalled();
    expect(await unselectedMediaRows(fixture)).toEqual(rows);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
  });

  it.each(["extents", "render", "upload"] as const)("refuses verdict drift during %s without committing any media", async phase => {
    const fixture = await createUnselectedMediaFixture(`race-${phase}`, false);
    const preview = await fixture.recover("dry-run"), rows = await unselectedMediaRows(fixture);
    let afterDrift: Awaited<ReturnType<typeof unselectedMediaScientificState>> | undefined;
    const drift = async () => {
      if (afterDrift) return;
      await db.update(resultClassifications).set({ reasons: ["concurrent review changed while media was outside SQL"] })
        .where(eq(resultClassifications.resultAttemptId, fixture.resultAttemptId));
      afterDrift = await unselectedMediaScientificState(fixture);
    };
    if (phase === "extents") {
      const original = fixture.extents.getMockImplementation()!;
      fixture.extents.mockImplementationOnce(async (...args) => { const response = await original(...args); await drift(); return response; });
    } else if (phase === "render") {
      const original = fixture.render.getMockImplementation()!;
      fixture.render.mockImplementationOnce(async (...args) => { const response = await original(...args); await drift(); return response; });
    } else {
      const original = fixture.putFile.getMockImplementation()!;
      fixture.putFile.mockImplementationOnce(async input => { const object = await original(input); await drift(); return object; });
    }
    await expect(fixture.recover("apply", preview.plan.signature)).rejects.toThrow("changed since preview");
    expect(afterDrift).toBeDefined();
    expect(await unselectedMediaRows(fixture)).toEqual(rows);
    expect(await unselectedMediaScientificState(fixture)).toEqual(afterDrift);
  });

  it.each(["before-render", "during-render"] as const)("preserves an occupied diagnostic profile (%s)", async phase => {
    const fixture = await createUnselectedMediaFixture(`occupied-profile-${phase}`, false);
    const preview = await fixture.recover("dry-run");
    const occupy = () => db.insert(fieldColorScales).values({ airfoilId: fixture.airfoilId,
      simulationPresetRevisionId: revisionId, field: "pressure", renderProfileKey: preview.plan.renderProfileKey,
      vmin: -7, vmax: 7, scalePolicy: "minmax", evidenceSignature: "owned by a competing invocation", version: 1 });
    if (phase === "before-render") await occupy();
    else {
      const original = fixture.render.getMockImplementation()!;
      fixture.render.mockImplementationOnce(async (...args) => { const response = await original(...args); await occupy(); return response; });
    }
    const before = await unselectedMediaScientificState(fixture);
    await expect(fixture.recover("apply", preview.plan.signature)).rejects.toThrow(
      phase === "before-render" ? "existing attempt media profile is incomplete" : "attempt profile appeared during rendering");
    const rows = await unselectedMediaRows(fixture);
    expect(rows.media).toEqual([]);
    expect(rows.extents).toEqual([]);
    expect(rows.scales.filter(row => row.renderProfileKey === preview.plan.renderProfileKey))
      .toMatchObject([{ vmin: -7, vmax: 7, evidenceSignature: "owned by a competing invocation" }]);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
  });

  it.each(["missing-file", "checksum", "byte-size", "duplicate", "profile", "path", "window"] as const)(
    "rejects %s renderer output and preserves the exact source evidence", async fault => {
      const fixture = await createUnselectedMediaFixture(`renderer-${fault}`, false);
      const preview = await fixture.recover("dry-run"), before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
      const original = fixture.render.getMockImplementation()!;
      fixture.render.mockImplementationOnce(async (...args) => {
        const response = await original(...args), image = response.images[0];
        const path = resolve(MEDIA_ROOT, image.url.replace("/files/", "/").slice(1));
        if (fault === "missing-file") rmSync(path);
        if (fault === "checksum") { const bytes = readFileSync(path); bytes[bytes.length - 1] ^= 1; writeFileSync(path, bytes); }
        if (fault === "byte-size") writeFileSync(path, readFileSync(path).subarray(0, -1));
        if (fault === "duplicate") response.images.push({ ...image });
        if (fault === "profile") response.render_profile_key = "default:v1:zoom2";
        if (fault === "path") image.url = image.url.replace(`/cases/${fixture.caseSlug}/`, "/cases/other-attempt/");
        if (fault === "window") response.window_start = 0;
        return response;
      });
      const reason = { "missing-file": "not readable", checksum: "checksum mismatch", "byte-size": "byte-size mismatch",
        duplicate: "duplicate or unexpected artifacts", profile: "renderer changed the requested profile", path: "escaped", window: "different time window" }[fault];
      await expect(fixture.recover("apply", preview.plan.signature)).rejects.toThrow(reason);
      expect(fixture.putFile).not.toHaveBeenCalled();
      expect(await unselectedMediaRows(fixture)).toEqual(rows);
      expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    });

  it.each(["missing-video", "invalid-video", "no-window"] as const)("requires real complete URANS diagnostic evidence (%s)", async fault => {
    const fixture = await createUnselectedMediaFixture(`urans-${fault}`, true, fault === "no-window" ? "no-window" : undefined);
    const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
    if (fault === "no-window") await expect(fixture.recover("dry-run")).rejects.toThrow("authentic stored time window");
    else {
      const preview = await fixture.recover("dry-run"), original = fixture.render.getMockImplementation()!;
      fixture.render.mockImplementationOnce(async (...args) => {
        const response = await original(...args);
        if (fault === "missing-video") response.videos = [];
        else {
          const video = response.videos[0], bytes = Buffer.from("these bytes are not a decodable video");
          writeFileSync(resolve(MEDIA_ROOT, video.url.replace("/files/", "/").slice(1)), bytes);
          video.byte_size = bytes.length;
          video.sha256 = createHash("sha256").update(bytes).digest("hex");
        }
        return response;
      });
      await expect(fixture.recover("apply", preview.plan.signature)).rejects.toThrow(
        fault === "missing-video" ? "missing instantaneous video" : "no verifiable real frames/duration");
    }
    expect(await unselectedMediaRows(fixture)).toEqual(rows);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
  });

  it.each(["missing", "checksum", "byte-size", "generation"] as const)("revalidates %s stored bytes on idempotent apply", async fault => {
    const fixture = await createUnselectedMediaFixture(`replay-${fault}`, false);
    const preview = await fixture.recover("dry-run");
    await fixture.recover("apply", preview.plan.signature);
    const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
    const [key, stored] = [...fixture.objects.entries()][0];
    if (fault === "missing") fixture.objects.delete(key);
    if (fault === "checksum") { stored.bytes = Buffer.from(stored.bytes); stored.bytes[stored.bytes.length - 1] ^= 1; }
    if (fault === "byte-size") stored.bytes = stored.bytes.subarray(0, -1);
    if (fault === "generation") stored.object.generation = "9007199254740993124";
    await expect(fixture.recover("apply", preview.plan.signature)).rejects.toThrow(
      fault === "missing" ? "missing exact media generation" : fault === "generation" ? "media generation metadata changed" : "media generation checksum/bytes changed");
    expect(fixture.render).toHaveBeenCalledTimes(1);
    expect(fixture.putFile).toHaveBeenCalledTimes(2);
    expect(await unselectedMediaRows(fixture)).toEqual(rows);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
  });

  it.each(["missing-row", "scale-proof", "evidence-proof", "missing-binding"] as const)(
    "preserves an existing diagnostic profile with %s damage instead of replacing it", async fault => {
      const fixture = await createUnselectedMediaFixture(`damaged-profile-${fault}`, false);
      const preview = await fixture.recover("dry-run");
      await fixture.recover("apply", preview.plan.signature);
      const [media] = await db.select().from(resultMedia).where(eq(resultMedia.resultAttemptId, fixture.resultAttemptId));
      if (fault === "missing-row") await db.delete(resultMedia).where(eq(resultMedia.id, media.id));
      if (fault === "scale-proof") await db.update(fieldColorScales).set({ evidenceSignature: "changed isolated proof" })
        .where(eq(fieldColorScales.id, media.colorScaleId!));
      if (fault === "evidence-proof") await db.update(resultMedia).set({ evidenceSha256: "f".repeat(64) }).where(eq(resultMedia.id, media.id));
      if (fault === "missing-binding") await db.delete(resultMediaStorageBindings).where(eq(resultMediaStorageBindings.resultMediaId, media.id));
      const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
      const reason = { "missing-row": "existing attempt media profile is incomplete", "scale-proof": "existing attempt scale/extent identity changed",
        "evidence-proof": "existing attempt media has no complete exact evidence/scale identity", "missing-binding": "existing attempt media has no exact GCS binding" }[fault];
      await expect(fixture.recover("apply", preview.plan.signature)).rejects.toThrow(reason);
      expect(fixture.render).toHaveBeenCalledTimes(1);
      expect(fixture.putFile).toHaveBeenCalledTimes(2);
      expect(await unselectedMediaRows(fixture)).toEqual(rows);
      expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    });

  it.each(["none", "non-finite", "reversed", "zero-count", "overflow-count", "unknown-field"] as const)(
    "refuses %s raw field extents without loosening bounds or synthesizing a field", async fault => {
      const fixture = await createUnselectedMediaFixture(`extents-${fault}`, false);
      const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
      const original = fixture.extents.getMockImplementation()!;
      fixture.extents.mockImplementationOnce(async (...args) => {
        const response = await original(...args);
        if (fault === "none") response.fields = {};
        else if (fault === "unknown-field") (response.fields as Record<string, unknown>).invented = { min: 0, max: 1, finite_count: 1 };
        else response.fields.pressure = { min: fault === "non-finite" ? Number.NaN : fault === "reversed" ? 3 : -3,
          max: 2, finite_count: fault === "zero-count" ? 0 : fault === "overflow-count" ? 2_147_483_648 : 500 };
        return response;
      });
      await expect(fixture.recover("dry-run")).rejects.toThrow(fault === "none" ? "no usable raw fields"
        : fault === "unknown-field" ? "unknown field" : "invalid raw field extent");
      expect(fixture.render).not.toHaveBeenCalled();
      expect(fixture.putFile).not.toHaveBeenCalled();
      expect(await unselectedMediaRows(fixture)).toEqual(rows);
      expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    });

  it("uses the real result mutex and releases it after a refusal", async () => {
    const fixture = await createUnselectedMediaFixture("operator-mutex", false);
    const before = await unselectedMediaScientificState(fixture), rows = await unselectedMediaRows(fixture);
    const session = await sql.reserve(), key = `unselected-attempt-media-only-v1:${fixture.resultId}`;
    try {
      await session`SELECT pg_advisory_lock(hashtextextended(${key},0))`;
      await expect(fixture.recover("dry-run")).rejects.toThrow("another operator owns this result's media recovery");
      expect(fixture.verify).not.toHaveBeenCalled();
      expect(await unselectedMediaRows(fixture)).toEqual(rows);
      expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    } finally {
      await session`SELECT pg_advisory_unlock(hashtextextended(${key},0))`;
      session.release();
    }
    expect((await fixture.recover("dry-run")).plan.target).toEqual(fixture.target);
  });
});

describe("retained failed FAST automatic diagnostic media", () => {
  it.each(['leased','ready','policy-refresh','published-exclusion'] as const)('recovers signed V7 diagnostics without changing the existing %s fit or polar credit',async owner=>{
    const fixture=await createRetainedFailedFastFixture('first-wake-'+owner,owner!=='ready',undefined,true);
    if(owner==='published-exclusion')await publishFirstWakeExclusion(fixture);
    else await retainFirstWakeFit(fixture,owner);
    const before=await retainedFirstWakeProtectedState(fixture);
    expect(await classifyRetainedProgressiveEvidence(db,{jobIds:[fixture.jobId]})).toBe(0);
    // The ordinary operator contract still requires a persisted verdict.
    await expect(fixture.recover('dry-run')).rejects.toThrow('Unselected attempt media recovery refused');
    expect(fixture.verify).not.toHaveBeenCalled();
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
      .toMatchObject({claimed:true,finalized:1,repairedMedia:2,dirtyLanes:[]});
    expect(await retainedFirstWakeProtectedState(fixture)).toEqual(before);
    expect(await db.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId,fixture.resultAttemptId))).toEqual([]);
    const media=await unselectedMediaRows(fixture);
    expect(media.media).toHaveLength(2);expect(media.bindings).toHaveLength(2);
    for(const row of media.media){
      expect(row.resultAttemptId).toBe(fixture.resultAttemptId);
      expect(createHash('sha256').update(readFileSync(resolve(MEDIA_ROOT,row.storageKey))).digest('hex')).toBe(row.sha256);
    }
    const previous=publicConnection.db,app=await steadyRecoveryPublicApi(db);
    // Keep the real API reader and validation. Inject only its SDK transport;
    // a singleton client retained from another test must not escape this store.
    const {mediaStore,VolumeMediaStore}=await import('../../api/src/media-store');
    const apiStore=new VolumeMediaStore(MEDIA_ROOT,()=>new Storage());
    const apiTransport=vi.spyOn(mediaStore,'streamStoredMedia').mockImplementation(apiStore.streamStoredMedia.bind(apiStore));
    const renderCalls=fixture.render.mock.calls.length,extentCalls=fixture.extents.mock.calls.length,verifyCalls=fixture.verify.mock.calls.length;
    try {
      const readback=await app.inject({url:`/api/results/${fixture.resultId}/media?resultAttemptId=${fixture.resultAttemptId}`});
      expect(readback.statusCode,readback.body).toBe(200);
      const items=readback.json().items as Array<{id:string;resultAttemptId:string;url:string;sha256:string}>;
      expect(items.map(row=>row.id).sort()).toEqual(media.media.map(row=>row.id).sort());
      for(const row of items){
        expect(row.resultAttemptId).toBe(fixture.resultAttemptId);
        const downloaded=await app.inject({url:new URL(row.url,'http://fixture.invalid').pathname});
        expect(downloaded.statusCode,downloaded.body).toBe(200);
        expect(createHash('sha256').update(downloaded.rawPayload).digest('hex')).toBe(row.sha256);
      }
      const selected=await app.inject({url:`/api/results/${fixture.resultId}/media`});
      expect(selected.statusCode).toBe(200);expect(selected.json()).toEqual({items:[]});
    } finally {apiTransport.mockRestore();await app.close();publicConnection.db=previous;}
    expect([fixture.render.mock.calls.length,fixture.extents.mock.calls.length,fixture.verify.mock.calls.length])
      .toEqual([renderCalls,extentCalls,verifyCalls]);
    expect(await retainedFirstWakeProtectedState(fixture)).toEqual(before);
    expect(await finalizeSatisfiedResultMediaRepairs(db,{resultId:fixture.resultId})).toMatchObject({finalized:0,dirtyLanes:[]});
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
    expect(fixture.render).toHaveBeenCalledTimes(1);
  });

  it('uses the original locked nonaccepted classification for an owner-clear signed V7 attempt',async()=>{
    const fixture=await createRetainedFailedFastFixture('first-wake-owner-clear',true,undefined,true);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
      .toMatchObject({claimed:true,finalized:1,repairedMedia:2,dirtyLanes:[]});
    const [quality]=await db.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId,fixture.resultAttemptId));
    expect(['needs_urans','rejected']).toContain(quality.state);
    const [cell]=await db.select().from(results).where(eq(results.id,fixture.resultId));
    expect(cell).toMatchObject({status:'pending',currentResultAttemptId:null,currentResultInterpretationId:null,currentCanonicalSelectionId:null});
    const [raw]=await db.select().from(resultAttempts).where(eq(resultAttempts.id,fixture.resultAttemptId));
    expect(raw).toMatchObject({validForPolar:false,converged:false,stalled:true});
  });

  it('discovers after interrupted native receipt ingestion and retries media without reclassifying or replacing its owner',async()=>{
    const fixture=await createRetainedFailedFastFixture('first-wake-interrupted',true,undefined,true);
    await retainFirstWakeFit(fixture,'ready');
    await db.update(simJobs).set({status:'ingesting',ingestedAt:null}).where(eq(simJobs.id,fixture.jobId));
    const receipt=await recordProgressiveRemoteEvidenceReceipt(db,fixture.delivery);
    expect(receipt).toMatchObject({resultAttemptId:fixture.resultAttemptId,storageOnly:false});
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
    await db.update(simJobs).set({status:'done',ingestedAt:new Date()}).where(eq(simJobs.id,fixture.jobId));
    const before=await retainedFirstWakeProtectedState(fixture);
    expect(await discoverRetainedFailedFastMedia(db,{cursor:{}})).toBe(1);
    fixture.extents.mockRejectedValueOnce(new Error('isolated interruption after authentic archive restore'));
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
      .toMatchObject({claimed:true,retrying:1,finalized:0});
    expect(await retainedFirstWakeProtectedState(fixture)).toEqual(before);
    expect(await discoverRetainedFailedFastMedia(db,{cursor:{}})).toBe(0);
    await db.update(resultMediaRepairs).set({nextAttemptAt:new Date(0)}).where(eq(resultMediaRepairs.resultId,fixture.resultId));
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
      .toMatchObject({claimed:true,finalized:1,repairedMedia:2,dirtyLanes:[]});
    expect(await retainedFirstWakeProtectedState(fixture)).toEqual(before);
    expect(fixture.render).toHaveBeenCalledTimes(1);
  });
  it('resumes committed unclassified V7 media after lost completion even when the previous fit owner leaves',async()=>{
    const fixture=await createRetainedFailedFastFixture('first-wake-completion',true,undefined,true);
    const {prediction}=await retainFirstWakeFit(fixture,'leased');
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    await withLegacyRetainedMediaCommit(async()=>{
      expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
        .toMatchObject({claimed:true,retrying:1,finalized:0});
    });
    const rows=await unselectedMediaRows(fixture);expect(rows.media).toHaveLength(2);
    await releaseRetainedFailedFit(prediction);
    const before=await retainedFirstWakeProtectedState(fixture);
    await db.update(resultMediaRepairs).set({nextAttemptAt:new Date(0),attemptCount:2}).where(eq(resultMediaRepairs.resultId,fixture.resultId));
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
      .toMatchObject({claimed:true,finalized:1,repairedMedia:2,dirtyLanes:[]});
    expect(await retainedFirstWakeProtectedState(fixture)).toEqual(before);
    expect(await unselectedMediaRows(fixture)).toEqual(rows);
    expect(await db.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId,fixture.resultAttemptId))).toEqual([]);
    expect(fixture.render).toHaveBeenCalledTimes(1);expect(fixture.putFile).toHaveBeenCalledTimes(2);
    const [done]=await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,fixture.resultId));
    expect(done).toMatchObject({state:'done',attemptCount:3,claimToken:null,lastError:null});
  });

  it.each(['version','repeat','selected','receipt','archive','grant'] as const)('refuses V7 %s conflicts without a claim or scientific write',async fault=>{
    // The grant case is intentionally an untrusted request-shaped import,
    // never a native authorized delivery. Shape alone must not confer authority.
    const fixture=await createRetainedFailedFastFixture('first-wake-refuse-'+fault,true,fault==='archive'?'no-archive':undefined,true,fault!=='grant');
    await retainFirstWakeFit(fixture,'ready');
    if(fault==='version')await db.execute(querySql`UPDATE registered_short_work_only_windows SET plan=jsonb_set(plan,'{version}','6') WHERE id=${fixture.windowId}::uuid`);
    if(fault==='repeat')await db.execute(querySql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome,finished_at)
      SELECT ${randomUUID()}::uuid,unit_id,'different attempt',execution_recipe_id,clock_timestamp(),clock_timestamp(),'failed',clock_timestamp()
      FROM progressive_cfd_attempts WHERE token=${fixture.token}::uuid`);
    if(fault==='selected')await db.update(results).set({currentResultAttemptId:fixture.resultAttemptId}).where(eq(results.id,fixture.resultId));
    if(fault==='receipt')await db.execute(querySql`DELETE FROM progressive_remote_evidence_receipts WHERE result_attempt_id=${fixture.resultAttemptId}::uuid`);
    const before=await retainedFirstWakeProtectedState(fixture);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
    expect(await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,fixture.resultId))).toEqual([]);
    expect(await retainedFirstWakeProtectedState(fixture)).toEqual(before);
    expect(fixture.verify).not.toHaveBeenCalled();expect(fixture.render).not.toHaveBeenCalled();
  });

  it.each(['observation','history','contributor','reason','wrong-result','malformed-exclusions'] as const)(
    'keeps V7 publication protection for an inconsistent or contributing %s',async fault=>{
      const fixture=await createRetainedFailedFastFixture('first-wake-bound-'+fault,true,undefined,true);
      await publishFirstWakeExclusion(fixture,fault);
      const before=await retainedFirstWakeProtectedState(fixture);
      expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
      expect(await retainedFirstWakeProtectedState(fixture)).toEqual(before);
      expect(fixture.render).not.toHaveBeenCalled();
    });

  it('refuses a published V7 exclusion whose selected owner leaves before the media claim',async()=>{
    const fixture=await createRetainedFailedFastFixture('first-wake-bound-change',true,undefined,true);
    const {prediction}=await publishFirstWakeExclusion(fixture);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    await db.execute(querySql`UPDATE progressive_polar_fit_work SET state='pending',model_id=NULL WHERE prediction_id=${prediction}`);
    const before=await retainedFirstWakeProtectedState(fixture);
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
      .toMatchObject({claimed:true,retrying:1,finalized:0});
    expect(fixture.render).not.toHaveBeenCalled();
    expect(await retainedFirstWakeProtectedState(fixture)).toEqual(before);
  });

  it('keeps publication dependency fences before discovery and after admission for V7 diagnostics',async()=>{
    const fixture=await createRetainedFailedFastFixture('first-wake-publication',true,undefined,true);
    const {model}=await retainFirstWakeFit(fixture,'ready');
    const publish=async()=>{
      await db.execute(querySql`INSERT INTO progressive_polar_model_evidence(model_id,attempt_token,result_attempt_id)
        VALUES(${model},${fixture.token}::uuid,${fixture.resultAttemptId}::uuid) ON CONFLICT DO NOTHING`);
      await db.execute(querySql`INSERT INTO progressive_model_publications(model_id) VALUES(${model}) ON CONFLICT DO NOTHING`);
      const [proof]=await db.execute(querySql`SELECT ${fixture.resultAttemptId}::uuid=ANY(dependencies) AS bound
        FROM progressive_model_publications WHERE model_id=${model}`);
      expect(proof?.bound).toBe(true);
    };
    await publish();
    const before=await retainedFirstWakeProtectedState(fixture);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
    expect(await retainedFirstWakeProtectedState(fixture)).toEqual(before);
    await db.execute(querySql`DELETE FROM progressive_model_publications WHERE model_id=${model}`);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    await publish();
    const competing=await retainedFirstWakeProtectedState(fixture);
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
      .toMatchObject({claimed:true,retrying:1,finalized:0});
    expect(await retainedFirstWakeProtectedState(fixture)).toEqual(competing);
    expect(fixture.verify).not.toHaveBeenCalled();expect(fixture.render).not.toHaveBeenCalled();
  });

  it('cannot use the internal unclassified mode without its claim or outside spent V7 authority',async()=>{
    const fixture=await createRetainedFailedFastFixture('unclassified-internal-only');
    const completeRepair=vi.fn();
    await expect(recoverUnselectedAttemptMedia({sql,engine:fixture.engine,mode:'dry-run',target:fixture.target,
      completeRepair})).rejects.toThrow('completion requires the exact internal apply claim');
    expect(completeRepair).not.toHaveBeenCalled();
    await expect(recoverUnselectedAttemptMedia({sql,engine:fixture.engine,mode:'dry-run',target:fixture.target,
      unclassifiedFirstWake:true})).rejects.toThrow('require the exact internal claim');
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    const claim=await claimNextResultMediaRepair(db,{resultId:fixture.resultId});
    expect(claim?.claimToken).toBeTruthy();
    await expect(recoverUnselectedAttemptMedia({sql,engine:fixture.engine,mode:'dry-run',target:fixture.target,
      unclassifiedFirstWake:true,repairFence:{id:claim!.id,claimToken:claim!.claimToken!,evidenceSignature:claim!.evidenceSignature},
      beforeWrite:async()=>undefined})).rejects.toThrow('Unselected attempt media recovery refused');
    expect(fixture.verify).not.toHaveBeenCalled();expect(fixture.render).not.toHaveBeenCalled();
  });

  it.each([true,false])("classifies and binds exact archived diagnostics without publishing or promoting (paused=%s)", async paused => {
    const fixture=await createRetainedFailedFastFixture('success-'+paused,paused);
    const before=await unselectedMediaScientificState(fixture);
    const [workBefore]=await db.execute(querySql`SELECT to_jsonb(w) AS work,to_jsonb(u) AS unit,to_jsonb(a) AS attempt
      FROM progressive_work w JOIN progressive_cfd_units u ON u.work_id=w.id
      JOIN progressive_cfd_attempts a ON a.unit_id=u.id WHERE u.id=${fixture.unitId}::uuid`);
    expect(await classifyRetainedProgressiveEvidence(db,{jobIds:[fixture.jobId]})).toBe(0);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
    const [queued]=await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,fixture.resultId));
    expect(queued).toMatchObject({state:'pending',attemptCount:0,maxAttempts:3,backgroundOwner:false});
    expect(queued.evidenceSignature.startsWith(RETAINED_FAILED_FAST_MEDIA_PREFIX)).toBe(true);
    const outcome=await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql});
    expect(outcome).toMatchObject({claimed:true,finalized:1,repairedMedia:2,retrying:0,blocked:0,dirtyLanes:[]});
    const [quality]=await db.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId,fixture.resultAttemptId));
    expect(['needs_urans','rejected']).toContain(quality.state);
    const after=await unselectedMediaScientificState(fixture);
    const withoutOperational=({scientific,retained}:typeof after)=>({scientific:{...scientific,classifications:[]},
      retained:Object.fromEntries(Object.entries(retained).filter(([key])=>!['classifications','repairs'].includes(key)))});
    expect(withoutOperational(after)).toEqual(withoutOperational(before));
    const [workAfter]=await db.execute(querySql`SELECT to_jsonb(w) AS work,to_jsonb(u) AS unit,to_jsonb(a) AS attempt
      FROM progressive_work w JOIN progressive_cfd_units u ON u.work_id=w.id
      JOIN progressive_cfd_attempts a ON a.unit_id=u.id WHERE u.id=${fixture.unitId}::uuid`);
    expect(workAfter).toEqual(workBefore);
    const media=await unselectedMediaRows(fixture);
    expect(media.media).toHaveLength(2);expect(media.bindings).toHaveLength(2);
    expect(media.media.every(row=>row.resultAttemptId===fixture.resultAttemptId&&row.renderProfileKey.startsWith('attempt-media:v1:'))).toBe(true);
    for(const row of media.media)expect(createHash('sha256').update(readFileSync(resolve(MEDIA_ROOT,row.storageKey))).digest('hex')).toBe(row.sha256);
    const [done]=await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,queued.id));
    expect(done).toMatchObject({state:'done',attemptCount:1,claimToken:null});expect(done.downstreamFinalizedAt).not.toBeNull();
    expect(await finalizeSatisfiedResultMediaRepairs(db,{resultId:fixture.resultId})).toMatchObject({finalized:0,dirtyLanes:[]});
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql})).toMatchObject({claimed:false});
    expect(fixture.render).toHaveBeenCalledTimes(1);expect(fixture.verify).toHaveBeenCalledTimes(2);
    const [cell]=await db.select().from(results).where(eq(results.id,fixture.resultId));
    expect(cell).toMatchObject({status:'pending',currentResultAttemptId:null,currentResultInterpretationId:null,currentCanonicalSelectionId:null});
    const [raw]=await db.select().from(resultAttempts).where(eq(resultAttempts.id,fixture.resultAttemptId));
    expect(raw).toMatchObject({source:'solved',status:'done',regime:'rans',unsteady:false,validForPolar:false,converged:false,stalled:true,iterations:1500});
  });

  it('completes historical committed diagnostics idempotently on the final attempt without rendering or publishing again',async()=>{
    const fixture=await createRetainedFailedFastFixture('lost-completion');
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    await withLegacyRetainedMediaCommit(async()=>{
      expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
        .toMatchObject({claimed:true,retrying:1,finalized:0});
    });
    const before=await unselectedMediaRows(fixture);
    expect(before.media).toHaveLength(2);
    await db.update(resultMediaRepairs).set({nextAttemptAt:new Date(0),attemptCount:2}).where(eq(resultMediaRepairs.resultId,fixture.resultId));
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
      .toMatchObject({claimed:true,finalized:1,repairedMedia:2,dirtyLanes:[]});
    expect(await unselectedMediaRows(fixture)).toEqual(before);
    expect(fixture.render).toHaveBeenCalledTimes(1);expect(fixture.putFile).toHaveBeenCalledTimes(2);
    const [done]=await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,fixture.resultId));
    expect(done).toMatchObject({state:'done',attemptCount:3,claimToken:null,lastError:null});
    expect(done.completedAt).not.toBeNull();expect(done.downstreamFinalizedAt).not.toBeNull();
    expect(await finalizeSatisfiedResultMediaRepairs(db,{resultId:fixture.resultId})).toMatchObject({finalized:0,dirtyLanes:[]});
    const [cell]=await db.select().from(results).where(eq(results.id,fixture.resultId));
    expect(cell).toMatchObject({status:'pending',currentResultAttemptId:null,currentCanonicalSelectionId:null});
  });

  it.each([{attempt:1,existing:false},{attempt:3,existing:false},{attempt:3,existing:true}])(
    'rolls back retained FAST media completion atomically at attempt $attempt (existing verified: $existing)',async({attempt,existing})=>{
    const fixture=await createRetainedFailedFastFixture(`atomic-completion-${attempt}-${existing}`);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    if(existing)await withLegacyRetainedMediaCommit(async()=>{
      expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
        .toMatchObject({claimed:true,retrying:1,finalized:0});
    });
    await db.update(resultMediaRepairs).set({nextAttemptAt:new Date(0),attemptCount:attempt-1})
      .where(eq(resultMediaRepairs.resultId,fixture.resultId));
    const before=await unselectedMediaRows(fixture);
    const [repair]=await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,fixture.resultId));
    const name='media_completion_'+randomUUID().replaceAll('-','');
    // A real database failure at completion, after the complete profile is
    // visible in its transaction. The sequence proves this exact boundary was
    // reached even though all transactional writes must roll back.
    await sql.unsafe(`CREATE SEQUENCE ${name}_seen`);
    await sql.unsafe(`CREATE FUNCTION ${name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
      IF (SELECT count(*) FROM result_media WHERE result_attempt_id=NEW.result_attempt_id)=2 THEN
        PERFORM nextval('${name}_seen');
      END IF;
      RAISE EXCEPTION USING ERRCODE='55P03',MESSAGE='isolated exact completion conflict';
    END $$`);
    await sql.unsafe(`CREATE TRIGGER ${name} BEFORE UPDATE ON result_media_repairs FOR EACH ROW
      WHEN (NEW.id='${repair.id}'::uuid AND NEW.state='done') EXECUTE FUNCTION ${name}()`);
    try {
      expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
        .toMatchObject({claimed:true,finalized:0,retrying:attempt<3?1:0,blocked:attempt===3?1:0});
      const [seen]=await sql.unsafe(`SELECT is_called FROM ${name}_seen`);
      expect(seen.is_called).toBe(true);
    } finally {
      await sql.unsafe(`DROP TRIGGER ${name} ON result_media_repairs`);
      await sql.unsafe(`DROP FUNCTION ${name}()`);
      await sql.unsafe(`DROP SEQUENCE ${name}_seen`);
    }
    expect(await unselectedMediaRows(fixture)).toEqual(before);
    expect(before.media).toHaveLength(existing?2:0);
    expect(fixture.render).toHaveBeenCalledTimes(1);expect(fixture.putFile).toHaveBeenCalledTimes(2);
    const [failed]=await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id));
    expect(failed).toMatchObject({state:attempt===3?'blocked':'retry_wait',attemptCount:attempt,maxAttempts:3,
      claimToken:null,completedAt:null,downstreamFinalizedAt:null});
    if(attempt===3) {
      expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
      expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
        .toMatchObject({claimed:false});
      expect(await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.id,repair.id))).toEqual([failed]);
    }
    const [cell]=await db.select().from(results).where(eq(results.id,fixture.resultId));
    expect(cell).toMatchObject({status:'pending',currentResultAttemptId:null,currentCanonicalSelectionId:null});
  });

  it('refuses real campaign lock contention at the final prewrite guard without saving diagnostics',async()=>{
    const fixture=await createRetainedFailedFastFixture('campaign-prewrite-contention');
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    const before=await unselectedMediaRows(fixture),put=fixture.putFile.getMockImplementation()!;
    let locked!:()=>void,release!:()=>void,blocker:Promise<void>|undefined;
    const ready=new Promise<void>(resolve=>{locked=resolve;});
    const waiting=new Promise<void>(resolve=>{release=resolve;});
    let uploaded=0;
    fixture.putFile.mockImplementation(async(...args)=>{
      const object=await put(...args);
      if(++uploaded===2) {
        blocker=db.transaction(async tx=>{
          await tx.execute(querySql`SELECT id FROM sim_campaigns WHERE id=${fixture.campaignId}::uuid FOR UPDATE`);
          locked();await waiting;
        });
        await Promise.race([ready,blocker]);
      }
      return object;
    });
    try {
      expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql}))
        .toMatchObject({claimed:true,retrying:1,finalized:0});
      expect(uploaded).toBe(2);
      expect(await unselectedMediaRows(fixture)).toEqual(before);
    } finally {release();await blocker;}
    const [repair]=await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,fixture.resultId));
    expect(repair).toMatchObject({state:'retry_wait',attemptCount:1,claimToken:null,completedAt:null});
  });

  it.each(['stage','owned','selected','accepted','nonfinite','repeat','receipt','classified','role'])(
    'refuses a mismatched retained failed FAST %s before engine work',async fault=>{
      const fixture=await createRetainedFailedFastFixture('refuse-'+fault);
      if(fault==='stage')await db.execute(querySql`UPDATE progressive_work SET stage=3 WHERE id=${fixture.workId}::uuid`);
      if(fault==='owned')await db.execute(querySql`UPDATE progressive_cfd_units SET state='leased',lease_token=${randomUUID()}::uuid,lease_owner='other owner',lease_until=clock_timestamp()+interval '1 hour' WHERE id=${fixture.unitId}::uuid`);
      if(fault==='selected')await db.update(results).set({currentResultAttemptId:fixture.resultAttemptId}).where(eq(results.id,fixture.resultId));
      if(fault==='accepted')await db.update(resultAttempts).set({validForPolar:true,converged:true,stalled:false}).where(eq(resultAttempts.id,fixture.resultAttemptId));
      if(fault==='nonfinite')await db.execute(querySql`UPDATE result_attempts SET cl='NaN'::float8 WHERE id=${fixture.resultAttemptId}::uuid`);
      if(fault==='repeat')await db.execute(querySql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,sim_job_id,started_at,lease_until,outcome)
        SELECT ${randomUUID()}::uuid,unit_id,'newer owner',execution_recipe_id,NULL,clock_timestamp(),clock_timestamp(),'failed' FROM progressive_cfd_attempts WHERE token=${fixture.token}::uuid`);
      if(fault==='receipt')await db.execute(querySql`DELETE FROM progressive_remote_evidence_receipts WHERE result_attempt_id=${fixture.resultAttemptId}::uuid`);
      if(fault==='classified')await db.insert(resultClassifications).values({resultAttemptId:fixture.resultAttemptId,airfoilId:fixture.airfoilId,simulationPresetRevisionId:revisionId,aoaDeg:6,regime:'rans',classifierVersion:'fixture-existing',state:'rejected',region:'attached',confidence:1,reasons:['existing']});
      if(fault==='role')process.env.AIRFOILFOAM_DEPLOYMENT_ROLE='remote-solver';
      const before=await unselectedMediaScientificState(fixture);
      expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
      expect(await unselectedMediaScientificState(fixture)).toEqual(before);
      expect(fixture.verify).not.toHaveBeenCalled();expect(fixture.render).not.toHaveBeenCalled();
    });

  it('refuses changed current ownership during archive reads while retaining exact nonaccepted classification',async()=>{
    const fixture=await createRetainedFailedFastFixture('source-race');
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    const original=fixture.extents.getMockImplementation()!;
    fixture.extents.mockImplementationOnce(async(...args)=>{
      await db.execute(querySql`UPDATE progressive_cfd_units SET state='leased',lease_token=${randomUUID()}::uuid,lease_owner='new owner',lease_until=clock_timestamp()+interval '1 hour' WHERE id=${fixture.unitId}::uuid`);
      return original(...args);
    });
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql})).toMatchObject({claimed:true,retrying:1,finalized:0});
    expect(fixture.render).not.toHaveBeenCalled();expect(await db.select().from(resultMedia).where(eq(resultMedia.resultAttemptId,fixture.resultAttemptId))).toHaveLength(0);
    const [cell]=await db.select().from(results).where(eq(results.id,fixture.resultId));expect(cell.currentResultAttemptId).toBeNull();
  });

  it("refuses a missing full archive before classification, queue or engine reads",async()=>{
    const fixture=await createRetainedFailedFastFixture('missing-archive',true,'no-archive');
    const before=await unselectedMediaScientificState(fixture);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
    expect(await unselectedMediaScientificState(fixture)).toEqual(before);
    expect(fixture.verify).not.toHaveBeenCalled();expect(fixture.render).not.toHaveBeenCalled();
  });

  it('skips known fit owners without a claim and preserves a later fitting owner after admission',async()=>{
    const fixture=await createRetainedFailedFastFixture('fit-owner');
    const prediction=await ownRetainedFailedFit(fixture);
    const [before]=await db.execute(querySql`SELECT to_jsonb(fit) AS value FROM progressive_polar_fit_work fit WHERE prediction_id=${prediction}`);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
    expect(await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,fixture.resultId))).toHaveLength(0);
    const [skipped]=await db.execute(querySql`SELECT to_jsonb(fit) AS value FROM progressive_polar_fit_work fit WHERE prediction_id=${prediction}`);
    expect(skipped).toEqual(before);
    await releaseRetainedFailedFit(prediction);
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    await db.execute(querySql`UPDATE progressive_polar_fit_work SET state='leased',lease_token=${randomUUID()}::uuid,
      lease_owner='later fitting owner',lease_until=clock_timestamp()+interval '1 hour' WHERE prediction_id=${prediction}`);
    const [competing]=await db.execute(querySql`SELECT to_jsonb(fit) AS value FROM progressive_polar_fit_work fit WHERE prediction_id=${prediction}`);
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql})).toMatchObject({claimed:true,retrying:1,finalized:0});
    const [after]=await db.execute(querySql`SELECT to_jsonb(fit) AS value FROM progressive_polar_fit_work fit WHERE prediction_id=${prediction}`);
    expect(after).toEqual(competing);
    expect(await db.select().from(resultClassifications).where(eq(resultClassifications.resultAttemptId,fixture.resultAttemptId))).toHaveLength(0);
    expect(fixture.verify).not.toHaveBeenCalled();expect(fixture.render).not.toHaveBeenCalled();
  });

  it('advances past invalid and owned prefixes without losing a later candidate or a transient owner on restart',async()=>{
    const fixtures=[];
    for(let i=0;i<4;i++)fixtures.push(await createRetainedFailedFastFixture('fair-'+i));
    fixtures.sort((a,b)=>a.resultAttemptId<b.resultAttemptId?-1:1);
    const [invalid,owned,first,later]=fixtures;
    const [job]=await db.select().from(simJobs).where(eq(simJobs.id,invalid.jobId));
    const request=job.requestPayload as {engineRequest:Record<string,unknown>};
    await db.update(simJobs).set({requestPayload:{...request,engineRequest:{...request.engineRequest,aoa:{angles:[6,7]}}}})
      .where(eq(simJobs.id,invalid.jobId));
    const prediction=await ownRetainedFailedFit(owned);
    const cursor:RetainedFailedFastMediaCursor={};
    expect(await discoverRetainedFailedFastMedia(db,{limit:1,cursor})).toBe(1);
    expect(cursor.afterAttemptId).toBe(first.resultAttemptId);
    expect(await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,first.resultId))).toHaveLength(1);
    expect(await discoverRetainedFailedFastMedia(db,{limit:1,cursor})).toBe(1);
    expect(cursor.afterAttemptId).toBe(later.resultAttemptId);
    expect(await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,later.resultId))).toHaveLength(1);
    expect(await db.select().from(resultMediaRepairs).where(inArray(resultMediaRepairs.resultId,[invalid.resultId,owned.resultId]))).toHaveLength(0);
    for(let i=0;i<3&&cursor.afterAttemptId;i++)expect(await discoverRetainedFailedFastMedia(db,{limit:1,cursor})).toBe(0);
    expect(cursor.afterAttemptId).toBeUndefined();
    await releaseRetainedFailedFit(prediction);
    // A restarted service has no scan position. The skipped source is still
    // durable and can be admitted without resetting any failed queue owner.
    expect(await discoverRetainedFailedFastMedia(db,{limit:1,cursor:{}})).toBe(1);
    const [repair]=await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,owned.resultId));
    expect(repair).toMatchObject({state:'pending',attemptCount:0});
    for(const fixture of fixtures){expect(fixture.verify).not.toHaveBeenCalled();expect(fixture.render).not.toHaveBeenCalled();}
  });

  it('keeps scan progress and sources available after real discovery lock contention',async()=>{
    const fixture=await createRetainedFailedFastFixture('discovery-contention');
    const cursor:RetainedFailedFastMediaCursor={};
    let locked!:()=>void,release!:()=>void;
    const ready=new Promise<void>(resolve=>{locked=resolve;});
    const waiting=new Promise<void>(resolve=>{release=resolve;});
    const blocker=db.transaction(async tx=>{
      await tx.execute(querySql`SELECT id FROM sync_api_settings WHERE id=1 FOR UPDATE`);
      locked();await waiting;
    });
    onTestFinished(async()=>{release();await blocker;});
    try {
      await Promise.race([ready,blocker]);
      await expect(discoverRetainedFailedFastMedia(db,{limit:1,cursor})).rejects.toBeDefined();
      expect(cursor.afterAttemptId).toBeUndefined();
      expect(await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,fixture.resultId))).toHaveLength(0);
    } finally {release();await blocker;}
    expect(await discoverRetainedFailedFastMedia(db,{limit:1,cursor})).toBe(1);
    const [repair]=await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,fixture.resultId));
    expect(repair).toMatchObject({state:'pending',attemptCount:0});
    expect(fixture.verify).not.toHaveBeenCalled();expect(fixture.render).not.toHaveBeenCalled();
  });

  it('caps background admission and refuses invalid budgets before database work',async()=>{
    const fixtures=[];for(const n of [0,1,2])fixtures.push(await createRetainedFailedFastFixture('cap-'+n));
    const [before]=await db.execute(querySql`SELECT count(*)::int AS n FROM result_media_repairs WHERE evidence_signature LIKE ${RETAINED_FAILED_FAST_MEDIA_PREFIX+'%'}`);
    expect(await discoverRetainedFailedFastMedia(db,{limit:2})).toBe(2);
    const [after]=await db.execute(querySql`SELECT count(*)::int AS n FROM result_media_repairs WHERE evidence_signature LIKE ${RETAINED_FAILED_FAST_MEDIA_PREFIX+'%'}`);
    expect(Number(after.n)-Number(before.n)).toBe(2);
    for(const limit of [0,9,1.5,NaN])await expect(discoverRetainedFailedFastMedia(db,{limit})).rejects.toThrow('1..8 bounded scope');
    for(const fixture of fixtures){expect(fixture.verify).not.toHaveBeenCalled();expect(fixture.render).not.toHaveBeenCalled();}
  });

  it("retains bounded durable failures without reprobe after the original three attempts",async()=>{
    const fixture=await createRetainedFailedFastFixture('bounded-failure');
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(1);
    fixture.verify.mockResolvedValue(null as unknown as VerifyRemoteEvidenceManifestResponse);
    for(let i=1;i<=3;i++) {
      await db.update(resultMediaRepairs).set({nextAttemptAt:new Date(0)}).where(eq(resultMediaRepairs.resultId,fixture.resultId));
      const outcome=await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql});
      expect(outcome).toMatchObject({claimed:true,retrying:i<3?1:0,blocked:i===3?1:0});
    }
    const [row]=await db.select().from(resultMediaRepairs).where(eq(resultMediaRepairs.resultId,fixture.resultId));
    expect(row).toMatchObject({state:'blocked',attemptCount:3,maxAttempts:3,claimToken:null});
    expect(await discoverRetainedFailedFastMedia(db,{resultAttemptId:fixture.resultAttemptId})).toBe(0);
    expect(await repairNextResultMediaClaim(db,fixture.engine,{resultId:fixture.resultId,retainedFailedFastSql:sql})).toMatchObject({claimed:false});
    expect(fixture.verify).toHaveBeenCalledTimes(3);expect(fixture.render).not.toHaveBeenCalled();
    const [cell]=await db.select().from(results).where(eq(results.id,fixture.resultId));expect(cell.currentResultAttemptId).toBeNull();
    expect(await db.select().from(simUransVerifyQueue).where(eq(simUransVerifyQueue.latestResultAttemptId,fixture.resultAttemptId))).toHaveLength(0);
  });
});
