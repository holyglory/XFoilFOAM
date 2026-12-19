import { URANS_BUDGET_STOP_MARKER } from "@aerodb/core";
import {
  airfoils,
  boundaryProfiles,
  categories,
  createClient,
  type DB,
  fieldRenderCache,
  flowConditions,
  materializeCampaignLaunch,
  mediums,
  meshProfiles,
  outputProfiles,
  referenceGeometryProfiles,
  remoteAssetReferences,
  RESULT_MEDIA_LOCAL_BYTES_UNAVAILABLE_MARKER,
  resultClassifications,
  resultAttempts,
  resultMedia,
  resultMediaBlobs,
  resultMediaStorageBindings,
  resultMediaStorageUploads,
  results,
  simCampaignConditions,
  simJobs,
  simPrecalcObligationAttempts,
  simPrecalcObligations,
  simulationPresetRevisions,
  simulationPresets,
  simUransRequests,
  solverEvidenceArtifacts,
  solverProfiles,
  syncRemoteResultDeliveries,
  syncSweepPromises,
  sweepDefinitions,
} from "@aerodb/db";
import { cleanupCampaignFixtures } from "@aerodb/db/test-cleanup";
import { EngineError, type EngineClient } from "@aerodb/engine-client";
import { and, eq, inArray, like, sql as dsql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { createHash } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import {
  auditResultMediaStorageSourcePass,
  bindResultMediaObject,
  discoverResultMediaStorageUploads,
  enqueueResultMediaStorageUpload,
  ensureResultMediaObject,
  processResultMediaStorageUploads,
  processResultMediaLocalReclaims,
  type ResultMediaObjectStore,
} from "../src/media-object-store";
import { runOrphanSweep as realOrphanSweep, stripTerminalJobs as realStripTerminal, type RetentionTickOptions } from "../src/retention";
import { DISK_PRESSURE_CANCELLATION_MARKER } from "../src/disk-admission";

const { db, sql } = createClient({ max: 2 });
const PREFIX = `sw-retention-${process.pid}-${Date.now().toString(36)}`;
const CHORD = 0.337;
const SPEED = 22;
const NU = 1.789e-5 / 1.225;
const OLD = new Date("2026-07-10T00:00:00.000Z");
const NOW = new Date("2026-07-10T02:00:00.000Z");

let campaignId = "";
let airfoilId = "";
let categoryId = "";
let mediumId = "";
let revisionId = "";
let solverImplementationId = "";
let bcId = "";
const profileIds = { boundary: "", mesh: "", solver: "", output: "" };
let nextAoa = 1000;

interface StripCall {
  jobId: string;
  keepCaseState: boolean | undefined;
}

// Shared test DB: other suites' terminal sim_jobs are legitimate reaper
// candidates (correct prod behavior), so observations must be scoped to this
// file's fixture jobs; foreign OLD leftovers are pre-stamped in beforeAll and
// fresh concurrent rows are excluded by the 30-min age gate.
const THIRTY_MIN = 30 * 60 * 1000;
function own<T extends { jobId: string } | string>(calls: T[]): T[] {
  return calls.filter((c) =>
    (typeof c === "string" ? c : c.jobId).startsWith(PREFIX),
  );
}

function fakeEngine(
  opts: {
    strip?: (
      jobId: string,
      keepCaseState: boolean | undefined,
    ) => Promise<{
      bytes_freed: number;
      files_removed: number;
      kept_case_state: boolean;
    }>;
    maintenanceJobs?: {
      items: { job_id: string; mtime_epoch: number; bytes: number | null }[];
    };
    disk?: { total_bytes: number; free_bytes: number; used_pct: number };
    deleteBytes?: Record<string, number>;
  } = {},
): EngineClient & { stripCalls: StripCall[]; deleteCalls: string[] } {
  const stripCalls: StripCall[] = [];
  const deleteCalls: string[] = [];
  return {
    stripCalls,
    deleteCalls,
    stripJob: async (
      jobId: string,
      request: { keep_case_state?: boolean } = {},
    ) => {
      stripCalls.push({ jobId, keepCaseState: request.keep_case_state });
      if (opts.strip) return opts.strip(jobId, request.keep_case_state);
      return {
        bytes_freed: request.keep_case_state ? 1024 : 2048,
        files_removed: request.keep_case_state ? 1 : 2,
        kept_case_state: Boolean(request.keep_case_state),
      };
    },
    maintenanceDisk: async () =>
      opts.disk ?? { total_bytes: 1000, free_bytes: 250, used_pct: 75 },
    maintenanceJobs: async () => opts.maintenanceJobs ?? { items: [] },
    deleteJob: async (jobId: string) => {
      deleteCalls.push(jobId);
      return { bytes_freed: opts.deleteBytes?.[jobId] ?? 4096 };
    },
  } as unknown as EngineClient & {
    stripCalls: StripCall[];
    deleteCalls: string[];
  };
}

// Selector and legacy policy tests use their existing engine fixture. The
// normal-entry integration test exercises the actual installed filesystem peer.
function testFiles(engine: EngineClient) {
  return {
    strip: async (job: string, keep: boolean) => {
      const result = await engine.stripJob(job, {keep_case_state:keep});
      return {...result, job_id:job};
    },
    discard: async (job: string) => {
      const result = await engine.deleteJob(job);
      return {state:"removed" as const, allocatedBytes:result.bytes_freed,files:0};
    },
  };
}
function stripTerminalJobs(connection: DB, engine: EngineClient, options: RetentionTickOptions) {
  return realStripTerminal(connection,engine,{...options,fileMaintenance:testFiles(engine)});
}
function runOrphanSweep(connection: DB, engine: EngineClient, options: RetentionTickOptions) {
  return realOrphanSweep(connection,engine,{...options,fileMaintenance:testFiles(engine)});
}

function aoa(): number {
  nextAoa += 1;
  return nextAoa;
}

async function insertTerminalJob(
  engineJobId: string,
  patch: Partial<typeof simJobs.$inferInsert> = {},
) {
  const [job] = await db
    .insert(simJobs)
    .values({
      airfoilId,
      bcIds: [bcId],
      simulationPresetRevisionId: revisionId,
      referenceChordM: CHORD,
      wave: 2,
      status: "done",
      engineJobId,
      totalCases: 1,
      completedCases: 1,
      ingestedAt: OLD,
      finishedAt: OLD,
      ...patch,
    })
    .returning();
  return job;
}

async function insertClassifiedResult(
  job: typeof simJobs.$inferSelect,
  opts: {
    state: "accepted" | "needs_urans" | "superseded_by_urans" | "rejected";
    fidelity?: string;
    qualityWarnings?: string[];
    engineCaseSlug?: string | null;
    regime?: "rans" | "urans";
  },
) {
  const pointAoa = aoa();
  const regime = opts.regime ?? "urans";
  const fidelity = opts.fidelity ?? "urans_precalc";
  const methodKey = regime === "rans" ? "openfoam.rans" : "openfoam.urans";
  const engineCaseSlug = opts.engineCaseSlug ?? `aoa_${pointAoa}`;
  const [row] = await db
    .insert(results)
    .values({
      airfoilId,
      bcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg: pointAoa,
      status: "done",
      source: "solved",
      regime,
      fidelity,
      reynolds: Math.round((SPEED * CHORD) / NU),
      speed: SPEED,
      chord: CHORD,
      cl: 0.7,
      cd: 0.06,
      cm: -0.04,
      unsteady: regime === "urans",
      converged: true,
      simJobId: job.id,
      engineJobId: job.engineJobId,
      engineCaseSlug,
      methodKey,
      solverImplementationId,
      qualityWarnings: opts.qualityWarnings,
      solvedAt: OLD,
    })
    .returning();
  const [attempt] = await db
    .insert(resultAttempts)
    .values({
      resultId: row.id,
      airfoilId,
      bcId,
      simulationPresetRevisionId: revisionId,
      aoaDeg: pointAoa,
      simJobId: job.id,
      engineJobId: job.engineJobId,
      engineCaseSlug,
      methodKey,
      solverImplementationId,
      status: "done",
      source: "solved",
      regime,
      validForPolar: opts.state === "accepted",
      cl: row.cl,
      cd: row.cd,
      cm: row.cm,
      clCd: row.clCd,
      converged: true,
      unsteady: regime === "urans",
      qualityWarnings: opts.qualityWarnings,
      evidencePayload: { fidelity },
      solvedAt: OLD,
    })
    .returning({ id: resultAttempts.id });
  await db
    .update(results)
    .set({ currentResultAttemptId: attempt.id })
    .where(eq(results.id, row.id));
  const classification = {
    airfoilId,
    simulationPresetRevisionId: revisionId,
    aoaDeg: pointAoa,
    regime,
    classifierVersion: "retention-test",
    state: opts.state,
    region: "post_stall" as const,
    confidence: 0.9,
    reasons: opts.state === "rejected" ? ["insufficient-periods"] : [],
  };
  await db.insert(resultClassifications).values([
    { ...classification, resultId: row.id },
    { ...classification, resultAttemptId: attempt.id },
  ]);
  await db.insert(solverEvidenceArtifacts).values({
    resultId: row.id,
    resultAttemptId: attempt.id,
    airfoilId,
    simJobId: job.id,
    engineJobId: job.engineJobId,
    engineCaseSlug,
    methodKey,
    solverImplementationId,
    aoaDeg: pointAoa,
    kind: "manifest",
    storageKey: `${PREFIX}/${attempt.id}/manifest.json`,
    mimeType: "application/json",
    sha256: "b".repeat(64),
    byteSize: 1,
  });
  return row;
}

async function readJob(id: string) {
  const [row] = await db
    .select()
    .from(simJobs)
    .where(eq(simJobs.id, id))
    .limit(1);
  if (!row) throw new Error(`missing job ${id}`);
  return row;
}

beforeAll(async () => {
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
  const [airfoil] = await db
    .insert(airfoils)
    .values({
      slug: `${PREFIX}-foil`,
      name: `${PREFIX} foil`,
      categoryId: cat.id,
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
  airfoilId = airfoil.id;
  const [medium] = await db
    .insert(mediums)
    .values({
      slug: `${PREFIX}-air`,
      name: `${PREFIX} air`,
      phase: "gas",
      density: 1.225,
      viscosityModel: "constant",
      constantDynamicViscosity: 1.789e-5,
      dynamicViscosity: 1.789e-5,
      kinematicViscosity: NU,
      speedOfSound: 340.3,
    })
    .returning();
  mediumId = medium.id;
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
  const [output] = await db
    .insert(outputProfiles)
    .values({ slug: `${PREFIX}-output`, name: `${PREFIX} output` })
    .returning();
  profileIds.boundary = boundary.id;
  profileIds.mesh = mesh.id;
  profileIds.solver = solver.id;
  profileIds.output = output.id;

  const launch = await materializeCampaignLaunch(db, {
    name: `${PREFIX} campaign`,
    priority: 6,
    idempotencyKey: `${PREFIX}-idem`,
    airfoilIds: [airfoilId],
    plan: {
      mediumId,
      ambients: [[288.15, 101325]],
      speedsMps: [SPEED],
      chordsM: [CHORD],
      spanM: 1,
      areaMode: "derived",
      excludedConditions: [],
      baseSweep: {
        fromDeg: null,
        toDeg: null,
        stepDeg: null,
        listDeg: [0, 1, 2],
      },
      objectives: {
        ldMax: { enabled: false, toleranceDeg: 0.1, maxRounds: 4 },
        clZero: { enabled: false, toleranceDeg: 0.05, maxRounds: 4 },
      },
      numerics: {
        boundaryProfileId: profileIds.boundary,
        meshProfileId: profileIds.mesh,
        solverProfileId: profileIds.solver,
        outputProfileId: profileIds.output,
      },
    },
  });
  campaignId = launch.campaign.id;
  const [condition] = await db
    .select()
    .from(simCampaignConditions)
    .where(eq(simCampaignConditions.campaignId, campaignId))
    .limit(1);
  revisionId = condition.simulationPresetRevisionId;
  const [revision] = await db
    .select({
      solverImplementationId: simulationPresetRevisions.solverImplementationId,
    })
    .from(simulationPresetRevisions)
    .where(eq(simulationPresetRevisions.id, revisionId))
    .limit(1);
  if (!revision?.solverImplementationId) {
    throw new Error("retention fixture requires a solver implementation");
  }
  solverImplementationId = revision.solverImplementationId;
  const [preset] = await db
    .select({
      legacyBoundaryConditionId: simulationPresets.legacyBoundaryConditionId,
    })
    .from(simulationPresets)
    .where(eq(simulationPresets.id, condition.presetId))
    .limit(1);
  bcId = preset!.legacyBoundaryConditionId!;
  // Pre-stamp foreign leftover candidates so LIMIT never fills with rows
  // other suites abandoned (their strip stamps are benign metadata).
  await db.execute(dsql`
    UPDATE sim_jobs SET stripped_at = now()
    WHERE stripped_at IS NULL AND status IN ('done', 'failed', 'cancelled')
      AND engine_job_id IS NOT NULL AND engine_job_id NOT LIKE ${PREFIX + "%"}
  `);
});

afterAll(async () => {
  if (revisionId)
    await db
      .delete(simUransRequests)
      .where(eq(simUransRequests.revisionId, revisionId));
  await cleanupCampaignFixtures(db, {
    campaignIds: [campaignId],
    presetSlugPrefix: `campaign-${PREFIX.toLowerCase()}`,
  });
  const campaignFlowIds = await db
    .select({ id: flowConditions.id })
    .from(flowConditions)
    .where(like(flowConditions.slug, `${PREFIX}%`));
  if (campaignFlowIds.length)
    await db.delete(flowConditions).where(
      inArray(
        flowConditions.id,
        campaignFlowIds.map((r) => r.id),
      ),
    );
  const campaignGeoIds = await db
    .select({ id: referenceGeometryProfiles.id })
    .from(referenceGeometryProfiles)
    .where(like(referenceGeometryProfiles.slug, `${PREFIX}%`));
  if (campaignGeoIds.length)
    await db.delete(referenceGeometryProfiles).where(
      inArray(
        referenceGeometryProfiles.id,
        campaignGeoIds.map((r) => r.id),
      ),
    );
  await db
    .delete(sweepDefinitions)
    .where(like(sweepDefinitions.slug, `campaign-${PREFIX.toLowerCase()}%`));
  if (profileIds.boundary)
    await db
      .delete(boundaryProfiles)
      .where(eq(boundaryProfiles.id, profileIds.boundary));
  if (profileIds.mesh)
    await db.delete(meshProfiles).where(eq(meshProfiles.id, profileIds.mesh));
  if (profileIds.solver)
    await db
      .delete(solverProfiles)
      .where(eq(solverProfiles.id, profileIds.solver));
  if (profileIds.output)
    await db
      .delete(outputProfiles)
      .where(eq(outputProfiles.id, profileIds.output));
  if (mediumId) await db.delete(mediums).where(eq(mediums.id, mediumId));
  if (airfoilId) await db.delete(airfoils).where(eq(airfoils.id, airfoilId));
  if (categoryId)
    await db.delete(categories).where(eq(categories.id, categoryId));
  await sql.end();
});

describe("retention schema", () => {
  it("uses the direct terminal index while preserving progressive ownership exclusion", async () => {
    const ownedIds: string[] = [];
    try {
      const direct = await insertTerminalJob(`${PREFIX}-indexed-direct`);
      ownedIds.push(direct.id);
      const progressive = await insertTerminalJob(`${PREFIX}-indexed-progressive`, {
        requestPayload: { remoteProgressiveExecution: { fixture: true } },
      });
      ownedIds.push(progressive.id);
      let selection: Parameters<DB["execute"]>[0] | undefined;
      const inspect = {
        execute: async (query: Parameters<DB["execute"]>[0]) => {
          selection = query;
          return [];
        },
        transaction: async (callback: (transaction: unknown) => unknown) =>
          callback(inspect),
      } as unknown as DB;
      await stripTerminalJobs(inspect, fakeEngine(), { now: NOW, stripMinAgeMs: THIRTY_MIN, stripMaxPerTick: 500 });
      expect(selection).toBeDefined();
      const restore = new Error("Restore direct retention planner flags");
      await expect(db.transaction(async transaction => {
        await transaction.execute(dsql`SET LOCAL enable_seqscan=off`);
        const plan = await transaction.execute(dsql`EXPLAIN(FORMAT JSON) ${selection!}`);
        expect(JSON.stringify(plan)).toContain("sim_jobs_direct_terminal_retention_idx");
        const selected = await transaction.execute(selection!);
        expect(selected.some(row => row.id===direct.id)).toBe(true);
        expect(selected.some(row => row.id===progressive.id)).toBe(false);
        throw restore;
      })).rejects.toBe(restore);
    } finally {
      if(ownedIds.length) await db.delete(simJobs).where(inArray(simJobs.id,ownedIds));
    }
  });

  it("pins migration 0039 sim_jobs strip columns", async () => {
    await db.transaction(async (transaction) => {
      // Other retention fixtures may expose the same columns in their own schemas.
      const unrelatedSchema = dsql.identifier(`${PREFIX}-schema-shadow`);
      await transaction.execute(dsql`CREATE SCHEMA ${unrelatedSchema}`);
      await transaction.execute(dsql`CREATE TABLE ${unrelatedSchema}.sim_jobs (
        stripped_at timestamptz, strip_report jsonb
      )`);
      const cols = (await transaction.execute(dsql`
        SELECT attname AS column_name FROM pg_catalog.pg_attribute
        WHERE attrelid = 'sim_jobs'::regclass AND attnum > 0 AND NOT attisdropped
          AND attname IN ('stripped_at', 'strip_report')
      `)) as unknown as { column_name: string }[];
      expect(cols.map((c) => c.column_name).sort()).toEqual([
        "strip_report",
        "stripped_at",
      ]);
      // Assertion failures roll back the schema creation with the transaction.
      await transaction.execute(dsql`DROP SCHEMA ${unrelatedSchema} CASCADE`);
    });
  });

  it("binds exact media before reclaiming its local bytes", async () => {
    const job = await insertTerminalJob(`${PREFIX}-media-object-reclaim`);
    const result = await insertClassifiedResult(job, {
      state: "accepted",
      fidelity: "urans_precalc",
    });
    const [selected] = await db
      .select({ id: results.currentResultAttemptId })
      .from(results)
      .where(eq(results.id, result.id))
      .limit(1);
    if (!selected?.id) throw new Error("media fixture has no selected attempt");

    const mediaRoot = mkdtempSync(join(tmpdir(), "xff-media-reclaim-"));
    const storageKey = `jobs/${job.engineJobId}/cases/case/evidence/scaled_media/pressure.png`;
    const path = join(mediaRoot, storageKey);
    const bytes = Buffer.from(`${PREFIX}-immutable-media`);
    const sha256 = createHash("sha256").update(bytes).digest("hex");
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, bytes);
    const blobIds: string[] = [];
    try {
      const [media] = await db
        .insert(resultMedia)
        .values({
          resultId: result.id,
          resultAttemptId: selected.id,
          kind: "image",
          field: "pressure",
          role: "instantaneous",
          storageKey,
          mimeType: "image/png",
          sha256,
          byteSize: bytes.byteLength,
        })
        .returning({ id: resultMedia.id });
      await enqueueResultMediaStorageUpload(db, media.id);
      await bindResultMediaObject(
        db,
        {
          resultMediaId: media.id,
          localStorageKey: storageKey,
          localPath: path,
          mimeType: "image/png",
          sha256,
          byteSize: bytes.byteLength,
        },
        {
          backend: "gcs",
          bucket: "retention-test-bucket",
          objectKey: `solver-media/v1/sha256/${sha256.slice(0, 2)}/${sha256}`,
          generation: "123456789",
          mimeType: "image/png",
          sha256,
          byteSize: bytes.byteLength,
          crc32c: "AAAAAA==",
          verifiedAt: NOW,
        },
      );
      const [binding] = await db
        .select({
          state: resultMediaStorageBindings.state,
          blobId: resultMediaStorageBindings.blobId,
        })
        .from(resultMediaStorageBindings)
        .where(eq(resultMediaStorageBindings.resultMediaId, media.id))
        .limit(1);
      blobIds.push(binding.blobId);
      expect(binding.state).toBe("pending");
      const [upload] = await db
        .select({ state: resultMediaStorageUploads.state })
        .from(resultMediaStorageUploads)
        .where(eq(resultMediaStorageUploads.resultMediaId, media.id))
        .limit(1);
      expect(upload.state).toBe("bound");

      expect(
        await processResultMediaLocalReclaims(db, {
          limit: 10,
          concurrency: 2,
          mediaRoot,
        }),
      ).toBe(1);
      expect(existsSync(path)).toBe(false);
      const [reclaimed] = await db
        .select({ state: resultMediaStorageBindings.state })
        .from(resultMediaStorageBindings)
        .where(eq(resultMediaStorageBindings.resultMediaId, media.id))
        .limit(1);
      expect(reclaimed.state).toBe("reclaimed");
      await expect(
        ensureResultMediaObject(db, {} as ResultMediaObjectStore, {
          resultMediaId: media.id,
          localStorageKey: storageKey,
          localPath: path,
          mimeType: "image/png",
          sha256,
          byteSize: bytes.byteLength,
        }),
      ).resolves.toBeUndefined();

      const replacementKey = `jobs/${job.engineJobId}/cases/case/evidence/scaled_media/pressure-v2.png`;
      const replacementPath = join(mediaRoot, replacementKey);
      const replacementBytes = Buffer.from(`${PREFIX}-replacement-media`);
      const replacementSha256 = createHash("sha256")
        .update(replacementBytes)
        .digest("hex");
      mkdirSync(dirname(replacementPath), { recursive: true });
      writeFileSync(replacementPath, replacementBytes);
      await db
        .update(resultMedia)
        .set({
          storageKey: replacementKey,
          sha256: replacementSha256,
          byteSize: replacementBytes.byteLength,
        })
        .where(eq(resultMedia.id, media.id));
      await bindResultMediaObject(
        db,
        {
          resultMediaId: media.id,
          localStorageKey: replacementKey,
          localPath: replacementPath,
          mimeType: "image/png",
          sha256: replacementSha256,
          byteSize: replacementBytes.byteLength,
        },
        {
          backend: "gcs",
          bucket: "retention-test-bucket",
          objectKey: `solver-media/v1/sha256/${replacementSha256.slice(0, 2)}/${replacementSha256}`,
          generation: "123456790",
          mimeType: "image/png",
          sha256: replacementSha256,
          byteSize: replacementBytes.byteLength,
          crc32c: "AAAAAA==",
          verifiedAt: NOW,
        },
      );
      const [replacementBinding] = await db
        .select({
          state: resultMediaStorageBindings.state,
          blobId: resultMediaStorageBindings.blobId,
          localStorageKey: resultMediaStorageBindings.localStorageKey,
        })
        .from(resultMediaStorageBindings)
        .where(eq(resultMediaStorageBindings.resultMediaId, media.id))
        .limit(1);
      blobIds.push(replacementBinding.blobId);
      expect(replacementBinding).toMatchObject({
        state: "pending",
        localStorageKey: replacementKey,
      });
      expect(
        await processResultMediaLocalReclaims(db, {
          limit: 10,
          concurrency: 2,
          mediaRoot,
        }),
      ).toBe(1);
      expect(existsSync(replacementPath)).toBe(false);
    } finally {
      await db.delete(results).where(eq(results.id, result.id));
      await db.delete(simJobs).where(eq(simJobs.id, job.id));
      if (blobIds.length)
        await db
          .delete(resultMediaBlobs)
          .where(inArray(resultMediaBlobs.id, blobIds));
      rmSync(mediaRoot, { recursive: true, force: true });
    }
  });

  it("MUST-CATCH: moves an absent legacy source out of the hot upload loop", async () => {
    const job = await insertTerminalJob(`${PREFIX}-missing-media-upload`);
    const result = await insertClassifiedResult(job, {
      state: "accepted",
      fidelity: "urans_precalc",
    });
    const [selected] = await db
      .select({ id: results.currentResultAttemptId })
      .from(results)
      .where(eq(results.id, result.id))
      .limit(1);
    if (!selected?.id) throw new Error("missing upload fixture has no attempt");
    const mediaRoot = mkdtempSync(join(tmpdir(), "xff-media-source-audit-"));
    const [missingMedia] = await db
      .insert(resultMedia)
      .values({
        resultId: result.id,
        resultAttemptId: selected.id,
        kind: "image",
        field: "pressure",
        role: "instantaneous",
        storageKey: `jobs/${job.engineJobId}/missing/pressure.png`,
        mimeType: "image/png",
        sha256: createHash("sha256").update("missing-media").digest("hex"),
        byteSize: 13,
      })
      .returning({ id: resultMedia.id });
    const presentBytes = Buffer.from("present-media");
    const presentStorageKey = `jobs/${job.engineJobId}/present/velocity.png`;
    const presentPath = join(mediaRoot, presentStorageKey);
    mkdirSync(dirname(presentPath), { recursive: true });
    writeFileSync(presentPath, presentBytes);
    const [presentMedia] = await db
      .insert(resultMedia)
      .values({
        resultId: result.id,
        resultAttemptId: selected.id,
        kind: "image",
        field: "velocity_magnitude",
        role: "instantaneous",
        storageKey: presentStorageKey,
        mimeType: "image/png",
        sha256: createHash("sha256").update(presentBytes).digest("hex"),
        byteSize: presentBytes.byteLength,
      })
      .returning({ id: resultMedia.id });
    await enqueueResultMediaStorageUpload(db, missingMedia.id);
    await enqueueResultMediaStorageUpload(db, presentMedia.id);
    const auditNow = new Date();
    await db
      .update(resultMediaStorageUploads)
      .set({
        state: "retry_wait",
        attemptCount: 29,
        nextAttemptAt: new Date(auditNow.getTime() - 60_000),
        error: `ENOENT: no such file or directory, stat '${join(
          mediaRoot,
          `jobs/${job.engineJobId}/missing/pressure.png`,
        )}'`,
      })
      .where(eq(resultMediaStorageUploads.resultMediaId, missingMedia.id));
    const audit = await auditResultMediaStorageSourcePass(db, {
      resultMediaIds: [missingMedia.id, presentMedia.id],
      mediaRoot,
      now: auditNow,
      limit: 1,
      maxPages: 4,
    });
    expect(audit).toMatchObject({
      scanned: 2,
      missing: 1,
      complete: true,
    });
    const uploads = await db
      .select()
      .from(resultMediaStorageUploads)
      .where(
        inArray(resultMediaStorageUploads.resultMediaId, [
          missingMedia.id,
          presentMedia.id,
        ]),
      );
    const byId = new Map(
      uploads.map((upload) => [upload.resultMediaId, upload]),
    );
    expect(byId.get(missingMedia.id)).toMatchObject({
      state: "retry_wait",
      attemptCount: 29,
      error: RESULT_MEDIA_LOCAL_BYTES_UNAVAILABLE_MARKER,
    });
    expect(byId.get(missingMedia.id)!.nextAttemptAt!.getTime()).toBeGreaterThan(
      auditNow.getTime() + 5 * 60 * 60_000,
    );
    expect(byId.get(presentMedia.id)).toMatchObject({
      state: "pending",
      attemptCount: 0,
      error: null,
    });
    expect(
      await processResultMediaStorageUploads(db, {} as ResultMediaObjectStore, {
        resultMediaIds: [missingMedia.id],
        processLimit: 1,
      }),
    ).toBe(0);
    const [unchanged] = await db
      .select({ attemptCount: resultMediaStorageUploads.attemptCount })
      .from(resultMediaStorageUploads)
      .where(eq(resultMediaStorageUploads.resultMediaId, missingMedia.id));
    expect(unchanged.attemptCount).toBe(29);
    await db.delete(results).where(eq(results.id, result.id));
    await db.delete(simJobs).where(eq(simJobs.id, job.id));
    rmSync(mediaRoot, { recursive: true, force: true });
  });
});

describe("media upload discovery", () => {
  const sha256 = createHash("sha256").update("discovery-media").digest("hex");
  const mediaId = (index: number) =>
    `00000000-0000-4000-8000-${index.toString(16).padStart(12, "0")}`;

  function mediaRow(
    index: number,
    overrides: Partial<
      Pick<typeof resultMedia.$inferInsert, "sha256" | "byteSize" | "storageKey" | "createdAt">
    > = {},
  ) {
    return {
      id: mediaId(index),
      resultId: mediaId(999_999),
      kind: "image" as const,
      field: "pressure",
      role: "instantaneous" as const,
      storageKey: `jobs/${PREFIX}/discovery/${index}.png`,
      mimeType: "image/png",
      sha256,
      byteSize: 16,
      createdAt: OLD,
      ...overrides,
    };
  }

  async function withDiscoveryTables(check: (connection: DB) => Promise<void>) {
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      // Execute the real discovery SQL against production column types,
      // defaults, checks and unique indexes, without enqueueing shared rows.
      // LIKE intentionally omits foreign keys to the unrelated result graph.
      await connection.execute(dsql`SET LOCAL search_path = pg_temp, public`);
      for (const table of [
        "result_media",
        "result_media_blobs",
        "result_media_storage_bindings",
        "result_media_storage_uploads",
      ]) {
        await connection.execute(dsql`
          CREATE TEMP TABLE ${dsql.identifier(table)}
          (LIKE public.${dsql.identifier(table)} INCLUDING ALL) ON COMMIT DROP
        `);
      }
      await check(connection);
    });
  }

  it("matches legacy eligibility for mixed identities and preserves every existing storage row", async () => {
    await withDiscoveryTables(async (connection) => {
      const hashes = [
        { value: sha256, eligible: true },
        { value: "0123456789abcdef".repeat(4), eligible: true },
        { value: "A".repeat(64), eligible: false },
        { value: "aB".repeat(32), eligible: false },
        { value: "a".repeat(63), eligible: false },
        { value: "a".repeat(65), eligible: false },
        { value: "g".repeat(64), eligible: false },
        { value: "", eligible: false },
        { value: null, eligible: false },
      ];
      const paths = [
        { prefix: "jobs/", eligible: true },
        { prefix: "sync-imports/", eligible: true },
        // Discovery retains its existing prefix predicate; safe local-path
        // validation still belongs to the upload path, not this selector.
        { prefix: "jobs/../", eligible: true },
        { prefix: "job/", eligible: false },
        { prefix: "jobs-other/", eligible: false },
        { prefix: "sync-imports-other/", eligible: false },
        { prefix: "/jobs/", eligible: false },
        { prefix: "other/jobs/", eligible: false },
        { prefix: "JOBS/", eligible: false },
        { prefix: "", eligible: false },
      ];
      const mediaRows: ReturnType<typeof mediaRow>[] = [];
      const eligibleRows: ReturnType<typeof mediaRow>[] = [];
      for (const hash of hashes) {
        for (const path of paths) {
          for (const byteSize of [null, -1, 0, 1, 4096]) {
            const index = mediaRows.length + 1;
            const row = mediaRow(index, {
              sha256: hash.value,
              storageKey: `${path.prefix}${PREFIX}/${index}.png`,
              byteSize,
              createdAt: new Date(OLD.getTime() + (index % 3) * 1000),
            });
            mediaRows.push(row);
            if (hash.eligible && path.eligible && byteSize != null && byteSize > 0) {
              eligibleRows.push(row);
            }
          }
        }
      }
      await connection.insert(resultMedia).values(mediaRows);

      const uploadStates = ["pending", "retry_wait", "running", "bound"] as const;
      for (const [index, state] of uploadStates.entries()) {
        const media = mediaRow(5001 + index);
        await connection.insert(resultMedia).values(media);
        await connection.insert(resultMediaStorageUploads).values({
          resultMediaId: media.id,
          state,
          attemptCount: 11,
          nextAttemptAt: state === "retry_wait" ? NOW : null,
          claimToken: state === "running" ? mediaId(6000) : null,
          claimExpiresAt: state === "running" ? NOW : null,
          boundAt: state === "bound" ? NOW : null,
          error: "preserve existing upload state",
        });
      }
      const [blob] = await connection.insert(resultMediaBlobs).values({
        bucket: "discovery-test-bucket",
        objectKey: `solver-media/v1/sha256/${sha256}`,
        generation: "123456789",
        mimeType: "image/png",
        sha256,
        byteSize: 16,
        crc32c: "AAAAAA==",
        verifiedAt: NOW,
      }).returning();
      const bindingStates = ["pending", "retry_wait", "running", "reclaimed"] as const;
      for (const [index, state] of bindingStates.entries()) {
        const media = mediaRow(5010 + index);
        await connection.insert(resultMedia).values(media);
        // Each binding deliberately has no upload row: a binding alone must
        // exclude its media, regardless of local reclaim state.
        await connection.insert(resultMediaStorageBindings).values({
          resultMediaId: media.id,
          blobId: blob.id,
          localStorageKey: media.storageKey,
          state,
          attemptCount: 13,
          nextAttemptAt: state === "retry_wait" ? NOW : null,
          claimToken: state === "running" ? mediaId(6001) : null,
          claimExpiresAt: state === "running" ? NOW : null,
          reclaimedAt: state === "reclaimed" ? NOW : null,
          error: "preserve existing binding state",
        });
      }
      // Also cover a media row with both an upload and a binding.
      await connection.insert(resultMediaStorageBindings).values({
        resultMediaId: mediaId(5004),
        blobId: blob.id,
        localStorageKey: mediaRow(5004).storageKey,
      });
      const before = {
        media: await connection.select().from(resultMedia).orderBy(resultMedia.id),
        uploads: await connection.select().from(resultMediaStorageUploads)
          .orderBy(resultMediaStorageUploads.resultMediaId),
        bindings: await connection.select().from(resultMediaStorageBindings)
          .orderBy(resultMediaStorageBindings.resultMediaId),
        blobs: await connection.select().from(resultMediaBlobs).orderBy(resultMediaBlobs.id),
      };
      const expected = eligibleRows.sort((a, b) =>
        a.createdAt.getTime() - b.createdAt.getTime() || a.id.localeCompare(b.id),
      ).map((row) => row.id);
      const legacy = await connection.execute(dsql`
        SELECT media.id FROM result_media media
        LEFT JOIN result_media_storage_bindings binding ON binding.result_media_id = media.id
        LEFT JOIN result_media_storage_uploads upload ON upload.result_media_id = media.id
        WHERE binding.result_media_id IS NULL AND upload.result_media_id IS NULL
          AND media.sha256 ~ '^[0-9a-f]{64}$' AND media.byte_size > 0
          AND media.storage_key ~ '^(jobs|sync-imports)/'
        ORDER BY media."createdAt" ASC, media.id ASC
        LIMIT ${mediaRows.length}
      `);
      expect(legacy.map((row) => row.id)).toEqual(expected);
      let discoveryQuery: Parameters<DB["execute"]>[0] | undefined;
      const observedConnection = {
        execute: (query: Parameters<DB["execute"]>[0]) => {
          discoveryQuery = query;
          return connection.execute(query);
        },
      } as unknown as DB;
      await expect(discoverResultMediaStorageUploads(observedConnection, mediaRows.length))
        .resolves.toBe(expected.length);
      expect(discoveryQuery).toBeDefined();
      // EXPLAIN does not execute the insert. Pin the materialized boundary,
      // without requiring a hardware-dependent join plan or timing threshold.
      const plan = await connection.execute(dsql`EXPLAIN (FORMAT JSON) ${discoveryQuery!}`);
      expect(JSON.stringify(plan)).toContain('"CTE Name":"unseen"');
      const uploads = await connection.select().from(resultMediaStorageUploads)
        .orderBy(resultMediaStorageUploads.resultMediaId);
      const existingIds = new Set(before.uploads.map((row) => row.resultMediaId));
      expect(uploads.filter((row) => existingIds.has(row.resultMediaId))).toEqual(before.uploads);
      const added = uploads.filter((row) => !existingIds.has(row.resultMediaId));
      expect(added.map((row) => row.resultMediaId)).toEqual([...expected].sort());
      for (const upload of added) {
        expect(upload).toMatchObject({
          state: "pending", attemptCount: 0, nextAttemptAt: null,
          claimToken: null, claimExpiresAt: null, boundAt: null, error: null,
        });
      }
      await expect(discoverResultMediaStorageUploads(connection, mediaRows.length))
        .resolves.toBe(0);
      expect(await connection.select().from(resultMedia).orderBy(resultMedia.id)).toEqual(before.media);
      expect(await connection.select().from(resultMediaStorageBindings)
        .orderBy(resultMediaStorageBindings.resultMediaId)).toEqual(before.bindings);
      expect(await connection.select().from(resultMediaBlobs).orderBy(resultMediaBlobs.id))
        .toEqual(before.blobs);
    });
  });

  it("keeps stable oldest-first limits, duplicate-content identities and late old arrivals without skips", async () => {
    await withDiscoveryTables(async (connection) => {
      // All 70 rows share the same bytes, but each exact media ID needs work.
      // Reverse insertion order so neither heap order nor UUID order alone is enough.
      const media = Array.from({ length: 70 }, (_, index) =>
        mediaRow(index + 1, { createdAt: index < 35 ? NOW : OLD }),
      );
      const invalid = Array.from({ length: 4 }, (_, index) =>
        mediaRow(100 + index, {
          sha256: null,
          createdAt: new Date(OLD.getTime() - 60_000),
        }),
      );
      await connection.insert(resultMedia).values([...invalid, ...media].reverse());
      const expected = [...media.slice(35), ...media.slice(0, 35)].map((row) => row.id);
      const uploadedIds = async () => (await connection.select({
        id: resultMediaStorageUploads.resultMediaId,
      }).from(resultMediaStorageUploads).orderBy(resultMediaStorageUploads.resultMediaId))
        .map((row) => row.id);

      await expect(discoverResultMediaStorageUploads(connection, -5)).resolves.toBe(0);
      await expect(discoverResultMediaStorageUploads(connection, 0)).resolves.toBe(0);
      expect(await uploadedIds()).toEqual([]);
      await expect(discoverResultMediaStorageUploads(connection, 2.9)).resolves.toBe(2);
      expect(await uploadedIds()).toEqual(expected.slice(0, 2));

      const late = mediaRow(999, { createdAt: new Date(OLD.getTime() - 3_600_000) });
      await connection.insert(resultMedia).values(late);
      await expect(discoverResultMediaStorageUploads(connection, 1)).resolves.toBe(1);
      expect(await uploadedIds()).toEqual([...expected.slice(0, 2), late.id].sort());
      await expect(discoverResultMediaStorageUploads(connection)).resolves.toBe(64);
      expect(await uploadedIds()).toEqual([...expected.slice(0, 66), late.id].sort());
      await expect(discoverResultMediaStorageUploads(connection, 64)).resolves.toBe(4);
      expect(await uploadedIds()).toEqual([...expected, late.id].sort());
      await expect(discoverResultMediaStorageUploads(connection, 64)).resolves.toBe(0);

      // An old, previously ineligible row can become eligible after a pass too.
      await connection.update(resultMedia).set({ sha256 }).where(eq(resultMedia.id, invalid[0].id));
      await expect(discoverResultMediaStorageUploads(connection, 1)).resolves.toBe(1);
      expect(await uploadedIds()).toEqual([...expected, late.id, invalid[0].id].sort());
      await expect(discoverResultMediaStorageUploads(connection, 1)).resolves.toBe(0);
    });
  });

  it("ignores an insert conflict without resetting the competing upload or skipping the next candidate", async () => {
    await withDiscoveryTables(async (connection) => {
      const first = mediaRow(1);
      const second = mediaRow(2);
      await connection.insert(resultMedia).values([second, first]);
      // Insert a duplicate after selection, before insertion. This exercises the
      // overlapping enqueue conflict in real PostgreSQL without timing sleeps
      // or competing writes to another suite's shared fixtures.
      await connection.execute(dsql`
        CREATE OR REPLACE FUNCTION pg_temp.insert_competing_media_upload()
        RETURNS trigger LANGUAGE plpgsql AS $body$
        BEGIN
          IF pg_trigger_depth() = 1
            AND NEW.result_media_id = '00000000-0000-4000-8000-000000000001'::uuid THEN
            INSERT INTO pg_temp.result_media_storage_uploads
              (result_media_id, state, attempt_count, next_attempt_at, error)
            VALUES (NEW.result_media_id, 'retry_wait', 7,
              '2035-01-01T00:00:00Z'::timestamptz, 'competing upload');
          END IF;
          RETURN NEW;
        END;
        $body$
      `);
      await connection.execute(dsql`
        CREATE TRIGGER insert_competing_media_upload BEFORE INSERT
        ON result_media_storage_uploads FOR EACH ROW
        EXECUTE FUNCTION pg_temp.insert_competing_media_upload()
      `);
      await expect(discoverResultMediaStorageUploads(connection, 1)).resolves.toBe(0);
      const [competing] = await connection.select().from(resultMediaStorageUploads);
      expect(competing).toMatchObject({
        resultMediaId: first.id, state: "retry_wait", attemptCount: 7,
        nextAttemptAt: new Date("2035-01-01T00:00:00Z"), error: "competing upload",
      });
      await expect(discoverResultMediaStorageUploads(connection, 1)).resolves.toBe(1);
      await expect(discoverResultMediaStorageUploads(connection, 1)).resolves.toBe(0);
      const uploads = await connection.select().from(resultMediaStorageUploads)
        .orderBy(resultMediaStorageUploads.resultMediaId);
      expect(uploads).toHaveLength(2);
      expect(uploads[0]).toEqual(competing);
      expect(uploads[1]).toMatchObject({ resultMediaId: second.id, state: "pending", attemptCount: 0 });
    });
  });
});

describe("terminal strip reaper", () => {
  it("rechecks late engine, generated-media and remote path owners after selecting disposable terminal jobs", async () => {
    const [promise] = await db.insert(syncSweepPromises).values({ sourceInstanceId: `${PREFIX}-late-owner-upstream`,
      sourceInstanceName: "Late owner fixture", sourceBaseUrl: "https://hub.invalid/api/sync/v1", airfoilId,
      simulationPresetRevisionId: revisionId, aoaCount: 1, status: "cancelled", cancelledAt: OLD,
      expiresAt: OLD, lastHeartbeatAt: OLD, requestPayload: { fixture: PREFIX } }).returning();
    const sources = ["engine", "null-path", "different-path", "media", "render", "remote-local", "remote-cached"] as const;
    const jobs = await Promise.all(sources.map(source => insertTerminalJob(`${PREFIX}-late-${source}`, {
      requestPayload: { remoteSolver: true, syncPromiseId: promise.id },
    })));
    const owner = await insertTerminalJob(`${PREFIX}-late-reference-owner`);
    const result = await insertClassifiedResult(owner, { state: "accepted", fidelity: "urans_full" });
    const targets = new Map(jobs.map((job, i) => [job.id, { job, source: sources[i]! }]));
    const rechecked = new Set<string>();
    const inspect = {
      execute: db.execute.bind(db),
      transaction: async (callback: (transaction: DB) => Promise<unknown>) => db.transaction(async raw => {
        const transaction = raw as unknown as DB;
        let executions = 0, selectedId: string | undefined;
        const wrapped = new Proxy(transaction, { get(target, property) {
          if (property === "execute") return async (query: Parameters<DB["execute"]>[0]) => {
            // SET LOCAL, then the locked owner read, then protectedDirectory.
            // Introduce each reference only after the owner has been selected.
            const candidate = executions === 2 && selectedId ? targets.get(selectedId) : undefined;
            if (candidate) {
              const { job, source } = candidate, storageKey = `jobs/${job.engineJobId}/late-original.bin`;
              if (source === "engine" || source === "null-path" || source === "different-path") {
                await transaction.insert(solverEvidenceArtifacts).values({ airfoilId, resultId: result.id, simJobId: owner.id,
                  engineJobId: source === "engine" ? job.engineJobId : source === "different-path" ? owner.engineJobId : null,
                  kind: "manifest", storageKey: source === "engine" ? `sync-imports/${job.engineJobId}/original` : storageKey,
                  mimeType: "application/json", sha256: "c".repeat(64), byteSize: 1 });
              } else if (source === "media") {
                await transaction.insert(resultMedia).values({ resultId: result.id, kind: "image", role: "instantaneous",
                  field: "pressure", storageKey, mimeType: "image/png" });
              } else if (source === "render") {
                await transaction.insert(fieldRenderCache).values({ resultId: result.id, field: "pressure", paramsHash: job.id,
                  params: {}, storageKey, mimeType: "image/png", sha256: "d".repeat(64), byteSize: 1 });
              } else {
                await transaction.insert(remoteAssetReferences).values({ localKind: "result_media", resultId: result.id,
                  localStorageKey: source === "remote-local" ? storageKey : `sync-imports/${job.engineJobId}/remote`,
                  cachedStorageKey: source === "remote-cached" ? storageKey : null,
                  remoteDownloadUrl: "https://hub.invalid/immutable-original", mimeType: "image/png" });
              }
              rechecked.add(source);
            }
            const rows = await transaction.execute(query);
            if (executions++ === 1 && typeof rows[0]?.id === "string") selectedId = rows[0].id;
            return rows;
          };
          const value = Reflect.get(target, property);
          return typeof value === "function" ? value.bind(target) : value;
        } });
        return callback(wrapped);
      }),
    } as unknown as DB;
    const engine = fakeEngine();
    await stripTerminalJobs(inspect, engine, { now: NOW, stripMinAgeMs: THIRTY_MIN, stripMaxPerTick: 500 });
    expect([...rechecked].sort()).toEqual([...sources].sort());
    const keys = new Set(jobs.map(job => job.engineJobId));
    expect(engine.deleteCalls.filter(key => keys.has(key))).toEqual([]);
    expect(engine.stripCalls.filter(call => keys.has(call.jobId))).toEqual([]);
    for (const job of jobs) expect((await readJob(job.id)).strippedAt).toBeNull();
  });

  it("MUST-CATCH: waits for exact result media to bind before normal terminal stripping", async () => {
    const job = await insertTerminalJob(`${PREFIX}-unbound-media-strip`);
    const result = await insertClassifiedResult(job, {
      state: "accepted",
      fidelity: "urans_full",
    });
    const [selected] = await db
      .select({ id: results.currentResultAttemptId })
      .from(results)
      .where(eq(results.id, result.id))
      .limit(1);
    if (!selected?.id) throw new Error("strip media fixture has no attempt");
    const bytes = Buffer.from(`${PREFIX}-strip-media`);
    const sha256 = createHash("sha256").update(bytes).digest("hex");
    const storageKey = `jobs/${job.engineJobId}/cases/case/media.png`;
    const [media] = await db
      .insert(resultMedia)
      .values({
        resultId: result.id,
        resultAttemptId: selected.id,
        kind: "image",
        field: "pressure",
        role: "instantaneous",
        storageKey,
        mimeType: "image/png",
        sha256,
        byteSize: bytes.byteLength,
      })
      .returning({ id: resultMedia.id });
    const engine = fakeEngine();
    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
      requireDurableMediaBinding: true,
    });
    expect(own(engine.stripCalls)).toEqual([]);

    await bindResultMediaObject(
      db,
      {
        resultMediaId: media.id,
        localStorageKey: storageKey,
        localPath: "/not-read-by-binding",
        mimeType: "image/png",
        sha256,
        byteSize: bytes.byteLength,
      },
      {
        backend: "gcs",
        bucket: "retention-test-bucket",
        objectKey: `solver-media/v1/sha256/${sha256.slice(0, 2)}/${sha256}`,
        generation: "123456791",
        mimeType: "image/png",
        sha256,
        byteSize: bytes.byteLength,
        crc32c: "AAAAAA==",
        verifiedAt: NOW,
      },
    );
    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
      requireDurableMediaBinding: true,
    });
    expect(own(engine.stripCalls)).toEqual([
      { jobId: job.engineJobId!, keepCaseState: false },
    ]);
    const [binding] = await db
      .select({ blobId: resultMediaStorageBindings.blobId })
      .from(resultMediaStorageBindings)
      .where(eq(resultMediaStorageBindings.resultMediaId, media.id));
    await db.delete(results).where(eq(results.id, result.id));
    await db.delete(simJobs).where(eq(simJobs.id, job.id));
    if (binding?.blobId) {
      await db
        .delete(resultMediaBlobs)
        .where(eq(resultMediaBlobs.id, binding.blobId));
    }
  });

  it("strips terminal accepted jobs without keeping case state and persists the report", async () => {
    const job = await insertTerminalJob(`${PREFIX}-accepted-strip`);
    await insertClassifiedResult(job, {
      state: "accepted",
      fidelity: "urans_full",
    });
    const engine = fakeEngine();

    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });

    expect(own(engine.stripCalls)).toEqual([
      { jobId: `${PREFIX}-accepted-strip`, keepCaseState: false },
    ]);
    const after = await readJob(job.id);
    expect(after.strippedAt?.toISOString()).toBe(NOW.toISOString());
    expect(after.stripReport).toMatchObject({
      bytes_freed: 2048,
      files_removed: 2,
      kept_case_state: false,
    });
  });

  it("keeps remote-solver source bytes until acknowledgement, then deletes the whole disposable job directory", async () => {
    const [promise] = await db
      .insert(syncSweepPromises)
      .values({
        sourceInstanceId: `${PREFIX}-upstream`,
        sourceInstanceName: `${PREFIX} upstream`,
        sourceBaseUrl: "https://hub.invalid/api/sync/v1",
        airfoilId,
        simulationPresetRevisionId: revisionId,
        aoaCount: 2,
        expiresAt: new Date(NOW.getTime() + 60 * 60 * 1000),
        lastHeartbeatAt: NOW,
        requestPayload: { fixture: PREFIX },
      })
      .returning();
    const deliveredJob = await insertTerminalJob(
      `${PREFIX}-remote-await-delivered`,
      { requestPayload: { syncPromiseId: promise.id, remoteSolver: true } },
    );
    const supersededJob = await insertTerminalJob(
      `${PREFIX}-remote-await-superseded`,
      { requestPayload: { syncPromiseId: promise.id, remoteSolver: true } },
    );
    await db.insert(syncRemoteResultDeliveries).values([
      {
        promiseId: promise.id,
        simJobId: deliveredJob.id,
        generationKey: `${PREFIX}-delivered-generation`,
        state: "pending",
        nextAttemptAt: OLD,
      },
      {
        promiseId: promise.id,
        simJobId: supersededJob.id,
        generationKey: `${PREFIX}-superseded-generation`,
        state: "pending",
        nextAttemptAt: OLD,
      },
    ]);
    const engine = fakeEngine();

    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });

    expect(own(engine.stripCalls)).toEqual([]);
    expect(own(engine.deleteCalls)).toEqual([]);
    expect((await readJob(deliveredJob.id)).strippedAt).toBeNull();
    expect((await readJob(supersededJob.id)).strippedAt).toBeNull();

    await db
      .update(syncRemoteResultDeliveries)
      .set({ state: "delivered", deliveredAt: NOW })
      .where(eq(syncRemoteResultDeliveries.simJobId, deliveredJob.id));
    await db
      .update(syncRemoteResultDeliveries)
      .set({ state: "superseded" })
      .where(eq(syncRemoteResultDeliveries.simJobId, supersededJob.id));

    const afterAck = new Date(NOW.getTime() + 60_000);
    await stripTerminalJobs(db, engine, {
      now: afterAck,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });

    expect(own(engine.stripCalls)).toEqual([]);
    expect(own(engine.deleteCalls)).toEqual(
      expect.arrayContaining([
        `${PREFIX}-remote-await-delivered`,
        `${PREFIX}-remote-await-superseded`,
      ]),
    );
    expect((await readJob(deliveredJob.id)).strippedAt?.toISOString()).toBe(
      afterAck.toISOString(),
    );
    expect((await readJob(supersededJob.id)).strippedAt?.toISOString()).toBe(
      afterAck.toISOString(),
    );
    expect((await readJob(deliveredJob.id)).stripReport).toMatchObject({
      kept_case_state: false,
      note: "verified disposable engine job directory deleted",
    });
  });

  it("deletes a terminal remote job after its mirrored promise is cancelled even when the legacy job acknowledgement is missing", async () => {
    const [promise] = await db
      .insert(syncSweepPromises)
      .values({
        sourceInstanceId: `${PREFIX}-cancelled-upstream`,
        sourceInstanceName: `${PREFIX} cancelled upstream`,
        sourceBaseUrl: "https://hub.invalid/api/sync/v1",
        airfoilId,
        simulationPresetRevisionId: revisionId,
        aoaCount: 1,
        status: "cancelled",
        cancelledAt: OLD,
        expiresAt: OLD,
        lastHeartbeatAt: OLD,
        requestPayload: { fixture: PREFIX, remoteSolver: true },
      })
      .returning();
    const job = await insertTerminalJob(`${PREFIX}-cancelled-promise-delete`, {
      requestPayload: {
        syncPromiseId: promise.id,
        remoteSolver: true,
      },
    });
    const engine = fakeEngine();

    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });

    expect(own(engine.stripCalls)).toEqual([]);
    expect(own(engine.deleteCalls)).toEqual([
      `${PREFIX}-cancelled-promise-delete`,
    ]);
    expect((await readJob(job.id)).stripReport).toMatchObject({
      kept_case_state: false,
      note: "verified disposable engine job directory deleted",
    });
  });

  it("retains both remote-progressive jobs when receipt counts are the only claimed deletion authority", async () => {
    const safe = await insertTerminalJob(`${PREFIX}-progressive-safe`, {
      requestPayload: { remoteProgressiveExecution: { fixture: true } },
    });
    const unsafe = await insertTerminalJob(`${PREFIX}-progressive-unsafe`, {
      requestPayload: { remoteProgressiveExecution: { fixture: true } },
    });
    const ownedIds = [safe.id, unsafe.id];
    try {
      for (const job of [safe, unsafe]) {
        await db
          .update(simJobs)
          .set({ engineJobId: job.id })
          .where(eq(simJobs.id, job.id));
        job.engineJobId = job.id;
        const result = await insertClassifiedResult(job, {
          state: "accepted",
          fidelity: "urans_full",
        });
        const [attempt] = await db
          .select({ id: resultAttempts.id })
          .from(resultAttempts)
          .where(eq(resultAttempts.resultId, result.id))
          .limit(1);
        if (!attempt?.id) throw new Error("progressive fixture has no attempt");
        const pointSignature = (job === safe ? "a" : "b").repeat(64);
        const reportSignature = (job === safe ? "c" : "d").repeat(64);
        const report = {
          version: "1",
          executionId: job.id,
          sequence: "1",
          result: { state: "completed" },
          stopProof: { execution_stopped: true, job_id: job.id },
        };
        await db.execute(dsql`
          INSERT INTO progressive_worker_reports
            (sim_job_id, sequence, content_signature, report, acknowledged_at)
          VALUES (${job.id}::uuid, 1, ${reportSignature}, ${JSON.stringify(report)}::jsonb, clock_timestamp())
        `);
        if (job === safe) {
          await db.execute(dsql`
            INSERT INTO progressive_worker_evidence_receipts
              (sim_job_id, sequence, content_signature)
            VALUES (${job.id}::uuid, 1, ${reportSignature})
          `);
          await db.execute(dsql`
            INSERT INTO progressive_worker_evidence_attempts
              (sim_job_id, sequence, result_attempt_id, point_content_signature)
            VALUES (${job.id}::uuid, 1, ${attempt.id}::uuid, ${pointSignature})
          `);
          await db.execute(dsql`
            INSERT INTO progressive_worker_hub_receipts
              (sim_job_id, sequence, result_attempt_id, point_content_signature, receipt)
            VALUES (${job.id}::uuid, 1, ${attempt.id}::uuid, ${pointSignature}, '{}'::jsonb)
          `);
          await db.execute(dsql`
            INSERT INTO progressive_worker_archive_receipts
              (sim_job_id, point_content_signature, brokered_upload_id, receipt)
            VALUES (${job.id}::uuid, ${pointSignature}, ${job.id}::uuid, '{}'::jsonb)
          `);
          await db.execute(dsql`
            INSERT INTO progressive_worker_archive_reclaims
              (sim_job_id, point_content_signature, attempt_count, completed_at, reclaimed_bytes)
            VALUES (${job.id}::uuid, ${pointSignature}, 1, clock_timestamp(), 1)
          `);
        }
      }

      const engine = fakeEngine();
      await stripTerminalJobs(db, engine, {
        now: NOW,
        stripMinAgeMs: THIRTY_MIN,
        stripMaxPerTick: 500,
      });

      expect(engine.deleteCalls).toEqual([]);
      expect((await readJob(safe.id)).strippedAt).toBeNull();
      expect((await readJob(unsafe.id)).strippedAt).toBeNull();
    } finally {
      await db.delete(simJobs).where(inArray(simJobs.id, ownedIds));
    }
  });

  it("keeps case state for a budget-stop continuable row, then fully strips after supersession", async () => {
    const job = await insertTerminalJob(`${PREFIX}-continuable-strip`);
    const row = await insertClassifiedResult(job, {
      state: "rejected",
      qualityWarnings: [
        `URANS integration ${URANS_BUDGET_STOP_MARKER}: retained 1.2 periods`,
      ],
    });
    const engine = fakeEngine();

    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });
    expect(own(engine.stripCalls)).toEqual([
      { jobId: `${PREFIX}-continuable-strip`, keepCaseState: true },
    ]);
    let after = await readJob(job.id);
    expect(after.stripReport).toMatchObject({ kept_case_state: true });

    await db
      .update(resultClassifications)
      .set({ state: "superseded_by_urans", supersededByResultId: row.id })
      .where(
        and(
          eq(resultClassifications.airfoilId, airfoilId),
          eq(resultClassifications.simulationPresetRevisionId, revisionId),
          eq(resultClassifications.aoaDeg, row.aoaDeg),
        ),
      );

    await stripTerminalJobs(db, engine, {
      now: new Date(NOW.getTime() + 60_000),
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });
    expect(own(engine.stripCalls)).toEqual([
      { jobId: `${PREFIX}-continuable-strip`, keepCaseState: true },
      { jobId: `${PREFIX}-continuable-strip`, keepCaseState: false },
    ]);
    after = await readJob(job.id);
    expect(after.stripReport).toMatchObject({ kept_case_state: false });
  });

  it("fully strips an expired continuable-kept job even while the continuable row remains", async () => {
    const terminalAt = new Date("2026-06-01T00:00:00.000Z");
    const job = await insertTerminalJob(`${PREFIX}-continuable-expired`, {
      finishedAt: terminalAt,
      ingestedAt: terminalAt,
      strippedAt: new Date("2026-06-01T01:00:00.000Z"),
      stripReport: {
        bytes_freed: 123,
        files_removed: 4,
        kept_case_state: true,
      },
    });
    await insertClassifiedResult(job, {
      state: "rejected",
      qualityWarnings: [`${URANS_BUDGET_STOP_MARKER}: continuation candidate`],
    });
    const engine = fakeEngine();

    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      retentionContinuableDays: 14,
      stripMaxPerTick: 500,
    });

    expect(own(engine.stripCalls)).toEqual([
      { jobId: `${PREFIX}-continuable-expired`, keepCaseState: false },
    ]);
    const after = await readJob(job.id);
    expect(after.stripReport).toMatchObject({ kept_case_state: false });
  });

  it("reclaims an unrequested continuation cache immediately during forecast pressure", async () => {
    const job = await insertTerminalJob(`${PREFIX}-continuable-pressure`);
    await insertClassifiedResult(job, {
      state: "rejected",
      qualityWarnings: [`${URANS_BUDGET_STOP_MARKER}: continuation candidate`],
    });
    const engine = fakeEngine();

    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      retentionContinuableDays: 14,
      stripMaxPerTick: 500,
      reclaimOptionalCaseState: true,
    });

    expect(own(engine.stripCalls)).toEqual([
      { jobId: `${PREFIX}-continuable-pressure`, keepCaseState: false },
    ]);
    expect((await readJob(job.id)).stripReport).toMatchObject({
      kept_case_state: false,
    });
  });

  it("keeps case state when a live continuation request points at a result of the job", async () => {
    const job = await insertTerminalJob(`${PREFIX}-live-continuation`);
    const source = await insertClassifiedResult(job, {
      state: "accepted",
      fidelity: "urans_full",
    });
    await db.insert(simUransRequests).values({
      airfoilId,
      revisionId,
      aoaDeg: source.aoaDeg,
      fidelity: "precalc",
      state: "pending",
      continueFromResultId: source.id,
    });
    const engine = fakeEngine();

    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });

    expect(own(engine.stripCalls)).toEqual([
      { jobId: `${PREFIX}-live-continuation`, keepCaseState: true },
    ]);
  });

  it("protects a live continuation owner even during forecast pressure", async () => {
    const job = await insertTerminalJob(`${PREFIX}-live-continuation-pressure`);
    const source = await insertClassifiedResult(job, {
      state: "accepted",
      fidelity: "urans_full",
    });
    await db.insert(simUransRequests).values({
      airfoilId,
      revisionId,
      aoaDeg: source.aoaDeg,
      fidelity: "precalc",
      state: "pending",
      continueFromResultId: source.id,
    });
    const engine = fakeEngine();

    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
      reclaimOptionalCaseState: true,
    });

    expect(own(engine.stripCalls)).toEqual([
      {
        jobId: `${PREFIX}-live-continuation-pressure`,
        keepCaseState: true,
      },
    ]);
  });

  it("keeps replace-guard PRECALC case state through live and blocked repair states", async () => {
    const canonicalJob = await insertTerminalJob(
      `${PREFIX}-replace-guard-rans`,
    );
    const canonical = await insertClassifiedResult(canonicalJob, {
      state: "accepted",
      fidelity: "rans",
      regime: "rans",
    });
    const precalcJob = await insertTerminalJob(
      `${PREFIX}-replace-guard-precalc`,
      {
        requestPayload: {
          aoas: [canonical.aoaDeg],
          uransFidelity: "precalc",
        },
      },
    );
    const [attempt] = await db
      .insert(resultAttempts)
      .values({
        resultId: canonical.id,
        airfoilId,
        bcId,
        simulationPresetRevisionId: revisionId,
        aoaDeg: canonical.aoaDeg,
        simJobId: precalcJob.id,
        engineJobId: precalcJob.engineJobId,
        engineCaseSlug: `aoa_${canonical.aoaDeg}`,
        methodKey: "openfoam.urans",
        solverImplementationId,
        status: "done",
        source: "solved",
        regime: "urans",
        validForPolar: false,
        cl: 0.73,
        cd: 0.061,
        cm: -0.041,
        clCd: 11.97,
        converged: true,
        unsteady: true,
        qualityWarnings: [
          `${URANS_BUDGET_STOP_MARKER}: rejected PRECALC attempt retains saved case`,
        ],
        evidencePayload: { fidelity: "urans_precalc" },
        solvedAt: OLD,
      })
      .returning();
    await db.insert(resultClassifications).values({
      resultAttemptId: attempt.id,
      airfoilId,
      simulationPresetRevisionId: revisionId,
      aoaDeg: canonical.aoaDeg,
      regime: "urans",
      classifierVersion: "retention-precalc-attempt-v1",
      state: "rejected",
      region: "post_stall",
      confidence: 0.8,
      reasons: ["insufficient-periods"],
    });
    await db.insert(solverEvidenceArtifacts).values({
      resultId: canonical.id,
      resultAttemptId: attempt.id,
      airfoilId,
      simJobId: precalcJob.id,
      engineJobId: precalcJob.engineJobId,
      engineCaseSlug: `aoa_${canonical.aoaDeg}`,
      methodKey: "openfoam.urans",
      solverImplementationId,
      aoaDeg: canonical.aoaDeg,
      kind: "manifest",
      storageKey: `${PREFIX}/${attempt.id}/manifest.json`,
      mimeType: "application/json",
      sha256: "c".repeat(64),
      byteSize: 1,
    });
    const [obligation] = await db
      .insert(simPrecalcObligations)
      .values({
        airfoilId,
        revisionId,
        aoaDeg: canonical.aoaDeg,
        sourceResultId: canonical.id,
        sourceResultAttemptId: attempt.id,
        state: "pending",
        attemptCount: 1,
        latestSimJobId: precalcJob.id,
        lastOutcome: "rejected",
        lastError: "more same-case integration required",
      })
      .returning();
    await db.insert(simPrecalcObligationAttempts).values({
      obligationId: obligation.id,
      simJobId: precalcJob.id,
      attemptNumber: 1,
      state: "rejected",
      outcome: "rejected",
      resultAttemptId: attempt.id,
      error: "more same-case integration required",
      completedAt: OLD,
    });

    const engine = fakeEngine();
    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });

    expect(own(engine.stripCalls)).toEqual(
      expect.arrayContaining([
        { jobId: `${PREFIX}-replace-guard-rans`, keepCaseState: false },
        { jobId: `${PREFIX}-replace-guard-precalc`, keepCaseState: true },
      ]),
    );
    expect(
      own(engine.stripCalls).find(
        (call) => call.jobId === `${PREFIX}-replace-guard-precalc`,
      ),
    ).toEqual({
      jobId: `${PREFIX}-replace-guard-precalc`,
      keepCaseState: true,
    });
    expect((await readJob(precalcJob.id)).stripReport).toMatchObject({
      kept_case_state: true,
    });

    // A repair capability can arrive after an obligation was temporarily
    // exhausted. The immutable rejected PRECALC attempt is still a valid
    // restart checkpoint, so the retention reaper must not destroy it merely
    // because the current scheduler state is `blocked`.
    await db
      .update(simPrecalcObligations)
      .set({
        state: "blocked",
        attemptCount: 2,
        lastOutcome: "failed_exhausted",
        completedAt: NOW,
      })
      .where(eq(simPrecalcObligations.id, obligation.id));

    await stripTerminalJobs(db, engine, {
      now: new Date(NOW.getTime() + 60_000),
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });

    expect(
      own(engine.stripCalls).filter(
        (call) => call.jobId === `${PREFIX}-replace-guard-precalc`,
      ),
    ).toEqual([
      {
        jobId: `${PREFIX}-replace-guard-precalc`,
        keepCaseState: true,
      },
    ]);
    expect((await readJob(precalcJob.id)).stripReport).toMatchObject({
      kept_case_state: true,
    });

    // A continuation that is actually running still owns the saved case even
    // during forecast pressure.
    await db
      .update(simPrecalcObligations)
      .set({ state: "running", completedAt: null })
      .where(eq(simPrecalcObligations.id, obligation.id));
    await stripTerminalJobs(db, engine, {
      now: new Date(NOW.getTime() + 120_000),
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
      reclaimOptionalCaseState: true,
    });
    expect(
      own(engine.stripCalls).filter(
        (call) => call.jobId === `${PREFIX}-replace-guard-precalc`,
      ),
    ).toHaveLength(1);

    // A merely pending obligation can deterministically fall back to a fresh
    // solve, so its optional restart cache yields to the full-slot reserve.
    await db
      .update(simPrecalcObligations)
      .set({ state: "pending" })
      .where(eq(simPrecalcObligations.id, obligation.id));
    await stripTerminalJobs(db, engine, {
      now: new Date(NOW.getTime() + 180_000),
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
      reclaimOptionalCaseState: true,
    });
    expect(
      own(engine.stripCalls).filter(
        (call) => call.jobId === `${PREFIX}-replace-guard-precalc`,
      ),
    ).toEqual([
      {
        jobId: `${PREFIX}-replace-guard-precalc`,
        keepCaseState: true,
      },
      {
        jobId: `${PREFIX}-replace-guard-precalc`,
        keepCaseState: false,
      },
    ]);
    expect((await readJob(precalcJob.id)).stripReport).toMatchObject({
      kept_case_state: false,
    });
  });

  it("leaves 409 jobs unstamped for retry and stamps 404 jobs as no-op", async () => {
    const conflictJob = await insertTerminalJob(`${PREFIX}-strip-409`);
    await insertClassifiedResult(conflictJob, { state: "accepted" });
    let attempts = 0;
    const conflictEngine = fakeEngine({
      strip: async (_jobId, keepCaseState) => {
        attempts += 1;
        if (attempts === 1) throw new EngineError("running", 409);
        return {
          bytes_freed: 8192,
          files_removed: 3,
          kept_case_state: Boolean(keepCaseState),
        };
      },
    });

    await stripTerminalJobs(db, conflictEngine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });
    expect((await readJob(conflictJob.id)).strippedAt).toBeNull();

    await stripTerminalJobs(db, conflictEngine, {
      now: new Date(NOW.getTime() + 60_000),
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });
    expect(own(conflictEngine.stripCalls).map((c) => c.jobId)).toEqual([
      `${PREFIX}-strip-409`,
      `${PREFIX}-strip-409`,
    ]);
    expect((await readJob(conflictJob.id)).stripReport).toMatchObject({
      bytes_freed: 8192,
    });

    const missingJob = await insertTerminalJob(`${PREFIX}-strip-404`);
    await insertClassifiedResult(missingJob, { state: "accepted" });
    const missingEngine = fakeEngine({
      strip: async () => {
        throw new EngineError("not found", 404);
      },
    });

    await stripTerminalJobs(db, missingEngine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });
    const missingAfter = await readJob(missingJob.id);
    expect(missingAfter.strippedAt?.toISOString()).toBe(NOW.toISOString());
    expect(missingAfter.stripReport).toMatchObject({
      bytes_freed: 0,
      files_removed: 0,
      kept_case_state: false,
      note: "engine job not found",
    });
  });

  it("never strips running, pending, or too-young jobs", async () => {
    const running = await insertTerminalJob(`${PREFIX}-running-never`, {
      status: "running",
    });
    const pending = await insertTerminalJob(`${PREFIX}-pending-never`, {
      status: "pending",
    });
    const young = await insertTerminalJob(`${PREFIX}-young-never`, {
      finishedAt: new Date(NOW.getTime() - 1_000),
      ingestedAt: new Date(NOW.getTime() - 1_000),
    });
    await insertClassifiedResult(running, { state: "accepted" });
    await insertClassifiedResult(pending, { state: "accepted" });
    await insertClassifiedResult(young, { state: "accepted" });
    const engine = fakeEngine();

    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });

    expect(own(engine.stripCalls)).toEqual([]);
    expect((await readJob(running.id)).strippedAt).toBeNull();
    expect((await readJob(pending.id)).strippedAt).toBeNull();
    expect((await readJob(young.id)).strippedAt).toBeNull();
  });

  it("immediately deletes disposable pressure cancellations behind the remote-delivery fence", async () => {
    const job = await insertTerminalJob(`${PREFIX}-pressure-cancelled`, {
      status: "cancelled",
      error: DISK_PRESSURE_CANCELLATION_MARKER,
      requestPayload: { syncPromiseId: `${PREFIX}-pressure-promise` },
      finishedAt: NOW,
      ingestedAt: null,
    });
    const engine = fakeEngine();

    await stripTerminalJobs(db, engine, {
      now: NOW,
      stripMinAgeMs: THIRTY_MIN,
      stripMaxPerTick: 500,
    });

    expect(own(engine.stripCalls)).toEqual([]);
    expect(own(engine.deleteCalls)).toEqual([job.engineJobId]);
    expect((await readJob(job.id)).strippedAt).toEqual(NOW);
  });
});

describe("orphan sweep", () => {
  it("preserves every exact engine and path owner without protecting neighboring or malformed storage prefixes", async () => {
    const owner = await insertTerminalJob(`${PREFIX}-path-reference-owner`);
    const result = await insertClassifiedResult(owner, { state: "accepted", fidelity: "urans_full" });
    const artifacts: string[] = [], media: string[] = [], renders: string[] = [], remotes: string[] = [];
    const protectedKeys = new Set<string>(), disposableKeys = new Set<string>();
    type Source = "artifact" | "media" | "render" | "remote-local" | "remote-cached";
    const add = async (source: Source, storageKey: string, engineJobId: string | null = null) => {
      if (source === "artifact") {
        const [row] = await db.insert(solverEvidenceArtifacts).values({ airfoilId, resultId: result.id,
          simJobId: owner.id, engineJobId, kind: "manifest", storageKey, mimeType: "application/json",
          sha256: "a".repeat(64), byteSize: 1 }).returning({ id: solverEvidenceArtifacts.id });
        artifacts.push(row.id);
      } else if (source === "media") {
        const [row] = await db.insert(resultMedia).values({ resultId: result.id, kind: "image", role: "instantaneous",
          field: "pressure", storageKey, mimeType: "image/png" }).returning({ id: resultMedia.id });
        media.push(row.id);
      } else if (source === "render") {
        const [row] = await db.insert(fieldRenderCache).values({ resultId: result.id, field: "pressure",
          paramsHash: createHash("sha256").update(storageKey).digest("hex"), params: {}, storageKey,
          mimeType: "image/png", sha256: "b".repeat(64), byteSize: 1 }).returning({ id: fieldRenderCache.id });
        renders.push(row.id);
      } else {
        const [row] = await db.insert(remoteAssetReferences).values({ localKind: "result_media", resultId: result.id,
          localStorageKey: source === "remote-local" ? storageKey : `sync-imports/${PREFIX}/${remotes.length}`,
          cachedStorageKey: source === "remote-cached" ? storageKey : null,
          sourceInstanceId: `${PREFIX}-remote`, remoteDownloadUrl: "https://hub.invalid/immutable-artifact",
          mimeType: "image/png" }).returning({ id: remoteAssetReferences.id });
        remotes.push(row.id);
      }
    };
    try {
      for (const source of ["artifact", "media", "render", "remote-local", "remote-cached"] as const) {
        // These are intentionally text identities, including wildcard-looking
        // and non-UUID names. Neither LIKE nor a UUID cast may change ownership.
        for (const suffix of ["plain", "percent%_é", "..", "not-a-uuid"]) {
          const key = `${PREFIX}-${source}-${suffix}`;
          protectedKeys.add(key);
          await add(source, `jobs/${key}/nested/../original.bin`);
        }
        for (const shape of ["neighbor", "no-slash", "other-root", "leading-slash", "upper-root", "embedded-root"] as const) {
          const key = `${PREFIX}-${source}-${shape}`;
          disposableKeys.add(key);
          const storageKey = {
            neighbor: `jobs/${key}-other/file`, "no-slash": `jobs/${key}`,
            "other-root": `jobs-other/${key}/file`, "leading-slash": `/jobs/${key}/file`,
            "upper-root": `JOBS/${key}/file`, "embedded-root": `elsewhere/jobs/${key}/file`,
          }[shape]!;
          await add(source, storageKey);
        }
      }
      const matching = `${PREFIX}-matching-engine`, pathOwner = `${PREFIX}-disagreeing-path`,
        engineOwner = `${PREFIX}-disagreeing-engine`, nonJobPath = `${PREFIX}-engine-only`;
      for (const key of [matching, pathOwner, engineOwner, nonJobPath]) protectedKeys.add(key);
      await add("artifact", `jobs/${matching}/original.bin`, matching);
      // One artifact protects BOTH identities even when a different sim_job
      // owns the result and the artifact's path and engine identity disagree.
      await add("artifact", `jobs/${pathOwner}/original.bin`, engineOwner);
      await add("artifact", `sync-imports/${PREFIX}/original.bin`, nonJobPath);
      const nestedIdentity = `${PREFIX}/malformed-nested-identity`;
      protectedKeys.add(nestedIdentity);
      const keys = [...protectedKeys, ...disposableKeys];
      const engine = fakeEngine({ maintenanceJobs: { items: keys.map(job_id => ({ job_id,
        mtime_epoch: OLD.getTime() / 1000, bytes: 1 })) } });
      expect(await runOrphanSweep(db, engine, { now: NOW, orphanMinAgeMs: THIRTY_MIN })).toBe(disposableKeys.size);
      expect(engine.deleteCalls.sort()).toEqual([...disposableKeys].sort());
      expect(await db.select({ id: solverEvidenceArtifacts.id }).from(solverEvidenceArtifacts)
        .where(inArray(solverEvidenceArtifacts.id, artifacts))).toHaveLength(artifacts.length);
      expect(await db.select({ id: resultMedia.id }).from(resultMedia).where(inArray(resultMedia.id, media))).toHaveLength(media.length);
      expect(await db.select({ id: fieldRenderCache.id }).from(fieldRenderCache).where(inArray(fieldRenderCache.id, renders))).toHaveLength(renders.length);
      expect(await db.select({ id: remoteAssetReferences.id }).from(remoteAssetReferences)
        .where(inArray(remoteAssetReferences.id, remotes))).toHaveLength(remotes.length);
    } finally {
      if (remotes.length) await db.delete(remoteAssetReferences).where(inArray(remoteAssetReferences.id, remotes));
      if (renders.length) await db.delete(fieldRenderCache).where(inArray(fieldRenderCache.id, renders));
      if (media.length) await db.delete(resultMedia).where(inArray(resultMedia.id, media));
      if (artifacts.length) await db.delete(solverEvidenceArtifacts).where(inArray(solverEvidenceArtifacts.id, artifacts));
    }
  });

  it("uses each directory index for the actual immediate discard guard", async () => {
    const queries: Parameters<DB["execute"]>[0][] = [];
    const inspect = { execute: async (query: Parameters<DB["execute"]>[0]) => {
      queries.push(query);
      return queries.length === 1 ? [] : [{ protected: true }];
    } } as unknown as DB;
    const engine = fakeEngine({ maintenanceJobs: { items: [{ job_id: `${PREFIX}-indexed-absent`,
      mtime_epoch: OLD.getTime() / 1000, bytes: 1 }] } });
    await runOrphanSweep(inspect, engine, { now: NOW, orphanMinAgeMs: THIRTY_MIN });
    expect(queries).toHaveLength(2);
    expect(engine.deleteCalls).toEqual([]);
    const compiled = new PgDialect().sqlToQuery(queries[1] as SQL);
    // PREPARE the actual application query, including all its parameters.
    // A generic plan must admit the partial indexes without knowing the key.
    const argumentsSql = compiled.params.map(value => {
      if (value === null) return "NULL";
      if (typeof value === "boolean") return value ? "TRUE" : "FALSE";
      if (typeof value === "number" && Number.isFinite(value)) return String(value);
      if (typeof value === "string") return "'" + value.replaceAll("'", "''") + "'";
      throw new Error("Unexpected directory guard parameter");
    }).join(",");
    await sql.begin(async transaction => {
      // The eligibility check does not claim production latency or cost-based
      // choice. Planner flags are transaction-local and restored on exit.
      await transaction.unsafe("SET LOCAL enable_seqscan=off");
      await transaction.unsafe("SET LOCAL plan_cache_mode=force_generic_plan");
      await transaction.unsafe("PREPARE retention_directory_guard AS " + compiled.sql);
      try {
        const execute = "EXECUTE retention_directory_guard(" + argumentsSql + ")";
        const plan = JSON.stringify(await transaction.unsafe("EXPLAIN(FORMAT JSON) " + execute));
        for (const index of ["solver_evidence_artifacts_engine_job_idx", "solver_evidence_artifacts_path_job_idx",
          "result_media_path_job_idx", "field_render_cache_path_job_idx", "remote_asset_references_local_path_job_idx",
          "remote_asset_references_cached_path_job_idx"]) expect(plan).toContain(index);
        expect(await transaction.unsafe(execute)).toMatchObject([{ protected: false }]);
      } finally {
        await transaction.unsafe("DEALLOCATE retention_directory_guard");
      }
    });
  });

  it("rechecks cached remote ownership that appears after the known-job snapshot", async () => {
    const key = `${PREFIX}-late-orphan-cache`;
    let remoteId: string | undefined, queries = 0;
    const inspect = { execute: async (query: Parameters<DB["execute"]>[0]) => {
      const rows = await db.execute(query);
      if (queries++ === 0) {
        const [reference] = await db.insert(remoteAssetReferences).values({ localKind: "result_media",
          localStorageKey: `sync-imports/${key}/remote`, cachedStorageKey: `jobs/${key}/original`,
          remoteDownloadUrl: "https://hub.invalid/immutable-original", mimeType: "image/png" })
          .returning({ id: remoteAssetReferences.id });
        remoteId = reference.id;
      }
      return rows;
    } } as unknown as DB;
    const engine = fakeEngine({ maintenanceJobs: { items: [{ job_id: key, mtime_epoch: OLD.getTime() / 1000, bytes: 1 }] } });
    try {
      expect(await runOrphanSweep(inspect, engine, { now: NOW, orphanMinAgeMs: THIRTY_MIN })).toBe(0);
      expect(queries).toBe(2);
      expect(engine.deleteCalls).toEqual([]);
    } finally {
      if (remoteId) await db.delete(remoteAssetReferences).where(eq(remoteAssetReferences.id, remoteId));
    }
  });

  it("keeps an orphan unless the immediate ownership lookup definitively returns false", async () => {
    for (const outcome of [[], [{ protected: null }], [{ protected: true }], new Error("ownership lookup unavailable")]) {
      let queries = 0;
      const inspect = { execute: async () => {
        if (queries++ === 0) return [];
        if (outcome instanceof Error) throw outcome;
        return outcome;
      } } as unknown as DB;
      const engine = fakeEngine({ maintenanceJobs: { items: [{ job_id: `${PREFIX}-unconfirmed-owner`,
        mtime_epoch: OLD.getTime() / 1000, bytes: 1 }] } });
      expect(await runOrphanSweep(inspect, engine, { now: NOW, orphanMinAgeMs: THIRTY_MIN })).toBe(0);
      expect(queries).toBe(2);
      expect(engine.deleteCalls).toEqual([]);
    }
  });

  it("deletes old unknown engine dirs, keeps young unknown dirs, and never deletes known sim_jobs dirs", async () => {
    await insertTerminalJob(`${PREFIX}-known-engine-dir`);
    const engine = fakeEngine({
      disk: {
        total_bytes: 100 * 1024 ** 3,
        free_bytes: 15 * 1024 ** 3,
        used_pct: 85,
      },
      maintenanceJobs: {
        items: [
          {
            job_id: `${PREFIX}-old-unknown`,
            mtime_epoch: (NOW.getTime() - 72 * 60 * 60 * 1000) / 1000,
            bytes: 10_000,
          },
          {
            job_id: `${PREFIX}-young-unknown`,
            mtime_epoch: (NOW.getTime() - 60 * 60 * 1000) / 1000,
            bytes: 20_000,
          },
          {
            job_id: `${PREFIX}-known-engine-dir`,
            mtime_epoch: (NOW.getTime() - 72 * 60 * 60 * 1000) / 1000,
            bytes: 30_000,
          },
        ],
      },
      deleteBytes: { [`${PREFIX}-old-unknown`]: 5000 },
    });

    const deleted = await runOrphanSweep(db, engine, {
      now: NOW,
      orphanMinAgeMs: 48 * 60 * 60 * 1000,
    });

    expect(deleted).toBe(1);
    expect(engine.deleteCalls).toEqual([`${PREFIX}-old-unknown`]);
  });
});
