import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { prepareReportPayloadReferenceIndexes } from "../src/report-payload-reference-indexes";
import {
  prepareProgressiveArchiveSelectionIndexes,
  prepareProgressiveUnresolvedPreciseIndex,
  prepareRecentMediaIngestionIndex,
  prepareRetentionDirectoryIndexes,
} from "../src/online-partial-indexes";
import { drizzle } from "drizzle-orm/postgres-js";
import { sql as drizzleSql } from "drizzle-orm";
import { migrate } from "drizzle-orm/postgres-js/migrator";
import { readMigrationFiles } from "drizzle-orm/migrator";
import {
  cpSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import postgres from "postgres";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";

import { terminalRankReferenceIndexes } from "../../../apps/sweeper/src/terminal-rank-reference-contracts";
import { databaseUrl } from "../src/env";
import type { DB } from "../src/client";
import { prepareSolverEvidenceOwnerIndexes } from "../src/solver-evidence-owner-indexes";
import {
  acquireEvidenceArtifactKeyLock,
  acquireEvidenceArtifactKeyLocks,
  acquireResultEvidenceLocks,
} from "../src/result-evidence-lock";

const here = dirname(fileURLToPath(import.meta.url));
const migrations = resolve(here, "../migrations");
const dbName = `aerodb_evidence_storage_${process.pid}_${Date.now()}`;
const baseUrl = new URL(databaseUrl());
const adminUrl = new URL(baseUrl);
adminUrl.pathname = "/postgres";
const targetUrl = new URL(baseUrl);
targetUrl.pathname = `/${dbName}`;

const IDS = {
  category: "67000000-0000-0000-0000-000000000001",
  airfoil: "67000000-0000-0000-0000-000000000002",
  medium: "67000000-0000-0000-0000-000000000003",
  bc: "67000000-0000-0000-0000-000000000004",
  resultA: "67000000-0000-0000-0000-000000000005",
  attemptA: "67000000-0000-0000-0000-000000000006",
  bundleA: "67000000-0000-0000-0000-000000000007",
  memberA: "67000000-0000-0000-0000-000000000008",
  resultB: "67000000-0000-0000-0000-000000000009",
  attemptB: "67000000-0000-0000-0000-00000000000a",
  bundleB: "67000000-0000-0000-0000-00000000000b",
  blobA: "67000000-0000-0000-0000-00000000000c",
  blobB: "67000000-0000-0000-0000-00000000000d",
  archiveA: "67000000-0000-0000-0000-00000000000e",
  archiveB: "67000000-0000-0000-0000-00000000000f",
  memberA2: "67000000-0000-0000-0000-000000000010",
} as const;

const OPENCFD_2606_SOLVER_IMPLEMENTATION_ID =
  "2f8bc764-09ae-4ff3-8fd2-260600000001";
const STORED_SHA_A = "c".repeat(64);
const STORED_SHA_B = "d".repeat(64);
const TAR_SHA = "e".repeat(64);

let admin: ReturnType<typeof postgres> | null = null;
let client: ReturnType<typeof postgres> | null = null;
let through66 = "";
let through67 = "";
let legacyArtifactsBefore: unknown[] = [];

function makeMigrationFolder(upTo: number): string {
  const dir = mkdtempSync(join(tmpdir(), `aerodb-migrations-00${upTo}-`));
  mkdirSync(join(dir, "meta"));
  const journal = JSON.parse(
    readFileSync(join(migrations, "meta/_journal.json"), "utf8"),
  ) as { entries: Array<{ idx: number; tag: string }> };
  const entries = journal.entries.filter((entry) => entry.idx <= upTo);
  for (const entry of entries) {
    cpSync(join(migrations, `${entry.tag}.sql`), join(dir, `${entry.tag}.sql`));
  }
  writeFileSync(
    join(dir, "meta/_journal.json"),
    JSON.stringify({ ...journal, entries }, null, 2),
  );
  return dir;
}

async function insertBlob(
  id: string,
  key: string,
  generation: string,
  sha256: string,
) {
  if (!client) throw new Error("migration test database is unavailable");
  await client.unsafe(`
    INSERT INTO solver_evidence_blobs
      (id, backend, bucket, object_key, generation, compression, mime_type,
       sha256, byte_size, crc32c, uncompressed_tar_sha256,
       uncompressed_tar_byte_size, "verifiedAt", metadata)
    VALUES
      ('${id}', 'gcs', 'airfoils-pro-storage-bucket', '${key}',
       '${generation}', 'zstd', 'application/zstd', '${sha256}', 4096,
       'ImIEBA==', '${TAR_SHA}', 8192, now(), '{"verifiedBy":"test"}'::jsonb)
  `);
}

beforeAll(async () => {
  admin = postgres(adminUrl.toString(), { max: 1 });
  await admin.unsafe(`CREATE DATABASE "${dbName}"`);
  client = postgres(targetUrl.toString(), { max: 1 });
  through66 = makeMigrationFolder(66);
  through67 = makeMigrationFolder(67);
  await migrate(drizzle(client), { migrationsFolder: through66 });

  await client.unsafe(`
    INSERT INTO categories (id, slug, name, path)
    VALUES ('${IDS.category}', 'evidence-storage', 'Evidence storage', 'evidence-storage');

    INSERT INTO airfoils (id, slug, name, category_id, source, points)
    VALUES (
      '${IDS.airfoil}', 'evidence-storage-foil', 'Evidence storage foil',
      '${IDS.category}', 'test-coordinates',
      '[{"x":1,"y":0},{"x":0,"y":0},{"x":1,"y":0}]'::jsonb
    );

    INSERT INTO mediums
      (id, slug, name, phase, density, viscosity_model,
       constant_dynamic_viscosity, dynamic_viscosity, kinematic_viscosity)
    VALUES
      ('${IDS.medium}', 'evidence-storage-air', 'Evidence storage air', 'gas',
       1.225, 'constant', 0.00001789, 0.00001789, 0.000014604);

    INSERT INTO boundary_conditions (id, slug, name, medium_id, reynolds)
    VALUES
      ('${IDS.bc}', 'evidence-storage-bc', 'Evidence storage BC',
       '${IDS.medium}', 100000);

    INSERT INTO results
      (id, airfoil_id, bc_id, aoa_deg, status, source, regime,
       method_key, solver_implementation_id)
    VALUES
      ('${IDS.resultA}', '${IDS.airfoil}', '${IDS.bc}', 0, 'done', 'solved',
       'rans', 'openfoam.rans', '${OPENCFD_2606_SOLVER_IMPLEMENTATION_ID}'),
      ('${IDS.resultB}', '${IDS.airfoil}', '${IDS.bc}', 1, 'done', 'solved',
       'rans', 'openfoam.rans', '${OPENCFD_2606_SOLVER_IMPLEMENTATION_ID}');

    INSERT INTO result_attempts
      (id, result_id, airfoil_id, bc_id, aoa_deg, status, source, regime,
       method_key, solver_implementation_id)
    VALUES
      ('${IDS.attemptA}', '${IDS.resultA}', '${IDS.airfoil}', '${IDS.bc}', 0,
       'done', 'solved', 'rans', 'openfoam.rans',
       '${OPENCFD_2606_SOLVER_IMPLEMENTATION_ID}'),
      ('${IDS.attemptB}', '${IDS.resultB}', '${IDS.airfoil}', '${IDS.bc}', 1,
       'done', 'solved', 'rans', 'openfoam.rans',
       '${OPENCFD_2606_SOLVER_IMPLEMENTATION_ID}');

    INSERT INTO solver_evidence_artifacts
      (id, result_id, result_attempt_id, airfoil_id, aoa_deg, kind, field,
       role, storage_key, mime_type, sha256, byte_size, metadata, method_key,
       solver_implementation_id)
    VALUES
      ('${IDS.bundleA}', '${IDS.resultA}', '${IDS.attemptA}', '${IDS.airfoil}',
       0, 'openfoam_bundle', NULL, 'raw-evidence',
       'legacy/a/openfoam-evidence.tar.gz', 'application/gzip',
       '${"a".repeat(64)}', 6000, '{"legacy":true}'::jsonb,
       'openfoam.rans', '${OPENCFD_2606_SOLVER_IMPLEMENTATION_ID}'),
      ('${IDS.memberA}', '${IDS.resultA}', '${IDS.attemptA}', '${IDS.airfoil}',
       0, 'vtk_window', 'velocity', 'mean', 'legacy/a/VTK/0/U.vtu',
       'application/vnd.vtk', '${"b".repeat(64)}', 3000,
       '{"legacy":true}'::jsonb, 'openfoam.rans',
       '${OPENCFD_2606_SOLVER_IMPLEMENTATION_ID}'),
      ('${IDS.memberA2}', '${IDS.resultA}', '${IDS.attemptA}', '${IDS.airfoil}',
       0, 'log', NULL, 'solver-log', 'legacy/a/log.simpleFoam', 'text/plain',
       '${"1".repeat(64)}', 2000, '{"legacy":true}'::jsonb,
       'openfoam.rans', '${OPENCFD_2606_SOLVER_IMPLEMENTATION_ID}'),
      ('${IDS.bundleB}', '${IDS.resultB}', '${IDS.attemptB}', '${IDS.airfoil}',
       1, 'openfoam_bundle', NULL, 'raw-evidence',
       'legacy/b/openfoam-evidence.tar.gz', 'application/gzip',
       '${"f".repeat(64)}', 7000, '{"legacy":true}'::jsonb,
       'openfoam.rans', '${OPENCFD_2606_SOLVER_IMPLEMENTATION_ID}');
  `);

  legacyArtifactsBefore = await client`
    SELECT id::text, result_id::text, result_attempt_id::text, kind::text,
           field, role, storage_key, mime_type, sha256, byte_size::text,
           metadata, method_key, solver_implementation_id::text,
           "createdAt"::text
    FROM solver_evidence_artifacts
    ORDER BY id
  `;

  await migrate(drizzle(client), { migrationsFolder: through67 });
});

afterAll(async () => {
  await client?.end();
  if (admin) {
    await admin.unsafe(
      `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '${dbName}'`,
    );
    await admin.unsafe(`DROP DATABASE IF EXISTS "${dbName}"`);
    await admin.end();
  }
  if (through66) rmSync(through66, { recursive: true, force: true });
  if (through67) rmSync(through67, { recursive: true, force: true });
});

describe("artifact advisory lock transactions", () => {
  it("acquires reversed contenders in the same backend order before result locks and releases on rollback", async () => {
    if (!client) throw new Error("migration test database is unavailable");
    const inspector = client;
    const blockerClient = postgres(targetUrl.toString(), { max: 1 });
    const batchClient = postgres(targetUrl.toString(), { max: 1 });
    const contenderClient = postgres(targetUrl.toString(), { max: 1 });
    const first = { storageKey: `${dbName}/ä`, sha256: "a".repeat(64) };
    const last = { storageKey: `${dbName}/Z:🚀`, sha256: "BC".repeat(32) };
    expect(
      `${first.storageKey}\0${first.sha256}`.localeCompare(
        `${last.storageKey}\0${last.sha256}`,
      ),
    ).toBeLessThan(0);
    const identity = (key: typeof first) =>
      `evidence-artifact:${key.storageKey.length}:${key.storageKey}:${key.sha256.toLowerCase()}`;
    const locks = async (backendPid: number) => inspector`
      WITH expected(name, key) AS (VALUES
        ('first', hashtextextended(${identity(first)}, 0)),
        ('last', hashtextextended(${identity(last)}, 0)),
        ('result', hashtextextended(${`result-evidence:${IDS.resultA}`}, 0))
      )
      SELECT expected.name, observed.granted
      FROM expected JOIN pg_locks observed ON observed.locktype = 'advisory'
        AND observed.objsubid = 1 AND observed.pid = ${backendPid}
        AND observed.classid::bigint = ((expected.key >> 32) & 4294967295)
        AND observed.objid::bigint = (expected.key & 4294967295)
      ORDER BY expected.name
    `;
    let releaseBlocker!: () => void;
    let signalBlocker!: () => void;
    let releaseBatch!: () => void;
    let signalBatch!: (backendPid: number) => void;
    let signalContender!: (backendPid: number) => void;
    let signalAcquired!: () => void;
    const holdBlocker = new Promise<void>((resolve) => {
      releaseBlocker = resolve;
    });
    const blockerReady = new Promise<void>((resolve) => {
      signalBlocker = resolve;
    });
    const holdBatch = new Promise<void>((resolve) => {
      releaseBatch = resolve;
    });
    const batchReady = new Promise<number>((resolve) => {
      signalBatch = resolve;
    });
    const contenderReady = new Promise<number>((resolve) => {
      signalContender = resolve;
    });
    const batchAcquired = new Promise<void>((resolve) => {
      signalAcquired = resolve;
    });
    const rollback = new Error("Rollback ordered artifact locks");
    let blocker: Promise<unknown> | undefined;
    let batch: Promise<unknown> | undefined;
    let contender: Promise<unknown> | undefined;
    try {
      blocker = drizzle(blockerClient)
        .transaction(async (transaction) => {
          await acquireEvidenceArtifactKeyLock(
            transaction as unknown as DB,
            last.storageKey,
            last.sha256.toLowerCase(),
          );
          signalBlocker();
          await holdBlocker;
        })
        .catch((error: unknown) => error);
      const blockerOutcome = await Promise.race([blockerReady, blocker]);
      if (blockerOutcome instanceof Error) throw blockerOutcome;
      batch = drizzle(batchClient)
        .transaction(async (transaction) => {
          await transaction.execute(drizzleSql`SET LOCAL lock_timeout = '10s'`);
          const [backend] = await transaction.execute(
            drizzleSql`SELECT pg_backend_pid() AS pid`,
          );
          signalBatch(Number(backend.pid));
          const connection = transaction as unknown as DB;
          await acquireEvidenceArtifactKeyLocks(connection, [last, first]);
          await acquireResultEvidenceLocks(connection, [IDS.resultA]);
          signalAcquired();
          await holdBatch;
          throw rollback;
        })
        .catch((error: unknown) => error);
      const batchPid = await Promise.race([batchReady, batch]);
      if (typeof batchPid !== "number") throw batchPid;
      await vi.waitFor(
        async () => {
          expect(await locks(batchPid)).toEqual([
            { name: "first", granted: true },
            { name: "last", granted: false },
          ]);
        },
        { timeout: 3000, interval: 20 },
      );
      contender = drizzle(contenderClient)
        .transaction(async (transaction) => {
          await transaction.execute(drizzleSql`SET LOCAL lock_timeout = '10s'`);
          const [backend] = await transaction.execute(
            drizzleSql`SELECT pg_backend_pid() AS pid`,
          );
          signalContender(Number(backend.pid));
          const connection = transaction as unknown as DB;
          await acquireEvidenceArtifactKeyLocks(connection, [first, last]);
          await acquireResultEvidenceLocks(connection, [IDS.resultA]);
          expect(await locks(Number(backend.pid))).toEqual([
            { name: "first", granted: true },
            { name: "last", granted: true },
            { name: "result", granted: true },
          ]);
        })
        .catch((error: unknown) => error);
      const contenderPid = await Promise.race([contenderReady, contender]);
      if (typeof contenderPid !== "number") throw contenderPid;
      await vi.waitFor(
        async () => {
          expect(await locks(contenderPid)).toEqual([
            { name: "first", granted: false },
          ]);
        },
        { timeout: 3000, interval: 20 },
      );
      releaseBlocker();
      expect(await blocker).toBeUndefined();
      const acquiredOutcome = await Promise.race([batchAcquired, batch]);
      if (acquiredOutcome instanceof Error) throw acquiredOutcome;
      expect(await locks(batchPid)).toEqual([
        { name: "first", granted: true },
        { name: "last", granted: true },
        { name: "result", granted: true },
      ]);
      expect(await locks(contenderPid)).toEqual([
        { name: "first", granted: false },
      ]);
      releaseBatch();
      expect(await batch).toBe(rollback);
      expect(await contender).toBeUndefined();
      expect(await locks(batchPid)).toEqual([]);
      expect(await locks(contenderPid)).toEqual([]);
    } finally {
      releaseBlocker();
      releaseBatch();
      await Promise.allSettled([blocker, batch, contender]);
      await Promise.all([
        blockerClient.end(),
        batchClient.end(),
        contenderClient.end(),
      ]);
    }
  }, 15_000);

  it("preserves length-prefixed identities, case collisions, deduplication and empty bounded batches", async () => {
    if (!client) throw new Error("migration test database is unavailable");
    const inspector = client;
    const holderClient = postgres(targetUrl.toString(), { max: 1 });
    const keys = [
      { storageKey: `${dbName}:left:right`, sha256: "tail" },
      { storageKey: `${dbName}:left`, sha256: "right:tail" },
      { storageKey: `${dbName}/🛩`, sha256: "AB".repeat(32) },
      ...Array.from({ length: 62 }, (_, index) => ({
        storageKey: `${dbName}/batch/${String(index).padStart(2, "0")}`,
        sha256: "c".repeat(64),
      })),
    ];
    const identities = keys.map(
      (key) =>
        `evidence-artifact:${key.storageKey.length}:${key.storageKey}:${key.sha256.toLowerCase()}`,
    );
    expect(`${keys[0].storageKey}:${keys[0].sha256}`).toBe(
      `${keys[1].storageKey}:${keys[1].sha256}`,
    );
    expect(identities[0]).not.toBe(identities[1]);
    const batches: number[] = [];
    holderClient.options.debug = (_connection, query, parameters) => {
      if (query.includes("pg_advisory_xact_lock"))
        batches.push(
          parameters.filter(
            (value) =>
              typeof value === "string" &&
              value.startsWith("evidence-artifact:"),
          ).length,
        );
    };
    let release!: () => void;
    let signalHeld!: (backendPid: number) => void;
    const hold = new Promise<void>((resolve) => {
      release = resolve;
    });
    const held = new Promise<number>((resolve) => {
      signalHeld = resolve;
    });
    let holder: Promise<unknown> | undefined;
    try {
      holder = drizzle(holderClient)
        .transaction(async (transaction) => {
          const connection = transaction as unknown as DB;
          await acquireEvidenceArtifactKeyLocks(connection, []);
          expect(batches).toEqual([]);
          await acquireEvidenceArtifactKeyLocks(connection, [
            ...[...keys].reverse(),
            keys[0],
            { ...keys[2], sha256: keys[2].sha256.toLowerCase() },
          ]);
          expect(batches).toEqual([64, 2]);
          const [backend] = await transaction.execute(
            drizzleSql`SELECT pg_backend_pid() AS pid`,
          );
          signalHeld(Number(backend.pid));
          await hold;
        })
        .catch((error: unknown) => error);
      const backendPid = await Promise.race([held, holder]);
      if (typeof backendPid !== "number") throw backendPid;
      const [count] =
        await inspector`SELECT count(*)::integer AS count FROM pg_locks
        WHERE pid=${backendPid} AND locktype='advisory' AND objsubid=1 AND granted`;
      expect(count.count).toBe(65);
      await inspector.begin(async (transaction) => {
        const [probe] =
          await transaction`SELECT bool_and(NOT pg_try_advisory_xact_lock(hashtextextended(identity.value, 0))) AS blocked
          FROM jsonb_array_elements_text(${JSON.stringify(identities)}::jsonb) identity(value)`;
        expect(probe.blocked).toBe(true);
      });
      release();
      expect(await holder).toBeUndefined();
      await inspector.begin(async (transaction) => {
        const [probe] =
          await transaction`SELECT bool_and(pg_try_advisory_xact_lock(hashtextextended(identity.value, 0))) AS released
          FROM jsonb_array_elements_text(${JSON.stringify(identities)}::jsonb) identity(value)`;
        expect(probe.released).toBe(true);
      });
    } finally {
      release();
      await Promise.allSettled([holder]);
      await holderClient.end();
    }
  }, 15_000);
});

it("prepares 0222 online and preserves explicit owners across cancellation, retry and migration", async () => {
  const name = dbName + "_owners";
  const url = new URL(targetUrl);
  url.pathname = "/" + name;
  const prior = makeMigrationFolder(221);
  const current = makeMigrationFolder(222);
  await admin!.unsafe(`CREATE DATABASE "${name}"`);
  const db = postgres(url.toString(), { max: 5, connection: { application_name: "evidence-owner-index-test" } });
  const job = randomUUID(), otherJob = randomUUID(), engine = randomUUID(), otherEngine = randomUUID();
  const simIndex = "solver_evidence_artifacts_sim_job_idx", engineIndex = "solver_evidence_artifacts_engine_job_idx";
  const owners = () => db`SELECT storage_key FROM solver_evidence_artifacts
    WHERE sim_job_id=${job}::uuid OR engine_job_id=${engine} ORDER BY storage_key`;
  const journal = () => db`SELECT hash,created_at FROM drizzle.__drizzle_migrations ORDER BY id`;
  try {
    await migrate(drizzle(db), { migrationsFolder: prior });
    await db`INSERT INTO categories (id,slug,name,path) VALUES (${IDS.category},'owner-index','Owner index','owner-index')`;
    await db`INSERT INTO airfoils (id,slug,name,category_id,source,points)
      VALUES (${IDS.airfoil},'owner-index','Owner index',${IDS.category},'test-coordinates','[{"x":1,"y":0},{"x":0,"y":0},{"x":1,"y":0}]')`;
    await db`INSERT INTO sim_jobs (id,engine_job_id,airfoil_id,bc_ids,job_kind,reference_chord_m,wave,status,total_cases,completed_cases,request_payload)
      VALUES (${job},${engine},${IDS.airfoil},'[]','targeted',1,1,'done',0,0,'{}'),
             (${otherJob},${otherEngine},${IDS.airfoil},'[]','targeted',1,1,'done',0,0,'{}')`;
    await db`INSERT INTO solver_evidence_artifacts
      (sim_job_id,engine_job_id,airfoil_id,kind,storage_key,mime_type,sha256,byte_size)
      SELECT owner, native, ${IDS.airfoil}::uuid, 'log', key, 'text/plain', repeat('a',64), 1
      FROM (VALUES (${job}::uuid,NULL::text,'sim'), (NULL,${engine},'native'),
        (${job}::uuid,${engine},'both'), (${otherJob}::uuid,${engine},'other-sim'),
        (${otherJob}::uuid,${otherEngine},'unrelated')) AS a(owner,native,key)`;
    await db`INSERT INTO mediums (id,slug,name,phase,density,viscosity_model,
      constant_dynamic_viscosity,dynamic_viscosity,kinematic_viscosity)
      VALUES (${IDS.medium},'owner-index-air','Owner index air','gas',1.225,'constant',0.00001789,0.00001789,0.000014604)`;
    await db`INSERT INTO boundary_conditions(id,slug,name,medium_id,reynolds)
      VALUES (${IDS.bc},'owner-index-bc','Owner index BC',${IDS.medium},100000)`;
    await db`INSERT INTO results(id,airfoil_id,bc_id,sim_job_id,engine_job_id,aoa_deg,status,source)
      VALUES (${IDS.resultB},${IDS.airfoil},${IDS.bc},${otherJob},${otherEngine},0,'done','solved')`;
    await db`INSERT INTO solver_evidence_artifacts
      (result_id,sim_job_id,engine_job_id,airfoil_id,kind,storage_key,mime_type,sha256,byte_size)
      VALUES (${IDS.resultB},${otherJob},${engine},${IDS.airfoil},'log','other-result','text/plain',repeat('b',64),1)`;
    const baseline = await owners();
    expect(baseline.map(r => r.storage_key)).toEqual(["both", "native", "other-result", "other-sim", "sim"]);
    expect(await db`SELECT a.id FROM solver_evidence_artifacts a JOIN results r ON r.id=a.result_id
      WHERE r.sim_job_id=${job} OR r.engine_job_id=${engine}`).toHaveLength(0);
    const beforeJournal = await journal();
    const migration = readFileSync(join(migrations,"0222_solver_evidence_artifact_owner_indexes.sql"), "utf8");
    await expect(db.unsafe(migration)).rejects.toThrow(/Prepare populated evidence tables/);

    // A same-named object with the wrong key must survive operator retries.
    await db.unsafe(`CREATE INDEX ${simIndex} ON solver_evidence_artifacts(airfoil_id)`);
    await expect(prepareSolverEvidenceOwnerIndexes(db)).rejects.toThrow(/differs/);
    await expect(db.unsafe(migration)).rejects.toThrow(/Catalog identity/);
    expect((await db`SELECT pg_get_indexdef(${simIndex}::regclass) AS def`)[0].def).toContain("(airfoil_id)");
    await db.unsafe("DROP INDEX " + simIndex);

    const writer = await db.reserve();
    await writer.unsafe("BEGIN");
    let build: Promise<unknown> | undefined;
    try {
      await writer`UPDATE solver_evidence_artifacts SET role=role WHERE storage_key='both'`;
      build = prepareSolverEvidenceOwnerIndexes(db).catch(error => error);
      let builder: number | undefined;
      for (let i = 0; i < 200 && builder === undefined; i++) {
        const [entry] = await db`SELECT p.pid FROM pg_stat_progress_create_index p JOIN pg_stat_activity a ON a.pid=p.pid
          JOIN pg_index i ON i.indexrelid=p.index_relid WHERE p.datname=current_database()
          AND a.application_name='evidence-owner-index-test' AND p.relid='public.solver_evidence_artifacts'::regclass
          AND p.index_relid=to_regclass(${"public." + simIndex}) AND NOT i.indisvalid`;
        builder = entry?.pid;
        if (builder === undefined) await delay(25);
      }
      expect(builder).toBeDefined();
      await db.begin(async tx => {
        await tx.unsafe("SET LOCAL lock_timeout='1s'");
        expect(await tx`UPDATE solver_evidence_artifacts SET role=role WHERE storage_key='native' RETURNING id`).toHaveLength(1);
      });
      expect((await db`SELECT pg_cancel_backend(${builder!}) AS cancelled`)[0].cancelled).toBe(true);
    } finally {
      await writer.unsafe("ROLLBACK");
      writer.release();
    }
    expect(await build).toMatchObject({ code: "57014" });
    expect((await db`SELECT indisvalid FROM pg_index WHERE indexrelid=${simIndex}::regclass`)[0].indisvalid).toBe(false);
    expect((await prepareSolverEvidenceOwnerIndexes(db)).indexes).toEqual([
      { name: simIndex, action: "rebuilt" }, { name: engineIndex, action: "created" },
    ]);
    expect((await prepareSolverEvidenceOwnerIndexes(db)).indexes.map(i => i.action)).toEqual(["existing","existing"]);
    expect(await journal()).toEqual(beforeJournal);
    const migrator = postgres(url.toString(), { max: 1, connection: { lock_timeout: "1s" } });
    try {
      await db.begin(async tx => {
        await tx`UPDATE solver_evidence_artifacts SET role=role WHERE storage_key='native'`;
        await migrate(drizzle(migrator), { migrationsFolder: current });
      });
    } finally {
      await migrator.end();
    }
    expect((await journal()).length).toBe(beforeJournal.length + 1);
    expect(await owners()).toEqual(baseline);
  } finally {
    await db.end();
    await admin!.unsafe(`DROP DATABASE "${name}"`);
    rmSync(prior, { recursive: true, force: true });
    rmSync(current, { recursive: true, force: true });
  }
}, 120_000);

describe("0067 solver evidence object storage migration", () => {
  it("leaves every legacy artifact row unchanged and creates no invented archive", async () => {
    if (!client) throw new Error("migration test database is unavailable");
    const artifactsAfter = await client`
      SELECT id::text, result_id::text, result_attempt_id::text, kind::text,
             field, role, storage_key, mime_type, sha256, byte_size::text,
             metadata, method_key, solver_implementation_id::text,
             "createdAt"::text
      FROM solver_evidence_artifacts
      ORDER BY id
    `;
    expect(artifactsAfter).toEqual(legacyArtifactsBefore);
    const [counts] = await client<
      Array<{ blobs: number; archives: number; members: number }>
    >`
      SELECT
        (SELECT count(*)::int FROM solver_evidence_blobs) AS blobs,
        (SELECT count(*)::int FROM solver_evidence_archives) AS archives,
        (SELECT count(*)::int FROM solver_evidence_artifact_members) AS members
    `;
    expect(counts).toEqual({ blobs: 0, archives: 0, members: 0 });
  });

  it("stores one verified GCS zstd blob and rejects malformed or duplicate physical identity", async () => {
    if (!client) throw new Error("migration test database is unavailable");
    await insertBlob(
      IDS.blobA,
      `sha256/${STORED_SHA_A}/evidence.tar.zst`,
      "1780000000000001",
      STORED_SHA_A,
    );
    const [blob] = await client<
      Array<{
        backend: string;
        compression: string;
        crc32c: string;
        tarSha: string;
        metadata: Record<string, unknown>;
      }>
    >`
      SELECT backend::text, compression::text, crc32c,
             uncompressed_tar_sha256 AS "tarSha", metadata
      FROM solver_evidence_blobs WHERE id = ${IDS.blobA}
    `;
    expect(blob).toEqual({
      backend: "gcs",
      compression: "zstd",
      crc32c: "ImIEBA==",
      tarSha: TAR_SHA,
      metadata: { verifiedBy: "test" },
    });

    await expect(
      client.unsafe(`
        INSERT INTO solver_evidence_blobs
          (backend, bucket, object_key, generation, compression, mime_type,
           sha256, byte_size, crc32c, uncompressed_tar_sha256,
           uncompressed_tar_byte_size, "verifiedAt")
        VALUES ('volume', 'not-valid-for-volume', 'bad.tar.zst', '1', 'zstd',
                'application/zstd', '${STORED_SHA_B}', 1, 'ImIEBA==',
                '${TAR_SHA}', 1, now())
      `),
    ).rejects.toThrow(/backend_shape/);

    await expect(
      client.unsafe(`
        INSERT INTO solver_evidence_blobs
          (backend, bucket, object_key, generation, compression, mime_type,
           sha256, byte_size, crc32c, uncompressed_tar_sha256,
           uncompressed_tar_byte_size, "verifiedAt")
        VALUES ('gcs', 'airfoils-pro-storage-bucket', 'bad-sha.tar.zst', '2',
                'zstd', 'application/zstd', 'ABC', 1, 'ImIEBA==',
                '${TAR_SHA}', 1, now())
      `),
    ).rejects.toThrow(/sha256_check/);

    await expect(
      client.unsafe(`
        INSERT INTO solver_evidence_blobs
          (backend, bucket, object_key, generation, compression, mime_type,
           sha256, byte_size, crc32c, uncompressed_tar_sha256,
           uncompressed_tar_byte_size, "verifiedAt")
        SELECT backend, bucket, object_key, generation, compression, mime_type,
               '${STORED_SHA_B}', byte_size, crc32c, uncompressed_tar_sha256,
               uncompressed_tar_byte_size, "verifiedAt"
        FROM solver_evidence_blobs WHERE id = '${IDS.blobA}'
      `),
    ).rejects.toThrow(/gcs_identity/);

    await expect(
      client.unsafe(`
        UPDATE solver_evidence_blobs SET metadata = '{"changed":true}'::jsonb
        WHERE id = '${IDS.blobA}'
      `),
    ).rejects.toThrow(/immutable/);
  });

  it("enforces exact attempt/source ownership and only one current archive", async () => {
    if (!client) throw new Error("migration test database is unavailable");
    await insertBlob(
      IDS.blobB,
      `sha256/${STORED_SHA_B}/evidence.tar.zst`,
      "1780000000000002",
      STORED_SHA_B,
    );
    await client.unsafe(`
      INSERT INTO solver_evidence_archives
        (id, result_id, result_attempt_id, source_artifact_id, blob_id)
      VALUES
        ('${IDS.archiveA}', '${IDS.resultA}', '${IDS.attemptA}',
         '${IDS.bundleA}', '${IDS.blobA}')
    `);

    await expect(
      client.unsafe(`
        INSERT INTO solver_evidence_archives
          (result_id, result_attempt_id, source_artifact_id, blob_id)
        VALUES ('${IDS.resultA}', '${IDS.attemptA}', '${IDS.bundleA}',
                '${IDS.blobB}')
      `),
    ).rejects.toThrow(/current_attempt/);

    await expect(
      client.unsafe(`
        INSERT INTO solver_evidence_archives
          (result_id, result_attempt_id, source_artifact_id, blob_id,
           state, "supersededAt")
        VALUES ('${IDS.resultA}', '${IDS.attemptA}', '${IDS.bundleB}',
                '${IDS.blobB}', 'superseded', now())
      `),
    ).rejects.toThrow(/exact owned bundle artifact/);

    await expect(
      client.unsafe(`
        INSERT INTO solver_evidence_archives
          (result_id, result_attempt_id, source_artifact_id, blob_id,
           state, "supersededAt")
        VALUES ('${IDS.resultA}', '${IDS.attemptB}', '${IDS.bundleB}',
                '${IDS.blobB}', 'superseded', now())
      `),
    ).rejects.toThrow(/exact owned bundle artifact/);

    await client.unsafe(`
      UPDATE solver_evidence_archives
      SET state = 'superseded', "supersededAt" = now()
      WHERE id = '${IDS.archiveA}';
      INSERT INTO solver_evidence_archives
        (id, result_id, result_attempt_id, source_artifact_id, blob_id)
      VALUES
        ('${IDS.archiveB}', '${IDS.resultA}', '${IDS.attemptA}',
         '${IDS.bundleA}', '${IDS.blobB}');
      UPDATE solver_evidence_archives
      SET superseded_by_archive_id = '${IDS.archiveB}'
      WHERE id = '${IDS.archiveA}';
    `);
    const archives = await client<
      Array<{ id: string; state: string; successor: string | null }>
    >`
      SELECT id::text, state::text,
             superseded_by_archive_id::text AS successor
      FROM solver_evidence_archives ORDER BY id
    `;
    expect(archives).toEqual([
      { id: IDS.archiveA, state: "superseded", successor: IDS.archiveB },
      { id: IDS.archiveB, state: "current", successor: null },
    ]);
    await expect(
      client.unsafe(`
        UPDATE solver_evidence_archives
        SET state = 'current', "supersededAt" = NULL,
            superseded_by_archive_id = NULL
        WHERE id = '${IDS.archiveA}'
      `),
    ).rejects.toThrow(/cannot become current|immutable/);
  });

  it("maps logical artifacts to safe archive members without cross-attempt leakage", async () => {
    if (!client) throw new Error("migration test database is unavailable");
    await client.unsafe(`
      INSERT INTO solver_evidence_artifact_members
        (archive_id, artifact_id, member_path)
      VALUES
        ('${IDS.archiveB}', '${IDS.memberA}', 'evidence/VTK/0/U.vtu')
    `);
    const [member] = await client<
      Array<{
        memberPath: string;
        artifactStorageKey: string;
        archiveObjectKey: string;
        solverImplementationId: string;
      }>
    >`
      SELECT member.member_path AS "memberPath",
             artifact.storage_key AS "artifactStorageKey",
             blob.object_key AS "archiveObjectKey",
             source.solver_implementation_id::text AS "solverImplementationId"
      FROM solver_evidence_artifact_members member
      JOIN solver_evidence_archives archive ON archive.id = member.archive_id
      JOIN solver_evidence_blobs blob ON blob.id = archive.blob_id
      JOIN solver_evidence_artifacts artifact ON artifact.id = member.artifact_id
      JOIN solver_evidence_artifacts source ON source.id = archive.source_artifact_id
      WHERE member.archive_id = ${IDS.archiveB}
    `;
    expect(member).toEqual({
      memberPath: "evidence/VTK/0/U.vtu",
      artifactStorageKey: "legacy/a/VTK/0/U.vtu",
      archiveObjectKey: `sha256/${STORED_SHA_B}/evidence.tar.zst`,
      solverImplementationId: OPENCFD_2606_SOLVER_IMPLEMENTATION_ID,
    });

    await expect(
      client.unsafe(`
        INSERT INTO solver_evidence_artifact_members
          (archive_id, artifact_id, member_path)
        VALUES ('${IDS.archiveB}', '${IDS.bundleB}', 'foreign/bundle.tar.gz')
      `),
    ).rejects.toThrow(/same exact result attempt/);
    await expect(
      client.unsafe(`
        INSERT INTO solver_evidence_artifact_members
          (archive_id, artifact_id, member_path)
        VALUES ('${IDS.archiveB}', '${IDS.memberA2}', '../solver.log')
      `),
    ).rejects.toThrow(/path_check/);

    await expect(
      client.unsafe(`
        UPDATE solver_evidence_artifacts
        SET sha256 = '${"2".repeat(64)}'
        WHERE id = '${IDS.memberA}'
      `),
    ).rejects.toThrow(/linked solver evidence artifacts are immutable/);
    await expect(
      client.unsafe(`
        UPDATE solver_evidence_artifacts
        SET storage_key = 'rewritten/source.tar.zst'
        WHERE id = '${IDS.bundleA}'
      `),
    ).rejects.toThrow(/linked solver evidence artifacts are immutable/);
  });
});

it("prepares 0244 online without losing failed manifests and repairs only its own interrupted covering index", async () => {
  const name = dbName + "_archives", url = new URL(targetUrl);
  url.pathname = "/" + name;
  await admin!.unsafe(`CREATE DATABASE "${name}"`);
  const db = postgres(url.toString(), {max:5,connection:{application_name:"archive-index-fixture"}});
  const manifestIndex = "result_attempts_archive_manifest_idx";
  const receiptIndex = "progressive_worker_hub_archive_candidates_idx";
  const migration = readFileSync(join(migrations,"0244_progressive_archive_selection_indexes.sql"),"utf8");
  try {
    await db`CREATE TABLE result_attempts (id uuid PRIMARY KEY,sim_job_id uuid NOT NULL,status text,regime text,evidence_payload jsonb)`;
    await db`CREATE TABLE progressive_worker_hub_receipts (sim_job_id uuid,point_content_signature text,
      result_attempt_id uuid,delivered_at timestamptz,receipt jsonb)`;
    await db`INSERT INTO result_attempts SELECT md5(variant)::uuid,md5(variant)::uuid,
      CASE WHEN variant='failed' THEN 'failed' ELSE 'done' END,'rans',payload FROM (VALUES
      ('complete','{"evidence_artifacts":[{"kind":"manifest","byte_size":42}]}'::jsonb),
      ('failed','{"evidence_artifacts":[{"kind":"manifest"}]}'::jsonb),
      ('incomplete','{"evidence_artifacts":[null,{"kind":"manifest","byte_size":"broken"}]}'::jsonb),
      ('object','{"evidence_artifacts":{"kind":"manifest"}}'::jsonb),
      ('nested','{"evidence_artifacts":[[{"kind":"manifest"}]]}'::jsonb),
      ('no-manifest','{"evidence_artifacts":[{"kind":"log"}]}'::jsonb)) fixture(variant,payload)`;
    await db`INSERT INTO progressive_worker_hub_receipts
      SELECT sim_job_id,md5(id::text),id,timestamptz '2026-01-01','{"unchanged":true}'::jsonb FROM result_attempts`;
    const snapshot = () => db`SELECT to_jsonb(attempt) value FROM result_attempts attempt ORDER BY id`;
    const before = await snapshot();
    const receipts = () => db`SELECT to_jsonb(receipt) value FROM progressive_worker_hub_receipts receipt ORDER BY sim_job_id`;
    const beforeReceipts = await receipts();
    const eligible = () => db`SELECT id FROM result_attempts WHERE EXISTS (
      SELECT FROM jsonb_array_elements(CASE WHEN jsonb_typeof(evidence_payload->'evidence_artifacts')='array'
        THEN evidence_payload->'evidence_artifacts' ELSE '[]'::jsonb END) artifact WHERE artifact->>'kind'='manifest') ORDER BY id`;
    const expected = await eligible();
    expect(expected).toHaveLength(3);
    expect((await prepareProgressiveArchiveSelectionIndexes(db)).indexes).toEqual([
      {name:manifestIndex,action:"created"},{name:receiptIndex,action:"created"},
    ]);
    expect((await prepareProgressiveArchiveSelectionIndexes(db)).indexes).toEqual([
      {name:manifestIndex,action:"existing"},{name:receiptIndex,action:"existing"},
    ]);
    const prepared = await promisify(execFile)(process.execPath,
      ["--import","tsx",resolve(here,"../src/migrate.ts"),"--prepare-worker-archive-indexes"],
      {cwd:resolve(here,"../../.."),env:{...process.env,DATABASE_URL:url.toString()},timeout:30_000});
    expect(JSON.parse(prepared.stdout).indexes).toEqual([
      {name:manifestIndex,action:"existing"},{name:receiptIndex,action:"existing"},
    ]);
    expect((await db`SELECT to_regclass('drizzle.__drizzle_migrations') journal`)[0].journal).toBeNull();
    // A name collision must not cause the preparer to replace a different
    // predicate, even if its key columns look correct.
    await db.unsafe("DROP INDEX " + manifestIndex);
    await db.unsafe(`CREATE INDEX ${manifestIndex} ON result_attempts(sim_job_id,id) WHERE status='done'`);
    await expect(prepareProgressiveArchiveSelectionIndexes(db)).rejects.toThrow(/differs/);
    expect((await db`SELECT pg_get_indexdef(to_regclass(${manifestIndex})) definition`)[0].definition).toContain("status = 'done'");
    await db.unsafe("DROP INDEX " + manifestIndex);
    expect((await prepareProgressiveArchiveSelectionIndexes(db)).indexes).toEqual([
      {name:manifestIndex,action:"created"},{name:receiptIndex,action:"existing"},
    ]);

    await db.unsafe("DROP INDEX " + receiptIndex);
    const writer = await db.reserve();
    let building: Promise<unknown> | undefined;
    try {
      await writer.unsafe("BEGIN");
      await writer.unsafe("LOCK TABLE progressive_worker_hub_receipts IN ROW EXCLUSIVE MODE");
      building = db.unsafe(migration.split("--> statement-breakpoint")[1]
        .replace("CREATE INDEX IF NOT EXISTS","CREATE INDEX CONCURRENTLY")).execute().catch(error => error);
      let pid: number | undefined;
      for (let i=0;i<250 && pid===undefined;i++) {
        const [progress] = await db`SELECT p.pid FROM pg_stat_progress_create_index p JOIN pg_index i ON i.indexrelid=p.index_relid
          WHERE p.datid=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND p.index_relid=to_regclass(${"public."+receiptIndex}) AND NOT i.indisvalid`;
        pid = progress?.pid;
        if (pid===undefined) await delay(20);
      }
      expect(pid).toBeDefined();
      await expect(prepareProgressiveArchiveSelectionIndexes(db)).rejects.toThrow(/still active/);
      expect((await db`SELECT pg_cancel_backend(${pid!}) cancelled`)[0].cancelled).toBe(true);
    } finally {
      await writer.unsafe("ROLLBACK");
      writer.release();
      await building;
    }
    expect(await building).toMatchObject({code:"57014"});
    expect((await db`SELECT indisvalid FROM pg_index WHERE indexrelid=to_regclass(${receiptIndex})`)[0].indisvalid).toBe(false);
    expect((await prepareProgressiveArchiveSelectionIndexes(db)).indexes).toEqual([
      {name:manifestIndex,action:"existing"},{name:receiptIndex,action:"rebuilt"},
    ]);
    await db.unsafe(migration);
    expect(await eligible()).toEqual(expected);
    expect(await db`SELECT id FROM result_attempts
      WHERE evidence_payload @> '{"evidence_artifacts":[{"kind":"manifest"}]}'::jsonb
        AND EXISTS (SELECT FROM jsonb_array_elements(CASE WHEN jsonb_typeof(evidence_payload->'evidence_artifacts')='array'
          THEN evidence_payload->'evidence_artifacts' ELSE '[]'::jsonb END) artifact WHERE artifact->>'kind'='manifest') ORDER BY id`).toEqual(expected);
    expect(await snapshot()).toEqual(before);
    expect(await receipts()).toEqual(beforeReceipts);
    expect((await prepareProgressiveArchiveSelectionIndexes(db)).indexes.map(index => index.action)).toEqual(["existing","existing"]);
  } finally {
    await db.end();
    await admin!.unsafe(`DROP DATABASE "${name}"`);
  }
},120_000);

it("prepares 0251 online with the exact unresolved unleased predicate and preserves every scheduling row", async () => {
  const name = dbName + "_precise_gaps", url = new URL(targetUrl);
  url.pathname = "/" + name;
  await admin!.unsafe(`CREATE DATABASE "${name}"`);
  const db = postgres(url.toString(), { max: 5 });
  const index = "progressive_cfd_units_unresolved_precise_idx";
  const migration = readFileSync(join(migrations, "0251_progressive_unresolved_precise_index.sql"), "utf8");
  try {
    expect(await prepareProgressiveUnresolvedPreciseIndex(db)).toEqual({ tablePresent: false, indexes: [] });
    await db`CREATE TABLE progressive_cfd_units (id uuid PRIMARY KEY,work_id uuid NOT NULL,
      state text NOT NULL,error text,lease_token uuid,lease_owner text,lease_until timestamptz)`;
    await db`INSERT INTO progressive_cfd_units
      SELECT md5(label)::uuid,md5('work')::uuid,state,error,
        CASE WHEN label IN ('token-only','leased') THEN md5(label)::uuid END,
        CASE WHEN label IN ('owner-only','leased') THEN 'owner' END,
        CASE WHEN label IN ('until-only','leased') THEN timestamptz '2030-01-01' END
      FROM (VALUES
        ('eligible-a','gap','precise evidence remains unresolved'),
        ('eligible-b','gap','precise evidence remains unresolved'),
        ('wrong-state','pending','precise evidence remains unresolved'),
        ('wrong-error','gap','another gap'),
        ('no-error','gap',NULL),
        ('token-only','gap','precise evidence remains unresolved'),
        ('owner-only','gap','precise evidence remains unresolved'),
        ('until-only','gap','precise evidence remains unresolved'),
        ('leased','leased','precise evidence remains unresolved')) fixture(label,state,error)`;
    const snapshot = () => db`SELECT to_jsonb(unit) value FROM progressive_cfd_units unit ORDER BY id`;
    const before = await snapshot();
    const eligible = () => db`SELECT id FROM progressive_cfd_units
      WHERE state='gap' AND error='precise evidence remains unresolved'
        AND lease_token IS NULL AND lease_owner IS NULL AND lease_until IS NULL ORDER BY id`;
    const expected = await db`SELECT md5(label)::uuid AS id FROM (VALUES ('eligible-a'),('eligible-b')) fixture(label) ORDER BY id`;
    expect(await eligible()).toEqual(expected);
    // The transactional versioned migration and online preflight must install
    // precisely the same catalog definition on fresh and populated tables.
    await db.begin(transaction => transaction.unsafe(migration));
    const definition = async () => (await db`SELECT pg_get_indexdef(to_regclass(${"public." + index})) AS definition`)[0].definition;
    const canonical = await definition();
    expect(canonical).toBe("CREATE INDEX " + index + " ON public.progressive_cfd_units USING btree (work_id, id) WHERE " +
      "((state = 'gap'::text) AND (error = 'precise evidence remains unresolved'::text) AND " +
      "(lease_token IS NULL) AND (lease_owner IS NULL) AND (lease_until IS NULL))");
    await db.unsafe("DROP INDEX " + index);
    expect(await prepareProgressiveUnresolvedPreciseIndex(db)).toEqual({
      tablePresent: true, indexes: [{ name: index, action: "created" }],
    });
    expect(await definition()).toBe(canonical);
    expect((await prepareProgressiveUnresolvedPreciseIndex(db)).indexes).toEqual([{ name: index, action: "existing" }]);
    const prepared = await promisify(execFile)(process.execPath,
      ["--import", "tsx", resolve(here, "../src/migrate.ts"), "--prepare-unresolved-precise-index"],
      { cwd: resolve(here, "../../.."), env: { ...process.env, DATABASE_URL: url.toString() }, timeout: 30_000 });
    expect(JSON.parse(prepared.stdout)).toEqual({ tablePresent: true, indexes: [{ name: index, action: "existing" }] });
    expect((await db`SELECT to_regclass('drizzle.__drizzle_migrations') journal`)[0].journal).toBeNull();

    await db.unsafe("DROP INDEX " + index);
    const writer = await db.reserve();
    let building: Promise<unknown> | undefined;
    try {
      await writer.unsafe("BEGIN");
      await writer.unsafe("LOCK TABLE progressive_cfd_units IN ROW EXCLUSIVE MODE");
      building = db.unsafe(migration.replace("CREATE INDEX IF NOT EXISTS", "CREATE INDEX CONCURRENTLY"))
        .execute().catch(error => error);
      let pid: number | undefined;
      for (let i = 0; i < 250 && pid === undefined; i++) {
        const [progress] = await db`SELECT p.pid FROM pg_stat_progress_create_index p JOIN pg_index i ON i.indexrelid=p.index_relid
          WHERE p.datid=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND p.index_relid=to_regclass(${"public." + index}) AND NOT i.indisvalid`;
        pid = progress?.pid;
        if (pid === undefined) await delay(20);
      }
      expect(pid).toBeDefined();
      await expect(prepareProgressiveUnresolvedPreciseIndex(db)).rejects.toThrow(/still active/);
      // The concurrent build must allow an unrelated writer to keep using the
      // populated table even while its own older writer is holding it open.
      await db.begin(async transaction => {
        await transaction.unsafe("SET LOCAL lock_timeout='1s'");
        expect(await transaction`UPDATE progressive_cfd_units SET error=error WHERE id=md5('wrong-error')::uuid RETURNING id`).toHaveLength(1);
      });
      expect((await db`SELECT pg_cancel_backend(${pid!}) cancelled`)[0].cancelled).toBe(true);
    } finally {
      await writer.unsafe("ROLLBACK");
      writer.release();
      await building;
    }
    expect(await building).toMatchObject({ code: "57014" });
    expect((await db`SELECT indisvalid FROM pg_index WHERE indexrelid=to_regclass(${"public." + index})`)[0].indisvalid).toBe(false);
    expect((await prepareProgressiveUnresolvedPreciseIndex(db)).indexes).toEqual([{ name: index, action: "rebuilt" }]);
    expect(await definition()).toBe(canonical);

    await db.unsafe("DROP INDEX " + index);
    await db.unsafe(`CREATE INDEX ${index} ON public.progressive_cfd_units(work_id,id) WHERE state='gap'`);
    const collision = await definition();
    await expect(prepareProgressiveUnresolvedPreciseIndex(db)).rejects.toThrow(/differs/);
    expect(await definition()).toBe(collision);
    await db.unsafe("DROP INDEX " + index);
    expect((await prepareProgressiveUnresolvedPreciseIndex(db)).indexes).toEqual([{ name: index, action: "created" }]);
    await db.begin(transaction => transaction.unsafe(migration));
    expect(await definition()).toBe(canonical);
    expect(await eligible()).toEqual(expected);
    expect(await snapshot()).toEqual(before);
    expect((await prepareProgressiveUnresolvedPreciseIndex(db)).indexes).toEqual([{ name: index, action: "existing" }]);
    expect(await db`SELECT indexname FROM pg_indexes WHERE schemaname='public' AND tablename='progressive_cfd_units' ORDER BY indexname`)
      .toEqual([{ indexname: "progressive_cfd_units_pkey" }, { indexname: index }]);
  } finally {
    await db.end();
    await admin!.unsafe(`DROP DATABASE "${name}"`);
  }
}, 120_000);

it("prepares 0252 online, retains all path owners, refuses drift and repairs only its interrupted indexes", async () => {
  const name = dbName + "_retention_paths", url = new URL(targetUrl);
  url.pathname = "/" + name;
  await admin!.unsafe(`CREATE DATABASE "${name}"`);
  const db = postgres(url.toString(), { max: 5 });
  const migration = readFileSync(join(migrations, "0252_retention_directory_indexes.sql"), "utf8");
  const indexes = ["solver_evidence_artifacts_path_job_idx", "result_media_path_job_idx", "field_render_cache_path_job_idx",
    "remote_asset_references_local_path_job_idx", "remote_asset_references_cached_path_job_idx"];
  const definitions = () => db`SELECT indexname,indexdef FROM pg_indexes WHERE schemaname='public'
    AND indexname=ANY(${indexes}::text[]) ORDER BY indexname`;
  try {
    expect(await prepareRetentionDirectoryIndexes(db)).toEqual({ tablePresent: false, indexes: [] });
    await db`CREATE TABLE solver_evidence_artifacts(id text PRIMARY KEY,engine_job_id text,storage_key text NOT NULL)`;
    await db`CREATE TABLE result_media(id text PRIMARY KEY,storage_key text NOT NULL)`;
    await db`CREATE TABLE field_render_cache(id text PRIMARY KEY,storage_key text NOT NULL)`;
    await db`CREATE TABLE remote_asset_references(id text PRIMARY KEY,local_storage_key text NOT NULL,cached_storage_key text)`;
    await db`INSERT INTO solver_evidence_artifacts
      SELECT i::text,'engine-'||i,'jobs/engine-'||i||'/manifest.json' FROM generate_series(1,4096) i`;
    await db`INSERT INTO solver_evidence_artifacts VALUES
      ('null-owner',NULL,'jobs/non-uuid%_é/raw'),('different-owner','elsewhere','jobs/non-uuid%_é/raw'),
      ('no-final-slash',NULL,'jobs/no-final-slash'),('empty-component',NULL,'jobs//raw'),
      ('dot-component',NULL,'jobs/../raw'),('wrong-root',NULL,'jobs-other/non-uuid%_é/raw'),
      ('upper-root',NULL,'JOBS/non-uuid%_é/raw'),('leading-root',NULL,'/jobs/non-uuid%_é/raw'),
      ('engine-only','non-job-owner','sync-imports/original'),('no-path-owner',NULL,'sync-imports/other')`;
    await db`INSERT INTO result_media SELECT id,storage_key FROM solver_evidence_artifacts`;
    await db`INSERT INTO field_render_cache SELECT id,storage_key FROM solver_evidence_artifacts`;
    await db`INSERT INTO remote_asset_references SELECT id,storage_key,
      CASE WHEN id='engine-only' THEN NULL ELSE 'jobs/cached-'||id||'/original' END FROM solver_evidence_artifacts`;
    const snapshot = async () => Promise.all([
      db`SELECT to_jsonb(a) value FROM solver_evidence_artifacts a ORDER BY id`,
      db`SELECT to_jsonb(m) value FROM result_media m ORDER BY id`,
      db`SELECT to_jsonb(c) value FROM field_render_cache c ORDER BY id`,
      db`SELECT to_jsonb(r) value FROM remote_asset_references r ORDER BY id`,
    ]);
    const before = await snapshot();
    await db.begin(transaction => transaction.unsafe(migration));
    const canonical = await definitions();
    expect(canonical).toHaveLength(indexes.length);
    expect(canonical.find(row => row.indexname === indexes[0])?.indexdef).toContain(
      "WHERE (starts_with(storage_key, 'jobs/'::text) AND (engine_job_id IS DISTINCT FROM split_part(storage_key, '/'::text, 2)))");
    for (const index of indexes) await db.unsafe("DROP INDEX public." + index);
    expect(await prepareRetentionDirectoryIndexes(db)).toEqual({ tablePresent: true,
      indexes: indexes.map(name => ({ name, action: "created" })) });
    expect(await definitions()).toEqual(canonical);
    expect((await prepareRetentionDirectoryIndexes(db)).indexes).toEqual(indexes.map(name => ({ name, action: "existing" })));
    const prepared = await promisify(execFile)(process.execPath,
      ["--import", "tsx", resolve(here, "../src/migrate.ts"), "--prepare-retention-directory-indexes"],
      { cwd: resolve(here, "../../.."), env: { ...process.env, DATABASE_URL: url.toString() }, timeout: 30_000 });
    expect(JSON.parse(prepared.stdout)).toEqual({ tablePresent: true,
      indexes: indexes.map(name => ({ name, action: "existing" })) });
    expect((await db`SELECT to_regclass('drizzle.__drizzle_migrations') journal`)[0].journal).toBeNull();

    // The tiny artifact index excludes the 4096 ordinary matching-engine rows,
    // but retains inherited NULLs and disagreements, including malformed paths.
    expect(await db`SELECT id FROM solver_evidence_artifacts WHERE starts_with(storage_key,'jobs/')
      AND engine_job_id IS DISTINCT FROM split_part(storage_key,'/',2) ORDER BY id`).toEqual(
      ["different-owner", "dot-component", "empty-component", "no-final-slash", "null-owner"].map(id => ({ id })));
    for (const key of ["engine-1", "non-uuid%_é", "elsewhere", "no-final-slash", "", "..", "non-job-owner", "missing"]) {
      const prefix = `jobs/${key}/`;
      const [owners] = await db`SELECT ARRAY(SELECT id FROM solver_evidence_artifacts
        WHERE engine_job_id=${key} OR starts_with(storage_key,${prefix}) ORDER BY id) legacy,
        ARRAY(SELECT id FROM solver_evidence_artifacts
        WHERE engine_job_id=${key} OR (starts_with(storage_key,'jobs/')
          AND engine_job_id IS DISTINCT FROM split_part(storage_key,'/',2)
          AND split_part(storage_key,'/',2)=${key} AND starts_with(storage_key,${prefix})) ORDER BY id) indexed`;
      expect(owners.indexed).toEqual(owners.legacy);
    }
    // Deliberately wrong definitions must be preserved and rejected for EVERY
    // member, rather than silently accepting a same-name but broader index.
    for (const index of indexes) {
      const table = index.startsWith("solver_") ? "solver_evidence_artifacts" :
        index.startsWith("result_") ? "result_media" : index.startsWith("field_") ? "field_render_cache" : "remote_asset_references";
      await db.unsafe("DROP INDEX public." + index);
      await db.unsafe(`CREATE INDEX ${index} ON public.${table}(id)`);
      const collision = await definitions();
      await expect(prepareRetentionDirectoryIndexes(db)).rejects.toThrow(/differs/);
      expect(await definitions()).toEqual(collision);
      await db.unsafe("DROP INDEX public." + index);
      expect((await prepareRetentionDirectoryIndexes(db)).indexes.find(row => row.name === index)?.action).toBe("created");
    }

    const index = indexes[0]!;
    await db.unsafe("DROP INDEX public." + index);
    const writer = await db.reserve();
    let building: Promise<unknown> | undefined;
    try {
      await writer.unsafe("BEGIN");
      await writer.unsafe("LOCK TABLE solver_evidence_artifacts IN ROW EXCLUSIVE MODE");
      building = db.unsafe(`CREATE INDEX CONCURRENTLY ${index} ON public.solver_evidence_artifacts
        (split_part(storage_key,'/',2)) WHERE starts_with(storage_key,'jobs/')
          AND engine_job_id IS DISTINCT FROM split_part(storage_key,'/',2)`).execute().catch(error => error);
      let pid: number | undefined;
      for (let i = 0; i < 250 && pid === undefined; i++) {
        const [progress] = await db`SELECT p.pid FROM pg_stat_progress_create_index p JOIN pg_index i ON i.indexrelid=p.index_relid
          WHERE p.datid=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND p.index_relid=to_regclass(${"public." + index}) AND NOT i.indisvalid`;
        pid = progress?.pid;
        if (pid === undefined) await delay(20);
      }
      expect(pid).toBeDefined();
      await expect(prepareRetentionDirectoryIndexes(db)).rejects.toThrow(/still active/);
      await db.begin(async transaction => {
        await transaction.unsafe("SET LOCAL lock_timeout='1s'");
        expect(await transaction`UPDATE solver_evidence_artifacts SET storage_key=storage_key WHERE id='null-owner' RETURNING id`).toHaveLength(1);
      });
      expect((await db`SELECT pg_cancel_backend(${pid!}) cancelled`)[0].cancelled).toBe(true);
    } finally {
      await writer.unsafe("ROLLBACK");
      writer.release();
      await building;
    }
    expect(await building).toMatchObject({ code: "57014" });
    expect((await db`SELECT indisvalid FROM pg_index WHERE indexrelid=to_regclass(${"public." + index})`)[0].indisvalid).toBe(false);
    expect((await prepareRetentionDirectoryIndexes(db)).indexes).toEqual(indexes.map(name => ({ name,
      action: name === index ? "rebuilt" : "existing" })));
    await db.begin(transaction => transaction.unsafe(migration));
    expect(await definitions()).toEqual(canonical);
    expect(await snapshot()).toEqual(before);
  } finally {
    await db.end();
    await admin!.unsafe(`DROP DATABASE "${name}"`);
  }
}, 120_000);

it("normal migrate prepares 0223 online from the pre-0198 report schema with the exact ordered journal", async () => {
  const name = dbName + "_0197";
  const url = new URL(targetUrl);
  url.pathname = "/" + name;
  const prior = makeMigrationFolder(197);
  await admin!.unsafe(`CREATE DATABASE "${name}"`);
  const db = postgres(url.toString(), { max: 1 });
  try {
    await migrate(drizzle(db), { migrationsFolder: prior });
    const columns = () => db`SELECT c.relname AS name, EXISTS (
      SELECT FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attname='result_payload_hash'
        AND NOT a.attisdropped) AS has_payload
      FROM pg_class c WHERE c.oid IN ('public.progressive_worker_reports'::regclass,
        'public.progressive_remote_reports'::regclass) ORDER BY c.relname`;
    const expected = (has_payload: boolean) =>
      ["progressive_remote_reports", "progressive_worker_reports"].map(name => ({ name, has_payload }));
    expect([...(await columns())]).toEqual(expected(false));
    await promisify(execFile)(process.execPath, ["--import", "tsx", resolve(here, "../src/migrate.ts")], {
      cwd: resolve(here, "../../.."),
      env: { ...process.env, DATABASE_URL: url.toString() },
      timeout: 90_000,
    });
    expect([...(await columns())]).toEqual(expected(true));
    const actual = await db`SELECT hash, created_at::text AS created_at
      FROM drizzle.__drizzle_migrations ORDER BY id`;
    expect([...actual]).toEqual(readMigrationFiles({ migrationsFolder: migrations }).map(m => ({
      hash: m.hash, created_at: String(m.folderMillis),
    })));
  } finally {
    await db.end();
    await admin!.unsafe(`DROP DATABASE "${name}"`);
    rmSync(prior, { recursive: true, force: true });
  }
}, 120_000);

it("normal migrate prepares 0223 online, recovers an interrupted build and preserves real FK protection", async () => {
  const name = dbName + "_payloads",
    url = new URL(targetUrl);
  url.pathname = "/" + name;
  const prior = makeMigrationFolder(222),
    job = randomUUID();
  await admin!.unsafe(`CREATE DATABASE "${name}"`);
  const db = postgres(url.toString(), {
    max: 5,
    connection: { application_name: "payload-index-fixture" },
  });
  const worker = "progressive_worker_reports_result_payload_hash_idx",
    remote = "progressive_remote_reports_result_payload_hash_idx";
  const runScript = (script: string, args: string[] = []) =>
    promisify(execFile)(
      process.execPath,
      ["--import", "tsx", resolve(here, "../../..", script), ...args],
      {
        cwd: resolve(here, "../../.."),
        env: { ...process.env, DATABASE_URL: url.toString() },
        timeout: 90_000,
      },
    );
  const normal = () => runScript("packages/db/src/migrate.ts");
  const prepareRanks = () => runScript("scripts/deploy/prepare-terminal-rank-reference-indexes.ts", ["--apply"]);
  const rankIndexes = () => db`SELECT c.oid::text AS oid,c.relname AS name,
    pg_get_indexdef(c.oid) AS definition,i.indisvalid AND i.indisready AND i.indislive AS usable
    FROM pg_class c JOIN pg_index i ON i.indexrelid=c.oid
    WHERE c.relnamespace='public'::regnamespace
      AND c.relname=ANY(${terminalRankReferenceIndexes.map(spec => spec.name)}::text[])
    ORDER BY c.relname`;
  const countJournal = async () =>
    Number(
      (await db`SELECT count(*) AS n FROM drizzle.__drizzle_migrations`)[0].n,
    );
  const readJournal = () => db`SELECT id, hash, created_at::text AS created_at
    FROM drizzle.__drizzle_migrations ORDER BY id`;
  const expectedJournal = readMigrationFiles({ migrationsFolder: migrations }).map(m => ({
    hash: m.hash, created_at: String(m.folderMillis),
  }));
  try {
    await migrate(drizzle(db), { migrationsFolder: prior });
    const n = await countJournal();
    await db`INSERT INTO categories(id,slug,name,path) VALUES(${IDS.category},'payload-fk-test','Payload FK','payload-fk-test')`;
    await db`INSERT INTO airfoils(id,slug,name,category_id,source,points) VALUES(${IDS.airfoil},'payload-fk-test','Payload FK',${IDS.category},'test-coordinates','[{"x":1,"y":0},{"x":0,"y":0},{"x":1,"y":0}]')`;
    await db`INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,job_kind,reference_chord_m,wave,status,total_cases,completed_cases,request_payload)
      VALUES(${job}::uuid,${job},${IDS.airfoil},'[]','targeted',1,1,'done',0,0,'{}')`;
    const [{ hash }] =
      await db`SELECT store_progressive_report_result('{"state":"failed","polars":[]}'::jsonb) AS hash`;
    await db`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,result_payload_hash)
      SELECT ${job}::uuid,i,encode(sha256(convert_to(i::text,'UTF8')),'hex'),
      jsonb_build_object('version',1,'executionId',${job}::text,'sequence',i,'result',CASE WHEN i=1 THEN '{"state":"failed"}'::jsonb ELSE 'null'::jsonb END),
      CASE WHEN i=1 THEN ${hash}::text END FROM generate_series(1,4096) i`;
    await db.unsafe("ANALYZE progressive_worker_reports");
    const identity = async () =>
      (
        await db`SELECT content_signature,resolve_progressive_report(report,result_payload_hash)::text AS original
      FROM progressive_worker_reports WHERE sim_job_id=${job} AND sequence=1`
      )[0];
    const before = await identity();
    await expect(
      db.unsafe(
        readFileSync(
          join(migrations, "0223_report_payload_reference_indexes.sql"),
          "utf8",
        ),
      ),
    ).rejects.toThrow(/prepare/i);
    await db.unsafe(
      `CREATE INDEX ${worker} ON progressive_worker_reports(sequence)`,
    );
    await expect(prepareReportPayloadReferenceIndexes(db)).rejects.toThrow(
      /differs/,
    );
    await db.unsafe("DROP INDEX " + worker);
    const writer = await db.reserve();
    let building: Promise<unknown> | undefined;
    try {
      await writer.unsafe("BEGIN");
      await writer`UPDATE progressive_worker_reports SET acknowledged_at=clock_timestamp() WHERE sim_job_id=${job} AND sequence=2`;
      building = db
        .unsafe(
          `CREATE INDEX CONCURRENTLY ${worker} ON public.progressive_worker_reports USING btree(result_payload_hash) WHERE result_payload_hash IS NOT NULL`,
        )
        .execute()
        .catch((e) => e);
      let pid: number | undefined;
      for (let i = 0; i < 250 && !pid; i++) {
        const [r] =
          await db`SELECT p.pid FROM pg_stat_progress_create_index p JOIN pg_index i ON i.indexrelid=p.index_relid
          WHERE p.datid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND p.index_relid=to_regclass(${"public." + worker}) AND NOT i.indisvalid`;
        pid = r?.pid;
        if (!pid) await delay(20);
      }
      expect(pid).toBeDefined();
      await expect(prepareReportPayloadReferenceIndexes(db)).rejects.toThrow(
        /still active/,
      );
      await db.begin(async (tx) => {
        await tx.unsafe("SET LOCAL lock_timeout='1s'");
        expect(
          await tx`UPDATE progressive_worker_reports SET acknowledged_at=clock_timestamp()
        WHERE sim_job_id=${job} AND sequence=3 RETURNING sequence`,
        ).toHaveLength(1);
      });
      expect((await db`SELECT pg_cancel_backend(${pid!}) AS ok`)[0].ok).toBe(
        true,
      );
    } finally {
      await writer.unsafe("ROLLBACK");
      writer.release();
    }
    expect(await building).toMatchObject({ code: "57014" });
    expect(
      (
        await db`SELECT indisvalid FROM pg_index WHERE indexrelid=to_regclass(${"public." + worker})`
      )[0].indisvalid,
    ).toBe(false);
    expect(await countJournal()).toBe(n);
    // 0261 deliberately requires explicit online preparation on populated
    // heaps. The ordinary migrator must not turn that maintenance into startup
    // work, even though it repairs the interrupted 0223 index automatically.
    const beforeRankJournal = await readJournal();
    await expect(normal()).rejects.toThrow(
      /Prepare terminal-rank index sim_jobs_rank_registrations_idx CONCURRENTLY before migrating populated sim_jobs/,
    );
    expect(await readJournal()).toEqual(beforeRankJournal);
    expect(await identity()).toEqual(before);
    expect(await rankIndexes()).toEqual([]);
    // A name alone is not preparation. Both entry points must refuse drift
    // without replacing that index, adding peers or advancing the journal.
    await db.unsafe("CREATE INDEX CONCURRENTLY sim_jobs_rank_registrations_idx ON public.sim_jobs USING btree(id)");
    const mismatchedRanks = await rankIndexes();
    await expect(normal()).rejects.toThrow(/Terminal-rank index sim_jobs_rank_registrations_idx is unusable, protected or differs/);
    await expect(prepareRanks()).rejects.toThrow(/Existing public.sim_jobs_rank_registrations_idx differs/);
    expect(await rankIndexes()).toEqual(mismatchedRanks);
    expect(await readJournal()).toEqual(beforeRankJournal);
    await db.unsafe("DROP INDEX CONCURRENTLY public.sim_jobs_rank_registrations_idx");
    const preparedRanks = JSON.parse((await prepareRanks()).stdout);
    expect(preparedRanks).toEqual({migration: 261, indexes: terminalRankReferenceIndexes.map(spec => ({name: spec.name, action: "created"}))});
    const installedRanks = await rankIndexes();
    expect(installedRanks).toHaveLength(terminalRankReferenceIndexes.length);
    expect(installedRanks.every(index => index.usable)).toBe(true);
    expect(await readJournal()).toEqual(beforeRankJournal);
    expect(await identity()).toEqual(before);
    await normal();
    expect(await rankIndexes()).toEqual(installedRanks);
    const [pointLookup] = await db`
      SELECT i.indisvalid AND i.indisready AND i.indislive AS usable,
        pg_get_expr(i.indpred, i.indrelid) AS predicate,
        ARRAY(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY keys(attnum, position)
          JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=keys.attnum
          ORDER BY keys.position) AS columns
      FROM pg_index i
      WHERE i.indexrelid=to_regclass('public.result_attempts_precise_candidate_idx')
        AND i.indrelid='public.result_attempts'::regclass
    `;
    expect(pointLookup).toMatchObject({
      usable: true, columns: ["id", "result_id", "sim_job_id"],
      predicate: expect.stringContaining("urans_full"),
    });
    expect((await prepareProgressiveUnresolvedPreciseIndex(db)).indexes).toEqual([
      { name: "progressive_cfd_units_unresolved_precise_idx", action: "existing" },
    ]);
    expect((await prepareRecentMediaIngestionIndex(db)).indexes).toEqual([
      { name: "sim_jobs_recent_media_ingestion_idx", action: "existing" },
    ]);
    expect((await prepareRetentionDirectoryIndexes(db)).indexes).toEqual([
      { name: "solver_evidence_artifacts_path_job_idx", action: "existing" },
      { name: "result_media_path_job_idx", action: "existing" },
      { name: "field_render_cache_path_job_idx", action: "existing" },
      { name: "remote_asset_references_local_path_job_idx", action: "existing" },
      { name: "remote_asset_references_cached_path_job_idx", action: "existing" },
    ]);
    const installedJournal = await readJournal();
    expect(installedJournal.length).toBeGreaterThan(n);
    expect(installedJournal.filter(row => row.created_at === "1795363913054")).toHaveLength(1);
    expect(installedJournal.map(({ hash, created_at }) => ({ hash, created_at }))).toEqual(expectedJournal);
    const cursorMigration = installedJournal.findIndex(row => row.created_at === "1795363913060");
    expect(cursorMigration).toBeGreaterThan(0);
    expect(installedJournal[cursorMigration + 1]?.created_at).toBe("1795363913061");
    const [deliveryIndex] = await db`SELECT EXISTS(SELECT FROM pg_attribute WHERE attrelid='sweeper_state'::regclass
      AND attname='closed_progressive_retention_after_id' AND NOT attisdropped) AS retention_cursor,
      to_regclass('public.progressive_worker_delivery_pending_point_idx') IS NOT NULL AS pending,
      to_regclass('public.progressive_worker_delivery_binding_order_idx') IS NOT NULL AS aliases,
      to_regclass('public.progressive_worker_delivery_diagnostics') IS NOT NULL AS dispositions`;
    expect(deliveryIndex).toEqual({retention_cursor:true,pending:true,aliases:true,dispositions:true});
    const [workerPolicy] = await db`SELECT hz_settled_receipts_enabled AS enabled,
      to_regprocedure('public.attempt_evidence_hz_settled_scope(uuid,uuid)') IS NOT NULL AS ready
      FROM attempt_evidence_storage_policy WHERE id=1`;
    expect(workerPolicy).toEqual({ enabled: false, ready: true });
    expect((await prepareReportPayloadReferenceIndexes(db)).indexes).toEqual([
      { name: worker, action: "existing" },
      { name: remote, action: "existing" },
    ]);
    const plan = await db.unsafe(
      `EXPLAIN(FORMAT JSON) SELECT 1 FROM ONLY public.progressive_worker_reports AS x WHERE $1 OPERATOR(pg_catalog.=) x.result_payload_hash FOR KEY SHARE OF x`,
      [hash],
    );
    expect(JSON.stringify(plan)).toContain(worker);
    expect(await identity()).toEqual(before);
    await expect(
      db`DELETE FROM progressive_report_result_payloads WHERE content_hash=${hash}`,
    ).rejects.toThrow(/referenced|foreign key/i);
    expect(await identity()).toEqual(before);
    await normal();
    expect(await rankIndexes()).toEqual(installedRanks);
    expect(await readJournal()).toEqual(installedJournal);
    console.info(JSON.stringify({ component:"normal-migration-repeat", count:installedJournal.length,
      retentionIndex:cursorMigration,deliveryIndex:cursorMigration+1,fullOrderedHashesAndTimestampsUnchanged:true }));
  } finally {
    await db.end();
    await admin!.unsafe(`DROP DATABASE "${name}"`);
    rmSync(prior, { recursive: true, force: true });
  }
}, 120_000);
