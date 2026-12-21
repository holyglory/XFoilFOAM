import { AsyncLocalStorage } from "node:async_hooks";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { request as httpRequest } from "node:http";
import { lstat, mkdtemp, mkdir, readFile, readlink, readdir, rename, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createRequire } from "node:module";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import Fastify from "fastify";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { createClient, signProgressiveEvidenceCustodyReceipt, syncBrokeredEvidenceUploads,
  type DB, type ProgressiveEvidenceCustodyReceipt } from "@aerodb/db";
import { NativeProcessorProbe, parseProcessorProbeArguments, probeProcessorWorkingFiles,
  PROCESSOR_PROBE_URL, type ProcessorProbePins, type ProcessorProbeResult,
  type ProcessorRecoveryResult } from "../../sweeper/src/processor-working-file-probe";
import type { ClosedProgressiveBackend, VerifiedArchiveRestore } from "../../sweeper/src/closed-progressive-retention";
import type { ProcessorDeployedReaderReceipt, ProcessorDeployedReaderVerifier,
  ProcessorReleaseMode } from "../../sweeper/src/processor-working-file-release";
import { processorControlToken, processorFixtureToken, runProcessorRegistrationCli,
  type ProcessorRegistrationOutput, type ProcessorRegistrationValue } from "./processor-working-file-fixture";
import { withArchiveFixture } from "../../sweeper/test/progressive-report-archive-fixture";
import { progressiveRemoteReportInventory } from "@aerodb/db/progressive-remote-inventory";
import { processorRegistrationAuthorityQuery } from "@aerodb/db/processor-working-file-registration";
import { env } from "../src/env";

// Both gateway services use the same rolled-back, migrated PG fixture. The
// only DB substitution is its connection, exactly as in the source route suite.
const fixtureDatabaseEnv = vi.hoisted(() => {
  // Read only the registered runner's disposable connection, before imports
  // can load defaults. Errors must never include a URL or credential value.
  const { DATABASE_URL, PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD,
    DEVCOORDINATOR_RUN_ID, DEVCOORDINATOR_DIAGNOSTICS_DIR } = process.env;
  const refused = () => Error("Processor journey requires an exact registered isolated PostgreSQL connection");
  if (!DEVCOORDINATOR_RUN_ID || !DEVCOORDINATOR_DIAGNOSTICS_DIR ||
      !DATABASE_URL || PGHOST !== "127.0.0.1" || !PGPORT || !PGDATABASE || !PGUSER || !PGPASSWORD ||
      !/^[1-9][0-9]{0,4}$/.test(PGPORT) || Number(PGPORT) > 65535 || ["5432", "5544"].includes(PGPORT))
    throw refused();
  let matches = false;
  try {
    const url = new URL(DATABASE_URL);
    matches = ["postgres:", "postgresql:"].includes(url.protocol) && url.hostname === PGHOST &&
      url.port === PGPORT && decodeURIComponent(url.pathname.slice(1)) === PGDATABASE &&
      decodeURIComponent(url.username) === PGUSER && decodeURIComponent(url.password) === PGPASSWORD &&
      !url.search && !url.hash;
  } catch { /* Report only the fixed diagnostic below. */ }
  if (!matches) throw refused();
  return { DATABASE_URL, PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD };
});
function assertFixtureConnection(pool: ReturnType<typeof createClient>["sql"]) {
  const options = pool.options;
  if (options.host.length !== 1 || options.host[0] !== fixtureDatabaseEnv.PGHOST ||
      options.port.length !== 1 || options.port[0] !== Number(fixtureDatabaseEnv.PGPORT) ||
      options.database !== fixtureDatabaseEnv.PGDATABASE || options.user !== fixtureDatabaseEnv.PGUSER ||
      !Object.is(options.pass, fixtureDatabaseEnv.PGPASSWORD))
    throw Error("Processor journey database pool does not match the registered isolated connection");
}
const connection = vi.hoisted(() => ({ db: null as DB | null }));
vi.mock("../src/db", async original => {
  if (Object.entries(fixtureDatabaseEnv).some(([key, value]) => process.env[key] !== value))
    throw Error("Processor journey role environment lost its registered isolated connection");
  const actual = await original<typeof import("../src/db")>();
  for (const pool of [actual.sql, actual.syncSql, actual.syncControlSql, actual.advisoryLockSql])
    assertFixtureConnection(pool);
  const scoped = (fallback: DB) => new Proxy(fallback, {
    get(target, key) {
      const db = connection.db ?? target;
      const value = Reflect.get(db, key, db);
      return typeof value === "function" ? value.bind(db) : value;
    },
  });
  return { ...actual, db: scoped(actual.db), syncDb: scoped(actual.syncDb) };
});
const client = createClient({ url: fixtureDatabaseEnv.DATABASE_URL, max: 1 });
assertFixtureConnection(client.sql);
const root = fileURLToPath(new URL("../../../", import.meta.url));
const helper = join(root, "apps/api/test/processor-working-file-journey-fixture.py");
const sha = (raw: string | Buffer) => createHash("sha256").update(raw).digest("hex");
const executeFile = promisify(execFile);

// Preserve the original OR-based closure as an independent PG oracle. This
// deliberately has no indexed path predicates or UNIONs: an optimization must
// return the same complete rows and exact digests, including ambiguous owners.
function legacyProcessorAuthorityDigests(pins: ProcessorProbePins): SQL {
  const attempts = sql`SELECT a.id FROM result_attempts a WHERE a.sim_job_id=j.id OR a.engine_job_id=j.engine_job_id`;
  const attemptRows = sql`r.result_attempt_id IN (${attempts})`;
  const jobRows = sql`r.sim_job_id=j.id`;
  const prefix = sql`('jobs/'||j.id::text||'/%')`;
  const mediaIds = sql`SELECT m.id FROM result_media m WHERE m.result_attempt_id IN (${attempts}) OR m.storage_key LIKE ${prefix}`;
  const rows = (table: string, where: SQL, value: SQL = sql`to_jsonb(r)`) => sql`(
    SELECT encode(sha256(convert_to(coalesce(string_agg(stamp,'' ORDER BY stamp),''),'UTF8')),'hex')
    FROM (SELECT encode(sha256(convert_to((${value})::text,'UTF8')),'hex') AS stamp
      FROM ${sql.identifier(table)} r WHERE ${where}) stamps)`;
  const identity = sql`jsonb_build_object('job',j.id,'createdAt',j."createdAt",'engine',j.engine_job_id,
    'request',j.request_payload,'status',j.status,'files',j.strip_report->'closedProgressiveFiles',
    'read',j.strip_report->'closedWorkingFileRead','instance',cfg.instance_id,
    'solver',cfg.remote_solver_registered_id,'upstream',cfg.upstream_base_url,
    'promise',jsonb_build_array(p.id,p.registered_solver_id,p.source_base_url))`;
  const state = sql`jsonb_build_object(
    'job',jsonb_build_object('id',j.id,'createdAt',j."createdAt",'engine',j.engine_job_id,
      'request',j.request_payload,'status',j.status,'parent',j.parent_job_id,
      'finished',j."finishedAt",'ingested',j."ingestedAt",'stripped',j.stripped_at,
      'files',j.strip_report->'closedProgressiveFiles','read',j.strip_report->'closedWorkingFileRead'),
    'settings',jsonb_build_object('instance',cfg.instance_id,'solver',cfg.remote_solver_registered_id,
      'upstream',cfg.upstream_base_url,'enabled',cfg.enabled,'mode',cfg.sync_mode,
      'solverEnabled',cfg.remote_solver_enabled,'paused',cfg.remote_solver_transfer_paused,
      'cpu',cfg.remote_solver_cpu_budget,'claims',cfg.remote_solver_claim_size,
      'heartbeat',cfg.remote_solver_heartbeat_interval_seconds,'token',cfg.remote_solver_auth_token),
    'promise',to_jsonb(p),
    'permissions',${rows("sync_api_permissions", sql`r.data_type IN ('evidence_artifacts','sweeps')`)},
    'reports',${rows("progressive_worker_reports", jobRows, sql`jsonb_build_array(r.sequence,r.content_signature,
      r.assignment_signature,r.stopped_engine_job_id,r.acknowledged_at)`)},
    'attempts',${rows("result_attempts", sql`r.id IN (${attempts})`)},
    'results',${rows("results", sql`r.id IN (SELECT a.result_id FROM result_attempts a
      WHERE a.sim_job_id=j.id OR a.engine_job_id=j.engine_job_id)`)},
    'staged',${rows("progressive_worker_evidence_attempts", jobRows)},
    'hub',${rows("progressive_worker_hub_receipts", jobRows)},
    'archives',${rows("progressive_worker_archive_receipts", jobRows)},
    'reclaims',${rows("progressive_worker_archive_reclaims", jobRows)},
    'artifacts',${rows("solver_evidence_artifacts", sql`${attemptRows} OR r.sim_job_id=j.id
      OR r.engine_job_id=j.engine_job_id OR r.storage_key LIKE ${prefix}`)},
    'references',${rows("remote_asset_references", sql`${attemptRows} OR r.local_storage_key LIKE ${prefix}
      OR r.cached_storage_key LIKE ${prefix}`)},
    'fieldRenders',${rows("field_render_cache", sql`r.storage_key LIKE ${prefix}`)},
    'packedArchives',${rows("attempt_evidence_archives", attemptRows)},
    'packedEvents',${rows("attempt_evidence_read_events", attemptRows)},
    'packedProjections',${rows("attempt_evidence_read_projections", attemptRows)},
    'media',${rows("result_media", sql`${attemptRows} OR r.storage_key LIKE ${prefix}`)},
    'mediaBindings',${rows("result_media_storage_bindings", sql`r.result_media_id IN (${mediaIds})`)},
    'mediaBlobs',${rows("result_media_blobs", sql`r.id IN (SELECT b.blob_id FROM result_media_storage_bindings b
      WHERE b.result_media_id IN (${mediaIds}))`)},
    'classifications',${rows("result_classifications", attemptRows)},
    'cfdEvidence',${rows("progressive_cfd_evidence", attemptRows)}
  )`;
  return sql`SELECT encode(sha256(convert_to((${identity})::text,'UTF8')),'hex') AS authority_sha256,
    encode(sha256(convert_to((${state})::text,'UTF8')),'hex') AS state_sha256
    FROM sim_jobs j JOIN sync_api_settings cfg ON cfg.id=1
    JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
    WHERE j.id=${pins.source.engineJobId}::uuid`;
}

type Remote = ProgressiveEvidenceCustodyReceipt["remote"];
type Ordinary = { remote: Remote; memberSetSha256: string; memberCount: number;
  sample: { path: string; sha256: string; byteSize: number }; files: number; bytes: number };
type Ready = { port: number; pins: ProcessorProbePins; manifestSha256: string; archiveSha256: string; memberSetSha256: string };
type NativeRead = { status: number; body: string; sha256: string | null; generation: string | null;
  plan: string | null; contentRange: string | null };
type ProcessorChallenge = { job: string; relative: string; nonce: string; expiresMs: string;
  requestSha256: string; authoritySha256: string; header: string };
type ProcessorHttpRead = { member: NativeRead; proof: string | null; contentLength: string | null;
  contentType: string | null; cacheControl: string | null; encoding: string | null;
  transferEncoding: string | null; location: string | null };
const processorPreflightHeader = "x-processor-working-file-preflight";
const processorProofHeader = "x-processor-working-file-proof";
const processorMac = (fields: string[]) => createHmac("sha256", processorControlToken)
  .update(fields.join("\n"), "utf8").digest("hex");

function processorChallenge(entry: ProcessorRegistrationValue, job: string, relative: string,
  overrides: Partial<Pick<ProcessorChallenge, "expiresMs" | "requestSha256" | "authoritySha256">> = {}): ProcessorChallenge {
  // Every call, including refused calls, gets a fresh 32-byte challenge. The
  // registration's request digest binds all eleven pins, not just its scope.
  const nonce = randomBytes(32).toString("hex");
  const expiresMs = overrides.expiresMs ?? String(Date.now() + 60_000);
  const requestSha256 = overrides.requestSha256 ?? entry.proof.requestSha256;
  const authoritySha256 = overrides.authoritySha256 ?? entry.authoritySha256;
  const mac = processorMac(["closed-hz-processor-read-v1", job, relative, nonce, expiresMs,
    requestSha256, authoritySha256]);
  return { job, relative, nonce, expiresMs, requestSha256, authoritySha256,
    header: ["v1", nonce, expiresMs, requestSha256, authoritySha256, mac].join(".") };
}

async function processorHttpRead(origin: string, path: string, headers: Record<string, string | string[]>,
  method = "GET"): Promise<ProcessorHttpRead> {
  // Preserve the literal request target and duplicate headers. fetch normalizes
  // dot segments and would make those rejection cases test a different URL.
  const rawHeaders = ["host", new URL(origin).host, ...Object.entries(headers).flatMap(([name, value]) =>
    (Array.isArray(value) ? value : [value]).flatMap(item => [name, item]))];
  return new Promise((resolve, reject) => {
    const request = httpRequest(origin, { path, method, headers: rawHeaders, signal: AbortSignal.timeout(45_000) }, response => {
      const chunks: Buffer[] = [];
      let size = 0;
      response.on("data", (chunk: Buffer) => {
        size += chunk.length;
        if (size > 1024 ** 2) request.destroy(Error("Processor fixture response exceeds its byte bound"));
        else chunks.push(chunk);
      });
      const header = (name: string) => {
        const value = response.headers[name];
        return value === undefined ? null : Array.isArray(value) ? value.join(", ") : value;
      };
      response.on("error", () => reject(Error("Processor fixture response did not complete")));
      response.on("end", () => resolve({
        member: { status: response.statusCode ?? 0, body: Buffer.concat(chunks).toString("base64"),
          sha256: header("x-content-sha256"), generation: header("x-gcs-generation"),
          plan: header("x-working-file-plan"), contentRange: header("content-range") },
        proof: header(processorProofHeader), contentLength: header("content-length"),
        contentType: header("content-type"), cacheControl: header("cache-control"),
        encoding: header("content-encoding"), transferEncoding: header("transfer-encoding"), location: header("location"),
      }));
    });
    request.on("error", () => reject(Error("Processor fixture HTTP request failed")));
    request.end();
  });
}

type JourneyStep = "probe" | "worker-route" | "hub-route" | "hub-snapshot" | "hub-dispatch"
  | "hub-reports" | "hub-progress" | "hub-promise-open" | "hub-point" | "hub-upload"
  | "hub-artifact" | "hub-bind" | "hub-promise-close" | "hub-point-close" | "hub-fetch" | "hub-body"
  | "db-snapshot" | "db-read-only-enable" | "db-read-only-check" | "db-authority"
  | "db-read" | "db-preview" | "ordinary-download" | "ordinary-replay" | "ordinary-restore"
  | "worker-fetch" | "processor-fetch" | "processor-body" | "processor-frame" | "processor-native" | "after-native";
type JourneyGuard = "job-eligibility" | "unprotected-media-or-forensics" | "registered-owner"
  | "point-inventory" | "point-custody" | "point-owner" | "missing-pngs" | "unclassified";
type JourneyDiagnostic = { step: JourneyStep; state: "entered" | "passed" | "failed";
  status?: number; pgCode?: string; guardCode?: JourneyGuard };
// Match only these fixed product guards. Never emit the inspected message,
// including for unknown errors, or copy any fields from the original error.
function safeJourneyGuard(error: unknown): JourneyGuard {
  for (let depth = 0; depth < 4 && error && typeof error === "object"; depth++) {
    const { message, cause } = error as { message?: unknown; cause?: unknown };
    switch (message) {
      case "Job has active ownership, a retention refusal, unbound media or an existing completion": return "job-eligibility";
      case "Job has unbound path-owned media or forensic custody": return "unprotected-media-or-forensics";
      case "Closed job has no exact registered hub owner": return "registered-owner";
      case "Incomplete or ambiguous job point inventory": return "point-inventory";
      case "A job point lacks completed archive custody": return "point-custody";
      case "Job point differs from its exact hub, manifest or archive owner": return "point-owner";
      case "The named job has no registered instantaneous PNGs": return "missing-pngs";
    }
    error = cause;
  }
  return "unclassified";
}
// Only return literals from this whitelist, including through Drizzle's cause.
// Never retain error messages, SQL/parameters, child output, URLs or stacks.
function safePgCode(error: unknown): string {
  for (let depth = 0; depth < 4 && error && typeof error === "object"; depth++) {
    const { code, cause } = error as { code?: unknown; cause?: unknown };
    switch (code) {
      case "22003": return "22003";
      case "22023": return "22023";
      case "22P02": return "22P02";
      case "23502": return "23502";
      case "23503": return "23503";
      case "23505": return "23505";
      case "23514": return "23514";
      case "25001": return "25001";
      case "25006": return "25006";
      case "25P02": return "25P02";
      case "40001": return "40001";
      case "40P01": return "40P01";
      case "42501": return "42501";
      case "42601": return "42601";
      case "42703": return "42703";
      case "42804": return "42804";
      case "42883": return "42883";
      case "42P01": return "42P01";
      case "42P18": return "42P18";
      case "55P03": return "55P03";
      case "57014": return "57014";
      case "P0001": return "P0001";
    }
    error = cause;
  }
  return "unclassified";
}

afterAll(async () => {
  await client.sql.end();
  const { closeDatabasePools } = await import("../src/db");
  await closeDatabasePools();
});
afterEach(() => { connection.db = null; vi.restoreAllMocks(); vi.unstubAllEnvs(); vi.unstubAllGlobals(); });

it("keeps journey diagnostics limited to fixed codes through bounded causes", () => {
  const privateFields = { message: "private fixture detail", stack: "private fixture stack",
    query: "private fixture SQL", parameters: ["private fixture payload"] };
  expect(safePgCode({ ...privateFields, code: "42501" })).toBe("42501");
  expect(safePgCode({ ...privateFields, cause: { ...privateFields, code: "25006" } })).toBe("25006");
  expect(safePgCode({ ...privateFields, code: "private fixture code" })).toBe("unclassified");
  expect(safePgCode({ ...privateFields, code: { toString: () => "42501" } })).toBe("unclassified");
  expect(safePgCode({ code: "ZZ999" })).toBe("unclassified");
  expect(safePgCode(null)).toBe("unclassified");
  const cyclic: { cause?: unknown } = {};
  cyclic.cause = cyclic;
  expect(safePgCode(cyclic)).toBe("unclassified");
  expect(safeJourneyGuard({ ...privateFields,
    message: "Job point differs from its exact hub, manifest or archive owner" })).toBe("point-owner");
  expect(safeJourneyGuard({ ...privateFields, cause: {
    message: "Job has active ownership, a retention refusal, unbound media or an existing completion",
  } })).toBe("job-eligibility");
  expect(safeJourneyGuard(privateFields)).toBe("unclassified");
  expect(safeJourneyGuard({ message: { toString: () =>
    "Job point differs from its exact hub, manifest or archive owner" } })).toBe("unclassified");
  expect(safeJourneyGuard(null)).toBe("unclassified");
  expect(safeJourneyGuard(cyclic)).toBe("unclassified");
});

it("keeps registration, native reads, recovery and journaled release bound to exact PostgreSQL custody across both gateways", async () => {
  if (!process.env.DEVCOORDINATOR_RUN_ID || !process.env.DEVCOORDINATOR_DIAGNOSTICS_DIR)
    throw Error("Processor journey requires its registered isolated PostgreSQL/scratch check");
  // Check the actual pool again before the first fixture SQL access.
  assertFixtureConnection(client.sql);
  const python = process.env.AIRFOILFOAM_RETENTION_PYTHON;
  if (!python) throw Error("Registered native Python is required; this journey has no skipped fallback");
  const work = await mkdtemp(join(tmpdir(), "processor-journey-"));
  const volume = join(work, "hz-volume");
  const childEnv = { PATH: process.env.PATH, PYTHONPATH: join(root, "src"),
    PYTHONDONTWRITEBYTECODE: "1", TMPDIR: work };
  const nativeCommand = (mode: string, ...args: string[]) => executeFile(python,
    ["-B", helper, mode, work, ...args], { cwd: work, env: childEnv, timeout: 45_000, maxBuffer: 1024 ** 2 });
  const jitGuards = new Map<"registration" | "release" | "recovery", SQL>();

  // Model only the different process environments of the two loopback services.
  // Every role/auth/SQL check in their production handlers remains active. A
  // request's role survives awaits and streaming without a global role toggle.
  const service = new AsyncLocalStorage<"hub" | "remote-solver">();
  const actualProcess = process;
  // Vitest stubs and restores properties through this Proxy. Its target must
  // be an ordinary private object, not Node's special process.env object.
  // Carry only required runner inputs; never copy ambient credentials.
  const isolatedEnv: NodeJS.ProcessEnv = {
    ...fixtureDatabaseEnv,
    PATH: childEnv.PATH, NODE_ENV: "test", AIRFOILFOAM_RETENTION_PYTHON: python,
  };
  const roleEnv = new Proxy(isolatedEnv, { get(target, key) {
    if (key === "AIRFOILFOAM_DEPLOYMENT_ROLE") return service.getStore();
    return Reflect.get(target, key);
  } });
  vi.stubGlobal("process", new Proxy(actualProcess, { get(target, key) {
    return key === "env" ? roleEnv : Reflect.get(target, key);
  } }));
  vi.stubEnv("ENGINE_CONTROL_PLANE_TOKEN", processorControlToken);
  vi.stubEnv("AIRFOILFOAM_RETENTION_PYTHON", python);
  const savedEngine = env.engineUrl, savedControl = env.engineControlPlaneToken;
  env.engineControlPlaneToken = processorControlToken;
  let diagnostics: JourneyDiagnostic[] | undefined;
  const note = (step: JourneyStep, state: JourneyDiagnostic["state"], status?: number, error?: unknown) => {
    diagnostics?.push({ step, state, ...(status === undefined ? {} : { status }),
      ...(state === "failed" ? { pgCode: safePgCode(error), guardCode: safeJourneyGuard(error) } : {}) });
  };
  const step = async <T>(label: JourneyStep, operation: () => Promise<T>): Promise<T> => {
    note(label, "entered");
    try { const result = await operation(); note(label, "passed"); return result; }
    catch (error) { note(label, "failed", undefined, error); throw error; }
  };
  const hub = Fastify({ logger: false, forceCloseConnections: true });
  const worker = Fastify({ logger: false, forceCloseConnections: true });
  let observeNativeRead = false;
  let reorderReadReceipt = false;
  let reorderedReadReceipts = 0;
  const nativeReadRequests: { route: string; method: string; body: string; authorized: boolean; json: boolean }[] = [];
  hub.addHook("onRequest", (_req, _reply, done) => { note("hub-route", "entered"); service.run("hub", done); });
  worker.addHook("onRequest", (_req, _reply, done) => { note("worker-route", "entered"); service.run("remote-solver", done); });
  hub.addHook("onError", async (_req, _reply, error) => { note("hub-route", "failed", undefined, error); });
  worker.addHook("onError", async (_req, _reply, error) => { note("worker-route", "failed", undefined, error); });
  worker.addHook("preHandler", async req => {
    if (observeNativeRead && ["/internal/processor-working-files/registered",
      "/internal/processor-working-files/source"].includes(req.url)) {
      nativeReadRequests.push({ route: req.url, method: req.method,
        body: typeof req.body === "string" ? req.body : JSON.stringify(req.body),
        authorized: req.headers.authorization === "Bearer " + processorControlToken,
        json: req.headers["content-type"] === "application/json" });
    }
  });
  worker.addHook("onSend", async (req, reply, payload) => {
    if (reorderReadReceipt && req.url === "/internal/processor-working-files/registered" &&
        reply.statusCode === 200 && nativeReadRequests.filter(row => row.route.endsWith("/registered")).length === 2) {
      expect(typeof payload === "string" || Buffer.isBuffer(payload)).toBe(true);
      const entry = JSON.parse(String(payload)) as ProcessorRegistrationValue;
      reorderedReadReceipts++;
      return Buffer.from(JSON.stringify(Object.fromEntries(Object.entries({ ...entry,
        pins: { ...entry.pins, source: Object.fromEntries(Object.entries(entry.pins.source).reverse()) },
        proof: Object.fromEntries(Object.entries(entry.proof).reverse()),
      }).reverse())));
    }
    return payload;
  });
  let engine: ReturnType<typeof spawn> | undefined;
  let engineExit: Promise<unknown> | undefined;
  let lines: ReturnType<typeof createInterface> | undefined;
  let readinessTimer: ReturnType<typeof setTimeout> | undefined;
  const networkFetch = globalThis.fetch;
  try {
    await mkdir(join(volume, "jobs"), { recursive: true });
    const ordinary = JSON.parse((await nativeCommand("ordinary")).stdout) as Ordinary;
    const ordinaryBytes = await readFile(join(work, "ordinary.tar.zst"));
    const { registerSyncRoutes } = await import("../src/sync-routes");
    const { registerRoutes } = await import("../src/routes");
    const { mediaStore, VolumeMediaStore } = await import("../src/media-store");
    // Both gateways see the same disposable native volume. Delegate to the
    // real local-first adapter so a forced HTTP read must bypass that shortcut.
    const fixtureMedia = new VolumeMediaStore(volume);
    const ordinaryMediaReads = vi.spyOn(mediaStore, "stream").mockImplementation(key => fixtureMedia.stream(key));
    await service.run("hub", () => registerSyncRoutes(hub));
    await service.run("remote-solver", () => registerSyncRoutes(worker));
    await service.run("remote-solver", () => registerRoutes(worker));
    const hubOrigin = await hub.listen({ host: "127.0.0.1", port: 0 });
    const workerOrigin = await worker.listen({ host: "127.0.0.1", port: 0 });
    await service.run("remote-solver", () => withArchiveFixture(client, "worker", async fixture => {
      const db = fixture.db, jobId = fixture.executionId;
      connection.db = db;
      const [job] = await db.execute(sql`SELECT request_payload FROM sim_jobs WHERE id=${jobId}::uuid`);
      const envelope = (job.request_payload as { remoteProgressiveExecution: Record<string, unknown> }).remoteProgressiveExecution;
      const [settings] = await db.execute(sql`SELECT instance_id::text FROM sync_api_settings WHERE id=1`);
      const [ownerAttempt] = await db.execute(sql`SELECT * FROM result_attempts WHERE id=${fixture.attemptId!}::uuid`);
      const solver = String(envelope.solverId), assignment = String(envelope.contentSignature);
      const instance = String(settings.instance_id), upload = randomUUID(), artifact = randomUUID(), manifestId = randomUUID();
      await db.execute(sql`UPDATE registered_remote_solvers SET instance_id=${instance},
        auth_token_hash=${sha(processorFixtureToken)} WHERE id=${solver}::uuid`);
      await db.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${instance},source_base_url=${hubOrigin + "/api/sync/v1"}
        WHERE id=${fixture.promiseId}::uuid`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_registered_id=${solver}::uuid,
        remote_solver_auth_token=${processorFixtureToken},upstream_base_url=${hubOrigin + "/api/sync/v1"} WHERE id=1`);
      await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type IN ('evidence_artifacts','sweeps')`);
      await db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload||jsonb_build_object('upstreamBaseUrl',${hubOrigin + "/api/sync/v1"}::text)
        WHERE id=${jobId}::uuid`);
      const report = fixture.reports[1]!;
      // The report archive helper deliberately seeds a failed attempt without
      // its payload. Completed working-file replay needs the original point's
      // real checksum; copy that exact point from the stored report in PG so
      // diagnostic integers never pass through JS JSON or an empty fallback.
      const [retained] = await db.execute(sql`WITH source AS (
        SELECT sim_job_id,public.resolve_progressive_report(report,result_payload_hash)#>'{result,polars,0,attempts,0}' AS point,
          public.resolve_progressive_report(report,result_payload_hash)#>>'{result,job_id}' AS engine_job
        FROM progressive_worker_reports WHERE sim_job_id=${jobId}::uuid
          AND sequence=${report.sequence} AND content_signature=${report.contentSignature}
      ) UPDATE result_attempts a SET evidence_payload=source.point FROM source
        WHERE a.id=${fixture.attemptId!}::uuid AND a.sim_job_id=source.sim_job_id AND a.engine_job_id=source.engine_job
          AND a.engine_case_slug=source.point->>'case_slug' AND a.aoa_deg=(source.point->>'aoa_deg')::float8
          AND a.cl IS NOT DISTINCT FROM (source.point->>'cl')::float8
          AND a.cd IS NOT DISTINCT FROM (source.point->>'cd')::float8
          AND a.cm IS NOT DISTINCT FROM (source.point->>'cm')::float8
          AND a.status='failed' AND NOT a.valid_for_polar AND NOT a.converged
          AND a.evidence_payload IS NULL AND jsonb_typeof(source.point)='object'
        RETURNING a.id,a.evidence_payload=source.point AS exact`);
      expect(retained).toEqual({ id: fixture.attemptId, exact: true });
      const point = progressiveRemoteReportInventory(JSON.parse(report.text)).sources[0]!.point_content_signature;
      const canonical = { resultId: String(ownerAttempt.result_id), resultAttemptId: String(ownerAttempt.id),
        artifactId: artifact, archiveId: randomUUID() };
      const receipt: ProgressiveEvidenceCustodyReceipt = {
        schemaVersion: 1, kind: "hub-progressive-evidence-custody", brokeredUploadId: upload,
        source: { solverId: solver, promiseId: fixture.promiseId, engineJobId: jobId,
          remoteResultId: canonical.resultId, remoteResultAttemptId: canonical.resultAttemptId,
          engineCaseSlug: String(ownerAttempt.engine_case_slug), aoaDeg: Number(ownerAttempt.aoa_deg),
          progressiveEvidence: { sequence: report.sequence, reportContentSignature: report.contentSignature, pointContentSignature: point } },
        remote: ordinary.remote, canonical, boundAt: "2026-12-16T00:00:00.000Z",
      };
      const directory = "cases/" + ownerAttempt.engine_case_slug + "/a0/evidence";
      await db.execute(sql`INSERT INTO solver_evidence_artifacts
        (id,result_id,result_attempt_id,sim_job_id,engine_job_id,engine_case_slug,airfoil_id,kind,storage_key,mime_type,sha256,byte_size,metadata)
        VALUES(${manifestId}::uuid,${canonical.resultId}::uuid,${canonical.resultAttemptId}::uuid,${jobId}::uuid,${jobId},
          ${String(ownerAttempt.engine_case_slug)},${String(ownerAttempt.airfoil_id)}::uuid,'manifest',
          ${"jobs/" + jobId + "/" + directory + "/evidence_manifest.json"},'application/json',
          ${ordinary.remote.manifestSha256},${ordinary.remote.manifestByteSize},'{}'::jsonb),
        (${artifact}::uuid,${canonical.resultId}::uuid,${canonical.resultAttemptId}::uuid,${jobId}::uuid,${jobId},
          ${String(ownerAttempt.engine_case_slug)},${String(ownerAttempt.airfoil_id)}::uuid,'engine_bundle',
          ${"jobs/" + jobId + "/" + directory + "/engine_evidence.tar.zst"},'application/zstd',
          ${ordinary.remote.storedSha256},${ordinary.remote.storedByteSize},'{"evidenceBase":"a0/evidence"}'::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
        VALUES(${jobId}::uuid,${report.sequence},${canonical.resultAttemptId}::uuid,${point})`);
      await db.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
        VALUES(${jobId}::uuid,${report.sequence},${canonical.resultAttemptId}::uuid,${point},${JSON.stringify(canonical)}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_worker_archive_receipts(sim_job_id,point_content_signature,brokered_upload_id,receipt)
        VALUES(${jobId}::uuid,${point},${upload}::uuid,${JSON.stringify(signProgressiveEvidenceCustodyReceipt(receipt, processorFixtureToken))}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_worker_archive_reclaims(sim_job_id,point_content_signature,completed_at,reclaimed_bytes)
        VALUES(${jobId}::uuid,${point},clock_timestamp(),0)`);
      await db.execute(sql`INSERT INTO remote_asset_references(local_kind,local_row_id,source_instance_id,
        remote_result_id,remote_artifact_id,result_id,result_attempt_id,local_storage_key,sha256,byte_size,mime_type,
        remote_download_url,availability,metadata)
        VALUES('evidence_artifact',${artifact}::uuid,${instance},${canonical.resultId},${artifact},${canonical.resultId}::uuid,
          ${canonical.resultAttemptId}::uuid,${"jobs/" + jobId + "/" + directory + "/engine_evidence.tar.zst"},
          ${ordinary.remote.storedSha256},${ordinary.remote.storedByteSize},'application/zstd',
          ${hubOrigin + "/api/sync/v1/evidence-uploads/" + upload + "/download"},'remote_only',
          ${JSON.stringify({ ...ordinary.remote, brokeredUploadId: upload })}::jsonb)`);
      const witness = { version: 1, plan: "4".repeat(64), filesSha256: "5".repeat(64), files: ordinary.files, bytes: ordinary.bytes,
        workerInstance: instance, assignment, sources: [{ upload, directory, generation: ordinary.remote.generation, manifest: ordinary.remote.manifestSha256 }] };
      await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify({ closedWorkingFileRead: witness,
        closedProgressiveFiles: { complete: true, outcome: "duplicate-files", planSha256: witness.plan,
          scientificSha256: "6".repeat(64), files: ordinary.files, bytes: ordinary.bytes, verifiedArchives: 1 } })}::jsonb
        WHERE id=${jobId}::uuid`);
      const snapshotReads: Record<string, SQL> = {};
      for (const table of ["sim_jobs", "result_attempts", "results", "solver_evidence_artifacts", "progressive_worker_reports",
        "progressive_remote_reports", "progressive_remote_dispatches", "progressive_remote_progress_receipts",
        "progressive_worker_evidence_attempts", "progressive_worker_hub_receipts", "progressive_worker_archive_receipts",
        "progressive_worker_archive_reclaims", "progressive_historical_raw_archives"]) {
        snapshotReads[table] = sql`SELECT to_jsonb(r) AS row FROM ${sql.identifier(table)} r
          WHERE ${sql.identifier(table === "sim_jobs" ? "id" : "sim_job_id")}=${jobId}::uuid ORDER BY to_jsonb(r)::text`;
      }
      snapshotReads.promise = sql`SELECT to_jsonb(p) FROM sync_sweep_promises p WHERE id=${fixture.promiseId}::uuid`;
      snapshotReads.upload = sql`SELECT to_jsonb(u) FROM sync_brokered_evidence_uploads u WHERE id=${upload}::uuid`;
      snapshotReads.references = sql`SELECT to_jsonb(r) FROM remote_asset_references r WHERE result_attempt_id=${canonical.resultAttemptId}::uuid ORDER BY id`;
      snapshotReads.solver = sql`SELECT to_jsonb(s) FROM registered_remote_solvers s WHERE id=${solver}::uuid`;
      snapshotReads.settings = sql`SELECT enabled,instance_id,remote_solver_registered_id,upstream_base_url,
        encode(sha256(convert_to(COALESCE(remote_solver_auth_token,''),'UTF8')),'hex') AS token_sha256
        FROM sync_api_settings WHERE id=1`;
      // Aggregate each ordered result separately so empty sets, duplicates and
      // column names survive. Only the statement is reused across checkpoints.
      const snapshotQuery = sql`SELECT ${sql.join(Object.entries(snapshotReads).map(([name, read]) =>
        sql`(SELECT coalesce(json_agg(entry), '[]'::json) FROM (${read}) entry) AS ${sql.identifier(name)}`), sql`, `)}`;
      const snapshot = async () => {
        const rows = await db.execute(snapshotQuery);
        expect(rows).toHaveLength(1);
        return rows[0]!;
      };
      const f = { db, job: jobId, solver, promise: fixture.promiseId, upload, assignment,
        attempt: canonical.resultAttemptId, snapshot, body: { source: { instanceId: instance, solverId: solver,
          engineJobId: jobId, planSha256: witness.plan, readbackSha256: "0".repeat(64), scientificSha256: "6".repeat(64),
          casePath: "cases/" + ownerAttempt.engine_case_slug + "/transient_a0" } } };

      // Separate role snapshots on one disposable PG case, as in the existing
      // archive fixture. The real hub fully streams and revalidates its HTTP
      // response before its savepoint rolls back to the untouched worker rows.
      async function hubRequest(input: Parameters<typeof fetch>[0], init?: RequestInit): Promise<Response> {
        const rollback = new Error("Rollback independent hub role snapshot");
        let response: Response | undefined;
        let hubStep: JourneyStep = "hub-snapshot";
        note(hubStep, "entered");
        try {
          await db.transaction(async raw => {
            const tx = raw as unknown as DB;
            connection.db = tx;
            hubStep = "hub-dispatch"; note(hubStep, "entered");
            await tx.execute(sql`INSERT INTO progressive_remote_dispatches
              (sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
              VALUES(${jobId}::uuid,${f.promise}::uuid,${solver}::uuid,1,${assignment},${JSON.stringify(envelope)}::jsonb)`);
            hubStep = "hub-reports"; note(hubStep, "entered");
            await tx.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
              SELECT sim_job_id,sequence,content_signature,public.resolve_progressive_report(report,result_payload_hash)
              FROM progressive_worker_reports WHERE sim_job_id=${jobId}::uuid ORDER BY sequence`);
            hubStep = "hub-progress"; note(hubStep, "entered");
            await tx.execute(sql`INSERT INTO progressive_remote_progress_receipts(sim_job_id,sequence,content_signature)
              SELECT sim_job_id,sequence,content_signature FROM progressive_remote_reports WHERE sim_job_id=${jobId}::uuid`);
            hubStep = "hub-promise-open"; note(hubStep, "entered");
            await tx.execute(sql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour' WHERE id=${f.promise}::uuid`);
            const pointId = randomUUID();
            hubStep = "hub-point"; note(hubStep, "entered");
            await tx.execute(sql`INSERT INTO sync_sweep_promise_points(id,promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
              SELECT ${pointId}::uuid,id,airfoil_id,simulation_preset_revision_id,${receipt.source.aoaDeg},'active'
              FROM sync_sweep_promises WHERE id=${f.promise}::uuid`);
            hubStep = "hub-upload"; note(hubStep, "entered");
            await tx.insert(syncBrokeredEvidenceUploads).values({ id: upload, idempotencyKey: randomUUID(), promiseId: f.promise,
              promisePointId: pointId, solverId: solver, sourceInstanceId: instance, remoteResultId: canonical.resultId,
              remoteResultAttemptId: canonical.resultAttemptId, aoaDeg: receipt.source.aoaDeg, engineJobId: jobId,
              engineCaseSlug: receipt.source.engineCaseSlug, ...ordinary.remote, state: "verified", verifiedAt: new Date() });
            const metadata = { remoteEvidenceUploadId: upload, storageBackend: "gcs", bucket: ordinary.remote.bucket,
              objectKey: ordinary.remote.objectKey, generation: ordinary.remote.generation, crc32c: ordinary.remote.crc32c,
              tarSha256: ordinary.remote.tarSha256, tarByteSize: ordinary.remote.tarByteSize,
              manifestSha256: ordinary.remote.manifestSha256, manifestByteSize: ordinary.remote.manifestByteSize };
            hubStep = "hub-artifact"; note(hubStep, "entered");
            await tx.execute(sql`UPDATE solver_evidence_artifacts SET storage_key=${ordinary.remote.objectKey},metadata=${JSON.stringify(metadata)}::jsonb
              WHERE id=${artifact}::uuid`);
            hubStep = "hub-bind"; note(hubStep, "entered");
            await tx.execute(sql`UPDATE sync_brokered_evidence_uploads SET state='bound',bound_at=clock_timestamp(),
              canonical_result_id=${canonical.resultId}::uuid,canonical_result_attempt_id=${canonical.resultAttemptId}::uuid,
              canonical_artifact_id=${artifact}::uuid WHERE id=${upload}::uuid`);
            hubStep = "hub-promise-close"; note(hubStep, "entered");
            await tx.execute(sql`UPDATE sync_sweep_promises SET status='expired',"expiresAt"='2026-01-01'::timestamptz WHERE id=${f.promise}::uuid`);
            hubStep = "hub-point-close"; note(hubStep, "entered");
            await tx.execute(sql`UPDATE sync_sweep_promise_points SET status='expired' WHERE id=${pointId}::uuid`);
            hubStep = "hub-fetch"; note(hubStep, "entered");
            const incoming = await networkFetch(input, init);
            note(hubStep, "passed", incoming.status);
            hubStep = "hub-body"; note(hubStep, "entered");
            const bytes = await incoming.arrayBuffer();
            note(hubStep, "passed");
            response = new Response(bytes, { status: incoming.status, headers: incoming.headers });
            throw rollback;
          });
        } catch (error) {
          if (error !== rollback) { note(hubStep, "failed", undefined, error); throw error; }
        } finally { connection.db = db; }
        if (!response) throw Error("Hub did not finish its exact role snapshot");
        return response;
      }
      const [attempt] = await f.db.execute(sql`SELECT id,result_id,aoa_deg::text AS aoa,cl::text,cd::text,cm::text,
        status::text,regime::text,encode(sha256(convert_to(evidence_payload::text,'UTF8')),'hex') AS payload_sha
        FROM result_attempts WHERE id=${f.attempt}::uuid`);
      expect(attempt.payload_sha).toMatch(/^[a-f0-9]{64}$/);
      const science = [{ attemptId: f.attempt, resultId: String(attempt.result_id),
        canonicalAttemptId: receipt.canonical.resultAttemptId, canonicalResultId: receipt.canonical.resultId,
        pointSignature: receipt.source.progressiveEvidence.pointContentSignature, payloadSha256: String(attempt.payload_sha),
        aoa: attempt.aoa, cl: attempt.cl, cd: attempt.cd, cm: attempt.cm, status: attempt.status, regime: attempt.regime }];
      const [saved] = await f.db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${f.job}::uuid`);
      const strip = saved.strip_report as { closedWorkingFileRead: { files: number; bytes: number;
        sources: { manifest: string }[] }; closedProgressiveFiles: Record<string, unknown> };
      strip.closedWorkingFileRead.files = ordinary.files;
      strip.closedWorkingFileRead.bytes = ordinary.bytes;
      strip.closedWorkingFileRead.sources[0]!.manifest = ordinary.remote.manifestSha256;
      strip.closedProgressiveFiles = { ...strip.closedProgressiveFiles, files: ordinary.files, bytes: ordinary.bytes,
        scientificSha256: sha(JSON.stringify(science)) };
      await f.db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(strip)}::jsonb WHERE id=${f.job}::uuid`);
      const [pins] = await f.db.execute(sql`SELECT encode(sha256(convert_to((strip_report->'closedWorkingFileRead')::text,'UTF8')),'hex') AS readback,
        strip_report#>>'{closedProgressiveFiles,scientificSha256}' AS scientific FROM sim_jobs WHERE id=${f.job}::uuid`);
      const source = { ...f.body.source, readbackSha256: String(pins.readback), scientificSha256: String(pins.scientific) };
      await writeFile(join(work, "source.json"), JSON.stringify(source));
      await writeFile(join(work, "read-config.json"), JSON.stringify({ gateway: workerOrigin, volume }));
      // An untouched real local file is deliberately present. A damaged remote
      // processor frame must not succeed by falling back to this file.
      const originalPath = join(volume, "jobs", f.job, source.casePath, "processor0/0.125/U");
      await mkdir(join(originalPath, ".."), { recursive: true });
      await writeFile(originalPath, "local bytes must never substitute for the remote frame\n");
      const originalBytes = await readFile(originalPath);
      // These aliases point only inside this disposable fixture. Neither may
      // retarget a missing-file read to an authenticated member under an alias.
      await symlink("processor1", join(volume, "jobs", f.job, source.casePath, "processor2"));
      await symlink(source.casePath.split("/")[1]!, join(volume, "jobs", f.job, "cases", "aliased-case"));
      const stoppedMarker = join(volume, "jobs", f.job, "status.json");
      await writeFile(stoppedMarker, JSON.stringify({ job_id: f.job, state: "failed", process_count: 0 }));
      const markerBytes = await readFile(stoppedMarker);
      engine = spawn(python, ["-B", helper, "serve", work], { cwd: work, env: childEnv, stdio: ["ignore", "pipe", "pipe"] });
      engine.stderr!.resume();
      engineExit = once(engine, "exit");
      lines = createInterface({ input: engine.stdout! });
      const readyLine = await Promise.race([
        once(lines, "line").then(([line]) => String(line)),
        engineExit.then(() => { throw Error("Native source exited before readiness"); }),
        new Promise<never>((_done, fail) => {
          readinessTimer = setTimeout(() => fail(Error("Native source readiness deadline")), 30_000);
          readinessTimer.unref();
        }),
      ]);
      clearTimeout(readinessTimer);
      const ready = JSON.parse(readyLine) as Ready;
      expect(ready.port).toBeGreaterThan(0);
      env.engineUrl = `http://127.0.0.1:${ready.port}`;
      const request = parseProcessorProbeArguments(["--preview", JSON.stringify(ready.pins)]);
      expect(request.source).toEqual(source);
      expect(request.generation).toBe("18446744073709551614");
      expect(request.proofGeneration).toBe("18446744073709551615");
      // Exercise the real authority SELECT in this migrated journey fixture.
      // Roll back ambiguous/path-only rows before ordinary native validation;
      // they must affect the closure stamp, never become accepted evidence.
      const authoritySnapshot = await f.snapshot();
      // Compare once against the original individual reads on the populated fixture.
      const individual: Record<string, unknown> = {};
      for (const [name, read] of Object.entries(snapshotReads)) individual[name] = Array.from(await f.db.execute(read));
      expect(authoritySnapshot).toEqual(individual);
      const rollbackAuthority = new Error("Rollback authority selection regression");
      await expect(f.db.transaction(async transaction => {
        const tx = transaction as unknown as DB;
        type Digests = { authority_sha256: string; state_sha256: string };
        async function compareAuthority() {
          const actual = await tx.execute<Digests>(processorRegistrationAuthorityQuery(request, "off"));
          const expected = await tx.execute<Digests>(legacyProcessorAuthorityDigests(request));
          expect(actual).toHaveLength(1);
          expect(expected).toHaveLength(1);
          expect(actual[0]!.authority_sha256).toBe(expected[0]!.authority_sha256);
          expect(actual[0]!.state_sha256).toBe(expected[0]!.state_sha256);
          return actual[0]!;
        }
        const baseline = await compareAuthority();
        const otherEngine = randomUUID(), rootKey = "jobs/" + f.job;
        for (const [sim, engine, aoa] of [[null, f.job, 1.125], [f.job, otherEngine, 1.25]] as const) {
          await tx.execute(sql`INSERT INTO result_attempts
            (result_id,airfoil_id,bc_id,aoa_deg,sim_job_id,engine_job_id,status,valid_for_polar,converged)
            VALUES(${canonical.resultId}::uuid,${String(ownerAttempt.airfoil_id)}::uuid,
              ${String(ownerAttempt.bc_id)}::uuid,${aoa},${sim}::uuid,${engine},'failed',false,false)`);
        }
        // The original artifact already matches attempt, job, engine AND path.
        // Two additional identities share its path with NULL/disagreeing owners.
        async function addArtifact(key: string, attempt: string | null = null,
          sim: string | null = null, engine: string | null = null) {
          const id = randomUUID();
          await tx.execute(sql`INSERT INTO solver_evidence_artifacts
            (id,result_id,result_attempt_id,sim_job_id,engine_job_id,airfoil_id,kind,storage_key,mime_type,sha256,byte_size)
            VALUES(${id}::uuid,${attempt ? canonical.resultId : null}::uuid,${attempt}::uuid,${sim}::uuid,${engine},
              ${String(ownerAttempt.airfoil_id)}::uuid,'engine_bundle',${key},'application/zstd',${sha(id)},1)`);
        }
        const collisionKey = rootKey + "/" + directory + "/engine_evidence.tar.zst";
        await addArtifact(collisionKey);
        await addArtifact(collisionKey, null, null, otherEngine);
        await addArtifact("outside/attempt", f.attempt);
        await addArtifact("outside/job", null, f.job);
        await addArtifact("outside/engine", null, null, f.job);
        const owned = await compareAuthority();
        expect(owned.authority_sha256).toBe(baseline.authority_sha256);
        expect(owned.state_sha256).not.toBe(baseline.state_sha256);
        // One reference is reached through attempt, local path and cached path.
        await tx.execute(sql`UPDATE remote_asset_references SET cached_storage_key=local_storage_key
          WHERE result_attempt_id=${f.attempt}::uuid`);
        async function addReference(local: string, cached: string | null, attempt: string | null = null) {
          await tx.execute(sql`INSERT INTO remote_asset_references
            (local_kind,result_id,result_attempt_id,local_storage_key,cached_storage_key,remote_download_url,mime_type)
            VALUES('evidence_artifact',${canonical.resultId}::uuid,${attempt}::uuid,${local},${cached},
              'https://example.invalid/authority-fixture','application/octet-stream')`);
        }
        await addReference(rootKey + "/local-reference", "outside/local-cache");
        await addReference("outside/cached-reference", rootKey + "/cached-reference");
        await addReference("outside/attempt-reference", null, f.attempt);
        async function addRender(key: string) {
          const id = randomUUID();
          await tx.execute(sql`INSERT INTO field_render_cache
            (id,result_id,field,params_hash,params,storage_key,mime_type,sha256,byte_size)
            VALUES(${id}::uuid,${canonical.resultId}::uuid,'pressure',${sha(id)},'{}'::jsonb,
              ${key},'image/png',${sha(id)},1)`);
        }
        await addRender(rootKey + "/"); // LIKE's empty suffix remains included.
        async function addMedia(key: string, attempt: string | null = null) {
          const id = randomUUID();
          await tx.execute(sql`INSERT INTO result_media
            (id,result_id,result_attempt_id,kind,field,role,storage_key,mime_type,render_profile_key)
            VALUES(${id}::uuid,${canonical.resultId}::uuid,${attempt}::uuid,'image','pressure','instantaneous',
              ${key},'image/png',${"authority:" + id})`);
          return id;
        }
        const blob = randomUUID();
        // Migration 0103 retains this required timestamp's quoted camel-case name.
        await tx.execute(sql`INSERT INTO result_media_blobs
          (id,bucket,object_key,generation,mime_type,sha256,byte_size,crc32c,"verifiedAt")
          VALUES(${blob}::uuid,'processor-authority-fixture',${"authority/" + blob},
            '18446744073709551615','image/png',${sha(blob)},1,'AAAAAA==',clock_timestamp())`);
        for (const [key, attempt] of [[rootKey + "/overlapping.png", f.attempt],
          [rootKey + "/path-only.png", null], ["outside/attempt.png", f.attempt]] as const) {
          const id = await addMedia(key, attempt);
          await tx.execute(sql`INSERT INTO result_media_storage_bindings(result_media_id,blob_id,local_storage_key)
            VALUES(${id}::uuid,${blob}::uuid,${key})`);
        }
        // All three media paths must retain their bindings, and their shared
        // blob must be hashed once. Distinct collisions must not be collapsed.
        const overlapping = await compareAuthority();
        expect(overlapping.authority_sha256).toBe(baseline.authority_sha256);
        expect(overlapping.state_sha256).not.toBe(owned.state_sha256);
        for (const key of [rootKey, rootKey + "-sibling/file", "prefix/" + rootKey + "/file",
          "jobs/" + otherEngine + "/file"]) {
          await addArtifact(key);
          await addReference(key, key);
          await addRender(key);
          await addMedia(key);
        }
        const excluded = await compareAuthority();
        expect(excluded.state_sha256).toBe(overlapping.state_sha256);
        throw rollbackAuthority;
      })).rejects.toBe(rollbackAuthority);
      expect(await f.snapshot()).toEqual(authoritySnapshot);
      const expectedFrame = await readFile(join(work, "expected.frame"));
      async function originalFiles(directory: string): Promise<Record<string, unknown>> {
        const files: Record<string, unknown> = {};
        for (const entry of (await readdir(directory, { withFileTypes: true })).sort((a, b) => a.name.localeCompare(b.name))) {
          const path = join(directory, entry.name);
          if (entry.isSymbolicLink()) {
            const info = await lstat(path, { bigint: true });
            files[entry.name] = { link: await readlink(path), mode: String(info.mode),
              inode: String(info.ino), mtimeNs: String(info.mtimeNs) };
          } else if (entry.isDirectory()) files[entry.name] = await originalFiles(path);
          else {
            const info = await stat(path, { bigint: true });
            files[entry.name] = { sha256: sha(await readFile(path)), byteSize: String(info.size),
              mode: String(info.mode), inode: String(info.ino), mtimeNs: String(info.mtimeNs) };
          }
        }
        return files;
      }
      let siblingOriginalsPath: string | undefined;
      async function originals() {
        return {
          local: await originalFiles(join(volume, "jobs", f.job)),
          processor: await originalFiles(join(work, "processor-tree")),
          ordinary: await originalFiles(join(work, "ordinary-tree")),
          processorArchive: await readFile(join(work, "processor.tar.zst")),
          ordinaryArchive: await readFile(join(work, "ordinary.tar.zst")),
          frame: await readFile(join(work, "expected.frame")),
          sibling: siblingOriginalsPath ? {
            processor: await originalFiles(join(siblingOriginalsPath, "processor-tree")),
            archive: await readFile(join(siblingOriginalsPath, "processor.tar.zst")),
          } : undefined,
        };
      }
      type Originals = Awaited<ReturnType<typeof originals>>;
      const initialOriginals = await originals();
      const runningMarkerBytes = Buffer.from(JSON.stringify({ job_id: f.job, state: "running", process_count: 1 }));
      // A fixture status write deliberately changes bytes and mtime, but no
      // inode, mode or other original. Keep that change separate from the
      // exact pre/post snapshots used to check the command under test.
      async function writeMarker(before: Originals, bytes: Buffer): Promise<Originals> {
        await writeFile(stoppedMarker, bytes);
        const after = await originals();
        const previous = before.local["status.json"] as Record<string, string>;
        const changed = after.local["status.json"] as Record<string, string>;
        expect(after).toEqual({ ...before, local: { ...before.local, "status.json": {
          ...previous, sha256: sha(bytes), byteSize: String(bytes.length), mtimeNs: changed.mtimeNs,
        } } });
        expect(await readFile(stoppedMarker)).toEqual(bytes);
        return after;
      }
      const providerReads = async () => (JSON.parse(await readFile(join(work, "provider-reads.json"), "utf8")) as unknown[]).length;
      expect(expectedFrame.subarray(0, 4).toString()).toBe("XFP1");
      const scopeSize = expectedFrame.readUInt32BE(4), receiptSize = expectedFrame.readUInt32BE(8), manifestSize = expectedFrame.readUInt32BE(12);
      const archiveOffset = 24 + scopeSize + receiptSize + manifestSize;
      expect(BigInt(expectedFrame.length - archiveOffset)).toBe(expectedFrame.readBigUInt64BE(16));
      // Observe bytes only; never JSON.parse/re-encode the native manifest.
      expect(expectedFrame.subarray(24 + scopeSize + receiptSize, archiveOffset).toString()).toContain('"mtimeNs":1700000000123456789');
      expect(expectedFrame.subarray(24 + scopeSize, 24 + scopeSize + receiptSize).toString()).toContain('"proofObject"');

      let ordinaryReads = 0, replayCalls = 0, restored = 0, processorReads = 0;
      let assertNoCliTransaction = () => {};
      let corruptCliFrame = false;
      let afterCliFrame: (() => Promise<void>) | undefined;
      let readFault: "corrupt" | "busy" | undefined;
      let afterReadFrame: (() => Promise<void>) | undefined;
      let forcedResponseFault: "replay" | "missing-proof" | "proof" | "proof-format" | "duplicate-proof"
        | "content" | "truncated" | "extra" | "digest" | "generation" | "plan" | "length" | "encoding" | "content-type"
        | "transfer-encoding" | "cache" | "redirect" | "redirected" | "response-url" | "mixed-mode" | "oversize" | "partial"
        | "job" | "path" | "nonce" | "expires" | "request" | "authority" | "late-error" | undefined;
      let expectedForcedHeader: string | undefined;
      let forcedEngineForwards = 0;
      let afterForcedResponse: (() => void) | undefined;
      let previousForcedResponse: { bytes: Buffer; headers: Headers; status: number; url: string; redirected: boolean } | undefined;
      const forcedEnginePrefix = env.engineUrl + "/jobs/" + f.job + "/files/";
      const cliRequests: string[] = [];
      vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
        const url = String(input);
        assertNoCliTransaction();
        const forwardedHeaders = new Headers(init?.headers);
        const forwardedChallenge = forwardedHeaders.get(processorPreflightHeader);
        if (url.startsWith(forcedEnginePrefix) && forwardedChallenge !== null) {
          forcedEngineForwards++;
          if (expectedForcedHeader !== undefined) {
            // Keep proof/auth material out of failed assertion output.
            expect(forwardedChallenge === expectedForcedHeader).toBe(true);
            expect(forwardedHeaders.get("authorization") === "Bearer " + processorControlToken).toBe(true);
            expect(forwardedHeaders.get("accept-encoding")).toBe("identity");
            expect(init?.method ?? "GET").toBe("GET");
            expect(init?.redirect).toBe("error");
          }
          if (forcedResponseFault === "replay") {
            if (!previousForcedResponse) throw Error("Processor replay requires an earlier genuine HTTP response");
            const replay = new Response(previousForcedResponse.bytes, {
              status: previousForcedResponse.status, headers: previousForcedResponse.headers,
            });
            Object.defineProperties(replay, {
              url: { value: previousForcedResponse.url }, redirected: { value: previousForcedResponse.redirected },
            });
            return replay;
          }
          const response = await networkFetch(input, init);
          if (response.status !== 200) return response;
          let bytes = Buffer.from(await response.arrayBuffer());
          const headers = new Headers(response.headers);
          previousForcedResponse = { bytes: Buffer.from(bytes), headers: new Headers(headers), status: response.status,
            url: response.url, redirected: response.redirected };
          let status = response.status;
          let responseUrl = response.url, redirected = response.redirected;
          switch (forcedResponseFault) {
            case "missing-proof": headers.delete(processorProofHeader); break;
            case "proof": headers.set(processorProofHeader, "0".repeat(64)); break;
            case "proof-format": headers.set(processorProofHeader, "A" + (headers.get(processorProofHeader) ?? "").slice(1)); break;
            case "duplicate-proof": headers.append(processorProofHeader, headers.get(processorProofHeader) ?? ""); break;
            case "content": bytes[bytes.length - 1] = bytes[bytes.length - 1]! ^ 1; break;
            case "truncated": bytes = bytes.subarray(0, -1); break;
            case "extra": bytes = Buffer.concat([bytes, Buffer.from([255])]); break;
            case "digest": headers.set("x-content-sha256", "0".repeat(64)); break;
            case "generation": headers.set("x-gcs-generation", "18446744073709551613"); break;
            case "plan": headers.set("x-working-file-plan", "0".repeat(64)); break;
            case "length": headers.set("content-length", String(bytes.length + 1)); break;
            case "encoding": headers.set("content-encoding", "gzip"); break;
            case "content-type": headers.set("content-type", "text/plain"); break;
            case "transfer-encoding": headers.set("transfer-encoding", "chunked"); break;
            case "cache": headers.set("cache-control", "public, max-age=60"); break;
            case "redirect": status = 302; headers.set("location", forcedEnginePrefix + "unrelated"); break;
            case "redirected": redirected = true; break;
            case "response-url": responseUrl += "?alias=1"; break;
            case "mixed-mode": headers.set("x-historical-raw-source", "registered-hub"); break;
            case "oversize": {
              // No large allocation: even an authenticated claimed length must
              // remain within the existing native 12-GiB case/member bound.
              const parts = forwardedChallenge.split(".");
              const size = String(12 * 1024 ** 3 + 1);
              headers.set("content-length", size);
              headers.set(processorProofHeader, processorMac(["closed-hz-processor-bytes-v1", f.job,
                url.slice(forcedEnginePrefix.length), ...parts.slice(1, 5), headers.get("x-content-sha256")!,
                size, headers.get("x-gcs-generation")!, headers.get("x-working-file-plan")!]));
              break;
            }
            case "partial": status = 206; headers.set("content-range", "bytes 0-1/" + bytes.length); break;
            case "job": case "path": case "nonce": case "expires": case "request": case "authority": {
              const parts = forwardedChallenge.split(".");
              const fields = ["closed-hz-processor-bytes-v1", f.job, url.slice(forcedEnginePrefix.length),
                parts[1]!, parts[2]!, parts[3]!, parts[4]!, headers.get("x-content-sha256")!,
                String(bytes.length), headers.get("x-gcs-generation")!, headers.get("x-working-file-plan")!];
              const index = { job: 1, path: 2, nonce: 3, expires: 4, request: 5, authority: 6 }[forcedResponseFault];
              fields[index] = forcedResponseFault === "job" ? randomUUID()
                : forcedResponseFault === "path" ? source.casePath + "/processor1/0.125/p"
                : forcedResponseFault === "expires" ? String(Number(parts[2]) - 1)
                : sha(fields[index]!);
              headers.set(processorProofHeader, processorMac(fields));
              break;
            }
          }
          if (forcedResponseFault === "late-error") {
            const late = new Response(new ReadableStream<Uint8Array>({
              start(controller) {
                controller.enqueue(bytes);
                controller.error(Error("fixture late stream error"));
              },
            }), { status, headers });
            Object.defineProperties(late, {
              url: { value: responseUrl }, redirected: { value: redirected },
            });
            afterForcedResponse?.();
            return late;
          }
          afterForcedResponse?.();
          const tampered = new Response(bytes, { status, headers });
          // Preserve fetch's transport identity so proof/body cases cannot
          // pass merely because a constructed Response has an empty URL.
          Object.defineProperties(tampered, {
            url: { value: responseUrl }, redirected: { value: redirected },
          });
          return tampered;
        }
        if (url === PROCESSOR_PROBE_URL) {
          expect(new Headers(init?.headers).get("authorization") === "Bearer " + processorControlToken).toBe(true);
          expect(init?.redirect).toBe("error");
          expect(init?.body && typeof init.body === "string").toBe(true);
          cliRequests.push(String(init?.body));
          const response = await networkFetch(workerOrigin + "/internal/processor-working-files/source", init);
          if (response.status !== 200) return response;
          const bytes = Buffer.from(await response.arrayBuffer());
          if (corruptCliFrame) bytes[bytes.length - 1] = bytes[bytes.length - 1]! ^ 1;
          const after = afterCliFrame;
          afterCliFrame = undefined;
          await after?.();
          return new Response(bytes, { status: 200, headers: response.headers });
        }
        if (url === hubOrigin + "/api/sync/v1/evidence-uploads/" + f.upload + "/download") {
          expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(processorFixtureToken);
          ordinaryReads++;
          note("ordinary-download", "passed", 200);
          return new Response(ordinaryBytes, { headers: { "content-type": "application/zstd",
            "content-length": String(ordinaryBytes.length), "x-content-sha256": ordinary.remote.storedSha256,
            "x-gcs-generation": ordinary.remote.generation } });
        }
        if (url.endsWith("/processor-working-files/read")) { processorReads++; note("processor-fetch", "entered"); }
        if (url.startsWith(hubOrigin + "/api/sync/v1/progressive-executions/")) {
          if (url.endsWith("/processor-working-files/read") && (readFault || afterReadFrame)) {
            if (readFault === "busy") return new Response(null, { status: 503 });
            const response = await hubRequest(input, init);
            if (response.status !== 200) return response;
            const bytes = Buffer.from(await response.arrayBuffer());
            if (readFault === "corrupt") bytes[bytes.length - 1] = bytes[bytes.length - 1]! ^ 1;
            const after = afterReadFrame;
            afterReadFrame = undefined;
            await after?.();
            return new Response(bytes, { status: 200, headers: response.headers });
          }
          return hubRequest(input, init);
        }
        const response = await step("processor-fetch", () => networkFetch(input, init));
        note("processor-fetch", "passed", response.status);
        return response;
      });
      const backend: ClosedProgressiveBackend = {
        async reclaimClosedProgressiveFiles(jobId, manifests, apply, readbacks) {
          replayCalls++;
          note("ordinary-replay", "entered");
          expect(jobId).toBe(f.job);
          expect(apply).toBeUndefined();
          expect(readbacks).toBeUndefined();
          expect(manifests).toHaveLength(1);
          expect(manifests[0]).toMatchObject({ manifestSha256: ordinary.remote.manifestSha256,
            brokeredUploadId: f.upload, generation: ordinary.remote.generation });
          // This is the existing completed native-service replay wiring double;
          // a changed stopped marker must invalidate the second real preview.
          if (!(await readFile(stoppedMarker)).equals(markerBytes)) throw Error("Stopped native source changed during transfer");
          return { job_id: f.job, state: "planned", replayed: true, plan: source.planSha256,
            files: ordinary.files, bytes: ordinary.bytes,
            nativeOwner: { jobs: ["1", "2"], job: ["1", "3"], lock: ["1", "4"] },
            workingPaths: [source.casePath + "/0.125/U", source.casePath + "/0.125/p"],
            workingFilesSha256: (strip.closedWorkingFileRead as unknown as { filesSha256: string }).filesSha256 };
        },
        async restoreArchive(_job, manifest, remote, body, signal) {
          signal.throwIfAborted();
          expect(remote).toEqual(ordinary.remote);
          expect(manifest.manifestSha256).toBe(remote.manifestSha256);
          const bytes = Buffer.from(await new Response(body).arrayBuffer());
          expect(bytes).toEqual(ordinaryBytes);
          const path = join(work, "ordinary-transfer-" + restored++ + ".tar.zst");
          await writeFile(path, bytes);
          try { return await step("ordinary-restore", async () =>
            JSON.parse((await nativeCommand("restore", path)).stdout) as VerifiedArchiveRestore); }
          finally { await rm(path); }
        },
      };
      const native = new NativeProcessorProbe(volume);
      expect(native.available()).toBe(true);
      const nativeVerify = vi.spyOn(native, "verify");
      const nativeProofs: ProcessorProbeResult[] = [];
      const before = await f.snapshot();
      const dbQueries: string[] = [];
      async function run(options: { tamper?: boolean; afterNative?: () => Promise<void>; pins?: ProcessorProbePins } = {}) {
        let result: ProcessorProbeResult | undefined, failure: unknown;
        diagnostics = [];
        // This read-only connection facade runs every actual SQL operation and
        // preview transaction with PostgreSQL transaction_read_only=on. Role
        // fixture setup happens outside that facade and is always rolled back.
        async function readOnly<T>(operation: (tx: DB) => Promise<T>): Promise<T> {
          const savepoint = new Error("Rollback read-only query snapshot");
          let value: T | undefined, error: unknown;
          try {
            note("db-snapshot", "entered");
            await f.db.transaction(async transaction => {
              const tx = transaction as unknown as DB;
              await step("db-read-only-enable", () => Promise.resolve(tx.execute(sql`SELECT set_config('transaction_read_only','on',true)`)));
              const [mode] = await step("db-read-only-check", () => Promise.resolve(tx.execute(sql`SELECT current_setting('transaction_read_only') AS mode`)));
              expect(mode.mode).toBe("on");
              try { value = await operation(tx); } catch (caught) { error = caught; }
              throw savepoint;
            });
          } catch (caught) {
            if (caught !== savepoint) { note("db-snapshot", "failed", undefined, caught); throw caught; }
          }
          if (error) throw error;
          return value as T;
        }
        const guarded = new Proxy(f.db, { get(target, key) {
          if (key === "execute") return async (...args: Parameters<DB["execute"]>) => {
            const query = new PgDialect().sqlToQuery(args[0]);
            const authority = query.sql.includes("current_setting('transaction_read_only')='on'");
            if (authority) dbQueries.push(query.sql);
            return step(authority ? "db-authority" : "db-read", () => readOnly(tx => Promise.resolve(tx.execute(...args))));
          };
          if (key === "transaction") return (callback: (tx: DB) => Promise<unknown>) => step("db-preview", () => readOnly(callback));
          return Reflect.get(target, key);
        } });
        const verify = async (pins: ProcessorProbePins, response: Response, signal: AbortSignal) => {
          const bytes = Buffer.from(await step("processor-body", () => response.arrayBuffer()));
          note("processor-frame", "entered", response.status);
          expect(bytes).toEqual(expectedFrame);
          expect(response.status).toBe(200);
          expect(response.headers.get("content-type")).toBe("application/octet-stream");
          expect(response.headers.get("content-length")).toBe(String(bytes.length));
          expect(response.headers.get("content-encoding")).toBeNull();
          expect(response.headers.get("cache-control")).toBe("private, no-store");
          expect([...response.headers.keys()].some(key => /bucket|object-key|gcs|authorization|solver-token/.test(key))).toBe(false);
          const supplied = Buffer.from(bytes);
          if (options.tamper) supplied[archiveOffset + 8] = supplied[archiveOffset + 8]! ^ 1;
          const proof = await step("processor-native", () => native.verify(pins, new Response(supplied, { status: 200, headers: response.headers }), signal));
          nativeProofs.push(proof);
          await step("after-native", async () => { await options.afterNative?.(); });
          return proof;
        };
        try {
          note("probe", "entered");
          result = await probeProcessorWorkingFiles(guarded, backend, options.pins ?? request,
            { available: () => native.available(), verify }, AbortSignal.timeout(90_000), async (input, init) => {
              expect(String(input)).toBe(PROCESSOR_PROBE_URL);
              expect(new Headers(init?.headers).get("authorization")).toBe("Bearer " + processorControlToken);
              const response = await step("worker-fetch", () => globalThis.fetch(workerOrigin + "/internal/processor-working-files/source", init));
              note("worker-fetch", "passed", response.status);
              return response;
            });
        } catch (error) { failure = error; }
        const trace = diagnostics;
        diagnostics = undefined;
        if (failure) {
          // Only unexpected positive-path refusals emit this literal-only trace.
          // The original sanitized product exception and all strict assertions survive.
          if (!options.tamper && !options.afterNative && !options.pins)
            console.error("Processor journey unexpected refusal " + JSON.stringify(trace));
          throw failure;
        }
        return result;
      }
      const expected: ProcessorProbeResult = { version: 1, preview: true, verified: true,
        requestSha256: sha(JSON.stringify(request)), sourceSha256: sha(JSON.stringify(Object.fromEntries(
          Object.entries(source).sort(([a], [b]) => a.localeCompare(b)))) + "\n"),
        scopeSha256: request.scopeSha256, receiptSha256: request.receiptSha256,
        manifestSha256: ready.manifestSha256, archiveSha256: ready.archiveSha256, memberSetSha256: ready.memberSetSha256,
        authorizesRegistration: false, authorizesCleanup: false };
      expect(await run()).toEqual(expected);
      expect(replayCalls).toBe(2);
      expect(restored).toBe(2);
      expect(ordinaryReads).toBe(2);
      expect(processorReads).toBe(1);
      expect(dbQueries).toHaveLength(3);
      expect(JSON.parse(await readFile(join(work, "provider-reads.json"), "utf8"))).toHaveLength(4);
      expect(await f.snapshot()).toEqual(before);
      await assertOriginals(initialOriginals);
      await expect(run({ tamper: true })).rejects.toThrow(/^Processor working-file probe refused or did not complete$/);
      expect(replayCalls).toBe(3); // no post-transfer preview after rejected native bytes
      expect(nativeVerify).toHaveBeenCalledTimes(2);
      expect(nativeProofs).toEqual([expected]);
      expect(await f.snapshot()).toEqual(before);
      await assertOriginals(initialOriginals);
      let previewOriginals = initialOriginals;
      await expect(run({ afterNative: async () => {
        await assertOriginals(initialOriginals);
        previewOriginals = await writeMarker(initialOriginals, runningMarkerBytes);
      } })).rejects.toThrow(/^Processor working-file probe refused or did not complete$/);
      expect(replayCalls).toBe(5); // the second real preview observes the changed source
      expect(nativeVerify).toHaveBeenCalledTimes(3);
      expect(nativeProofs).toEqual([expected, expected]);
      await assertOriginals(previewOriginals, runningMarkerBytes);
      previewOriginals = await writeMarker(previewOriginals, markerBytes);
      await expect(run({ pins: { ...request, proofGeneration: "18446744073709551614" } })).rejects.toThrow(
        /^Processor working-file probe refused or did not complete$/);
      await assertOriginals(previewOriginals);
      expect(await f.snapshot()).toEqual(before);
      expect(await run()).toEqual(expected); // refusal releases every cold-transfer slot
      expect(nativeVerify).toHaveBeenCalledTimes(4);
      expect(nativeProofs).toEqual([expected, expected, expected]);
      expect(processorReads).toBe(5);
      expect(JSON.parse(await readFile(join(work, "provider-reads.json"), "utf8"))).toHaveLength(16);
      expect(await f.snapshot()).toEqual(before);
      await assertOriginals(previewOriginals);
      expect(await readFile(originalPath)).toEqual(originalBytes);
      const [classification] = await f.db.execute(sql`SELECT status,valid_for_polar FROM result_attempts WHERE id=${f.attempt}::uuid`);
      expect(classification).toMatchObject({ status: "failed", valid_for_polar: false });
      expect((await readdir(join(volume, "jobs", f.job))).sort()).toEqual(["cases", "status.json"]);

      // Drive the separate operator CLI. The PG fixture stays uncommitted;
      // the helper supplies its exact session and checks actual read-only mode.
      // No successful preview is stored or supplied to this command.
      vi.stubEnv("AIRFOILFOAM_DATA_DIR", volume);
      const registrationDb = new Proxy(f.db, { get(target, key) {
        if (key === "transaction") return async (callback: (tx: DB) => Promise<unknown>) => target.transaction(async raw => {
          const [prior] = await raw.execute(sql`SELECT current_setting('jit') AS jit`);
          let changed = false;
          const observed = new Proxy(raw, { get(inner, innerKey) {
            if (innerKey === "execute") return async (...args: Parameters<DB["execute"]>) => {
              const query = new PgDialect().sqlToQuery(args[0]);
              const value = await inner.execute(...args);
              if (query.sql.includes("set_config('jit','off',true)")) {
                changed = true;
                jitGuards.set("registration", args[0]);
                const [effective] = await inner.execute(sql`SELECT current_setting('jit') AS jit`);
                expect(effective.jit).toBe("off");
              }
              return value;
            };
            const value = Reflect.get(inner, innerKey, inner);
            return typeof value === "function" ? value.bind(inner) : value;
          } });
          try { return await callback(observed as unknown as DB); }
          finally {
            if (changed) {
              await raw.execute(sql`SELECT set_config('jit',${String(prior.jit)},true)`);
              const [restored] = await raw.execute(sql`SELECT current_setting('jit') AS jit`);
              expect(restored.jit).toBe(String(prior.jit));
            }
          }
        });
        const value = Reflect.get(target, key, target);
        return typeof value === "function" ? value.bind(target) : value;
      } });
      async function invokeCli(mode: "--register" | "--verify-registered", pins = request,
        options: { argument?: string; beforeWrite?: () => Promise<void>; signal?: AbortSignal; onNativeSpawn?: () => void } = {}) {
        return runProcessorRegistrationCli({ db: registrationDb, files: backend, volume, mode, pins, ...options,
          assertNoTransaction: check => { assertNoCliTransaction = check; } });
      }
      async function cli(mode: "--register" | "--verify-registered", pins = request,
        options: Parameters<typeof invokeCli>[2] = {}) {
        const before = await originals();
        try { return await invokeCli(mode, pins, options); }
        finally { await assertOriginals(before); }
      }
      // Independently spell out the registration serialization contract; the
      // preview above still hashes the operator's original key order.
      const canonicalPins = (pins: ProcessorProbePins): ProcessorProbePins => ({
        source: { instanceId: pins.source.instanceId, solverId: pins.source.solverId,
          engineJobId: pins.source.engineJobId, planSha256: pins.source.planSha256,
          readbackSha256: pins.source.readbackSha256, scientificSha256: pins.source.scientificSha256,
          casePath: pins.source.casePath },
        scopeSha256: pins.scopeSha256, receiptSha256: pins.receiptSha256,
        generation: pins.generation, proofGeneration: pins.proofGeneration,
      });
      const registrationRequest = JSON.stringify(canonicalPins(request));
      const registrationProof = { ...expected, requestSha256: sha(registrationRequest) };
      const readSelector = { engineJobId: f.job, casePath: source.casePath };
      const registeredUrl = workerOrigin + "/internal/processor-working-files/registered";
      const readHeaders = { authorization: "Bearer " + processorControlToken, "content-type": "application/json" };
      const absentMember = source.casePath + "/processor1/0.125/p";
      const presentMember = source.casePath + "/processor0/0.125/U";
      const nativeFileUrl = env.engineUrl + "/jobs/" + f.job + "/files/";
      async function registeredRead(body = JSON.stringify(readSelector), headers: Record<string, string> = readHeaders, suffix = "") {
        const response = await networkFetch(registeredUrl + suffix, { method: "POST", headers, body });
        const payload = await response.clone().text();
        expect([processorControlToken, processorFixtureToken, fixtureDatabaseEnv.PGPASSWORD,
          fixtureDatabaseEnv.DATABASE_URL].every(secret => !payload.includes(secret))).toBe(true);
        expect([...response.headers.keys()].some(key => /bucket|object-key|gcs|authorization|solver-token/.test(key))).toBe(false);
        return response;
      }
      async function nativeRead(mode: "forced" | "fallback", relative: string, range = ""): Promise<NativeRead> {
        return JSON.parse((await nativeCommand("read", mode, relative, range)).stdout) as NativeRead;
      }
      const cliOutput = (pins: ProcessorProbePins): ProcessorRegistrationOutput => ({
        version: 1, registered: true, verified: true, casePath: pins.source.casePath,
        scopeSha256: pins.scopeSha256, receiptSha256: pins.receiptSha256, authorizesCleanup: false,
      });
      async function registration() {
        const [row] = await f.db.execute(sql`SELECT strip_report->'closedProcessorFileRead' AS registrations,
          strip_report-'closedProcessorFileRead' AS ordinary FROM sim_jobs WHERE id=${f.job}::uuid`);
        return row as unknown as { registrations: Record<string, ProcessorRegistrationValue> | null; ordinary: unknown };
      }
      async function setRegistrations(value: unknown) {
        await f.db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
          '{closedProcessorFileRead}',${JSON.stringify(value)}::jsonb) WHERE id=${f.job}::uuid`);
      }
      async function assertOriginals(expected: Originals, statusBytes = markerBytes) {
        expect(await originals()).toEqual(expected);
        expect(await readFile(originalPath)).toEqual(originalBytes);
        expect(await readFile(stoppedMarker)).toEqual(statusBytes);
        expect((await readdir(join(volume, "jobs", f.job))).sort()).toEqual(["cases", "status.json"]);
        const [classification] = await f.db.execute(sql`SELECT status,valid_for_polar,converged
          FROM result_attempts WHERE id=${f.attempt}::uuid`);
        expect(classification).toEqual({ status: "failed", valid_for_polar: false, converged: false });
      }
      async function assertRefused(mode: "--register" | "--verify-registered", pins = request,
        options: Parameters<typeof cli>[2] = {}) {
        const state = await f.snapshot();
        const result = await cli(mode, pins, options);
        expect(result.ok).toBe(false);
        expect(await f.snapshot()).toEqual(state);
        expect(result.writes).toHaveLength(0);
        return result;
      }
      const unregistered = await registration();
      expect(unregistered.registrations).toBeNull();
      // A passed backup/probe is not registration or read authority.
      const noRegistrationState = await f.snapshot();
      const noRegistrationReads = processorReads;
      expect((await registeredRead()).status).toBe(404);
      expect((await networkFetch(nativeFileUrl + absentMember)).status).toBe(404);
      expect(processorReads).toBe(noRegistrationReads);
      expect(await f.snapshot()).toEqual(noRegistrationState);
      await assertOriginals(previewOriginals);
      const initialReads = { ordinaryReads, processorReads, restored, replayCalls, requests: cliRequests.length };
      const notRegistered = await assertRefused("--verify-registered");
      expect(notRegistered.clients.length).toBeGreaterThan(0);
      expect(notRegistered.clients.every(pool => pool.readOnly)).toBe(true);
      expect(notRegistered.writes).toHaveLength(0);
      expect({ ordinaryReads, processorReads, restored, replayCalls, requests: cliRequests.length }).toEqual(initialReads);

      // A damaged force-pulled bundle cannot create even a provisional entry,
      // despite the untouched original local processor file and prior preview.
      corruptCliFrame = true;
      try { await assertRefused("--register"); } finally { corruptCliFrame = false; }
      expect((await registration()).registrations).toBeNull();
      const beforeRegistration = await f.snapshot();
      const counts = { ordinaryReads, processorReads, restored, replayCalls, provider: await providerReads() };
      const firstRegistration = await cli("--register");
      expect(firstRegistration.ok).toBe(true);
      if (!firstRegistration.ok) throw Error("Processor CLI did not register the fresh verified generation");
      expect(jitGuards.has("registration")).toBe(true);
      expect(firstRegistration.receipt).toEqual(cliOutput(request));
      expect(firstRegistration.writes).toHaveLength(1);
      expect(ordinaryReads - counts.ordinaryReads).toBe(2);
      expect(processorReads - counts.processorReads).toBe(1);
      expect(restored - counts.restored).toBe(2);
      expect(replayCalls - counts.replayCalls).toBe(2);
      expect(await providerReads() - counts.provider).toBe(4);
      const first = await registration();
      expect(first.ordinary).toEqual(unregistered.ordinary);
      expect(Object.keys(first.registrations!)).toEqual([request.source.casePath]);
      const entry = first.registrations![request.source.casePath]!;
      expect(Object.keys(entry).sort()).toEqual(["authoritySha256", "pins", "proof", "version"]);
      expect(entry.version).toBe(1);
      expect(entry.pins).toEqual(canonicalPins(request));
      expect(entry.authoritySha256).toMatch(/^[a-f0-9]{64}$/);
      expect(cliRequests.at(-1)).toBe(registrationRequest);
      expect(entry.proof).toEqual(registrationProof);
      const [exact] = await f.db.execute(sql`SELECT strip_report#>ARRAY['closedProcessorFileRead',${source.casePath}]
        =${JSON.stringify(entry)}::jsonb AS exact FROM sim_jobs WHERE id=${f.job}::uuid`);
      expect(exact.exact).toBe(true);
      // Only the keyed registration may differ, including on the entire job
      // row; every scientific row, original receipt and remote owner stays exact.
      const [changedJob] = await f.db.execute(sql`SELECT to_jsonb(j)-'strip_report' AS job
        FROM sim_jobs j WHERE id=${f.job}::uuid`);
      const beforeJob = (beforeRegistration.sim_jobs as { row: Record<string, unknown> }[])[0]!.row;
      const { strip_report: _beforeStrip, ...beforeJobIdentity } = beforeJob;
      expect(changedJob.job).toEqual(beforeJobIdentity);
      const { sim_jobs: _beforeJobs, ...beforeOther } = beforeRegistration;
      const { sim_jobs: _afterJobs, ...afterOther } = await f.snapshot();
      expect(afterOther).toEqual(beforeOther);

      for (const mode of ["--register", "--verify-registered"] as const) {
        const saved = await f.snapshot();
        const reads = { ordinaryReads, processorReads, restored, replayCalls, provider: await providerReads() };
        const replay = await cli(mode);
        expect(replay.ok).toBe(true);
        if (!replay.ok) throw Error("Processor CLI rejected its unchanged pinned registration");
        expect(replay.receipt).toEqual(cliOutput(request));
        expect(ordinaryReads - reads.ordinaryReads).toBe(2);
        expect(processorReads - reads.processorReads).toBe(1);
        expect(restored - reads.restored).toBe(2);
        expect(replayCalls - reads.replayCalls).toBe(2);
        expect(await providerReads() - reads.provider).toBe(4);
        expect(cliRequests.at(-1)).toBe(registrationRequest);
        expect(replay.writes).toHaveLength(0);
        if (mode === "--verify-registered") expect(replay.clients.every(pool => pool.readOnly)).toBe(true);
        expect(await f.snapshot()).toEqual(saved);
        expect((await registration()).registrations![source.casePath]).toEqual(entry);
      }
      // Reordering input or loading pins from JSONB must retain the canonical
      // request hash, freshly verify the remote bytes, and never rewrite proof.
      const reordered = JSON.stringify(Object.fromEntries(Object.entries({ ...request,
        source: Object.fromEntries(Object.entries(request.source).reverse()) }).reverse()));
      expect(reordered).not.toBe(registrationRequest);
      for (const mode of ["--register", "--verify-registered"] as const) {
        const savedBeforeReorder = await f.snapshot();
        const reads = { ordinaryReads, processorReads, restored, replayCalls, provider: await providerReads() };
        const reorderReplay = await cli(mode, request, { argument: reordered });
        expect(reorderReplay.ok).toBe(true);
        if (!reorderReplay.ok) throw Error("Processor CLI rejected reordered equivalent registration pins");
        expect(reorderReplay.receipt).toEqual(cliOutput(request));
        expect(reorderReplay.writes).toHaveLength(0);
        if (mode === "--verify-registered") expect(reorderReplay.clients.every(pool => pool.readOnly)).toBe(true);
        expect(cliRequests.at(-1)).toBe(registrationRequest);
        expect(ordinaryReads - reads.ordinaryReads).toBe(2);
        expect(processorReads - reads.processorReads).toBe(1);
        expect(restored - reads.restored).toBe(2);
        expect(replayCalls - reads.replayCalls).toBe(2);
        expect(await providerReads() - reads.provider).toBe(4);
        expect(await f.snapshot()).toEqual(savedBeforeReorder);
        expect((await registration()).registrations![source.casePath]).toEqual(entry);
      }

      for (const mode of ["--register", "--verify-registered"] as const) {
        const state = await f.snapshot();
        const controller = new AbortController();
        let started = false;
        try {
          const cancelled = await cli(mode, request, { signal: controller.signal,
            onNativeSpawn: () => { started = true; controller.abort(); } });
          expect(started).toBe(true);
          expect(cancelled.ok).toBe(false);
          expect(cancelled.writes).toHaveLength(0);
        } finally { afterCliFrame = undefined; }
        expect(await f.snapshot()).toEqual(state);
      }

      // A stored receipt cannot replace fresh ordinary validation and remote
      // authentication on verify or on an idempotent register invocation.
      for (const mode of ["--register", "--verify-registered"] as const) {
        corruptCliFrame = true;
        try { await assertRefused(mode); } finally { corruptCliFrame = false; }
        const missingProof = { ...request, proofGeneration: "18446744073709551614" };
        await assertRefused(mode, missingProof);
      }
      await assertRefused("--register", request, { argument: JSON.stringify({ ...request, preview: expected }) });
      await assertRefused("--register", request, { argument: JSON.stringify({ ...request, authorizesRegistration: true }) });

      // Never normalize, replace or discard malformed pre-existing metadata,
      // including a different case. JSONB itself supplies exact durable equality.
      const malformed = [null, [], false, { [source.casePath]: null }, { [source.casePath]: { ...entry, version: 2 } },
        { [source.casePath]: { ...entry, proof: { ...entry.proof, verified: false } } },
        { [source.casePath]: { ...entry, proof: { ...entry.proof, requestSha256: "0".repeat(64) } } },
        { [source.casePath]: { ...entry, pins: { ...request, generation: "1" } } },
        { [source.casePath]: { ...entry, authoritySha256: "0".repeat(64) } },
        { [source.casePath]: entry, "cases/another/transient_a0": { version: 99 } }];
      for (const invalid of malformed) {
        await setRegistrations(invalid);
        try {
          await assertRefused("--register");
          await assertRefused("--verify-registered");
        } finally { await setRegistrations(first.registrations); }
      }
      // Missing ownership, a replaced engine identity, and a live native source
      // remain failures even though the same stored registration exists.
      for (const change of [
        { apply: () => f.db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=NULL WHERE id=1`),
          undo: () => f.db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${f.solver}::uuid WHERE id=1`) },
        { apply: () => f.db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${f.solver}::uuid`),
          undo: () => f.db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=NULL WHERE id=${f.solver}::uuid`) },
        { apply: () => f.db.execute(sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${f.job}::uuid`),
          undo: () => f.db.execute(sql`UPDATE sim_jobs SET engine_job_id=${f.job} WHERE id=${f.job}::uuid`) },
      ]) {
        await change.apply();
        try { await assertRefused("--register"); await assertRefused("--verify-registered"); }
        finally { await change.undo(); }
      }
      for (const mode of ["--register", "--verify-registered"] as const) {
        const state = await f.snapshot();
        const before = await originals();
        let changed: Originals | undefined;
        afterCliFrame = async () => {
          await assertOriginals(before);
          changed = await writeMarker(before, runningMarkerBytes);
        };
        try {
          // This actor intentionally changes the marker during the command.
          // Compare against its full captured state before restoring it.
          const refused = await invokeCli(mode);
          expect(refused.ok).toBe(false);
          expect(refused.writes).toHaveLength(0);
          expect(changed).toBeDefined();
        } finally {
          afterCliFrame = undefined;
          if (changed) {
            await assertOriginals(changed, runningMarkerBytes);
            await assertOriginals(await writeMarker(changed, markerBytes));
          } else await assertOriginals(before);
        }
        expect(await f.snapshot()).toEqual(state);
      }

      for (const boundary of ["ordinary-completion", "active-ingestion"] as const) {
        let closureState: Awaited<ReturnType<typeof f.snapshot>> | undefined;
        afterCliFrame = async () => {
          if (boundary === "ordinary-completion") await f.db.execute(sql`UPDATE sim_jobs SET
            strip_report=jsonb_set(strip_report,'{closedProgressiveFiles,complete}','false'::jsonb) WHERE id=${f.job}::uuid`);
          else await f.db.execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,
            ingest_lease_expires_at=clock_timestamp()+interval '1 minute' WHERE id=${f.job}::uuid`);
          closureState = await f.snapshot();
        };
        try {
          const refused = await cli("--verify-registered");
          expect(refused.ok).toBe(false);
          expect(refused.writes).toHaveLength(0);
          expect(closureState).toBeDefined();
          expect(await f.snapshot()).toEqual(closureState);
        } finally {
          afterCliFrame = undefined;
          await f.db.execute(sql`UPDATE sim_jobs SET ingest_lease_token=NULL,ingest_lease_expires_at=NULL,
            strip_report=jsonb_set(strip_report,'{closedProgressiveFiles,complete}','true'::jsonb) WHERE id=${f.job}::uuid`);
        }
      }

      // Mutate the exact stored entry after a genuine transfer, before fresh
      // verify finishes. The command must reread the database, remain read-only
      // and leave the other writer's value byte-for-byte intact in JSONB.
      // This remains structurally valid with the same pins and authority;
      // only exact full-proof comparison detects the competing archive stamp.
      const conflictingEntry = { ...entry, proof: { ...entry.proof, archiveSha256: "0".repeat(64) } };
      let actorState: Awaited<ReturnType<typeof f.snapshot>> | undefined;
      afterCliFrame = async () => {
        await setRegistrations({ [source.casePath]: conflictingEntry });
        actorState = await f.snapshot();
      };
      try {
        const changedDuringVerify = await cli("--verify-registered");
        expect(changedDuringVerify.ok).toBe(false);
        expect(changedDuringVerify.writes).toHaveLength(0);
        expect(actorState).toBeDefined();
        expect(await f.snapshot()).toEqual(actorState);
      } finally { afterCliFrame = undefined; await setRegistrations(first.registrations); }

      // A separate real bundle for another case yields a genuine sibling
      // receipt. It must survive replay and conflicting CAS attempts untouched.
      const siblingWork = join(work, "sibling-native");
      await mkdir(siblingWork);
      const siblingSource = { ...source, casePath: source.casePath.replace(/transient_a0$/, "transient_a1") };
      expect(siblingSource.casePath).not.toBe(source.casePath);
      await writeFile(join(siblingWork, "source.json"), JSON.stringify(siblingSource));
      const siblingEngine = spawn(python, ["-B", helper, "serve", siblingWork],
        { cwd: siblingWork, env: childEnv, stdio: ["ignore", "pipe", "pipe"] });
      siblingEngine.stderr!.resume();
      const siblingExit = once(siblingEngine, "exit");
      const siblingLines = createInterface({ input: siblingEngine.stdout! });
      let siblingTimer: ReturnType<typeof setTimeout> | undefined;
      const firstEngineUrl = env.engineUrl;
      try {
        const line = await Promise.race([once(siblingLines, "line").then(([line]) => String(line)),
          siblingExit.then(() => { throw Error("Sibling native source exited before readiness"); }),
          new Promise<never>((_done, fail) => {
            siblingTimer = setTimeout(() => fail(Error("Sibling native source readiness deadline")), 30_000);
            siblingTimer.unref();
          })]);
        clearTimeout(siblingTimer);
        const siblingReady = JSON.parse(line) as Ready;
        siblingOriginalsPath = siblingWork;
        const siblingOriginals = await originalFiles(join(siblingWork, "processor-tree"));
        const siblingArchive = await readFile(join(siblingWork, "processor.tar.zst"));
        expect(siblingReady.port).toBeGreaterThan(0);
        env.engineUrl = `http://127.0.0.1:${siblingReady.port}`;
        const siblingRegistered = await cli("--register", siblingReady.pins);
        expect(siblingRegistered.ok).toBe(true);
        if (!siblingRegistered.ok) throw Error("Processor CLI did not retain the independently verified sibling case");
        expect(siblingRegistered.receipt).toEqual(cliOutput(siblingReady.pins));
        const siblings = await registration();
        expect(Object.keys(siblings.registrations!).sort()).toEqual([source.casePath, siblingSource.casePath].sort());
        expect(siblings.registrations![source.casePath]).toEqual(entry);
        expect(siblings.registrations![siblingSource.casePath]!.pins).toEqual(canonicalPins(siblingReady.pins));
        const siblingRequest = JSON.stringify(canonicalPins(siblingReady.pins));
        expect(cliRequests.at(-1)).toBe(siblingRequest);
        expect(siblings.registrations![siblingSource.casePath]!.proof).toEqual({ ...expected,
          requestSha256: sha(siblingRequest), sourceSha256: sha(JSON.stringify(Object.fromEntries(
            Object.entries(siblingSource).sort(([a], [b]) => a.localeCompare(b)))) + "\n"),
          scopeSha256: siblingReady.pins.scopeSha256, receiptSha256: siblingReady.pins.receiptSha256,
          manifestSha256: siblingReady.manifestSha256, archiveSha256: siblingReady.archiveSha256,
          memberSetSha256: siblingReady.memberSetSha256 });
        env.engineUrl = firstEngineUrl;
        const sibling = siblings.registrations![siblingSource.casePath]!;
        for (const race of ["conflicting-case", "settings-owner", "replaced-engine"] as const) {
          await setRegistrations({ [siblingSource.casePath]: sibling });
          let raced = false;
          actorState = undefined;
          try {
            const rejected = await cli("--register", request, { beforeWrite: async () => {
              raced = true;
              if (race === "conflicting-case") await setRegistrations({
                [siblingSource.casePath]: sibling, [source.casePath]: conflictingEntry });
              if (race === "settings-owner") await f.db.execute(sql`UPDATE sync_api_settings
                SET remote_solver_registered_id=NULL WHERE id=1`);
              if (race === "replaced-engine") await f.db.execute(sql`UPDATE sim_jobs
                SET engine_job_id=${randomUUID()} WHERE id=${f.job}::uuid`);
              actorState = await f.snapshot();
            } });
            expect(raced).toBe(true);
            expect(rejected.ok).toBe(false);
            expect(rejected.writes).toHaveLength(0);
            expect(await f.snapshot()).toEqual(actorState);
            expect((await registration()).registrations![siblingSource.casePath]).toEqual(sibling);
          } finally {
            await f.db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${f.solver}::uuid WHERE id=1`);
            await f.db.execute(sql`UPDATE sim_jobs SET engine_job_id=${f.job} WHERE id=${f.job}::uuid`);
            await setRegistrations(siblings.registrations);
          }
        }

        // Read authority is the exact stored registration, not a passed probe,
        // another case's receipt, an anonymous request or an operator write.
        const beforeReads = await f.snapshot();
        const readOriginals = await originals();
        const beforeLookupTransfers = processorReads;
        const index = await registeredRead();
        expect(index.status).toBe(200);
        expect(index.headers.get("content-type")?.split(";")[0]).toBe("application/json");
        expect(index.headers.get("cache-control")).toBe("private, no-store");
        expect(await index.json()).toEqual(entry);
        const siblingIndex = await registeredRead(JSON.stringify({ ...readSelector, casePath: siblingSource.casePath }));
        expect(siblingIndex.status).toBe(200);
        expect(await siblingIndex.json()).toEqual(sibling);
        for (const headers of [{ "content-type": "application/json" },
          { ...readHeaders, authorization: "Bearer invalid-fixture-control" }]) {
          expect((await registeredRead(undefined, headers)).status).toBe(401);
        }
        expect((await networkFetch(hubOrigin + "/internal/processor-working-files/registered", {
          method: "POST", headers: readHeaders, body: JSON.stringify(readSelector),
        })).status).toBe(403);
        for (const body of [
          JSON.stringify({ ...readSelector, engineJobId: randomUUID() }),
          JSON.stringify({ ...readSelector, casePath: source.casePath.replace(/transient_a0$/, "transient_a2") }),
          JSON.stringify({ ...readSelector, casePath: "cases/unknown-case/transient_a0" }),
        ]) expect((await registeredRead(body)).status).toBe(404);
        for (const body of [
          JSON.stringify(readSelector, null, 2),
          JSON.stringify(readSelector) + "\n",
          '{"engineJobId":"' + f.job + '","engineJobId":"' + f.job + '","casePath":"' + source.casePath + '"}',
          JSON.stringify({ ...readSelector, engineJobId: "unknown-job" }),
          JSON.stringify({ ...readSelector, casePath: source.casePath + "/processor0/0.125/U" }),
          JSON.stringify({ ...readSelector, casePath: source.casePath.replace("/transient_a0", "/./transient_a0") }),
          JSON.stringify({ ...readSelector, casePath: source.casePath.replace(/transient_a0$/, "transient_a00") }),
          JSON.stringify({ ...readSelector, pins: request }),
          JSON.stringify({ ...readSelector, authorizesCleanup: true }),
        ]) expect((await registeredRead(body)).status).toBe(400);
        expect((await registeredRead(undefined, readHeaders, "?casePath=other")).status).toBe(400);
        expect((await registeredRead(undefined, { ...readHeaders, "content-type": "text/plain" })).status).toBe(400);
        expect((await registeredRead(" ".repeat(4097))).status).toBe(413);
        expect((await networkFetch(registeredUrl)).status).toBe(404);
        expect(processorReads).toBe(beforeLookupTransfers);
        expect(await f.snapshot()).toEqual(beforeReads);

        const memberBytes = (relative: string) => Buffer.concat([Buffer.from(relative), Buffer.from([0, 255, 10])]);
        const expectedMissingBytes = memberBytes(absentMember);
        async function nativeHttpRead(relative: string, range = ""): Promise<NativeRead> {
          const response = await networkFetch(nativeFileUrl + relative, {
            headers: range ? { range } : {}, signal: AbortSignal.timeout(45_000),
          });
          return { status: response.status, body: Buffer.from(await response.arrayBuffer()).toString("base64"),
            sha256: response.headers.get("x-content-sha256"), generation: response.headers.get("x-gcs-generation"),
            plan: response.headers.get("x-working-file-plan"), contentRange: response.headers.get("content-range") };
        }
        async function observeRead(operation: () => Promise<NativeRead>) {
          nativeReadRequests.length = 0;
          observeNativeRead = true;
          try { return await operation(); } finally { observeNativeRead = false; }
        }
        function assertReadRequests(pins = request) {
          expect(nativeReadRequests).toEqual([
            { route: "/internal/processor-working-files/registered", method: "POST", body: JSON.stringify({
              engineJobId: pins.source.engineJobId, casePath: pins.source.casePath }), authorized: true, json: true },
            { route: "/internal/processor-working-files/source", method: "POST",
              body: JSON.stringify(canonicalPins(pins)), authorized: true, json: true },
            { route: "/internal/processor-working-files/registered", method: "POST", body: JSON.stringify({
              engineJobId: pins.source.engineJobId, casePath: pins.source.casePath }), authorized: true, json: true },
          ]);
        }
        function assertMember(read: NativeRead, relative: string, range = false) {
          const bytes = memberBytes(relative);
          expect(read).toEqual({ status: range ? 206 : 200,
            body: (range ? bytes.subarray(4, 14) : bytes).toString("base64"),
            sha256: sha(bytes), generation: request.generation, plan: source.planSha256,
            contentRange: range ? "bytes 4-13/" + bytes.length : null });
        }
        function assertReadRefused(read: NativeRead, status: number) {
          expect(read.status).toBe(status);
          expect([read.sha256, read.generation, read.plan]).toEqual([null, null, null]);
          const bytes = Buffer.from(read.body, "base64");
          expect(bytes.equals(expectedMissingBytes)).toBe(false);
          expect([processorControlToken, processorFixtureToken, fixtureDatabaseEnv.PGPASSWORD,
            fixtureDatabaseEnv.DATABASE_URL].every(secret => !bytes.toString().includes(secret))).toBe(true);
        }
        await expect(readFile(join(volume, "jobs", f.job, absentMember))).rejects.toMatchObject({ code: "ENOENT" });
        assertMember(await observeRead(() => nativeHttpRead(absentMember)), absentMember);
        assertReadRequests();
        assertMember(await observeRead(() => nativeHttpRead(absentMember, "bytes=4-13")), absentMember, true);
        assertReadRequests();
        const reorderedBefore = reorderedReadReceipts;
        reorderReadReceipt = true;
        try {
          assertMember(await observeRead(() => nativeHttpRead(absentMember)), absentMember);
          assertReadRequests();
          expect(reorderedReadReceipts).toBe(reorderedBefore + 1);
        } finally { reorderReadReceipt = false; }
        // Call both named native interfaces, including the actual absent-target
        // fallback. The forced helper must authenticate remote bytes despite U
        // already existing with deliberately different bytes on the HZ volume.
        assertMember(await observeRead(() => nativeRead("fallback", absentMember)), absentMember);
        assertReadRequests();
        assertMember(await observeRead(() => nativeRead("forced", presentMember)), presentMember);
        assertReadRequests();
        expect(memberBytes(presentMember).equals(originalBytes)).toBe(false);

        const gateways = [
          { name: "engine", origin: firstEngineUrl, prefix: "/jobs/" + f.job + "/files/" },
          { name: "node", origin: workerOrigin, prefix: "/api/media/jobs/" + f.job + "/" },
        ] as const;
        type Gateway = typeof gateways[number];
        const usedChallenges = new Set<string>();
        const flipDigest = (value: string) => (value[0] === "0" ? "1" : "0") + value.slice(1);
        async function signedHttpRead(gateway: Gateway, relative = presentMember, options: {
          path?: string; method?: string; headers?: Record<string, string | string[]>;
          header?: (value: string) => string;
          pins?: Partial<Pick<ProcessorChallenge, "expiresMs" | "requestSha256" | "authoritySha256">>;
        } = {}) {
          const challenge = processorChallenge(entry, f.job, relative, options.pins);
          expect(usedChallenges.has(challenge.nonce)).toBe(false);
          usedChallenges.add(challenge.nonce);
          const header = options.header?.(challenge.header) ?? challenge.header;
          expectedForcedHeader = header;
          try {
            const read = await processorHttpRead(gateway.origin, options.path ?? gateway.prefix + relative, {
              authorization: "Bearer " + processorControlToken, "accept-encoding": "identity",
              [processorPreflightHeader]: header, ...options.headers,
            }, options.method);
            return { challenge, read };
          } finally { expectedForcedHeader = undefined; }
        }
        function assertForcedHttpRead(result: Awaited<ReturnType<typeof signedHttpRead>>, relative: string) {
          const { challenge, read } = result;
          assertMember(read.member, relative);
          expect(read.contentLength).toBe(String(memberBytes(relative).length));
          expect(read.contentType).toBe("application/octet-stream");
          expect(read.cacheControl?.replace(/\s/g, "")).toBe("private,no-store");
          expect([null, "identity"]).toContain(read.encoding);
          expect(read.transferEncoding).toBeNull();
          expect(read.location).toBeNull();
          expect(/^[0-9a-f]{64}$/.test(read.proof ?? "")).toBe(true);
          const expectedProof = processorMac(["closed-hz-processor-bytes-v1", f.job, relative, challenge.nonce,
            challenge.expiresMs, entry.proof.requestSha256, entry.authoritySha256,
            sha(memberBytes(relative)), String(memberBytes(relative).length), request.generation, source.planSha256]);
          expect(read.proof === expectedProof).toBe(true);
          // Freshness is checked after the entire body, as well as at signing.
          expect(Number(challenge.expiresMs) > Date.now()).toBe(true);
        }
        function assertHttpReadRefused(read: ProcessorHttpRead, status: number | "client") {
          if (status === "client") {
            expect(read.member.status).toBeGreaterThanOrEqual(400);
            expect(read.member.status).toBeLessThan(500);
          } else expect(read.member.status).toBe(status);
          expect(read.proof === null).toBe(true);
          expect([read.member.sha256, read.member.generation, read.member.plan, read.member.contentRange])
            .toEqual([null, null, null, null]);
          expect(read.location).toBeNull();
          const bytes = Buffer.from(read.member.body, "base64");
          expect(bytes.equals(originalBytes) || bytes.equals(memberBytes(presentMember)) ||
            bytes.equals(memberBytes(absentMember))).toBe(false);
          expect([processorControlToken, processorFixtureToken, fixtureDatabaseEnv.PGPASSWORD,
            fixtureDatabaseEnv.DATABASE_URL].every(secret => !bytes.toString().includes(secret))).toBe(true);
        }
        async function assertColdHttpRead(gateway: Gateway, relative: string) {
          const transfers = processorReads, provider = await providerReads();
          const localReads = ordinaryMediaReads.mock.calls.length, forwards = forcedEngineForwards;
          await observeRead(async () => {
            const result = await signedHttpRead(gateway, relative);
            assertForcedHttpRead(result, relative);
            return result.read.member;
          });
          assertReadRequests();
          expect(processorReads).toBe(transfers + 1);
          // The real source downloads proof, scope, complete manifest and archive
          // afresh. A local file or a prior transfer cannot satisfy this check.
          expect(await providerReads()).toBe(provider + 4);
          expect(ordinaryMediaReads.mock.calls.length).toBe(localReads);
          expect(forcedEngineForwards).toBe(forwards + (gateway.name === "node" ? 1 : 0));
        }
        async function assertOrdinaryPresent(gateway: Gateway, expectedBytes: Buffer) {
          const transfers = processorReads;
          const read = await processorHttpRead(gateway.origin, gateway.prefix + presentMember, {});
          expect(read.member.status).toBe(200);
          expect(Buffer.from(read.member.body, "base64")).toEqual(expectedBytes);
          expect(read.proof === null).toBe(true);
          expect(processorReads).toBe(transfers);
        }

        // Both actual HTTP gateways must force cloud authentication while the
        // deliberately different local original is still present.
        for (const gateway of gateways) {
          await assertOrdinaryPresent(gateway, originalBytes);
          await assertColdHttpRead(gateway, presentMember);
          await assertColdHttpRead(gateway, absentMember);
          await assertOrdinaryPresent(gateway, originalBytes);
        }
        await assertOriginals(readOriginals);

        // Preserve the original inode outside the job during this isolated
        // missing-file phase, then restore it before comparing all originals.
        const heldHttpOriginal = join(work, "held-http-processor-original");
        await rename(originalPath, heldHttpOriginal);
        try {
          for (const gateway of gateways) {
            await assertColdHttpRead(gateway, presentMember);
            await expect(readFile(originalPath)).rejects.toMatchObject({ code: "ENOENT" });
            const transfers = processorReads, provider = await providerReads();
            assertHttpReadRefused((await signedHttpRead(gateway, presentMember, {
              pins: { expiresMs: String(Date.now() - 1) },
            })).read, "client");
            assertHttpReadRefused((await signedHttpRead(gateway, presentMember, {
              header: value => value.split(".").slice(0, -1).concat("0".repeat(64)).join("."),
            })).read, 401);
            expect(processorReads).toBe(transfers);
            expect(await providerReads()).toBe(provider);
            readFault = "corrupt";
            try { assertHttpReadRefused((await signedHttpRead(gateway)).read, 409); }
            finally { readFault = undefined; }
            const ordinaryMissing = await processorHttpRead(gateway.origin, gateway.prefix + presentMember, {});
            expect(ordinaryMissing.member.status).toBe(200);
            expect(Buffer.from(ordinaryMissing.member.body, "base64")).toEqual(memberBytes(presentMember));
            expect(ordinaryMissing.proof === null).toBe(true);
            await expect(readFile(originalPath)).rejects.toMatchObject({ code: "ENOENT" });
          }
        } finally { await rename(heldHttpOriginal, originalPath); }
        await assertOriginals(readOriginals);

        for (const gateway of gateways) {
          const rejectedBefore = { transfers: processorReads, provider: await providerReads(),
            local: ordinaryMediaReads.mock.calls.length, forwards: forcedEngineForwards };
          // Neither an upstream solver credential nor a user cookie is the
          // existing private control-plane Bearer required by this mode.
          const unauthorizedHeaders: Record<string, string | string[]>[] = [
            { authorization: [] },
            { authorization: "Bearer " + processorFixtureToken },
            { authorization: [], "x-xfoilfoam-solver-token": processorFixtureToken },
            { authorization: [], cookie: "admin_session=isolated-user-session" },
          ];
          for (const headers of unauthorizedHeaders)
            assertHttpReadRefused((await signedHttpRead(gateway, presentMember, { headers })).read, 401);
          for (const header of [
            (value: string) => value.replace(/^v1\./, "v2."),
            (value: string) => value + ".extra",
            (value: string) => value.split(".").slice(0, -1).concat("0".repeat(64)).join("."),
            (value: string) => value.split(".").map((part, index) => index === 1 ? "A" + part.slice(1) : part).join("."),
            (value: string) => value.split(".").map((part, index) => index === 3 ? "A" + part.slice(1) : part).join("."),
            (value: string) => value.split(".").map((part, index) => index === 4 ? "A" + part.slice(1) : part).join("."),
            (value: string) => value.split(".").map((part, index) => index === 5 ? "A" + part.slice(1) : part).join("."),
            (value: string) => value.split(".").map((part, index) => index === 1 ? part.slice(1) : part).join("."),
            (value: string) => value.split(".").map((part, index) => index === 2 ? "0" + part : part).join("."),
            (value: string) => {
              const parts = value.split(".");
              const withTrailingNewline = createHmac("sha256", processorControlToken).update(
                ["closed-hz-processor-read-v1", f.job, presentMember, ...parts.slice(1, 5)].join("\n") + "\n", "utf8").digest("hex");
              return parts.slice(0, -1).concat(withTrailingNewline).join(".");
            },
          ]) assertHttpReadRefused((await signedHttpRead(gateway, presentMember, { header })).read, "client");
          for (const expiresMs of [String(Date.now() - 1), String(Date.now() + 240_000),
            "999999999999", "01797499552000", "1.797499552e12"]) {
            assertHttpReadRefused((await signedHttpRead(gateway, presentMember, { pins: { expiresMs } })).read, "client");
          }
          const mixedHeaders: Record<string, string | string[]>[] = [
            { range: "bytes=0-1" }, { "if-range": '"fixture"' },
            { "x-historical-raw-preflight": "fixture" }, { [processorProofHeader]: "0".repeat(64) },
            { "x-content-sha256": sha(originalBytes) }, { "x-gcs-generation": request.generation },
            { "x-working-file-plan": source.planSha256 }, { "x-other-proof": "fixture" },
            { authorization: ["Bearer " + processorControlToken, "Bearer " + processorControlToken] },
            { "x-fixture-duplicate": ["one", "two"] },
          ];
          for (const headers of mixedHeaders)
            assertHttpReadRefused((await signedHttpRead(gateway, presentMember, { headers })).read, "client");
          assertHttpReadRefused((await signedHttpRead(gateway, presentMember, {
            headers: { [processorPreflightHeader]: ["v1.invalid", "v1.invalid"] },
          })).read, "client");
          for (const path of [
            gateway.prefix + presentMember + "?forced=1",
            gateway.prefix + presentMember + "?expected_generation=" + request.generation,
            gateway.prefix.replace(f.job, f.job.toUpperCase()) + presentMember,
            gateway.prefix + presentMember.replace("processor0", "processor%30"),
            gateway.prefix + presentMember.replace("/U", "/%55"),
            gateway.prefix + presentMember.replace("/0.125/", "/0.125/./"),
            gateway.prefix + presentMember.replace("/0.125/", "/0.125/../0.125/"),
            gateway.prefix + presentMember.replace("/0.125/", "//0.125/"),
            gateway.prefix + presentMember.replace("processor0", "processor00"),
            gateway.prefix + presentMember.replace("/0.125/", "/latest/"),
          ]) assertHttpReadRefused((await signedHttpRead(gateway, presentMember, { path })).read, "client");
          assertHttpReadRefused((await signedHttpRead(gateway, presentMember, { method: "HEAD" })).read, "client");
          assertHttpReadRefused((await signedHttpRead(gateway, presentMember, { method: "POST" })).read, "client");
          expect(processorReads).toBe(rejectedBefore.transfers);
          expect(await providerReads()).toBe(rejectedBefore.provider);
          expect(ordinaryMediaReads.mock.calls.length).toBe(rejectedBefore.local);
          expect(forcedEngineForwards).toBe(rejectedBefore.forwards);

          // Correctly signed challenges with a different registration still
          // cannot borrow either the local original or the genuine sibling.
          for (const pins of [
            { requestSha256: flipDigest(entry.proof.requestSha256) },
            { requestSha256: request.scopeSha256 },
            { requestSha256: sibling.proof.requestSha256 },
            { authoritySha256: flipDigest(entry.authoritySha256) },
          ]) assertHttpReadRefused((await signedHttpRead(gateway, presentMember, { pins })).read, 409);
          expect(processorReads).toBe(rejectedBefore.transfers);
          expect(await providerReads()).toBe(rejectedBefore.provider);
        }

        // Corrupt real cloud transfers must fail even with a readable local
        // original; ordinary reads keep their existing local-file behavior.
        readFault = "corrupt";
        try {
          for (const gateway of gateways) {
            assertHttpReadRefused((await signedHttpRead(gateway)).read, 409);
            await assertOrdinaryPresent(gateway, originalBytes);
          }
        } finally { readFault = undefined; }
        readFault = "busy";
        try {
          for (const gateway of gateways) assertHttpReadRefused((await signedHttpRead(gateway)).read, 503);
        } finally { readFault = undefined; }

        // Only tamper after the real engine authenticated a complete restore.
        // The Node gateway must reject bytes and facts before exposing either,
        // including a correctly MACed proof bound to a different request.
        const nodeGateway = gateways[1];
        await assertColdHttpRead(nodeGateway, presentMember);
        for (const fault of ["replay", "missing-proof", "proof", "proof-format", "duplicate-proof",
          "content", "truncated", "extra", "digest", "generation", "plan", "length", "encoding", "content-type",
          "transfer-encoding", "cache", "redirect", "redirected", "response-url", "mixed-mode", "oversize",
          "partial", "job", "path", "nonce", "expires",
          "request", "authority"] as const) {
          const localReads = ordinaryMediaReads.mock.calls.length;
          forcedResponseFault = fault;
          try { assertHttpReadRefused((await signedHttpRead(nodeGateway)).read, 502); }
          finally { forcedResponseFault = undefined; }
          expect(ordinaryMediaReads.mock.calls.length).toBe(localReads);
        }
        const actualNow = Date.now.bind(Date);
        let responseExpiredAt: number | undefined;
        const clock = vi.spyOn(Date, "now").mockImplementation(() => responseExpiredAt ?? actualNow());
        afterForcedResponse = () => {
          if (!expectedForcedHeader) throw Error("Processor response lost its request challenge");
          responseExpiredAt = Number(expectedForcedHeader.split(".")[2]) + 1;
        };
        try { assertHttpReadRefused((await signedHttpRead(nodeGateway)).read, 409); }
        finally { afterForcedResponse = undefined; clock.mockRestore(); }
        for (const gateway of gateways) {
          await assertColdHttpRead(gateway, presentMember);
          await assertOrdinaryPresent(gateway, originalBytes);
        }
        expect(await f.snapshot()).toEqual(beforeReads);
        await assertOriginals(readOriginals);

        // The sweeper reader must use the same private Node gateway and the
        // installed HZ route. Its result is metadata only: the bytes and every
        // generation/plan fact must have come from the authenticated response.
        const { verifyProcessorDeployedDownload } = await import("../../sweeper/src/processor-working-file-download");
        const readerBytes = memberBytes(presentMember);
        const readerSha256 = sha(readerBytes);
        type DeployedDownloadInput = Parameters<typeof verifyProcessorDeployedDownload>[0];
        const readerInput = (overrides: Partial<DeployedDownloadInput> = {}): DeployedDownloadInput => ({
          baseUrl: workerOrigin, controlToken: processorControlToken, pins: request, registration: entry,
          relativePath: presentMember, byteSize: readerBytes.length, sha256: readerSha256,
          signal: new AbortController().signal, ...overrides,
        });
        const readerExpected = {
          route: "/jobs/{job_id}/files/{path:path}", path: presentMember, byteSize: readerBytes.length,
          sha256: readerSha256, status: 200, contentSha256: readerSha256,
          gcsGeneration: request.generation, workingFilePlan: source.planSha256,
        };
        const readerForwards = forcedEngineForwards;
        const readerProviderReads = await providerReads();
        const readerLocalReads = ordinaryMediaReads.mock.calls.length;
        const firstReaderDownload = await verifyProcessorDeployedDownload(readerInput());
        expect(firstReaderDownload).toEqual(readerExpected);
        // A replayed nonce is consumed by the HZ gateway. Two successful reads
        // therefore prove the caller generated two independent 32-byte nonces.
        const secondReaderDownload = await verifyProcessorDeployedDownload(readerInput());
        expect(secondReaderDownload).toEqual(readerExpected);
        expect(forcedEngineForwards).toBe(readerForwards + 2);
        expect(await providerReads()).toBe(readerProviderReads + 8);
        expect(ordinaryMediaReads.mock.calls.length).toBe(readerLocalReads);
        const readerMetadata = JSON.stringify(firstReaderDownload);
        for (const secret of [processorControlToken, processorFixtureToken,
          fixtureDatabaseEnv.PGPASSWORD, fixtureDatabaseEnv.DATABASE_URL])
          expect(readerMetadata.includes(secret)).toBe(false);

        // Every complete response fact is authenticated before the helper can
        // return. These faults are injected after the real HZ response, so a
        // local file or a caller-supplied digest cannot satisfy the read.
        for (const fault of ["replay", "missing-proof", "proof", "proof-format", "duplicate-proof",
          "content", "truncated", "extra", "late-error", "digest", "generation", "plan", "length",
          "encoding", "content-type", "transfer-encoding", "cache", "redirect", "redirected",
          "response-url", "mixed-mode", "oversize", "partial", "job", "path", "nonce", "expires",
          "request", "authority"] as const) {
          const beforeForward = forcedEngineForwards;
          forcedResponseFault = fault;
          try {
            await expect(verifyProcessorDeployedDownload(readerInput())).rejects.toThrow();
          } finally { forcedResponseFault = undefined; }
          expect(forcedEngineForwards).toBe(beforeForward + 1);
          expect(ordinaryMediaReads.mock.calls.length).toBe(readerLocalReads);
        }

        // The Node route requires the existing control-plane bearer. Upstream
        // solver credentials and an empty bearer must never reach the engine.
        for (const controlToken of ["", processorFixtureToken]) {
          const beforeForward = forcedEngineForwards;
          let failure: unknown;
          try { await verifyProcessorDeployedDownload(readerInput({ controlToken })); }
          catch (error) { failure = error; }
          expect(failure).toBeDefined();
          const failureText = String(failure);
          for (const secret of [processorControlToken, processorFixtureToken,
            fixtureDatabaseEnv.PGPASSWORD, fixtureDatabaseEnv.DATABASE_URL])
            expect(failureText.includes(secret)).toBe(false);
          expect(forcedEngineForwards).toBe(beforeForward);
        }

        // Stored registration identity is a scope boundary. Mismatched pins,
        // authority, path, size, and digest are refused before a usable result.
        const alteredGeneration = request.generation === "1" ? "2" : "1";
        for (const input of [
          readerInput({ pins: { ...request, generation: alteredGeneration } }),
          readerInput({ registration: { ...entry, authoritySha256: entry.authoritySha256[0] === "0" ? "1" + entry.authoritySha256.slice(1) : "0" + entry.authoritySha256.slice(1) } }),
          readerInput({ relativePath: presentMember.replace("/U", "/%55") }),
          readerInput({ byteSize: readerBytes.length + 1 }),
          readerInput({ sha256: readerSha256[0] === "0" ? "1" + readerSha256.slice(1) : "0" + readerSha256.slice(1) }),
        ]) {
          await expect(verifyProcessorDeployedDownload(input)).rejects.toThrow();
        }

        // Cancellation is checked both before admission and after the engine
        // has produced its response, so no partial body can become a receipt.
        const alreadyAborted = new AbortController();
        alreadyAborted.abort();
        const noForward = forcedEngineForwards;
        await expect(verifyProcessorDeployedDownload(readerInput({ signal: alreadyAborted.signal }))).rejects.toThrow();
        expect(forcedEngineForwards).toBe(noForward);
        const duringRead = new AbortController();
        afterForcedResponse = () => duringRead.abort();
        try {
          await expect(verifyProcessorDeployedDownload(readerInput({ signal: duringRead.signal }))).rejects.toThrow();
        } finally { afterForcedResponse = undefined; }
        expect(ordinaryMediaReads.mock.calls.length).toBe(readerLocalReads);
        expect(await f.snapshot()).toEqual(beforeReads);
        await assertOriginals(readOriginals);

        env.engineUrl = "http://127.0.0.1:" + siblingReady.port;
        try {
          const siblingMember = siblingSource.casePath + "/processor1/0.125/p";
          assertMember(await observeRead(() => nativeHttpRead(siblingMember)), siblingMember);
          assertReadRequests(siblingReady.pins);
        } finally { env.engineUrl = firstEngineUrl; }
        await expect(readFile(join(volume, "jobs", f.job, absentMember))).rejects.toMatchObject({ code: "ENOENT" });

        // Exact membership cannot be guessed from a nearby rank, field, latest
        // time, noncanonical time spelling or a path alias. Ordinary exclusions
        // remain exclusions rather than an alternate route into this archive.
        for (const relative of [
          source.casePath + "/processor0/0.125/k",
          source.casePath + "/processor3/0.125/p",
          source.casePath + "/processor0/0.5/U",
          source.casePath + "/processor0/0.1250/U",
          source.casePath + "/processor0/0.125/images/field.png",
          source.casePath + "/processor0/0.125/frames/field.png",
          source.casePath + "/processor0/0.125/evidence/evidence_manifest.json",
          source.casePath + "/processor0/0.125/core",
          source.casePath + "/processor0/0.125/unknown",
        ]) {
          const read = await nativeHttpRead(relative);
          expect(read.status).toBe(404);
          expect(read.sha256).toBeNull();
        }
        for (const relative of [
          source.casePath + "/processor2/0.125/p",
          "cases/aliased-case/transient_a0/processor1/0.125/p",
        ]) {
          const read = await nativeHttpRead(relative);
          expect(read.status).toBe(409);
          expect(read.sha256).toBeNull();
        }
        for (const relative of [
          source.casePath + "/processor01/0.125/U",
          source.casePath + "/processor0/latest/U",
          source.casePath + "/processor0//0.125/U",
          source.casePath + "/processor0/0.125/./U",
          source.casePath + "/processor0/0.125/../0.125/U",
        ]) expect((await nativeRead("forced", relative)).status).toBe(409);
        expect(await f.snapshot()).toEqual(beforeReads);
        await assertOriginals(readOriginals);

        // Removing this one registration cannot borrow the genuine sibling.
        await setRegistrations({ [siblingSource.casePath]: sibling });
        try {
          const missingState = await f.snapshot();
          expect((await registeredRead()).status).toBe(404);
          expect((await nativeHttpRead(absentMember)).status).toBe(404);
          for (const gateway of gateways) assertHttpReadRefused((await signedHttpRead(gateway)).read, 409);
          expect(await f.snapshot()).toEqual(missingState);
        } finally { await setRegistrations(siblings.registrations); }
        await setRegistrations({ ...siblings.registrations,
          [source.casePath]: { ...entry, proof: { ...entry.proof, verified: false } } });
        try {
          const invalidState = await f.snapshot();
          expect((await registeredRead()).status).toBe(409);
          expect((await nativeHttpRead(absentMember)).status).toBe(409);
          for (const gateway of gateways) assertHttpReadRefused((await signedHttpRead(gateway)).read, 409);
          expect(await f.snapshot()).toEqual(invalidState);
        } finally { await setRegistrations(siblings.registrations); }

        // The ordinary native endpoint still gives an existing file priority.
        // Direct remote verification must refuse the same damaged transfer.
        readFault = "corrupt";
        try {
          const presentReads = processorReads;
          const present = await nativeHttpRead(presentMember);
          expect(present.status).toBe(200);
          expect(Buffer.from(present.body, "base64")).toEqual(originalBytes);
          expect(processorReads).toBe(presentReads);
          assertReadRefused(await nativeRead("forced", presentMember), 409);
          assertReadRefused(await nativeHttpRead(absentMember), 409);
        } finally { readFault = undefined; }
        readFault = "busy";
        try {
          assertReadRefused(await nativeHttpRead(absentMember), 503);
        } finally { readFault = undefined; }

        // Keep a real transfer open just long enough to prove the shared Node
        // admission slot refuses another lookup, then await the original read.
        let enteredRead!: () => void, releaseRead!: () => void;
        const entered = new Promise<void>(resolve => { enteredRead = resolve; });
        const release = new Promise<void>(resolve => { releaseRead = resolve; });
        afterReadFrame = async () => { enteredRead(); await release; };
        const holding = nativeHttpRead(absentMember);
        let admissionTimer: ReturnType<typeof setTimeout> | undefined;
        try {
          await Promise.race([entered, holding.then(() => { throw Error("Native read completed before admission check"); }),
            new Promise<never>((_done, fail) => {
              admissionTimer = setTimeout(() => fail(Error("Native read admission deadline")), 10_000);
              admissionTimer.unref();
            })]);
          const busy = await registeredRead();
          expect(busy.status).toBe(503);
          expect(busy.headers.get("retry-after")).toBe("1");
          for (const gateway of gateways) assertHttpReadRefused((await signedHttpRead(gateway)).read, 503);
        } finally {
          clearTimeout(admissionTimer);
          afterReadFrame = undefined;
          releaseRead();
          assertMember(await holding, absentMember);
        }

        // A competing proof keeps the same pins and authority. Only the exact
        // after-transfer registration receipt detects this change.
        actorState = undefined;
        afterReadFrame = async () => {
          await setRegistrations({ ...siblings.registrations, [source.casePath]: conflictingEntry });
          actorState = await f.snapshot();
        };
        try {
          const drifted = await observeRead(() => nativeHttpRead(absentMember));
          assertReadRefused(drifted, 409);
          assertReadRequests();
          expect(actorState).toBeDefined();
          expect(await f.snapshot()).toEqual(actorState);
        } finally { afterReadFrame = undefined; await setRegistrations(siblings.registrations); }

        // Repeat the before/after registration check through the signed HTTP
        // mode while a local original exists. Keep the competing writer's
        // exact state, and restore only this fixture's deliberate mutation.
        for (const gateway of gateways) {
          actorState = undefined;
          afterReadFrame = async () => {
            await setRegistrations({ ...siblings.registrations, [source.casePath]: conflictingEntry });
            actorState = await f.snapshot();
          };
          try {
            await observeRead(async () => {
              const { read } = await signedHttpRead(gateway);
              assertHttpReadRefused(read, 409);
              return read.member;
            });
            assertReadRequests();
            expect(actorState).toBeDefined();
            expect(await f.snapshot()).toEqual(actorState);
          } finally { afterReadFrame = undefined; await setRegistrations(siblings.registrations); }
        }

        // An ownership change during a real read invalidates the source before
        // any complete response can be accepted. Preserve the actor's PG state.
        actorState = undefined;
        afterReadFrame = async () => {
          await f.db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=NULL WHERE id=1`);
          actorState = await f.snapshot();
        };
        try {
          const drifted = await nativeHttpRead(absentMember);
          assertReadRefused(drifted, 409);
          expect(actorState).toBeDefined();
          expect(await f.snapshot()).toEqual(actorState);
          expect((await registeredRead()).status).toBe(409);
        } finally {
          afterReadFrame = undefined;
          await f.db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${f.solver}::uuid WHERE id=1`);
        }
        // Every refusal releases its download slot and scratch lease.
        assertMember(await observeRead(() => nativeHttpRead(absentMember)), absentMember);
        assertReadRequests();
        const scratchStates = (await readdir(work)).filter(name => /^processor-read-state-[0-9]+\.json$/.test(name));
        expect(scratchStates.length).toBeGreaterThan(0);
        let openedScratch = 0;
        for (const name of scratchStates) {
          const state = JSON.parse(await readFile(join(work, name), "utf8")) as {
            opened: number; closed: number; independent: boolean };
          expect(state.independent).toBe(true);
          expect(state.closed).toBe(state.opened);
          openedScratch += state.opened;
        }
        expect(openedScratch).toBeGreaterThan(0);
        expect(await f.snapshot()).toEqual(beforeReads);
        await assertOriginals(readOriginals);
        await expect(readFile(join(volume, "jobs", f.job, absentMember))).rejects.toMatchObject({ code: "ENOENT" });
        const saved = await f.snapshot();
        const beforePreview = await originals();
        expect(await run()).toEqual(expected); // preview remains unchanged after registration
        expect(await f.snapshot()).toEqual(saved);
        expect((await registration()).ordinary).toEqual(unregistered.ordinary);
        expect(await originalFiles(join(siblingWork, "processor-tree"))).toEqual(siblingOriginals);
        expect(await readFile(join(siblingWork, "processor.tar.zst"))).toEqual(siblingArchive);
        await assertOriginals(beforePreview);
      } finally {
        clearTimeout(siblingTimer);
        env.engineUrl = firstEngineUrl;
        let kill: ReturnType<typeof setTimeout> | undefined;
        try {
          if (siblingEngine.exitCode === null && siblingEngine.signalCode === null) {
            siblingEngine.kill("SIGTERM");
            kill = setTimeout(() => {
              if (siblingEngine.exitCode === null && siblingEngine.signalCode === null) siblingEngine.kill("SIGKILL");
            }, 5_000);
            kill.unref();
          }
          await siblingExit;
        } finally { clearTimeout(kill); siblingLines.close(); }
      }

      // Even the independent subprocess must reject unpinned/operator-unsafe
      // arguments before opening a database or contacting either peer.
      const require = createRequire(import.meta.url);
      for (const args of [["--register"], ["--verify-registered", "{}"], ["--preview", JSON.stringify(request)],
        ["--register", JSON.stringify(request), "--cleanup"], ["--register", JSON.stringify(expected)],
        ["--restore-apply"], ["--restore-dry-run", "{}"], ["--restore", JSON.stringify(request)],
        ["--restore-apply", JSON.stringify(request), "--all"],
        ["--restore-dry-run", JSON.stringify(request) + "\n"],
        ["--restore-apply", JSON.stringify(request).slice(0, -1) + ',"generation":"1"}']]) {
        const beforeCli = await originals();
        const beforeState = await f.snapshot();
        let code: number | undefined, stdout = "", stderr = "";
        try {
          const result = await executeFile(actualProcess.execPath, ["--import", require.resolve("tsx"),
            join(root, "apps/sweeper/src/processor-working-file-registration-cli.ts"), ...args], {
            cwd: work, env: { ...fixtureDatabaseEnv, PATH: childEnv.PATH, NODE_ENV: "test",
              AIRFOILFOAM_DEPLOYMENT_ROLE: "remote-solver", AIRFOILFOAM_RETENTION_PYTHON: python,
              AIRFOILFOAM_DATA_DIR: volume, ENGINE_CONTROL_PLANE_TOKEN: processorControlToken },
            timeout: 15_000, maxBuffer: 4096,
          });
          stdout = result.stdout; stderr = result.stderr; code = 0;
        } catch (caught) {
          const child = caught as { code?: unknown; stdout?: unknown; stderr?: unknown };
          code = typeof child.code === "number" ? child.code : undefined;
          stdout = typeof child.stdout === "string" ? child.stdout : "invalid-output";
          stderr = typeof child.stderr === "string" ? child.stderr : "invalid-output";
        }
        await assertOriginals(beforeCli);
        expect(await f.snapshot()).toEqual(beforeState);
        expect(code).toBe(1);
        expect(stdout.length).toBe(0);
        expect(stderr.trim().split("\n").length).toBe(1);
        expect(stderr.trim() === "Processor working-file registration refused or did not complete").toBe(true);
        expect([processorControlToken, processorFixtureToken, fixtureDatabaseEnv.PGPASSWORD,
          fixtureDatabaseEnv.DATABASE_URL].every(secret => !stderr.includes(secret))).toBe(true);
      }

      // Extend this real gateway/native/PG journey with an independent complete
      // native target. Existing read fixtures deliberately contain aliases and
      // different local bytes; recovery must never repair those silently.
      const maintenanceVolume = join(work, "maintenance-volume");
      const maintenanceJob = join(maintenanceVolume, "jobs", f.job);
      const maintenance = JSON.parse((await nativeCommand("maintenance", maintenanceVolume)).stdout) as {
        files: { path: string; byteSize: number; sha256: string; mode: number; uid: number; gid: number; mtimeNs: string }[];
      };
      const originalReadFixtures = await originals();
      const maintenanceFiles = maintenance.files;
      const missing = maintenanceFiles.slice(1);
      const totalBytes = maintenanceFiles.reduce((sum, row) => sum + row.byteSize, 0);
      type NativeEntry = { directory: boolean; device: string; inode: string; mode: string; uid: string; gid: string;
        links: string; size: string; mtimeNs: string; ctimeNs: string; sha256?: string };
      async function maintenanceInventory() {
        const entries: Record<string, NativeEntry> = {};
        async function walk(relative: string) {
          const path = join(maintenanceJob, relative);
          const info = await lstat(path, { bigint: true });
          expect(info.isSymbolicLink()).toBe(false);
          entries[relative] = { directory: info.isDirectory(), device: String(info.dev), inode: String(info.ino),
            mode: String(info.mode), uid: String(info.uid), gid: String(info.gid), links: String(info.nlink),
            size: String(info.size), mtimeNs: String(info.mtimeNs), ctimeNs: String(info.ctimeNs),
            ...(info.isFile() ? { sha256: sha(await readFile(path)) } : {}) };
          if (info.isDirectory()) for (const name of (await readdir(path)).sort()) await walk(relative ? relative + "/" + name : name);
        }
        await walk("");
        return entries;
      }
      async function maintenanceCli(mode: "--restore-dry-run" | "--restore-apply", pins = request,
        options: { beforeWrite?: () => Promise<void>; signal?: AbortSignal } = {}) {
        let expectedState = await f.snapshot();
        const beforeWrite = options.beforeWrite ? async () => {
          await options.beforeWrite!();
          expectedState = await f.snapshot();
        } : undefined;
        // The real CLI reads its local root from the environment, independently
        // of the fixture's strict RetentionFiles constructor check. Recovery
        // targets this separate native tree and must leave the read root intact.
        expect(process.env.AIRFOILFOAM_DATA_DIR).toBe(volume);
        vi.stubEnv("AIRFOILFOAM_DATA_DIR", maintenanceVolume);
        try {
          const cli = await runProcessorRegistrationCli({ db: f.db, files: backend, volume: maintenanceVolume,
            mode, pins, ...options, beforeWrite,
            assertNoTransaction: check => { assertNoCliTransaction = check; } });
          expect(cli.writes).toHaveLength(0);
          expect(await f.snapshot()).toEqual(expectedState);
          expect(await originals()).toEqual(originalReadFixtures);
          return cli;
        } finally {
          vi.stubEnv("AIRFOILFOAM_DATA_DIR", volume);
        }
      }
      async function refusedMaintenance(options: Parameters<typeof maintenanceCli>[2] = {}, pins = request) {
        const before = await maintenanceInventory();
        const result = await maintenanceCli("--restore-apply", pins, options);
        expect(result.ok).toBe(false);
        expect(await maintenanceInventory()).toEqual(before);
      }
      function recoveryReceipt(applied: boolean, absent: typeof maintenanceFiles): ProcessorRecoveryResult {
        const bytes = absent.reduce((sum, row) => sum + row.byteSize, 0);
        return { version: 1, verified: true, applied, casePath: source.casePath,
          scopeSha256: request.scopeSha256, receiptSha256: request.receiptSha256,
          fileCount: maintenanceFiles.length, byteSize: totalBytes, missingCount: absent.length, missingBytes: bytes,
          restoredCount: applied ? absent.length : 0, restoredBytes: applied ? bytes : 0,
          latestTime: "0.5", rankCount: 2, authorizesCleanup: false };
      }
      async function assertRestored(before: Record<string, NativeEntry>, added: typeof maintenanceFiles) {
        const after = await maintenanceInventory();
        expect(Object.keys(after).sort()).toEqual([...Object.keys(before), ...added.map(row => row.path)].sort());
        const changedDirectories = new Set(added.map(row => row.path.slice(0, row.path.lastIndexOf("/"))));
        for (const [path, entry] of Object.entries(before)) {
          if (changedDirectories.has(path)) {
            const { size, mtimeNs, ctimeNs, ...fixed } = entry;
            const { size: nextSize, mtimeNs: nextMtime, ctimeNs: nextCtime, ...nextFixed } = after[path]!;
            expect(nextFixed).toEqual(fixed);
          } else expect(after[path]).toEqual(entry);
        }
        for (const row of maintenanceFiles) {
          const info = await stat(join(maintenanceJob, row.path), { bigint: true });
          expect(sha(await readFile(join(maintenanceJob, row.path)))).toBe(row.sha256);
          expect({ size: String(info.size), mode: Number(info.mode) & 0o7777, uid: Number(info.uid), gid: Number(info.gid),
            mtimeNs: String(info.mtimeNs), links: String(info.nlink) }).toEqual({ size: String(row.byteSize),
            mode: row.mode, uid: row.uid, gid: row.gid, mtimeNs: row.mtimeNs, links: "1" });
          const remote = await stat(join(work, "processor-tree", row.path), { bigint: true });
          expect(info.dev === remote.dev && info.ino === remote.ino).toBe(false);
        }
      }
      const initialMaintenance = await maintenanceInventory();
      const initialMaintenanceRequests = cliRequests.length;
      const dryRun = await maintenanceCli("--restore-dry-run");
      expect(dryRun.ok).toBe(true);
      if (!dryRun.ok) throw Error("Processor recovery dry run refused its exact registered case");
      expect(dryRun.receipt).toEqual(recoveryReceipt(false, missing));
      expect(dryRun.clients.map(pool => pool.readOnly)).toEqual([true, false]);
      expect(cliRequests.length).toBe(initialMaintenanceRequests + 1);
      expect(cliRequests.at(-1)).toBe(registrationRequest);
      expect(await maintenanceInventory()).toEqual(initialMaintenance);

      // Neither a missing registration nor different immutable pins may reach
      // the remote source, let alone add a native file.
      const registeredCases = (await registration()).registrations!;
      const noRecoveryReads = cliRequests.length;
      await setRegistrations(Object.fromEntries(Object.entries(registeredCases).filter(([key]) => key !== source.casePath)));
      try { await refusedMaintenance(); } finally { await setRegistrations(registeredCases); }
      await refusedMaintenance({}, { ...request, proofGeneration: "1" });
      expect(cliRequests.length).toBe(noRecoveryReads);
      corruptCliFrame = true;
      try { await refusedMaintenance(); } finally { corruptCliFrame = false; }

      // Missing scaffolding must remain missing. The maintenance path has no
      // mkdir or recursive-repair authority over the native case.
      const emptyTime = join(maintenanceJob, source.casePath, "processor1/0.125");
      const heldTime = join(maintenanceVolume, "held-scaffolding");
      await rename(emptyTime, heldTime);
      try { await refusedMaintenance(); } finally { await rename(heldTime, emptyTime); }
      const lockPath = join(maintenanceJob, ".publication.lock");
      const heldLock = join(maintenanceVolume, "held-publication-lock");
      await rename(lockPath, heldLock);
      try { await refusedMaintenance(); } finally { await rename(heldLock, lockPath); }

      // An existing damaged member is retained for diagnosis, never replaced
      // by the authenticated remote copy. Put the original inode back only as
      // fixture setup after proving that the CLI left the bad bytes untouched.
      const presentPath = join(maintenanceJob, maintenanceFiles[0]!.path);
      const heldMember = join(maintenanceVolume, "held-original-member");
      await rename(presentPath, heldMember);
      try {
        await writeFile(presentPath, "deliberately different fixture bytes\n");
        await refusedMaintenance();
      } finally {
        await rm(presentPath);
        await rename(heldMember, presentPath);
      }

      // A real exclusive owner of EITHER native lock blocks the entire path.
      for (const name of [".execute.lock", ".publication.lock"]) {
        const holder = spawn(python, ["-IB", "-c",
          "import fcntl,sys; f=open(sys.argv[1],'rb'); fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB); print('locked',flush=True); sys.stdin.buffer.read(1)",
          join(maintenanceJob, name)], { cwd: work, env: childEnv, stdio: ["pipe", "pipe", "ignore"] });
        const closed = once(holder, "close");
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
          const [line] = await Promise.race([once(holder.stdout!, "data"), closed.then(() => {
            throw Error("Native recovery lock fixture exited before acquisition");
          }), new Promise<never>((_done, fail) => {
            timer = setTimeout(() => fail(Error("Native recovery lock fixture deadline")), 10_000);
            timer.unref();
          })]);
          expect(String(line).trim()).toBe("locked");
          await refusedMaintenance();
        } finally {
          clearTimeout(timer);
          holder.stdin!.end();
          holder.kill("SIGTERM");
          await closed;
        }
      }

      // Race the fresh native proof at the exact transaction boundary. These
      // are genuine PG changes and must survive the refused invocation.
      await refusedMaintenance({ beforeWrite: async () => {
        await setRegistrations({ ...registeredCases, [source.casePath]: { ...entry,
          proof: { ...entry.proof, archiveSha256: "f".repeat(64) } } });
      } });
      await setRegistrations(registeredCases);
      try {
        await refusedMaintenance({ beforeWrite: async () => {
          await f.db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=NULL WHERE id=1`);
        } });
      } finally {
        await f.db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${f.solver}::uuid WHERE id=1`);
      }
      const cancelRecovery = new AbortController();
      await refusedMaintenance({ signal: cancelRecovery.signal, beforeWrite: async () => { cancelRecovery.abort(); } });

      let heldBothLocks = false;
      const beforeApply = await maintenanceInventory();
      const recoveryReads = cliRequests.length;
      const applied = await maintenanceCli("--restore-apply", request, { beforeWrite: async () => {
        const checked = await executeFile(python, ["-IB", "-c", [
          "import fcntl,json,pathlib,sys", "locked=[]", "for name in ('.execute.lock','.publication.lock'):",
          " with (pathlib.Path(sys.argv[1])/name).open('rb') as f:",
          "  try: fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)",
          "  except BlockingIOError: locked.append(name)", "print(json.dumps(locked))",
        ].join("\n"), maintenanceJob], { cwd: work, env: childEnv, timeout: 10_000, maxBuffer: 4096 });
        heldBothLocks = JSON.parse(checked.stdout).join(",") === ".execute.lock,.publication.lock";
        if (!heldBothLocks) throw Error("Native recovery released a lock before database authorization");
      } });
      expect(applied.ok).toBe(true);
      expect(heldBothLocks).toBe(true);
      if (!applied.ok) throw Error("Processor recovery failed to restore authenticated missing members");
      expect(applied.receipt).toEqual(recoveryReceipt(true, missing));
      expect(cliRequests.length).toBe(recoveryReads + 1);
      await assertRestored(beforeApply, missing);
      const completeMaintenance = await maintenanceInventory();
      const replay = await maintenanceCli("--restore-apply");
      expect(replay.ok).toBe(true);
      if (!replay.ok) throw Error("Processor recovery rejected its unchanged completed replay");
      expect(replay.receipt).toEqual(recoveryReceipt(true, []));
      expect(await maintenanceInventory()).toEqual(completeMaintenance);

      // Completely absent covered leaves are valid only with ALL original
      // directories and witnesses retained. No release implementation runs.
      for (const row of maintenanceFiles) await rm(join(maintenanceJob, row.path));
      const fullyAbsent = await maintenanceInventory();
      const absentDryRun = await maintenanceCli("--restore-dry-run");
      expect(absentDryRun.ok).toBe(true);
      if (!absentDryRun.ok) throw Error("Processor recovery could not validate the absent covered set");
      expect(absentDryRun.receipt).toEqual(recoveryReceipt(false, maintenanceFiles));
      expect(await maintenanceInventory()).toEqual(fullyAbsent);
      const fullRestore = await maintenanceCli("--restore-apply");
      expect(fullRestore.ok).toBe(true);
      if (!fullRestore.ok) throw Error("Processor recovery could not restore the complete covered case");
      expect(fullRestore.receipt).toEqual(recoveryReceipt(true, maintenanceFiles));
      await assertRestored(fullyAbsent, maintenanceFiles);
      expect((await registration()).registrations).toEqual(registeredCases);

      // Exercise the new release operation against the SAME real PG authority,
      // authenticated source frame and complete native case. The deployed-reader
      // receipt below is explicitly a fixture, never deployment evidence. The
      // installed peer must still refuse this unmounted scratch volume. For the
      // remaining integration cases, enter its production _operation directly:
      // only mount admission is outside that test boundary; both native locks,
      // complete frame authentication, DB fences, immutable publication, fsyncs,
      // leaf checks and journal replay all remain real.
      const childProcessModule = await vi.importActual<typeof import("node:child_process")>("node:child_process");
      let fixtureReleasePeer = false, journalInterrupt: "B" | "A" | undefined;
      let releaseTransactions = 0, releaseNativeStarts = 0;
      const releaseViolations: string[] = [];
      const releaseChildren: { child: ReturnType<typeof spawn>; closed: Promise<void>; done: boolean }[] = [];
      const releaseGuard = (condition: boolean, code: string) => {
        if (!condition) { releaseViolations.push(code); throw Error("Processor release journey boundary was violated"); }
      };
      const noReleaseTransaction = () => releaseGuard(releaseTransactions === 0, "release-transaction-across-io");
      const fixtureReleaseProgram = (interrupt: typeof journalInterrupt) => [
        "import os,signal,sys", "from pathlib import Path",
        "sys.path.insert(0,sys.argv.pop(1)); volume=Path(sys.argv.pop(1))",
        "from airfoilfoam import processor_file_release_dispatch as dispatch",
        "from airfoilfoam import processor_file_recovery as recovery",
        "from airfoilfoam.processor_file_probe import DEADLINE_SECONDS,INTERRUPT_SIGNALS,_resource_guard,parse_pins,restored_processor_frame",
        "def interrupted(signum,frame): raise RuntimeError('fixture interrupted')",
        "for signum in INTERRUPT_SIGNALS: signal.signal(signum,interrupted)",
        "signal.alarm(DEADLINE_SECONDS); _resource_guard()",
        ...(interrupt ? [
          "append=dispatch._Metadata.append",
          "def interrupt_append(self,tag):",
          " append(self,tag)",
          ` if tag == ${JSON.stringify(interrupt)}.encode(): raise RuntimeError('fixture journal interruption')`,
          "dispatch._Metadata.append=interrupt_append",
        ] : []),
        "try:",
        " dispatch.custody.require(os.environ.get('AIRFOILFOAM_DEPLOYMENT_ROLE')=='remote-solver','fixture role differs')",
        " dispatch.custody.require(len(sys.argv)==3 and sys.argv[1] in {'--preview','--apply','--readback'},'fixture mode differs')",
        " mode,pins=sys.argv[1][2:],parse_pins(sys.argv[2])",
        " with os.fdopen(3,'rb',buffering=0) as control:",
        "  context=dispatch._control(control)",
        "  dispatch.custody._keys(context,'version authoritySha256 stateSha256 expectedIntentSha256 reader')",
        "  dispatch.custody.require(type(context['version']) is int and context['version']==1,'fixture context differs')",
        "  with recovery._maintenance_owner(volume/'jobs'/pins['source']['engineJobId']) as owner:",
        "   with restored_processor_frame(sys.stdin.buffer,pins,data_root=volume) as frame:",
        "    result=dispatch._operation(volume,pins,mode,context,control,frame,owner)",
        "    owner()",
        " dispatch._emit({'result':result})",
        "except Exception:",
        " dispatch._emit({'refused':'Processor working-file release refused'}); raise SystemExit(1)",
      ].join("\n");
      vi.resetModules();
      vi.doMock("node:child_process", () => ({ ...childProcessModule,
        spawn(command: string, args: readonly string[], options: import("node:child_process").SpawnOptions) {
          noReleaseTransaction();
          if (!args.some(arg => arg.includes("from airfoilfoam.processor_file_release_dispatch import main")))
            return childProcessModule.spawn(command, args, options);
          releaseNativeStarts++;
          releaseGuard(command === python && args[4] === maintenanceVolume, "release-wrong-native-root");
          const arguments_ = [...args];
          if (fixtureReleasePeer) arguments_[2] = fixtureReleaseProgram(journalInterrupt);
          const child = childProcessModule.spawn(command, arguments_, options);
          const state = { child, closed: Promise.resolve(), done: false };
          state.closed = new Promise<void>(done => child.once("close", () => { state.done = true; done(); }));
          releaseChildren.push(state);
          return child;
        },
      }));
      try {
        const { releaseRegisteredProcessorWorkingFiles, parseProcessorReleaseArguments, unavailableProcessorDeployedReaders,
          processorReleaseCanonical } = await import("../../sweeper/src/processor-working-file-release");
        const { NativeProcessorRelease } = await import("../../sweeper/src/processor-working-file-release-native");
        const releaseNative = new NativeProcessorRelease(maintenanceVolume);
        expect(releaseNative.available()).toBe(true);
        const download = maintenanceFiles.find(row => row.path === absentMember)!;
        expect(download).toBeDefined();
        const fixtureReader: ProcessorDeployedReaderReceipt = {
          version: 1, purpose: "closed-hz-processor-deployed-readers", pins: canonicalPins(request),
          authoritySha256: entry.authoritySha256, proof: entry.proof,
          deployment: { buildId: "isolated-reader-fixture", sourceRevision: "0".repeat(40), sourceSha256: "1".repeat(64) },
          DOWNLOAD: { route: "/jobs/{job_id}/files/{path:path}", path: download.path, byteSize: download.byteSize,
            sha256: download.sha256, contentSha256: download.sha256, status: 200,
            gcsGeneration: request.generation, workingFilePlan: source.planSha256 },
          MAINTENANCE: { operation: "restore-dry-run", proof: entry.proof, result: recoveryReceipt(false, []) },
        };
        const fixtureReaders: ProcessorDeployedReaderVerifier = { async verify() { return structuredClone(fixtureReader); } };
        let readerChecks = 0, releaseFenceCount = 0;
        async function releaseReadOnly<T>(operation: (tx: DB) => Promise<T>): Promise<T> {
          const rollback = new Error("Rollback release read-only session view");
          let value: T | undefined, failure: unknown, failed = false;
          try {
            await f.db.transaction(async raw => {
              const tx = raw as unknown as DB;
              await tx.execute(sql`SELECT set_config('transaction_read_only','on',true)`);
              const [mode] = await tx.execute(sql`SELECT current_setting('transaction_read_only') AS mode`);
              releaseGuard(mode.mode === "on", "release-read-only-session");
              releaseTransactions++;
              try { value = await operation(releaseFacade(tx, true, true)); }
              catch (error) { failed = true; failure = error; }
              finally { releaseTransactions--; }
              throw rollback;
            });
          } catch (error) { if (error !== rollback) throw error; }
          if (failed) throw failure;
          return value as T;
        }
        function releaseFacade(db: DB, readOnly: boolean, transaction = false,
          jitPath: "release" | "recovery" = "release"): DB {
          return new Proxy(db, { get(target, key) {
            if (key === "execute") return async (...args: Parameters<DB["execute"]>) => {
              const query = new PgDialect().sqlToQuery(args[0]);
              releaseGuard(!/\b(?:INSERT|UPDATE|DELETE|TRUNCATE|ALTER|DROP|CREATE)\b/i.test(query.sql), "release-database-write");
              if (readOnly && !transaction) return releaseReadOnly(tx => Promise.resolve(tx.execute(...args)));
              const value = await target.execute(...args);
              if (transaction && !readOnly && query.sql.includes("set_config('jit','off',true)"))
                jitGuards.set(jitPath, args[0]);
              return value;
            };
            if (key === "transaction") return async (callback: (tx: DB) => Promise<unknown>, options?: {
              isolationLevel?: string; accessMode?: string;
            }) => {
              if (readOnly && !transaction) return releaseReadOnly(callback);
              releaseGuard(!transaction && options?.isolationLevel === "serializable" && options.accessMode === "read write",
                "release-fence-isolation");
              releaseFenceCount++;
              const [prior] = await target.execute(sql`SELECT current_setting('statement_timeout') AS statement,
                current_setting('lock_timeout') AS lock,current_setting('idle_in_transaction_session_timeout') AS idle,
                current_setting('jit') AS jit`);
              releaseTransactions++;
              try {
                // A prior fence must not hide a missing guard in this path.
                await target.execute(sql`SELECT set_config('jit','on',true)`);
                return await target.transaction(async tx => {
                  const value = await callback(releaseFacade(tx as unknown as DB, false, true, jitPath));
                  const [effective] = await tx.execute(sql`SELECT current_setting('jit') AS jit`);
                  releaseGuard(effective.jit === "off", "release-fence-jit");
                  return value;
                });
              }
              finally {
                releaseTransactions--;
                await target.execute(sql`SELECT set_config('statement_timeout',${String(prior.statement)},true),
                  set_config('lock_timeout',${String(prior.lock)},true),
                  set_config('idle_in_transaction_session_timeout',${String(prior.idle)},true),
                  set_config('jit',${String(prior.jit)},true)`);
                const [restored] = await target.execute(sql`SELECT current_setting('jit') AS jit`);
                releaseGuard(restored.jit === String(prior.jit), "release-fence-jit-leak");
              }
            };
            const value = Reflect.get(target, key, target);
            return typeof value === "function" ? value.bind(target) : value;
          } });
        }
        async function release(mode: ProcessorReleaseMode, intent = "a".repeat(64), options: {
          pins?: ProcessorProbePins; readers?: ProcessorDeployedReaderVerifier;
          beforeReader?: (ordinal: number) => Promise<void>;
        } = {}) {
          let expectedState = await f.snapshot();
          readerChecks = 0;
          const verifiedReaders: ProcessorDeployedReaderVerifier = { async verify(pins, saved, signal) {
            noReleaseTransaction();
            expect(pins).toEqual(canonicalPins(request));
            expect(saved).toEqual(entry);
            readerChecks++;
            if (options.beforeReader) { await options.beforeReader(readerChecks); expectedState = await f.snapshot(); }
            return (options.readers ?? fixtureReaders).verify(pins, saved, signal);
          } };
          assertNoCliTransaction = noReleaseTransaction;
          try {
            const command = parseProcessorReleaseArguments(["--" + mode, JSON.stringify(options.pins ?? request),
              ...(mode === "preview" ? [] : [intent])]);
            return await releaseRegisteredProcessorWorkingFiles(releaseFacade(f.db, true), releaseFacade(f.db, false),
              backend, command, releaseNative, verifiedReaders, new AbortController().signal);
          } finally {
            assertNoCliTransaction = () => {};
            expect(releaseTransactions).toBe(0);
            expect(releaseViolations).toEqual([]);
            expect(releaseChildren.every(child => child.done)).toBe(true);
            expect(await f.snapshot()).toEqual(expectedState);
            expect(await originals()).toEqual(originalReadFixtures);
          }
        }
        const releaseRoot = join(maintenanceVolume, "processor-file-release-v1");
        const noReleaseMetadata = () => expect(lstat(releaseRoot)).rejects.toMatchObject({ code: "ENOENT" });
        async function refusedRelease(mode: ProcessorReleaseMode = "preview", intent?: string,
          options: Parameters<typeof release>[2] = {}) {
          const before = await maintenanceInventory();
          await expect(release(mode, intent, options)).rejects.toThrow("Processor working-file release refused or did not complete");
          expect(await maintenanceInventory()).toEqual(before);
        }

        // A registered read, successful native probe or caller assertion does
        // not authorize deletion. Offline deployed readers block EVERY mode,
        // before any remote transfer, native child or durable journal exists.
        const noReaderRequests = cliRequests.length, noReaderStarts = releaseNativeStarts;
        for (const mode of ["preview", "apply", "readback"] as const)
          await refusedRelease(mode, undefined, { readers: unavailableProcessorDeployedReaders });
        expect(cliRequests.length).toBe(noReaderRequests);
        expect(releaseNativeStarts).toBe(noReaderStarts);
        await noReleaseMetadata();
        for (const invalid of [
          { ...fixtureReader, DOWNLOAD: { ...fixtureReader.DOWNLOAD, status: 503 } },
          { ...fixtureReader, DOWNLOAD: { ...fixtureReader.DOWNLOAD, contentSha256: "f".repeat(64) } },
          { ...fixtureReader, deployment: { ...fixtureReader.deployment, sourceRevision: "unavailable" } },
          { ...fixtureReader, proof: { ...fixtureReader.proof, archiveSha256: "f".repeat(64) } },
          { ...fixtureReader, MAINTENANCE: { ...fixtureReader.MAINTENANCE,
            result: { ...fixtureReader.MAINTENANCE.result, applied: true } } },
        ]) await refusedRelease("preview", undefined, { readers: {
          async verify() { return invalid as ProcessorDeployedReaderReceipt; },
        } });
        expect(cliRequests.length).toBe(noReaderRequests);
        expect(releaseNativeStarts).toBe(noReaderStarts);

        // Registration is an exact case/generation/proof binding. Siblings and
        // earlier successful previews cannot supply a missing or changed entry.
        await setRegistrations(Object.fromEntries(Object.entries(registeredCases).filter(([key]) => key !== source.casePath)));
        try { await refusedRelease(); } finally { await setRegistrations(registeredCases); }
        for (const pins of [{ ...request, generation: "1" }, { ...request, proofGeneration: "1" },
          { ...request, source: { ...source, casePath: source.casePath.replace(/transient_a0$/, "transient_a2") } }])
          await refusedRelease("preview", undefined, { pins });
        expect(cliRequests.length).toBe(noReaderRequests);
        expect(releaseNativeStarts).toBe(noReaderStarts);
        const rollbackRunning = new Error("Rollback active release fixture");
        await expect(f.db.transaction(async () => {
          await f.db.execute(sql`UPDATE sim_jobs SET status='running' WHERE id=${f.job}::uuid`);
          await refusedRelease("apply");
          throw rollbackRunning;
        })).rejects.toBe(rollbackRunning);
        expect(cliRequests.length).toBe(noReaderRequests);
        expect(releaseNativeStarts).toBe(noReaderStarts);

        // Preserve the installed durable-volume requirement. A passing fixture
        // reader must not turn a scratch directory into a deployed release.
        await refusedRelease();
        expect(releaseNativeStarts).toBe(noReaderStarts + 1);
        await noReleaseMetadata();
        fixtureReleasePeer = true;
        const completeBeforeRelease = await maintenanceInventory();
        const fencesBeforePreview = releaseFenceCount;
        const previewRelease = await release("preview");
        expect(previewRelease).toMatchObject({ mode: "preview", verified: true, applied: false,
          fileCount: maintenanceFiles.length, byteSize: totalBytes, missingCount: 0, removedCount: 0,
          complete: false, replayed: false, latestTime: "0.5", rankCount: 2, authorizesCleanup: false,
          metadata: { logicalBytes: 0, allocatedBytes: 0 } });
        expect(previewRelease.intentSha256).toMatch(/^[a-f0-9]{64}$/);
        expect(previewRelease.readerSha256).toBe(sha(processorReleaseCanonical(fixtureReader)));
        expect(readerChecks).toBe(3);
        expect(releaseFenceCount - fencesBeforePreview).toBe(2);
        expect(await maintenanceInventory()).toEqual(completeBeforeRelease);
        await noReleaseMetadata();
        await refusedRelease("apply", "0".repeat(64));
        await refusedRelease("readback", previewRelease.intentSha256);
        await noReleaseMetadata();

        // No CLI path selector can widen the immutable membership to ordinary
        // working files, latest state, mesh, media or an arbitrary old leaf.
        for (const path of [source.casePath + "/0.125/U", source.casePath + "/processor0/0.5/U",
          source.casePath + "/processor0/constant/mesh-witness", source.casePath + "/stored-media.png",
          source.casePath + "/processor0/0.125/not-authorized"]) {
          expect(() => parseProcessorReleaseArguments(["--apply", JSON.stringify({ ...request, paths: [path] }),
            previewRelease.intentSha256])).toThrow();
          expect(() => parseProcessorReleaseArguments(["--apply", registrationRequest,
            previewRelease.intentSha256, path])).toThrow();
        }
        for (const args of [["--apply", registrationRequest], ["--readback", registrationRequest],
          ["--preview", registrationRequest, previewRelease.intentSha256],
          ["--apply", registrationRequest, previewRelease.intentSha256, "--cleanup"],
          ["--latest", registrationRequest], ["--working", registrationRequest]])
          expect(() => parseProcessorReleaseArguments(args)).toThrow();
        // A well-shaped download receipt outside the authenticated manifest is
        // also unusable, even when it names a real preserved latest file.
        await refusedRelease("preview", undefined, { readers: { async verify() {
          return { ...structuredClone(fixtureReader), DOWNLOAD: { ...fixtureReader.DOWNLOAD,
            path: source.casePath + "/processor0/0.5/U" } };
        } } });
        await noReleaseMetadata();

        // Change real PG authority at the first native/DB handoff. No metadata
        // or removal may survive a lost registration, revoked owner or changed
        // scientific evidence; the actor's exact change stays in PG.
        for (const change of [
          async () => setRegistrations({ ...registeredCases, [source.casePath]: { ...entry,
            proof: { ...entry.proof, archiveSha256: "f".repeat(64) } } }),
          async () => { await f.db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=NULL WHERE id=1`); },
          async () => { await f.db.execute(sql`UPDATE result_attempts SET error='release fixture actor'
            WHERE id=${f.attempt}::uuid`); },
        ]) {
          const rollback = new Error("Rollback release authority actor");
          await expect(f.db.transaction(async () => {
            await refusedRelease("apply", previewRelease.intentSha256, { beforeReader: async ordinal => {
              if (ordinal === 2) await change();
            } });
            await noReleaseMetadata();
            throw rollback;
          })).rejects.toBe(rollback);
        }
        const changedReader: ProcessorDeployedReaderVerifier = { async verify() {
          return { ...structuredClone(fixtureReader), deployment: { ...fixtureReader.deployment,
            buildId: readerChecks === 1 ? fixtureReader.deployment.buildId : "different-reader-fixture" } };
        } };
        await refusedRelease("apply", previewRelease.intentSha256, { readers: changedReader });
        await noReleaseMetadata();

        // A stopped PG row cannot authorize a case whose real native status
        // still says working. Retain the original marker inode for fixture reset.
        const nativeStatus = join(maintenanceJob, "status.json");
        const heldNativeStatus = join(maintenanceVolume, "held-release-status");
        await rename(nativeStatus, heldNativeStatus);
        try {
          await writeFile(nativeStatus, JSON.stringify({ job_id: f.job, state: "running", phase: "running", process_count: 1 }));
          await refusedRelease();
          await noReleaseMetadata();
        } finally { await rm(nativeStatus); await rename(heldNativeStatus, nativeStatus); }

        // Equal bytes on a replacement inode do not inherit a preview's grant.
        // Retain the original only as fixture setup, then obtain a NEW preview.
        const heldReleaseMember = join(maintenanceVolume, "held-release-member");
        await rename(presentPath, heldReleaseMember);
        try {
          await executeFile(python, ["-IB", "-c", "import shutil,sys; shutil.copy2(sys.argv[1],sys.argv[2])",
            heldReleaseMember, presentPath], { cwd: work, env: childEnv, timeout: 10_000, maxBuffer: 4096 });
          expect((await stat(presentPath, { bigint: true })).ino).not.toBe((await stat(heldReleaseMember, { bigint: true })).ino);
          await refusedRelease("apply", previewRelease.intentSha256);
          await noReleaseMetadata();
        } finally { await rm(presentPath); await rename(heldReleaseMember, presentPath); }
        const releasePreview = await release("preview");
        const digest = releasePreview.intentSha256;
        const metadataDirectory = join(releaseRoot, f.job, sha(source.casePath), digest);
        const journalPath = join(metadataDirectory, "progress.bin");
        let immutableIntent: Buffer | undefined, immutableGrant: Buffer | undefined;
        async function assertJournal(tags: readonly string[]) {
          const names = (await readdir(metadataDirectory)).sort();
          expect(names).toEqual(["grant.json", "intent.json", "progress.bin"]);
          const intent = await readFile(join(metadataDirectory, "intent.json"));
          const grant = await readFile(join(metadataDirectory, "grant.json"));
          expect(sha(intent)).toBe(digest);
          expect(intent.at(-1)).toBe(10);
          expect(grant.at(-1)).toBe(10);
          immutableIntent ??= intent; immutableGrant ??= grant;
          expect(intent).toEqual(immutableIntent); expect(grant).toEqual(immutableGrant);
          expect(JSON.parse(grant.toString())).toMatchObject({ version: 1, purpose: "closed-hz-processor-file-release",
            pinsJson: registrationRequest, authoritySha256: entry.authoritySha256, reader: fixtureReader });
          for (const name of names) {
            const info = await lstat(join(metadataDirectory, name));
            expect(info.isFile() && !info.isSymbolicLink() && info.nlink === 1).toBe(true);
            expect(info.mode & 0o7777).toBe(0o600);
          }
          expect((await stat(metadataDirectory)).mode & 0o7777).toBe(0o700);
          const journal = await readFile(journalPath);
          const header = Buffer.concat([Buffer.from("XFR1"), Buffer.from(digest, "hex"), createHash("sha256").update(grant).digest()]);
          expect(journal.subarray(0, 68)).toEqual(header);
          expect(journal.length).toBe(68 + tags.length * 37);
          let chain = createHash("sha256").update(header).digest(), completed = 0;
          for (let i = 0; i < tags.length; i++) {
            const offset = 68 + i * 37;
            expect(journal.subarray(offset, offset + 1).toString()).toBe(tags[i]);
            expect(journal.readUInt32BE(offset + 1)).toBe(completed);
            chain = createHash("sha256").update(Buffer.concat([chain, journal.subarray(offset, offset + 5)])).digest();
            expect(journal.subarray(offset + 5, offset + 37)).toEqual(chain);
            if (tags[i] === "A") completed++;
          }
          return journal;
        }
        const releaseBaseline = await maintenanceInventory();
        async function assertReleased(removed: typeof maintenanceFiles) {
          const current = await maintenanceInventory();
          const absent = new Set(removed.map(row => row.path));
          expect(Object.keys(current).sort()).toEqual(Object.keys(releaseBaseline).filter(path => !absent.has(path)).sort());
          const parents = new Set(removed.map(row => row.path.slice(0, row.path.lastIndexOf("/"))));
          for (const [path, original] of Object.entries(releaseBaseline)) {
            if (absent.has(path)) continue;
            if (parents.has(path)) {
              const { size, mtimeNs, ctimeNs, ...fixed } = original;
              const { size: nextSize, mtimeNs: nextMtime, ctimeNs: nextCtime, ...nextFixed } = current[path]!;
              expect(nextFixed).toEqual(fixed);
            } else expect(current[path]).toEqual(original);
          }
        }
        // Each fault fires AFTER the production append and its fsync. A B-only
        // journal owns a possible unlink, never a completed deletion; an A
        // record owns exactly one absent leaf. Both survive a new peer process.
        journalInterrupt = "B";
        await refusedRelease("apply", digest);
        await assertJournal(["B"]);
        await assertReleased([]);
        journalInterrupt = "A";
        await expect(release("apply", digest)).rejects.toThrow("Processor working-file release refused or did not complete");
        await assertJournal(["B", "A"]);
        await assertReleased(maintenanceFiles.slice(0, 1));
        journalInterrupt = undefined;
        const partialReadback = await release("readback", digest);
        expect(partialReadback).toMatchObject({ mode: "readback", applied: false, complete: false, replayed: true,
          missingCount: 1, removedCount: 0, missingBytes: maintenanceFiles[0]!.byteSize });
        await assertJournal(["B", "A"]);

        // The second DB fence controls COMPLETION as well as removal admission.
        // Lost authority retains the durable prefix and truthful absent leaves;
        // restoring authority permits replay, not an invented success receipt.
        try {
          await expect(release("apply", digest, { beforeReader: async ordinal => {
            if (ordinal === 3) await setRegistrations({ ...registeredCases, [source.casePath]: { ...entry,
              proof: { ...entry.proof, archiveSha256: "f".repeat(64) } } });
          } })).rejects.toThrow("Processor working-file release refused or did not complete");
        } finally { await setRegistrations(registeredCases); }
        const leafRecords = maintenanceFiles.flatMap(() => ["B", "A"]);
        await assertJournal(leafRecords);
        await assertReleased(maintenanceFiles);
        const beforeCompletion = await release("readback", digest);
        expect(beforeCompletion).toMatchObject({ complete: false, replayed: true, missingCount: maintenanceFiles.length, removedCount: 0 });
        const finishedRelease = await release("apply", digest);
        expect(finishedRelease).toMatchObject({ mode: "apply", verified: true, applied: true, complete: true, replayed: true,
          missingCount: maintenanceFiles.length, missingBytes: totalBytes, removedCount: 0, removedBytes: 0,
          removedAllocatedBytes: 0, authorizesCleanup: false });
        const completeJournal = await assertJournal([...leafRecords, "C"]);
        expect(finishedRelease.metadata.maximumJournalBytes).toBe(completeJournal.length);
        const completedMetadata = await originalFiles(releaseRoot);
        const completedNative = await maintenanceInventory();
        for (const mode of ["apply", "readback"] as const) {
          const replayRelease = await release(mode, digest);
          expect(replayRelease).toMatchObject({ mode, applied: mode === "apply", complete: true, replayed: true,
            missingCount: maintenanceFiles.length, missingBytes: totalBytes, removedCount: 0, removedBytes: 0,
            missingAllocatedBytes: releasePreview.eligibleAllocatedBytes, authorizesCleanup: false });
          expect(readerChecks).toBe(3);
          expect(await originalFiles(releaseRoot)).toEqual(completedMetadata);
          expect(await maintenanceInventory()).toEqual(completedNative);
        }
        // A finished journal does not bypass reader readiness on replay.
        await refusedRelease("apply", digest, { readers: unavailableProcessorDeployedReaders });
        expect(await originalFiles(releaseRoot)).toEqual(completedMetadata);

        // Recovery restores every exact archived member using the real PG/native
        // path. Newly restored inodes need a NEW preview; the old completed
        // journal must never authorize their removal. Then prove an ordinary
        // uninterrupted apply reports its actual removals, followed by a no-op
        // replay, without changing any scientific row or retained witness.
        const { restoreRegisteredProcessorWorkingFiles } = await import("../../sweeper/src/processor-working-file-recovery");
        const recoveryState = await f.snapshot();
        const beforeReleaseRecovery = await maintenanceInventory();
        assertNoCliTransaction = noReleaseTransaction;
        try {
          const recovered = await restoreRegisteredProcessorWorkingFiles(releaseFacade(f.db, true),
            releaseFacade(f.db, false, false, "recovery"),
            backend, canonicalPins(request), new NativeProcessorProbe(maintenanceVolume), true, new AbortController().signal);
          expect(recovered).toEqual(recoveryReceipt(true, maintenanceFiles));
          expect(jitGuards.has("recovery")).toBe(true);
        } finally { assertNoCliTransaction = () => {}; }
        expect(releaseTransactions).toBe(0);
        expect(releaseViolations).toEqual([]);
        expect(await f.snapshot()).toEqual(recoveryState);
        await assertRestored(beforeReleaseRecovery, maintenanceFiles);
        await refusedRelease("apply", digest);
        expect(await originalFiles(releaseRoot)).toEqual(completedMetadata);
        const freshReleasePreview = await release("preview");
        expect(freshReleasePreview.intentSha256).not.toBe(digest);
        const freshApply = await release("apply", freshReleasePreview.intentSha256);
        expect(freshApply).toMatchObject({ verified: true, mode: "apply", applied: true, complete: true, replayed: false,
          missingCount: 0, missingBytes: 0, missingAllocatedBytes: 0, removedCount: maintenanceFiles.length,
          removedBytes: totalBytes, removedAllocatedBytes: freshReleasePreview.eligibleAllocatedBytes, authorizesCleanup: false });
        expect(readerChecks).toBe(3);
        await assertReleased(maintenanceFiles);
        const freshJournalPath = join(releaseRoot, f.job, sha(source.casePath), freshReleasePreview.intentSha256, "progress.bin");
        const freshJournal = await readFile(freshJournalPath);
        expect(freshJournal.length).toBe(freshApply.metadata.maximumJournalBytes);
        expect(freshJournal.subarray(-37, -36).toString()).toBe("C");
        const freshMetadata = await originalFiles(releaseRoot);
        const freshReplay = await release("apply", freshReleasePreview.intentSha256);
        expect(freshReplay).toMatchObject({ verified: true, complete: true, replayed: true,
          missingCount: maintenanceFiles.length, removedCount: 0, removedBytes: 0, removedAllocatedBytes: 0 });
        expect(await originalFiles(releaseRoot)).toEqual(freshMetadata);
        await assertReleased(maintenanceFiles);

        // Torn forensic bytes must survive both readback and replay unchanged.
        await writeFile(journalPath, Buffer.concat([completeJournal, Buffer.from([0x42])]));
        const tornMetadata = await originalFiles(releaseRoot);
        for (const mode of ["readback", "apply"] as const) {
          await refusedRelease(mode, digest);
          expect(await originalFiles(releaseRoot)).toEqual(tornMetadata);
          expect(await readFile(journalPath)).toEqual(Buffer.concat([completeJournal, Buffer.from([0x42])]));
        }
        await assertReleased(maintenanceFiles);
        expect((await registration()).registrations).toEqual(registeredCases);
      } finally {
        vi.doUnmock("node:child_process");
        assertNoCliTransaction = () => {};
        await Promise.allSettled(releaseChildren.filter(state => !state.done).map(async state => {
          state.child.kill("SIGTERM");
          const timer = setTimeout(() => { if (!state.done) state.child.kill("SIGKILL"); }, 1000);
          timer.unref();
          try { await state.closed; } finally { clearTimeout(timer); }
        }));
      }
      const [unchangedClassification] = await f.db.execute(sql`SELECT status,valid_for_polar,converged
        FROM result_attempts WHERE id=${f.attempt}::uuid`);
      expect(unchangedClassification).toEqual({ status: "failed", valid_for_polar: false, converged: false });
    }));

    // Fixture savepoints retain SET LOCAL until their outer rollback, so their
    // manual cleanup alone cannot prove connection reuse is safe. Execute each
    // actual production guard in real top-level transactions on this max:1 pool.
    expect([...jitGuards.keys()].sort()).toEqual(["recovery", "registration", "release"]);
    const settings = sql`SELECT pg_backend_pid() AS pid,current_setting('statement_timeout') AS statement,
      current_setting('lock_timeout') AS lock,current_setting('idle_in_transaction_session_timeout') AS idle,
      current_setting('jit') AS jit`;
    const [prior] = await client.db.execute(settings);
    try {
      await client.db.execute(sql`SELECT set_config('jit','on',false)`);
      const [baseline] = await client.db.execute(settings);
      expect(baseline.jit).toBe("on");
      for (const [path, guard] of jitGuards) {
        const exercise = async (tx: DB) => {
          const [before] = await tx.execute(settings);
          expect(before, path).toEqual(baseline);
          await tx.execute(guard);
          const [effective] = await tx.execute(settings);
          expect(effective.pid, path).toBe(baseline.pid);
          expect(effective.jit, path).toBe("off");
        };
        await client.db.transaction(tx => exercise(tx as unknown as DB));
        expect((await client.db.execute(settings))[0], path).toEqual(baseline);
        const rollback = new Error("Rollback transaction-local JIT regression");
        await expect(client.db.transaction(async tx => {
          await exercise(tx as unknown as DB);
          throw rollback;
        })).rejects.toBe(rollback);
        expect((await client.db.execute(settings))[0], path).toEqual(baseline);
      }
    } finally {
      await client.db.execute(sql`SELECT set_config('jit',${String(prior.jit)},false)`);
      expect((await client.db.execute(settings))[0]).toEqual(prior);
    }
  } finally {
    clearTimeout(readinessTimer);
    try {
      const stopNative = async () => {
        let killTimer: ReturnType<typeof setTimeout> | undefined;
        try {
          if (engine && engine.exitCode === null && engine.signalCode === null) {
            engine.kill("SIGTERM");
            // A failed HTTP assertion must not leave uvicorn waiting forever
            // for a gateway connection during graceful shutdown.
            killTimer = setTimeout(() => {
              if (engine && engine.exitCode === null && engine.signalCode === null) engine.kill("SIGKILL");
            }, 5_000);
            killTimer.unref();
          }
          if (engineExit) await engineExit;
        } finally {
          clearTimeout(killTimer);
          lines?.close();
        }
      };
      const closed = await Promise.allSettled([stopNative(), hub.close(), worker.close()]);
      const failures = closed.filter((result): result is PromiseRejectedResult => result.status === "rejected");
      if (failures.length) throw new AggregateError(failures.map(result => result.reason), "Processor journey cleanup failed");
    } finally {
      connection.db = null;
      env.engineUrl = savedEngine;
      env.engineControlPlaneToken = savedControl;
      service.disable();
      await rm(work, { recursive: true, force: true });
    }
  }
// The governed PostgreSQL custody case measured 316.7s on the cold integration
// path, including cleanup. Keep the test below the graph's 600s case deadline
// while leaving room for that measured setup and native gateway journey.
}, 360_000);
