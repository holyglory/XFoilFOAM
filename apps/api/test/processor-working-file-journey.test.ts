import { AsyncLocalStorage } from "node:async_hooks";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import Fastify from "fastify";
import { sql } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { createClient, signProgressiveEvidenceCustodyReceipt, syncBrokeredEvidenceUploads,
  type DB, type ProgressiveEvidenceCustodyReceipt } from "@aerodb/db";
import { NativeProcessorProbe, parseProcessorProbeArguments, probeProcessorWorkingFiles,
  PROCESSOR_PROBE_URL, type ProcessorProbePins, type ProcessorProbeResult } from "../../sweeper/src/processor-working-file-probe";
import type { ClosedProgressiveBackend, VerifiedArchiveRestore } from "../../sweeper/src/closed-progressive-retention";
import { processorControlToken, processorFixtureToken } from "./processor-working-file-fixture";
import { withArchiveFixture } from "../../sweeper/test/progressive-report-archive-fixture";
import { progressiveRemoteReportInventory } from "@aerodb/db/progressive-remote-inventory";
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
type Remote = ProgressiveEvidenceCustodyReceipt["remote"];
type Ordinary = { remote: Remote; memberSetSha256: string; memberCount: number;
  sample: { path: string; sha256: string; byteSize: number }; files: number; bytes: number };
type Ready = { port: number; pins: ProcessorProbePins; manifestSha256: string; archiveSha256: string; memberSetSha256: string };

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

it("proves one exact registered processor bundle across both Node gateways and both real native restores, then fails closed on tampering and post-transfer changes", async () => {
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
  hub.addHook("onRequest", (_req, _reply, done) => { note("hub-route", "entered"); service.run("hub", done); });
  worker.addHook("onRequest", (_req, _reply, done) => { note("worker-route", "entered"); service.run("remote-solver", done); });
  hub.addHook("onError", async (_req, _reply, error) => { note("hub-route", "failed", undefined, error); });
  worker.addHook("onError", async (_req, _reply, error) => { note("worker-route", "failed", undefined, error); });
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
    await service.run("hub", () => registerSyncRoutes(hub));
    await service.run("remote-solver", () => registerSyncRoutes(worker));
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
      const snapshot = async () => {
        const state: Record<string, unknown> = {};
        for (const table of ["sim_jobs", "result_attempts", "results", "solver_evidence_artifacts", "progressive_worker_reports",
          "progressive_remote_reports", "progressive_remote_dispatches", "progressive_remote_progress_receipts",
          "progressive_worker_evidence_attempts", "progressive_worker_hub_receipts", "progressive_worker_archive_receipts",
          "progressive_worker_archive_reclaims", "progressive_historical_raw_archives"]) {
          state[table] = await db.execute(sql`SELECT to_jsonb(r) AS row FROM ${sql.identifier(table)} r
            WHERE ${sql.identifier(table === "sim_jobs" ? "id" : "sim_job_id")}=${jobId}::uuid ORDER BY to_jsonb(r)::text`);
        }
        state.promise = await db.execute(sql`SELECT to_jsonb(p) FROM sync_sweep_promises p WHERE id=${fixture.promiseId}::uuid`);
        state.upload = await db.execute(sql`SELECT to_jsonb(u) FROM sync_brokered_evidence_uploads u WHERE id=${upload}::uuid`);
        state.references = await db.execute(sql`SELECT to_jsonb(r) FROM remote_asset_references r WHERE result_attempt_id=${canonical.resultAttemptId}::uuid ORDER BY id`);
        state.solver = await db.execute(sql`SELECT to_jsonb(s) FROM registered_remote_solvers s WHERE id=${solver}::uuid`);
        return state;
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
      // An untouched real local file is deliberately present. A damaged remote
      // processor frame must not succeed by falling back to this file.
      const originalPath = join(volume, "jobs", f.job, source.casePath, "processor0/0.125/U");
      await mkdir(join(originalPath, ".."), { recursive: true });
      await writeFile(originalPath, "local bytes must never substitute for the remote frame\n");
      const originalBytes = await readFile(originalPath);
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
      const expectedFrame = await readFile(join(work, "expected.frame"));
      expect(expectedFrame.subarray(0, 4).toString()).toBe("XFP1");
      const scopeSize = expectedFrame.readUInt32BE(4), receiptSize = expectedFrame.readUInt32BE(8), manifestSize = expectedFrame.readUInt32BE(12);
      const archiveOffset = 24 + scopeSize + receiptSize + manifestSize;
      expect(BigInt(expectedFrame.length - archiveOffset)).toBe(expectedFrame.readBigUInt64BE(16));
      // Observe bytes only; never JSON.parse/re-encode the native manifest.
      expect(expectedFrame.subarray(24 + scopeSize + receiptSize, archiveOffset).toString()).toContain('"mtimeNs":1700000000123456789');
      expect(expectedFrame.subarray(24 + scopeSize, 24 + scopeSize + receiptSize).toString()).toContain('"proofObject"');

      let ordinaryReads = 0, replayCalls = 0, restored = 0, processorReads = 0;
      vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
        const url = String(input);
        if (url === hubOrigin + "/api/sync/v1/evidence-uploads/" + f.upload + "/download") {
          expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(processorFixtureToken);
          ordinaryReads++;
          note("ordinary-download", "passed", 200);
          return new Response(ordinaryBytes, { headers: { "content-type": "application/zstd",
            "content-length": String(ordinaryBytes.length), "x-content-sha256": ordinary.remote.storedSha256,
            "x-gcs-generation": ordinary.remote.generation } });
        }
        if (url.endsWith("/processor-working-files/read")) { processorReads++; note("processor-fetch", "entered"); }
        if (url.startsWith(hubOrigin + "/api/sync/v1/progressive-executions/")) return hubRequest(input, init);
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
      await expect(run({ tamper: true })).rejects.toThrow(/^Processor working-file probe refused or did not complete$/);
      expect(replayCalls).toBe(3); // no post-transfer preview after rejected native bytes
      expect(nativeVerify).toHaveBeenCalledTimes(2);
      expect(nativeProofs).toEqual([expected]);
      expect(await f.snapshot()).toEqual(before);
      await expect(run({ afterNative: async () => {
        await writeFile(stoppedMarker, JSON.stringify({ job_id: f.job, state: "running", process_count: 1 }));
      } })).rejects.toThrow(/^Processor working-file probe refused or did not complete$/);
      expect(replayCalls).toBe(5); // the second real preview observes the changed source
      expect(nativeVerify).toHaveBeenCalledTimes(3);
      expect(nativeProofs).toEqual([expected, expected]);
      await writeFile(stoppedMarker, markerBytes);
      await expect(run({ pins: { ...request, proofGeneration: "18446744073709551614" } })).rejects.toThrow(
        /^Processor working-file probe refused or did not complete$/);
      expect(await run()).toEqual(expected); // refusal releases every cold-transfer slot
      expect(nativeVerify).toHaveBeenCalledTimes(4);
      expect(nativeProofs).toEqual([expected, expected, expected]);
      expect(processorReads).toBe(5);
      expect(JSON.parse(await readFile(join(work, "provider-reads.json"), "utf8"))).toHaveLength(16);
      expect(await f.snapshot()).toEqual(before);
      expect(await readFile(originalPath)).toEqual(originalBytes);
      const [classification] = await f.db.execute(sql`SELECT status,valid_for_polar FROM result_attempts WHERE id=${f.attempt}::uuid`);
      expect(classification).toMatchObject({ status: "failed", valid_for_polar: false });
      expect((await readdir(join(volume, "jobs", f.job))).sort()).toEqual(["cases", "status.json"]);
    }));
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
}, 240_000);
