import { createServer, type ServerResponse } from "node:http";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import Fastify from "fastify";
import { sql } from "drizzle-orm";
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { createClient, type DB } from "@aerodb/db";
import { PROCESSOR_SOURCE_DEADLINE_MS } from "../src/processor-working-file-source";
import { env } from "../src/env";
import {
  processorControlToken, processorFixtureToken, processorFrame, withProcessorSourceFixture,
} from "./processor-working-file-fixture";

// Keep the real authentication, admission and SQL on the fixture transaction.
// This is the same integration boundary used by sync-remote-validation.
const connection = vi.hoisted(() => ({ db: null as DB | null }));
vi.mock("../src/db", async original => {
  const actual = await original<typeof import("../src/db")>();
  const scoped = (fallback: DB) => new Proxy(fallback, {
    get(target, key) {
      const db = connection.db ?? target;
      const value = Reflect.get(db, key, db);
      return typeof value === "function" ? value.bind(db) : value;
    },
  });
  return { ...actual, db: scoped(actual.db), syncDb: scoped(actual.syncDb) };
});
const client = createClient({ max: 1 });
afterAll(async () => {
  await client.sql.end();
  const { closeDatabasePools } = await import("../src/db");
  await closeDatabasePools();
});
afterEach(() => { connection.db = null; vi.unstubAllEnvs(); vi.restoreAllMocks(); });

it.each(["hub", "remote-solver"] as const)(
  "streams only an exact stopped processor source through the real %s registered API",
  async role => {
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", role);
    const frame = processorFrame();
    let mode = "normal", hits = 0;
    let expectedBody: unknown, expectedJob = "", expectedPins: Record<string, string> = {};
    let held: ServerResponse | undefined;
    let announceHold: (() => void) | undefined, announceClose: (() => void) | undefined;
    const peerErrors: unknown[] = [];
    const peer = createServer(async (req, res) => {
      try {
        hits++;
        expect(req.method).toBe("POST");
        expect(req.headers["accept-encoding"]).toBe("identity");
        expect(req.headers.accept).toBe("application/octet-stream");
        expect(req.url).toBe(role === "hub" ? "/internal/processor-working-files/source" :
          `/api/sync/v1/progressive-executions/${expectedJob}/processor-working-files/read`);
        if (role === "hub") {
          expect(req.headers.authorization).toBe("Bearer " + processorControlToken);
          expect(req.headers["x-xfoilfoam-solver-token"]).toBeUndefined();
        } else {
          for (const [key, value] of Object.entries(expectedPins)) expect(req.headers[key]).toBe(value);
          expect(req.headers.authorization).toBeUndefined();
        }
        const parts: Buffer[] = [];
        for await (const chunk of req) parts.push(Buffer.from(chunk));
        expect(JSON.parse(Buffer.concat(parts).toString())).toEqual(expectedBody);
        if (mode === "provider-error" || mode === "case-mismatch") { res.writeHead(403).end("provider-secret-location"); return; }
        if (mode === "busy") { res.writeHead(503).end("provider-secret-location"); return; }
        if (mode === "redirect") { res.writeHead(307, { location: "/never-follow" }).end(); return; }
        const bytes = Buffer.from(frame);
        if (mode === "magic") bytes[0] = 0;
        if (mode === "high-bit-magic") for (let i = 0; i < 4; i++) bytes[i] = bytes[i]! | 0x80;
        if (mode === "scope-cap") bytes.writeUInt32BE(64 * 1024 + 1, 4);
        if (mode === "receipt-cap") bytes.writeUInt32BE(128 * 1024 + 1, 8);
        if (mode === "manifest-cap") bytes.writeUInt32BE(64 * 1024 ** 2 + 1, 12);
        if (mode === "archive-cap") bytes.writeBigUInt64BE(1n << 63n, 16);
        if (mode === "zero-scope") bytes.writeUInt32BE(0, 4);
        if (mode === "length") bytes.writeBigUInt64BE(1n, 16);
        const headers: Record<string, string | number> = {
          "content-type": mode === "type" ? "application/json" : "application/octet-stream",
          "cache-control": mode === "cache" ? "public" : "private, no-store",
        };
        if (mode !== "missing-length") headers["content-length"] = bytes.length + (mode === "extra" ? 1 : 0);
        if (mode === "compression") headers["content-encoding"] = "gzip";
        res.writeHead(mode === "partial" ? 206 : mode === "created" ? 201 : 200, headers);
        // Split the 24-byte prefix across real socket chunks.
        res.write(bytes.subarray(0, 7));
        res.write(bytes.subarray(7, 24));
        if (mode === "hold") {
          held = res;
          res.once("close", () => announceClose?.());
          announceHold?.();
          return;
        }
        if (mode === "short") { res.end(bytes.subarray(24, bytes.length - 1)); return; }
        res.end(mode === "extra" ? Buffer.concat([bytes.subarray(24), Buffer.from([1])]) : bytes.subarray(24));
      } catch (error) {
        peerErrors.push(error);
        res.destroy();
      }
    });
    peer.listen(0, "127.0.0.1");
    await once(peer, "listening");
    const address = peer.address();
    if (!address || typeof address === "string") throw Error("No processor peer address");
    const peerOrigin = `http://127.0.0.1:${address.port}`;
    const savedEngine = env.engineUrl, savedToken = env.engineControlPlaneToken;
    env.engineUrl = peerOrigin;
    env.engineControlPlaneToken = processorControlToken;
    try {
      await withProcessorSourceFixture(client, role, peerOrigin + "/api/sync/v1", async f => {
        connection.db = f.db;
        expectedBody = f.body;
        expectedJob = f.job;
        expectedPins = f.headers;
        const app = Fastify({ logger: false });
        const { registerSyncRoutes } = await import("../src/sync-routes");
        await registerSyncRoutes(app);
        const origin = await app.listen({ host: "127.0.0.1", port: 0 });
        const path = role === "hub" ? `/api/sync/v1/progressive-executions/${f.job}/processor-working-files/read` :
          "/internal/processor-working-files/source";
        const auth = role === "hub" ? f.headers : { authorization: "Bearer " + processorControlToken };
        const post = (body: unknown = f.body, headers: Record<string, string> = auth, suffix = "", signal?: AbortSignal) =>
          fetch(origin + path + suffix, { method: "POST", headers: { "content-type": "application/json", ...headers },
            body: JSON.stringify(body), signal: signal ?? AbortSignal.timeout(10_000) });
        const complete = async () => {
          const response = await post();
          expect(response.status).toBe(200);
          expect(response.headers.get("content-type")).toBe("application/octet-stream");
          expect(response.headers.get("content-length")).toBe(String(frame.length));
          expect(response.headers.get("content-encoding")).toBeNull();
          expect(response.headers.get("cache-control")).toBe("private, no-store");
          expect([...response.headers.keys()].some(k => /gcs|bucket|object-key|solver-token|authorization/.test(k))).toBe(false);
          expect(Buffer.from(await response.arrayBuffer())).toEqual(frame);
        };
        const rollback = new Error("Rollback processor source rejection case");
        async function changed(change: (db: DB) => Promise<unknown>, check: () => Promise<void>) {
          try {
            await f.db.transaction(async transaction => {
              connection.db = transaction as unknown as DB;
              await change(connection.db);
              await check();
              throw rollback;
            });
          } catch (error) { if (error !== rollback) throw error; }
          finally { connection.db = f.db; }
        }
        try {
          const before = await f.snapshot();
          const noPeer = async (operation: () => Promise<Response>, status: number) => {
            const previous = hits;
            const response = await operation();
            expect(response.status, await response.clone().text()).toBe(status);
            expect(hits).toBe(previous);
          };
          await noPeer(() => post(f.body, {}), 401);
          await noPeer(() => post(f.body, role === "hub" ? { ...auth, "x-xfoilfoam-solver-token": "wrong-owner" } :
            { authorization: "Bearer wrong-engine" }), 401);
          vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", role === "hub" ? "remote-solver" : "hub");
          await noPeer(() => post(), 403);
          vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", role);
          await noPeer(() => post({ ...f.body, ignored: true }), 400);
          await noPeer(() => post({ ...f.body, source: { ...f.body.source, ignored: true } }), 400);
          await noPeer(() => post({ ...f.body, proofGeneration: undefined }), 400);
          for (const generation of [1, "0", "01", "-1", "18446744073709551616", "not-a-generation"]) {
            await noPeer(() => post({ ...f.body, generation }), 400);
            await noPeer(() => post({ ...f.body, proofGeneration: generation }), 400);
          }
          await noPeer(() => post(f.body, auth, "?fallback=1"), 400);
          for (const field of ["instanceId", "solverId", "engineJobId"] as const)
            await noPeer(() => post({ ...f.body, source: { ...f.body.source, [field]: "AAAAAAAA-AAAA-4AAA-AAAA-AAAAAAAAAAAA" } }), 400);
          for (const casePath of ["cases/../transient_a0", "cases/x/transient_a00", "cases/x/transient_a-1", "cases/x/transient_a0/0/U"]) {
            await noPeer(() => post({ ...f.body, source: { ...f.body.source, casePath } }), 400);
          }
          for (const field of ["instanceId", "solverId", "engineJobId"] as const) {
            await noPeer(() => post({ ...f.body, source: { ...f.body.source, [field]: randomUUID() } }),
              role === "hub" && field === "engineJobId" ? 400 : 409);
          }
          await noPeer(() => post({ ...f.body, source: { ...f.body.source, casePath: "cases/foreign/transient_a0" } }), 409);
          if (role === "hub") {
            for (const field of ["x-xfoilfoam-processor-assignment-sha256", "x-xfoilfoam-processor-promise-id", "x-xfoilfoam-processor-ordinary-upload-id",
              "x-xfoilfoam-processor-ordinary-generation", "x-xfoilfoam-processor-ordinary-manifest-sha256"]) {
              const missing = { ...auth }; delete missing[field];
              await noPeer(() => post(f.body, missing), 400);
              await noPeer(() => post(f.body, { ...auth, [field]: field.endsWith("sha256") ? "a".repeat(64) : field.endsWith("generation") ? "1" : randomUUID() }), 409);
            }
            await changed(db => db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${f.solver}::uuid`),
              () => noPeer(() => post(), 401));
            await changed(db => db.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${randomUUID()} WHERE id=${f.promise}::uuid`),
              () => noPeer(() => post(), 409));
          } else {
            for (const field of ["planSha256", "readbackSha256", "scientificSha256"])
              await noPeer(() => post({ ...f.body, source: { ...f.body.source, [field]: "a".repeat(64) } }), 409);
            await changed(db => db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report-'closedWorkingFileRead' WHERE id=${f.job}::uuid`),
              () => noPeer(() => post(), 409));
            await changed(db => db.execute(sql`UPDATE sync_api_settings SET upstream_base_url='https://foreign.invalid/api/sync/v1' WHERE id=1`),
              () => noPeer(() => post(), 409));
          }
          await changed(db => db.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${f.promise}::uuid`),
            () => noPeer(() => post(), 409));
          await changed(db => db.execute(sql`UPDATE sim_jobs SET status='running' WHERE id=${f.job}::uuid`),
            () => noPeer(() => post(), 409));
          await changed(db => db.execute(sql`UPDATE sync_sweep_promises SET registered_solver_id=NULL WHERE id=${f.promise}::uuid`),
            () => noPeer(() => post(), 409));
          await changed(db => db.execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,
              ingest_lease_expires_at=clock_timestamp()+interval '1 minute' WHERE id=${f.job}::uuid`),
            () => noPeer(() => post(), 409));
          if (role === "hub") {
            await changed(db => db.execute(sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${f.job}::uuid`),
              () => noPeer(() => post(), 409));
            await changed(db => db.execute(sql`INSERT INTO sync_import_conflicts
              (data_type,natural_key,source_instance_id,incoming_payload,artifact_manifest)
              VALUES('polars',${f.job},${f.body.source.instanceId},'{}'::jsonb,
                jsonb_build_object('promiseId',${f.promise}::text))`),
              () => noPeer(() => post(), 409));
            await changed(async db => {
              await db.execute(sql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour'
                WHERE id=${f.promise}::uuid`);
              await db.execute(sql`UPDATE sync_sweep_promise_points SET status='active' WHERE promise_id=${f.promise}::uuid`);
              await db.execute(sql`INSERT INTO sync_brokered_evidence_uploads
                SELECT (jsonb_populate_record(NULL::sync_brokered_evidence_uploads,to_jsonb(u)||jsonb_build_object(
                  'id',${randomUUID()}::uuid,'idempotency_key',${randomUUID()}::uuid,
                  'remote_result_attempt_id',${randomUUID()}::uuid,'state','requested',
                  'canonical_result_id',NULL,'canonical_result_attempt_id',NULL,'canonical_artifact_id',NULL,'bound_at',NULL))).*
                FROM sync_brokered_evidence_uploads u WHERE u.id=${f.upload}::uuid`);
              await db.execute(sql`UPDATE sync_sweep_promises SET status='expired',"expiresAt"='2026-01-01'::timestamptz WHERE id=${f.promise}::uuid`);
              await db.execute(sql`UPDATE sync_sweep_promise_points SET status='expired' WHERE promise_id=${f.promise}::uuid`);
            }, () => noPeer(() => post(), 409));
          } else {
            await changed(db => db.execute(sql`INSERT INTO progressive_worker_evidence_delivery_claims
              (sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
              SELECT sim_job_id,sequence,result_attempt_id,point_content_signature,${randomUUID()}::uuid,clock_timestamp()+interval '1 minute'
              FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.job}::uuid AND result_attempt_id=${f.attempt}::uuid`),
              () => noPeer(() => post(), 409));
            await changed(db => db.execute(sql`INSERT INTO progressive_worker_delivery_failures
              (sim_job_id,sequence,result_attempt_id,point_content_signature,state,attempt_count,last_error)
              SELECT sim_job_id,sequence,result_attempt_id,point_content_signature,'conflict',1,'isolated source conflict'
              FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.job}::uuid AND result_attempt_id=${f.attempt}::uuid`),
              () => noPeer(() => post(), 409));
          }
          if (role === "remote-solver") await changed(
            db => db.execute(sql`UPDATE sim_jobs SET "ingestedAt"=NULL WHERE id=${f.job}::uuid`), complete);
          for (const status of ["cancelled", "expired", "fulfilled"]) await changed(
            db => db.execute(sql`UPDATE sync_sweep_promises SET status=${status} WHERE id=${f.promise}::uuid`), complete);
          await complete();
          // The native peer binds the exact suffix, independently of the
          // owning ordinary case name. Node forwards the same strict source.
          mode = "case-mismatch";
          const wrongSuffix = { ...f.body, source: { ...f.body.source,
            casePath: f.body.source.casePath.replace(/transient_a0$/, "transient_a1") } };
          expectedBody = wrongSuffix;
          const suffixHits = hits;
          expect((await post(wrongSuffix)).status).toBe(409);
          expect(hits).toBe(suffixHits + 1);
          expectedBody = f.body;
          mode = "normal";
          // Failed and rejected CFD evidence is retained and stays rejected.
          const [attempt] = await f.db.execute(sql`SELECT status,valid_for_polar FROM result_attempts WHERE id=${f.attempt}::uuid`);
          expect(attempt).toMatchObject({ status: "failed", valid_for_polar: false });
          for (const fault of ["magic", "high-bit-magic", "scope-cap", "receipt-cap", "manifest-cap", "archive-cap", "zero-scope",
            "length", "extra", "type", "cache", "missing-length", "compression", "partial", "created", "provider-error", "redirect", "busy"]) {
            mode = fault;
            const previous = hits;
            const response = await post();
            expect(response.status, fault).toBe(fault === "busy" ? 503 : 409);
            expect(await response.text()).not.toContain("provider-secret-location");
            expect(hits, fault).toBe(previous + 1);
          }
          mode = "short";
          // A truncated peer can supply a header, but never a complete body.
          const truncated = await post();
          if (truncated.status === 200) await expect(truncated.arrayBuffer()).rejects.toThrow();
          else expect(truncated.status).toBe(409);
          mode = "normal";
          await complete();

          async function hold() {
            mode = "hold";
            held = undefined;
            const ready = new Promise<void>(resolve => { announceHold = resolve; });
            const closed = new Promise<void>(resolve => { announceClose = resolve; });
            const controller = new AbortController();
            const response = post(f.body, auth, "", controller.signal);
            await Promise.race([ready, response.then(async r => {
              if (r.status !== 200) throw Error("Processor hold refused: " + await r.text());
            })]);
            return { response, closed, controller };
          }
          // Admission is held for the complete cold stream, then released on a
          // real client disconnect, which must also close the upstream socket.
          const active = await hold();
          const busyResponse = await post();
          expect(busyResponse.status).toBe(503);
          expect(busyResponse.headers.get("retry-after")).toBe("1");
          expect(await busyResponse.json()).toMatchObject({ code: "sync_capacity_busy", retryAfterMs: 1000 });
          const abandoned = await active.response;
          const cancelled = abandoned.arrayBuffer();
          active.controller.abort();
          await expect(cancelled).rejects.toThrow();
          await active.closed;
          mode = "normal";
          await complete();

          // A changed owner after headers were sent must truncate the body;
          // the final frame chunk is withheld until the fresh check succeeds.
          await changed(async () => {}, async () => {
            const drift = await hold();
            const response = await drift.response;
            const reader = response.body!.getReader();
            const first = await reader.read();
            expect(first.done).toBe(false);
            let received = first.value!.length;
            await connection.db!.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${f.promise}::uuid`);
            held!.end(frame.subarray(24));
            await expect((async () => {
              for (;;) {
                const next = await reader.read();
                if (next.done) return;
                received += next.value.length;
              }
            })()).rejects.toThrow();
            expect(received).toBeLessThan(frame.length);
            await drift.closed;
          });
          mode = "normal";
          await complete();

          // Fire the real registered deadline callback without waiting twenty
          // minutes or changing the product deadline/caps for the fixture.
          let fireDeadline: (() => void) | undefined;
          const realTimeout = globalThis.setTimeout;
          const timer = vi.spyOn(globalThis, "setTimeout").mockImplementation((callback, ms, ...args) => {
            if (ms === PROCESSOR_SOURCE_DEADLINE_MS && typeof callback === "function") fireDeadline = () => callback(...args);
            return realTimeout(callback, ms, ...args);
          });
          const timed = await hold();
          timer.mockRestore();
          expect(fireDeadline).toBeTypeOf("function");
          const timedRead = timed.response.then(async response => {
            if (response.status === 200) await expect(response.arrayBuffer()).rejects.toThrow();
            else expect(response.status).toBe(409);
          });
          fireDeadline!();
          await timedRead;
          await timed.closed;
          mode = "normal";
          await complete();
          expect(await f.snapshot()).toEqual(before);
          expect(peerErrors).toEqual([]);
        } finally { held?.destroy(); await app.close(); }
      });
    } finally {
      env.engineUrl = savedEngine;
      env.engineControlPlaneToken = savedToken;
      peer.closeAllConnections();
      await new Promise<void>(resolve => peer.close(() => resolve()));
    }
  }, 90_000,
);
