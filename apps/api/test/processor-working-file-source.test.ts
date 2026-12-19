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
// Failure ceilings, not synchronization delays. A broken close must fail at
// the existing request deadline instead of waiting for an HTTP idle timeout.
async function transferStep<T>(name: string, operation: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([operation, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(Error(`Processor source ${name} did not finish`)), 10_000);
    })]);
  } finally { clearTimeout(timer); }
}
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
    type HeldPeer = { response: ServerResponse; closed: Promise<void>; socketClosed: Promise<void> };
    let announceHold: ((peer: HeldPeer) => void) | undefined;
    const peerErrors: unknown[] = [];
    let releaseDownload!: () => void, sawDownload!: () => void;
    const downloading = new Promise<void>(r => { sawDownload = r; });
    const resumeDownload = new Promise<void>(r => { releaseDownload = r; });
    const peer = createServer(async (req, res) => {
      const requestMode = mode;
      const heldReady = announceHold;
      if (requestMode === "hold") announceHold = undefined;
      try {
        if (role === "hub" && req.url === "/internal/evidence-uploads/download") {
          expect(req.method).toBe("POST");
          expect(req.headers.authorization).toBe("Bearer " + processorControlToken);
          expect(req.headers["x-xfoilfoam-solver-token"]).toBeUndefined();
          req.resume();
          sawDownload();
          await resumeDownload;
          res.writeHead(200, {
            "content-type": "application/zstd", "content-length": 512,
            "x-content-sha256": "1".repeat(64), "x-gcs-generation": "18446744073709551614",
          });
          res.end(Buffer.alloc(512));
          return;
        }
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
        if (requestMode === "provider-error" || requestMode === "case-mismatch") { res.writeHead(403).end("provider-secret-location"); return; }
        if (requestMode === "busy") { res.writeHead(503).end("provider-secret-location"); return; }
        if (requestMode === "redirect") { res.writeHead(307, { location: "/never-follow" }).end(); return; }
        const bytes = Buffer.from(frame);
        if (requestMode === "magic") bytes[0] = 0;
        if (requestMode === "high-bit-magic") for (let i = 0; i < 4; i++) bytes[i] = bytes[i]! | 0x80;
        if (requestMode === "scope-cap") bytes.writeUInt32BE(64 * 1024 + 1, 4);
        if (requestMode === "receipt-cap") bytes.writeUInt32BE(128 * 1024 + 1, 8);
        if (requestMode === "manifest-cap") bytes.writeUInt32BE(64 * 1024 ** 2 + 1, 12);
        if (requestMode === "archive-cap") bytes.writeBigUInt64BE(1n << 63n, 16);
        if (requestMode === "zero-scope") bytes.writeUInt32BE(0, 4);
        if (requestMode === "length") bytes.writeBigUInt64BE(1n, 16);
        const headers: Record<string, string | number> = {
          "content-type": requestMode === "type" ? "application/json" : "application/octet-stream",
          "cache-control": requestMode === "cache" ? "public" : "private, no-store",
        };
        if (requestMode !== "missing-length") headers["content-length"] = bytes.length + (requestMode === "extra" ? 1 : 0);
        if (requestMode === "compression") headers["content-encoding"] = "gzip";
        // An under-length keep-alive response has no EOF: the receiver waits
        // for its missing byte. This fault must really close the connection.
        if (requestMode === "short") headers.connection = "close";
        res.writeHead(requestMode === "partial" ? 206 : requestMode === "created" ? 201 : 200, headers);
        // Write the prefix in two parts; real socket reads may coalesce them.
        res.write(bytes.subarray(0, 7));
        res.write(bytes.subarray(7, 24));
        if (requestMode === "hold") {
          const closed = new Promise<void>(resolve => res.once("close", resolve));
          const socketClosed = new Promise<void>(resolve => req.socket.once("close", () => resolve()));
          expect(heldReady).toBeTypeOf("function");
          heldReady!({ response: res, closed, socketClosed });
          return;
        }
        if (requestMode === "short") { res.end(bytes.subarray(24, bytes.length - 1)); return; }
        res.end(requestMode === "extra" ? Buffer.concat([bytes.subarray(24), Buffer.from([1])]) : bytes.subarray(24));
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
        const app = Fastify({ logger: false, forceCloseConnections: true });
        const shutdown = new AbortController();
        const { registerSyncRoutes } = await import("../src/sync-routes");
        await registerSyncRoutes(app);
        let releaseBodies!: () => void, bothBodies!: () => void, heldBodies = 0;
        const bodies = new Promise<void>(r => { bothBodies = r; });
        const resumeBodies = new Promise<void>(r => { releaseBodies = r; });
        app.addHook("preParsing", async (req, _reply, body) => {
          if (req.headers["x-fixture-transfer"] === "yes") {
            if (++heldBodies === 2) bothBodies();
            await resumeBodies;
          }
          return body;
        });
        const origin = await app.listen({ host: "127.0.0.1", port: 0 });
        const path = role === "hub" ? `/api/sync/v1/progressive-executions/${f.job}/processor-working-files/read` :
          "/internal/processor-working-files/source";
        const auth = role === "hub" ? f.headers : { authorization: "Bearer " + processorControlToken };
        const post = (body: unknown = f.body, headers: Record<string, string> = auth, suffix = "", signal?: AbortSignal) =>
          fetch(origin + path + suffix, { method: "POST", headers: { "content-type": "application/json", ...headers },
            body: JSON.stringify(body), signal: AbortSignal.any([
              shutdown.signal, signal ?? AbortSignal.timeout(10_000),
            ]) });
        const complete = async () => {
          const previous = hits;
          const response = await post();
          expect(response.status).toBe(200);
          expect(response.headers.get("content-type")).toBe("application/octet-stream");
          expect(response.headers.get("content-length")).toBe(String(frame.length));
          expect(response.headers.get("content-encoding")).toBeNull();
          expect(response.headers.get("cache-control")).toBe("private, no-store");
          expect([...response.headers.keys()].some(k => /gcs|bucket|object-key|solver-token|authorization/.test(k))).toBe(false);
          expect(Buffer.from(await response.arrayBuffer())).toEqual(frame);
          expect(hits).toBe(previous + 1);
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
          if (role === "hub") {
            // The archive passes the real owner/SQL checks, then waits for
            // engine headers. Both transfer slots must still be usable.
            const sync = origin + "/api/sync/v1/";
            const headers = { "x-xfoilfoam-solver-token": processorFixtureToken };
            const download = () => fetch(sync + "evidence-uploads/" + f.upload + "/download",
              { headers, signal: shutdown.signal });
            const assignment = () => fetch(sync + "progressive-executions?limit=0",
              { headers, signal: shutdown.signal });
            const first = await assignment();
            expect([400, 403]).toContain(first.status);
            await first.text();
            const archive = download();
            const transfers: Promise<Response>[] = [];
            try {
              await transferStep("bound archive reached engine", downloading);
              const duplicate = await download();
              expect(duplicate.status).toBe(503);
              expect(await duplicate.json()).toMatchObject({ code: "sync_capacity_busy" });
              for (let i = 0; i < 2; i++) transfers.push(fetch(sync + "evidence-uploads", {
                method: "POST", headers: { ...headers, "x-fixture-transfer": "yes", "content-type": "application/json" },
                body: "{}", signal: shutdown.signal,
              }));
              await transferStep("both ordinary transfers admitted", Promise.race([
                bodies, ...transfers.map(t => t.then(r => { throw Error("premature transfer response " + r.status); })),
              ]));
              const concurrent = await assignment();
              expect(concurrent.status).toBe(first.status);
              await concurrent.text();
            } finally {
              releaseBodies();
              releaseDownload();
              await Promise.allSettled(transfers.map(async t => (await t).text()));
              await archive.catch(() => undefined);
            }
            const downloaded = await archive;
            expect(downloaded.status).toBe(200);
            expect((await downloaded.arrayBuffer()).byteLength).toBe(512);
            const next = await download();
            expect(next.status).toBe(200);
            await next.arrayBuffer();
          }
          const noPeer = async (operation: () => Promise<Response>, status: number) => {
            const previous = hits;
            const response = await operation();
            expect(response.status, await response.text()).toBe(status);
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
          const suffixResponse = await post(wrongSuffix);
          expect(suffixResponse.status, await suffixResponse.text()).toBe(409);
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
          const shortHits = hits;
          const shortDeadline = AbortSignal.timeout(10_000);
          const truncated = await post(f.body, auth, "", shortDeadline);
          if (truncated.status === 200) await expect(truncated.arrayBuffer()).rejects.toThrow();
          else expect(truncated.status, await truncated.text()).toBe(409);
          expect(shortDeadline.aborted, "truncation must fail on real EOF, not the client deadline").toBe(false);
          expect(hits).toBe(shortHits + 1);
          mode = "normal";
          await complete();

          async function hold() {
            mode = "hold";
            const ready = new Promise<HeldPeer>(resolve => { announceHold = resolve; });
            const controller = new AbortController();
            const deadline = AbortSignal.timeout(10_000);
            const previous = hits;
            const response = await post(f.body, auth, "", AbortSignal.any([controller.signal, deadline]));
            expect(response.status).toBe(200);
            const upstream = await transferStep("held peer readiness", ready);
            const reader = response.body!.getReader();
            // Read the exact prefix at the client before changing ownership,
            // aborting or firing the source deadline. Peer writes alone do
            // not prove that the registered route began a real transfer.
            const prefix = await transferStep("held client prefix", (async () => {
              const chunks: Buffer[] = [];
              let size = 0;
              while (size < 24) {
                const next = await reader.read();
                if (next.done) throw Error("Processor hold ended before its prefix");
                chunks.push(Buffer.from(next.value));
                size += next.value.length;
              }
              return Buffer.concat(chunks);
            })());
            expect(prefix).toEqual(frame.subarray(0, 24));
            expect(hits).toBe(previous + 1);
            expect(upstream.response.writableFinished).toBe(false);
            return { ...upstream, controller, deadline, reader };
          }
          async function disconnected(transfer: Awaited<ReturnType<typeof hold>>, name: string) {
            await transferStep(`${name} peer response close`, transfer.closed);
            await transferStep(`${name} peer socket close`, transfer.socketClosed);
            expect(transfer.response.destroyed).toBe(true);
            expect(transfer.response.writableFinished).toBe(false);
            expect(transfer.deadline.aborted, `${name} must close before the client deadline`).toBe(false);
          }
          // Admission is held for the complete cold stream, then released on a
          // real client disconnect, which must also close the upstream socket.
          const active = await hold();
          const busyResponse = await post();
          expect(busyResponse.status).toBe(503);
          expect(busyResponse.headers.get("retry-after")).toBe("1");
          expect(await busyResponse.json()).toMatchObject({ code: "sync_capacity_busy", retryAfterMs: 1000 });
          const cancelled = expect(active.reader.read()).rejects.toThrow();
          active.controller.abort();
          await transferStep("abandoned client read", cancelled);
          await disconnected(active, "abandoned");
          active.reader.releaseLock();
          mode = "normal";
          await complete();

          // A changed owner after headers were sent must truncate the body;
          // the final frame chunk is withheld until the fresh check succeeds.
          await changed(async () => {}, async () => {
            const drift = await hold();
            let received = 24;
            await connection.db!.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${f.promise}::uuid`);
            const rejected = expect((async () => {
              for (;;) {
                const next = await drift.reader.read();
                if (next.done) return;
                received += next.value.length;
              }
            })()).rejects.toThrow();
            drift.response.end(frame.subarray(24));
            await transferStep("changed owner client read", rejected);
            expect(drift.deadline.aborted, "ownership drift must fail before the client deadline").toBe(false);
            expect(received).toBeLessThan(frame.length);
            await transferStep("changed owner peer response close", drift.closed);
            drift.reader.releaseLock();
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
          let timed: Awaited<ReturnType<typeof hold>>;
          try { timed = await hold(); }
          finally { timer.mockRestore(); }
          expect(fireDeadline).toBeTypeOf("function");
          const timedRead = expect(timed.reader.read()).rejects.toThrow();
          fireDeadline!();
          await transferStep("deadline client read", timedRead);
          await disconnected(timed, "deadline");
          timed.reader.releaseLock();
          mode = "normal";
          await complete();
          expect(await f.snapshot()).toEqual(before);
          expect(peerErrors).toEqual([]);
        } finally {
          // Assertions above observe natural closes. Teardown now aborts any
          // remaining clients and forcibly closes test-owned sockets.
          shutdown.abort();
          peer.closeAllConnections();
          await transferStep("registered API shutdown", app.close());
        }
      });
    } finally {
      env.engineUrl = savedEngine;
      env.engineControlPlaneToken = savedToken;
      const closed = new Promise<void>((resolve, reject) => peer.close(error => error ? reject(error) : resolve()));
      peer.closeAllConnections();
      await transferStep("peer shutdown", closed);
    }
  }, 90_000,
);
