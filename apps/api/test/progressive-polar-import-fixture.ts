import { createHash, randomUUID } from "node:crypto";
import Fastify, { type FastifyError } from "fastify";
import multipart from "@fastify/multipart";
import { eq, is, sql } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import { expect, vi } from "vitest";
import {
  analysisContentHash,
  type ProgressiveRemoteReport,
  progressiveRemotePointProjection,
  resolveProgressiveRemoteEvidence,
  resultAttempts,
  results,
  type DB,
  type Sql,
  type ProgressiveRemoteEvidenceDelivery,
} from "@aerodb/db";
import { registerSyncRoutes, type importPolarPush } from "../src/sync-routes";
import { verifyProgressivePolarArchiveImport } from "./progressive-polar-archive-fixture";
import { measureHistoryPush, withOffloadedReplay } from "./progressive-force-history-fixture";
import { assembleSim } from "../src/services/sim";
import { verifyAdoptedEvidenceAccess } from "./progressive-adopted-evidence-fixture";
import { readProgressiveRemoteRetention } from "../../../packages/db/src/progressive-remote-retention";
import { resolveStoredProgressiveReport } from "@aerodb/db/progressive-report-reader";
import { verifyProgressiveLateStopStorage } from "./progressive-late-stop-storage-fixture";

const isolated = vi.hoisted(() => ({
  connection: null as DB | null,
  advisorySql: null as Sql | null,
}));

const transactionLimits = sql`SELECT current_setting('statement_timeout') AS statement_timeout,
  current_setting('lock_timeout') AS lock_timeout`;

// The service normally commits a top-level transaction. Inside a rollback fixture
// a successful savepoint leaves SET LOCAL in force for the next request.
function isolatedApiTransaction(db: DB): DB["transaction"] {
  return (run, options) => db.transaction(async (tx) => {
    const [prior] = await tx.execute(transactionLimits);
    const result = await run(tx);
    // On error postgres.js rolls back the savepoint, including both settings.
    await tx.execute(sql`SELECT
      set_config('statement_timeout', ${String(prior.statement_timeout)}, true),
      set_config('lock_timeout', ${String(prior.lock_timeout)}, true)`);
    return result;
  }, options);
}

vi.mock("../src/db", () => {
  const connection = new Proxy(
    {},
    {
      get(_target, property) {
        if (!isolated.connection)
          throw new Error("Isolated API database is not assigned");
        if (property === "transaction" && is(isolated.connection, PgTransaction))
          return isolatedApiTransaction(isolated.connection);
        const value = Reflect.get(isolated.connection, property);
        return typeof value === "function"
          ? value.bind(isolated.connection)
          : value;
      },
    },
  );
  return {
    db: connection,
    syncDb: connection,
    advisoryLockSql: {
      reserve: () => {
        if (!isolated.advisorySql)
          throw new Error("Isolated advisory database is not assigned");
        return isolated.advisorySql.reserve();
      },
    },
  };
});

export async function withProgressiveSyncApi<T>(db: DB, run: (
  app: ReturnType<typeof Fastify>,
  setConnection: (connection: DB) => void,
) => Promise<T>) {
  if (isolated.connection) throw new Error("Isolated API fixture is already active");
  isolated.connection = db;
  const app = Fastify({ logger: false });
  app.setErrorHandler<FastifyError>((error, _request, reply) => {
    reply.code(error.statusCode ?? 500).send({ code: error.code, error: error.message });
  });
  try {
    await app.register(multipart);
    await registerSyncRoutes(app);
    return await run(app, (connection) => { isolated.connection = connection; });
  } finally {
    await app.close();
    isolated.connection = null;
  }
}

export async function verifyProgressivePolarImport(
  db: DB,
  delivery: ProgressiveRemoteEvidenceDelivery,
  advisorySql: Sql,
  historySamples?: number,
) {
  if (isolated.connection)
    throw new Error("Isolated API fixture is already active");
  isolated.connection = db;
  isolated.advisorySql = advisorySql;
  const source = await resolveProgressiveRemoteEvidence(db, delivery);
  if (!source) throw new Error("Missing isolated polar import source");
  const projection = progressiveRemotePointProjection(source);
  const [job] =
    await db.execute(sql`SELECT engine_job_id, campaign_id, airfoil_id, simulation_preset_revision_id
    FROM sim_jobs WHERE id = ${delivery.engineJobId}::uuid`);
  const [campaign] = await db.execute(
    sql`SELECT status FROM sim_campaigns WHERE id = ${job.campaign_id}::uuid`,
  );
  const [existing] =
    await db.execute(sql`SELECT id FROM results WHERE airfoil_id = ${job.airfoil_id}::uuid
    AND simulation_preset_revision_id = ${job.simulation_preset_revision_id}::uuid AND aoa_deg = ${delivery.aoaDeg}`);
  const [solver] = await db.execute(
    sql`SELECT instance_id, auth_token_hash FROM registered_remote_solvers WHERE id = ${delivery.solverId}::uuid`,
  );
  const [promise] = await db.execute(
    sql`SELECT source_instance_id, request_payload FROM sync_sweep_promises WHERE id = ${delivery.promiseId}::uuid`,
  );
  const app = Fastify({ logger: false });
  await app.register(multipart);
  await registerSyncRoutes(app);
  await app.inject({ method: "GET", url: "/api/sync/v1/status" });
  const [settings] = await db.execute(
    sql`SELECT enabled FROM sync_api_settings WHERE id = 1`,
  );
  const [permission] = await db.execute(
    sql`SELECT can_push FROM sync_api_permissions WHERE data_type = 'polars'`,
  );
  const token = `isolated-progressive-http-${randomUUID()}`;
  const push: typeof importPolarPush = async (input) => {
    const response = await app.inject({
      method: "POST",
      url: "/api/sync/v1/polars",
      headers: { "x-xfoilfoam-solver-token": token },
      payload: input,
    });
    const body = response.json();
    if (response.statusCode >= 400) {
      expect(response.statusCode, response.body).toBe(409);
      throw new Error(body.error);
    }
    expect(response.statusCode).toBe(200);
    return body;
  };
  const payload: Parameters<typeof importPolarPush>[0] = {
    promiseId: delivery.promiseId,
    sourceInstanceId: String(solver.instance_id),
    fieldColorScales: [],
    results: [
      {
        ...projection,
        engine: undefined,
        cl: 99,
        converged: true,
        error: null,
        status: "done",
        source: "solved",
        remoteResultId: delivery.remoteResultId,
        remoteResultAttemptId: delivery.remoteResultAttemptId,
        progressiveEvidence: delivery.progressiveEvidence,
        fieldExtents: [],
        evidenceArtifacts: [],
        media: [],
      },
    ],
  };
  let createdResultId: string | null = null;
  try {
    await db.execute(
      sql`UPDATE sync_api_settings SET enabled = true WHERE id = 1`,
    );
    await db.execute(
      sql`UPDATE sync_api_permissions SET can_push = true WHERE data_type = 'polars'`,
    );
    await db.execute(
      sql`UPDATE registered_remote_solvers SET auth_token_hash = ${createHash("sha256").update(token).digest("hex")} WHERE id = ${delivery.solverId}::uuid`,
    );
    await db.execute(sql`UPDATE sync_sweep_promises SET source_instance_id = ${solver.instance_id},
      request_payload = coalesce(request_payload, '{}'::jsonb) || ${JSON.stringify({ solverId: delivery.solverId, executionContract: "progressive-cfd-v1" })}::jsonb
      WHERE id = ${delivery.promiseId}::uuid`);
    if (historySamples) {
      // The worker sends the reference only. The hub resolves the signed arrays.
      const { aoaDeg, engineJobId, engineCaseSlug, remoteResultId, remoteResultAttemptId, progressiveEvidence } = delivery;
      const point: typeof payload.results[number] = { aoaDeg, engineJobId, engineCaseSlug, remoteResultId, remoteResultAttemptId, progressiveEvidence,
        status: "done", source: "solved", stalled: false, unsteady: false, converged: true, firstOrderFallback: false,
        fieldExtents: [], evidenceArtifacts: [], media: [] };
      const sparse = { ...payload, results: [point] };
      await db.execute(sql`UPDATE sim_jobs SET engine_job_id = id::text WHERE id = ${delivery.engineJobId}::uuid`);
      const first = await measureHistoryPush(db, historySamples, "new", () => push(sparse, new Map()));
      expect(first.attempts).toBe(1);
      const [retained] = first.progressiveEvidenceReceipts;
      if (!existing) createdResultId = retained.resultId;
      await verifyProgressivePolarArchiveImport({
        db, app, token, payload: sparse, delivery, retained, historySamples,
        setConnection: connection => { isolated.connection = connection; },
      });
      await db.execute(sql`DELETE FROM progressive_remote_evidence_receipts WHERE sim_job_id = ${delivery.engineJobId}::uuid`);
      return;
    }
    const unauthorized = await app.inject({
      method: "POST",
      url: "/api/sync/v1/polars",
      headers: { "x-xfoilfoam-solver-token": "isolated-wrong-credential" },
      payload,
    });
    expect(unauthorized.statusCode).toBe(401);
    const foreignInstance = await app.inject({
      method: "POST",
      url: "/api/sync/v1/polars",
      headers: { "x-xfoilfoam-solver-token": token },
      payload: { ...payload, sourceInstanceId: randomUUID() },
    });
    expect(foreignInstance.statusCode).toBe(403);
    const pendingOwnership = await app.inject({
      method: "POST",
      url: "/api/sync/v1/polars",
      headers: { "x-xfoilfoam-solver-token": token },
      payload,
    });
    expect(pendingOwnership.statusCode, pendingOwnership.body).toBe(503);
    expect(pendingOwnership.headers["retry-after"]).toBe("2");
    expect(pendingOwnership.json()).toMatchObject({
      code: "progressive_cfd_evidence_scope_pending",
      error:
        "Progressive CFD execution ownership is awaiting report processing",
    });
    await db.execute(
      sql`UPDATE sim_jobs SET engine_job_id = id::text WHERE id = ${delivery.engineJobId}::uuid`,
    );
    await expect(
      push(
        {
          ...payload,
          results: [{ ...payload.results[0], progressiveEvidence: undefined }],
        },
        new Map(),
      ),
    ).rejects.toThrow("exact report");
    await expect(
      push(
        {
          ...payload,
          results: [{ ...payload.results[0], engineJobId: randomUUID() }],
        },
        new Map(),
      ),
    ).rejects.toThrow("own this execution");
    await expect(
      push(
        {
          ...payload,
          results: [{ ...payload.results[0], progressiveArchiveOnly: true }],
        },
        new Map(),
      ),
    ).rejects.toThrow("previously retained progressive source");
    const currentScopeRollback = new Error(
      "Rollback expired current-scope fixture",
    );
    try {
      await db.transaction(async (transaction) => {
        const scoped = transaction as unknown as DB;
        isolated.connection = scoped;
        await scoped.execute(
          sql`UPDATE sync_sweep_promises SET status='expired', "expiresAt"=clock_timestamp()-interval '1 second'
          WHERE id=${delivery.promiseId}::uuid`,
        );
        await scoped.execute(sql`UPDATE sim_jobs SET status='ingesting', "ingestedAt"=NULL,
          engine_job_id=id::text, ingest_lease_token=NULL, ingest_lease_expires_at=NULL
          WHERE id=${delivery.engineJobId}::uuid`);
        await scoped.execute(sql`UPDATE progressive_cfd_attempts SET outcome='running'
          WHERE sim_job_id=${delivery.engineJobId}::uuid`);
        await scoped.execute(sql`UPDATE progressive_cfd_units SET state='blocked',
          lease_token=NULL, lease_owner=NULL, lease_until=NULL
          WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${delivery.engineJobId}::uuid)`);
        const imported = await push(payload, new Map());
        expect(imported.progressiveEvidenceReceipts).toMatchObject([
          { storageOnly: false },
        ]);
        const [evidence] = await scoped.execute(sql`
          SELECT count(*)::integer AS count
          FROM progressive_cfd_evidence evidence
          JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
          WHERE attempt.sim_job_id=${delivery.engineJobId}::uuid
        `);
        expect(evidence.count).toBe(1);
        throw currentScopeRollback;
      });
    } catch (error) {
      if (error !== currentScopeRollback) throw error;
    } finally {
      isolated.connection = db;
    }
    const storageRollback = new Error(
      "Rollback isolated stopped storage import",
    );
    try {
      await db.transaction(async (transaction) => {
        const scoped = transaction as unknown as DB;
        isolated.connection = scoped;
        const [latest] =
          await scoped.execute(sql`SELECT content_signature,
          public.resolve_progressive_report(to_jsonb(report.*)) AS report FROM progressive_remote_reports report
          WHERE sim_job_id=${delivery.engineJobId}::uuid ORDER BY sequence DESC LIMIT 1`);
        if (!latest) throw new Error("Missing stopped-storage source report");
        let terminal: ProgressiveRemoteReport = await resolveStoredProgressiveReport(
          scoped, "remote", latest, delivery.engineJobId,
        );
        if (!terminal.stopProof) {
          terminal = {
            ...terminal,
            sequence: terminal.sequence + 1,
            status: {
              ...terminal.status,
              state: "completed",
              completed_cases: terminal.status.total_cases,
            },
            result: { ...terminal.result!, state: "completed" },
            stopProof: {
              version: 1,
              job_id: delivery.engineJobId,
              execution_stopped: true,
              producer_stopped: true,
              namespace_verified: true,
              remaining: [],
              observed_at: "2026-11-23T02:14:16.894424Z",
              error: null,
              fence: "terminal_result",
            },
          };
        }
        const published = await app.inject({
          method: "POST",
          url: `/api/sync/v1/progressive-executions/${delivery.engineJobId}/reports`,
          headers: { "x-xfoilfoam-solver-token": token },
          payload: { promiseId: delivery.promiseId, report: terminal },
        });
        expect(published.statusCode, published.body).toBe(200);
        expect(published.json()).toMatchObject({
          received: true,
          receipt: { executionId: delivery.engineJobId, sequence: terminal.sequence },
        });
        await scoped.execute(
          sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${delivery.promiseId}::uuid`,
        );
        await scoped.execute(
          sql`UPDATE sync_sweep_promise_points SET status='cancelled' WHERE promise_id=${delivery.promiseId}::uuid`,
        );
        await scoped.execute(
          sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${delivery.engineJobId}::uuid`,
        );
        await scoped.execute(
          sql`UPDATE progressive_cfd_attempts SET outcome='cancelled' WHERE sim_job_id=${delivery.engineJobId}::uuid`,
        );
        const assertStorageScopeUnchanged = await verifyProgressiveLateStopStorage({
          db: scoped, app, token, payload, delivery, terminal,
          canonicalResultId: String(existing.id),
          setConnection: (connection) => { isolated.connection = connection; },
        });
        const [before] = await scoped.execute(
          sql`SELECT to_jsonb(canonical) AS row FROM results canonical WHERE id=${existing.id}::uuid`,
        );
        const scopesBefore =
          await scoped.execute(sql`SELECT unit.id,unit.state,unit.active_seconds FROM progressive_cfd_units unit
          JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id WHERE attempt.sim_job_id=${delivery.engineJobId}::uuid ORDER BY unit.id`);
        const storage = (body = payload, credential = token) =>
          app.inject({
            method: "POST",
            url: "/api/sync/v1/retained-progressive-evidence",
            headers: { "x-xfoilfoam-solver-token": credential },
            payload: body,
          });
        expect((await storage(payload, "wrong-credential")).statusCode).toBe(
          401,
        );
        for (const [mutation, status] of [
          [sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${delivery.engineJobId}::uuid`, 409],
          [sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${delivery.solverId}::uuid`, 401],
          [sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${delivery.engineJobId}::uuid`, 409],
          [sql`UPDATE sim_jobs SET status='ingesting' WHERE id=${delivery.engineJobId}::uuid`, 409],
          [sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,ingest_lease_expires_at=clock_timestamp()+interval '1 minute'
            WHERE id=${delivery.engineJobId}::uuid`, 409],
          [sql`UPDATE progressive_cfd_attempts SET outcome='running' WHERE sim_job_id=${delivery.engineJobId}::uuid`, 409],
          [sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${delivery.promiseId}::uuid`, 409],
        ] as const) {
          const rollbackRejection = new Error(
            "Rollback stopped-storage rejection fixture",
          );
          try {
            await scoped.transaction(async (nested) => {
              isolated.connection = nested as unknown as DB;
              await nested.execute(mutation);
              const rejected = await storage();
              expect(rejected.statusCode, rejected.body).toBe(status);
              throw rollbackRejection;
            });
          } catch (error) {
            if (error !== rollbackRejection) throw error;
          } finally {
            isolated.connection = scoped;
          }
        }
        const pendingEvidenceRollback = new Error(
          "Rollback pending stopped-evidence acceptance fixture",
        );
        for (const ownership of [
          "blocked",
          "expired",
          "live",
          "foreign",
        ]) {
          try {
            await scoped.transaction(async (nested) => {
              isolated.connection = nested as unknown as DB;
              await nested.execute(
                sql`UPDATE sim_jobs SET status='ingesting', "ingestedAt"=NULL, ingest_lease_token=NULL, ingest_lease_expires_at=NULL
                WHERE id=${delivery.engineJobId}::uuid`,
              );
              await nested.execute(
                sql`UPDATE progressive_cfd_attempts SET outcome='running'
                WHERE sim_job_id=${delivery.engineJobId}::uuid`,
              );
              await nested.execute(
                sql`UPDATE progressive_cfd_units SET state='blocked', lease_token=NULL, lease_owner=NULL, lease_until=NULL
                WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${delivery.engineJobId}::uuid)`,
              );
              if (ownership !== "blocked") {
                await nested.execute(sql`UPDATE progressive_cfd_units unit SET state='leased',
                lease_token=CASE WHEN ${ownership}='foreign' THEN ${randomUUID()}::uuid ELSE attempt.token END,
                lease_owner='stopped-storage-fixture',
                lease_until=CASE WHEN ${ownership}='live' THEN clock_timestamp()+interval '1 minute'
                  ELSE clock_timestamp()-interval '1 minute' END
                FROM progressive_cfd_attempts attempt
                WHERE attempt.unit_id=unit.id AND attempt.sim_job_id=${delivery.engineJobId}::uuid`);
              }
              const pendingEvidence = await storage();
              if (!["blocked", "expired"].includes(ownership)) {
                expect(pendingEvidence.statusCode, pendingEvidence.body).toBe(
                  409,
                );
                throw pendingEvidenceRollback;
              }
              expect(pendingEvidence.statusCode, pendingEvidence.body).toBe(
                200,
              );
              expect(
                pendingEvidence.json().progressiveEvidenceReceipts,
              ).toMatchObject([{ storageOnly: true }]);
              expect(
                await readProgressiveRemoteRetention(
                  nested as unknown as DB,
                  delivery.engineJobId,
                ),
              ).toMatchObject({ kind: "waiting", reason: "archives" });
              throw pendingEvidenceRollback;
            });
          } catch (error) {
            if (error !== pendingEvidenceRollback) throw error;
          } finally {
            isolated.connection = scoped;
          }
        }
        expect(
          (
            await storage({
              ...payload,
              results: [
                {
                  ...payload.results[0],
                  progressiveEvidence: {
                    ...delivery.progressiveEvidence,
                    pointContentSignature: "0".repeat(64),
                  },
                },
              ],
            })
          ).statusCode,
        ).toBe(409);
        await expect(push(payload, new Map())).rejects.toThrow(
          "promise is not active",
        );
        await scoped.execute(
          sql`UPDATE sim_jobs SET status='running' WHERE id=${delivery.engineJobId}::uuid`,
        );
        expect((await storage()).statusCode).toBe(409);
        await scoped.execute(
          sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${delivery.engineJobId}::uuid`,
        );
        const retained = await storage();
        expect(retained.statusCode, retained.body).toBe(200);
        expect(retained.json().conflictIds).toEqual([]);
        expect(retained.json().fulfilledAoas).toEqual([]);
        expect(retained.json().progressiveEvidenceReceipts).toMatchObject([
          {
            storageOnly: true,
            executionId: delivery.engineJobId,
            sequence: delivery.progressiveEvidence.sequence,
            pointContentSignature: delivery.progressiveEvidence.pointContentSignature,
            remoteResultId: delivery.remoteResultId,
            remoteResultAttemptId: delivery.remoteResultAttemptId,
          },
        ]);
        const [storedAttempt] = await scoped.select().from(resultAttempts)
          .where(eq(resultAttempts.id, retained.json().progressiveEvidenceReceipts[0].resultAttemptId));
        expect(storedAttempt).toMatchObject({
          simJobId: delivery.engineJobId,
          engineJobId: delivery.engineJobId,
          cl: projection.cl,
          cd: projection.cd,
          converged: projection.converged,
          validForPolar: Boolean(projection.converged),
        });
        expect(analysisContentHash(storedAttempt.evidencePayload)).toBe(analysisContentHash(projection.evidencePayload));
        const replay = await storage();
        expect(replay.statusCode, replay.body).toBe(200);
        expect(replay.json().progressiveEvidenceReceipts).toEqual(
          retained.json().progressiveEvidenceReceipts,
        );
        expect(replay.json().attempts).toBe(0);
        for (const changedIdentity of [
          { remoteResultId: randomUUID() },
          { remoteResultAttemptId: randomUUID() },
        ]) {
          const changed = await storage({
            ...payload, results: [{ ...payload.results[0], ...changedIdentity }],
          });
          expect(changed.statusCode, changed.body).toBe(409);
          expect(changed.json()).toEqual({ error: "Progressive delivery changed its immutable remote evidence identity" });
        }
        await verifyProgressivePolarArchiveImport({
          db: scoped,
          app,
          token,
          payload,
          delivery,
          retained: {
            resultId: retained.json().progressiveEvidenceReceipts[0].resultId,
            resultAttemptId:
              retained.json().progressiveEvidenceReceipts[0].resultAttemptId,
          },
          storageOnly: true,
          setConnection: (connection) => {
            isolated.connection = connection;
          },
        });
        const [after] = await scoped.execute(
          sql`SELECT to_jsonb(canonical) AS row FROM results canonical WHERE id=${existing.id}::uuid`,
        );
        expect(after).toEqual(before);
        expect(
          await scoped.execute(sql`SELECT unit.id,unit.state,unit.active_seconds FROM progressive_cfd_units unit
          JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id WHERE attempt.sim_job_id=${delivery.engineJobId}::uuid ORDER BY unit.id`),
        ).toEqual(scopesBefore);
        expect(
          await scoped.execute(
            sql`SELECT result_attempt_id FROM progressive_cfd_evidence WHERE result_attempt_id=${retained.json().progressiveEvidenceReceipts[0].resultAttemptId}::uuid`,
          ),
        ).toHaveLength(0);
        const [closed] = await scoped.execute(
          sql`SELECT status FROM sync_sweep_promises WHERE id=${delivery.promiseId}::uuid`,
        );
        expect(closed.status).toBe("cancelled");
        await assertStorageScopeUnchanged();
        throw storageRollback;
      });
    } catch (error) {
      if (error !== storageRollback) throw error;
    } finally {
      isolated.connection = db;
    }
    const limits = is(db, PgTransaction) ? await db.execute(transactionLimits) : null;
    const imported = await push(payload, new Map());
    if (limits) expect(await db.execute(transactionLimits)).toEqual(limits);
    expect(imported.conflictIds).toEqual([]);
    expect(imported.attempts).toBe(1);
    expect(imported.fulfilledAoas).toEqual([]);
    expect(imported.bindingReceipts).toEqual([]);
    expect(imported.progressiveArchiveReceipts).toEqual([]);
    expect(imported.progressiveEvidenceReceipts).toHaveLength(1);
    const receipt = imported.progressiveEvidenceReceipts[0];
    if (!existing) createdResultId = receipt.resultId;
    if (!is(db, PgTransaction) && projection.forceHistory) {
      await withOffloadedReplay(db, receipt.resultAttemptId, async () => {
        const replay = await measureHistoryPush(db, projection.forceHistory!.t.length, "cold-claim", () => push(payload, new Map()));
        expect(replay.progressiveEvidenceReceipts).toEqual(imported.progressiveEvidenceReceipts);
        expect(replay.attempts).toBe(0);
      }, String(job.campaign_id));
    }
    await verifyProgressivePolarArchiveImport({
      db,
      app,
      token,
      payload,
      delivery,
      retained: {
        resultId: receipt.resultId,
        resultAttemptId: receipt.resultAttemptId,
      },
      setConnection: (connection) => {
        isolated.connection = connection;
      },
    });
    const [attempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.id, receipt.resultAttemptId));
    expect(attempt.simJobId).toBe(delivery.engineJobId);
    expect(attempt.engineJobId).toBe(delivery.engineJobId);
    expect(attempt.cl).toBe(projection.cl);
    expect(attempt.converged).toBe(projection.converged);
    expect(attempt.validForPolar).toBe(Boolean(projection.converged));
    expect(analysisContentHash(attempt.evidencePayload)).toBe(
      analysisContentHash(projection.evidencePayload),
    );
    const [canonical] = await db
      .select()
      .from(results)
      .where(eq(results.id, receipt.resultId));
    expect(canonical.currentResultAttemptId).not.toBe(attempt.id);
    expect(canonical.cl).toBeNull();
    const [profile] = await db.execute(
      sql`SELECT slug FROM airfoils WHERE id = ${job.airfoil_id}::uuid`,
    );
    const observed = await assembleSim(
      String(profile.slug),
      undefined,
      undefined,
      receipt.resultId,
      receipt.resultAttemptId,
    );
    expect(observed).toMatchObject({
      resultId: receipt.resultId,
      resultAttemptId: receipt.resultAttemptId,
      status: "evidence",
      observation: { converged: projection.converged === true },
    });
    await verifyAdoptedEvidenceAccess(
      db,
      {
        executionId: delivery.engineJobId,
        slug: String(profile.slug),
        resultId: receipt.resultId,
        attemptId: receipt.resultAttemptId,
      },
      (connection) => {
        isolated.connection = connection;
      },
    );
    expect(
      await assembleSim(
        String(profile.slug),
        undefined,
        undefined,
        randomUUID(),
        receipt.resultAttemptId,
      ),
    ).toBeNull();
    expect(
      await assembleSim(
        "unrelated-profile",
        undefined,
        undefined,
        receipt.resultId,
        receipt.resultAttemptId,
      ),
    ).toBeNull();
    expect(
      await assembleSim(
        String(profile.slug),
        undefined,
        undefined,
        receipt.resultId,
        randomUUID(),
      ),
    ).toBeNull();
    const replay = await push(payload, new Map());
    expect(replay.attempts).toBe(0);
    expect(replay.progressiveEvidenceReceipts).toEqual(
      imported.progressiveEvidenceReceipts,
    );
    await db.execute(
      sql`UPDATE sim_campaigns SET status = 'cancelled' WHERE id = ${job.campaign_id}::uuid`,
    );
    const cancelledReplay = await push(payload, new Map());
    expect(
      await assembleSim(
        String(profile.slug),
        undefined,
        undefined,
        receipt.resultId,
        receipt.resultAttemptId,
      ),
    ).toBeNull();
    expect(cancelledReplay.progressiveEvidenceReceipts).toEqual(
      imported.progressiveEvidenceReceipts,
    );
    expect(cancelledReplay.fulfilledAoas).toEqual([]);
    await expect(
      push(
        {
          ...payload,
          results: [
            { ...payload.results[0], remoteResultAttemptId: randomUUID() },
          ],
        },
        new Map(),
      ),
    ).rejects.toThrow("immutable remote evidence identity");
    await db.execute(
      sql`DELETE FROM progressive_remote_evidence_receipts WHERE sim_job_id = ${delivery.engineJobId}::uuid`,
    );
    const closedScope = await app.inject({
      method: "POST",
      url: "/api/sync/v1/polars",
      headers: { "x-xfoilfoam-solver-token": token },
      payload,
    });
    expect(closedScope.statusCode, closedScope.body).toBe(409);
    expect(closedScope.json()).toMatchObject({
      code: "progressive_scope_closed",
      error: "Campaign no longer accepts CFD evidence",
    });
    const [retained] = await db.execute(
      sql`SELECT count(*)::integer AS count FROM result_attempts WHERE sim_job_id = ${delivery.engineJobId}::uuid`,
    );
    expect(retained.count).toBe(1);
    const [legacy] = await db.execute(
      sql`SELECT count(*)::integer AS count FROM sim_jobs WHERE parent_job_id = ${delivery.engineJobId}::uuid`,
    );
    expect(legacy.count).toBe(0);
  } finally {
    await app.close();
    await db.execute(
      sql`UPDATE sync_api_settings SET enabled = ${settings.enabled} WHERE id = 1`,
    );
    await db.execute(
      sql`UPDATE sync_api_permissions SET can_push = ${permission.can_push} WHERE data_type = 'polars'`,
    );
    await db.execute(
      sql`UPDATE registered_remote_solvers SET auth_token_hash = ${solver.auth_token_hash} WHERE id = ${delivery.solverId}::uuid`,
    );
    await db.execute(sql`UPDATE sync_sweep_promises SET source_instance_id = ${promise.source_instance_id},
      request_payload = ${promise.request_payload == null ? null : JSON.stringify(promise.request_payload)}::jsonb WHERE id = ${delivery.promiseId}::uuid`);
    await db.execute(
      sql`UPDATE sim_campaigns SET status = ${campaign.status} WHERE id = ${job.campaign_id}::uuid`,
    );
    await db.execute(
      sql`UPDATE sim_jobs SET engine_job_id = ${job.engine_job_id} WHERE id = ${delivery.engineJobId}::uuid`,
    );
    await db
      .delete(resultAttempts)
      .where(eq(resultAttempts.simJobId, delivery.engineJobId));
    if (createdResultId)
      await db.delete(results).where(eq(results.id, createdResultId));
    isolated.connection = null;
    isolated.advisorySql = null;
  }
}
