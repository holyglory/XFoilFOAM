import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import { sql, type SQL } from "drizzle-orm";
import { expect, vi } from "vitest";
import { EngineError } from "../../engine-client/src";
import type {
  EngineClient,
  EngineExecutionStopProof,
  PolarRequest,
} from "../../engine-client/src";
import { analysisContentHash } from "../src/analysis-target";
import type { DB } from "../src/client";
import { syncApiSettings } from "../src/schema";
import type { ProgressiveRemoteExecutionEnvelope } from "../src/progressive-remote-execution";
import { verifyProgressiveWorkerObservation } from "./progressive-worker-observation-fixture";
import { GLOBAL_ADMISSION_WAIT_MS, solverQueuePressure } from "../../../apps/sweeper/src/submit-lifecycle";
import {
  loadDiskAdmissionExposure,
  queuedDiskJobScope,
} from "../../../apps/sweeper/src/disk-admission";
import { submitProgressiveRemoteJob } from "../../../apps/sweeper/src/progressive-remote-submission";
import { PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS } from "../src/progressive-remote-start";
import { admitRemoteSolverTick, reconcileRemoteSolverTick, remoteReservedCpuSlots } from "../../../apps/sweeper/src/remote-solver";
import { reconcileProgressiveRemoteWorker } from "../../../apps/sweeper/src/progressive-remote-reconciliation";
import { engineStorageFixture } from "./engine-storage-fixture";

async function verifyReadinessDeadlines(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  authorization: typeof fetch,
  stopProof: (executionId: string) => EngineExecutionStopProof,
  remoteCpuBudget: number,
) {
  const executionId = envelope.scope.executionId;
  const grantMs = 34_435;
  const caseBudgets = sql`
    SELECT id, state, attempts, active_seconds, active_budget_seconds
    FROM progressive_cfd_units WHERE id IN (${sql.join(
      envelope.scope.units.map((unit) => sql`${unit.unitId}::uuid`), sql`, `,
    )}) ORDER BY id
  `;
  const originalBudgets = await db.execute(caseBudgets);
  const [binding] = await db.select().from(syncApiSettings).limit(1);
  const rolling = [{ id: executionId, slots: remoteCpuBudget }];
  const initialSlots = await remoteReservedCpuSlots(db, binding);
  expect(await remoteReservedCpuSlots(db, binding, rolling)).toBe(initialSlots + remoteCpuBudget);
  for (const { readiness, elapsed, permitTimeout } of [
    { readiness: 2, elapsed: grantMs + 1 },
    { readiness: 3, elapsed: grantMs },
    { readiness: 3, elapsed: grantMs - 1 },
    // Both pre-engine permit expiries leave an authorized mirror without
    // an intent. Only the second had a committed token to release.
    { readiness: 2, elapsed: GLOBAL_ADMISSION_WAIT_MS + 1, permitTimeout: true },
    { readiness: 3, elapsed: GLOBAL_ADMISSION_WAIT_MS + 1, permitTimeout: true },
  ]) {
    let now = 0;
    const clock = vi.spyOn(performance, "now").mockImplementation(() => now);
    const rollback = new Error(`Restore readiness ${readiness} at ${elapsed}ms`);
    try {
      await expect(db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        await connection.execute(sql`UPDATE sweeper_state SET enabled = true, cpu_slots = 96 WHERE id = 1`);
        let reads = 0;
        let grouped = 0;
        let reached!: () => void;
        let release!: () => void;
        const blocked = new Promise<void>((resolve) => { reached = resolve; });
        const barrier = new Promise<void>((resolve) => { release = resolve; });
        const delayReadiness = (database: DB): DB => new Proxy(database, {
          get(target, key) {
            if (key === "transaction")
              return (run: (tx: DB) => Promise<unknown>) => target.transaction(
                (tx) => run(delayReadiness(tx as unknown as DB)),
              );
            if (key === "execute") return async (query: SQL) => {
              const rows = await target.execute(query);
              // Observe the actual singleton gate results. The initial owner
              // lookup also reads the request, but does not return the job ID.
              const row = rows.length === 1 ? rows[0] : undefined;
              const capacity = typeof row?.slots === "number" && typeof row.shared === "number";
              if (capacity) grouped++;
              const payload = row?.request_payload as { remoteProgressiveExecution?: ProgressiveRemoteExecutionEnvelope } | undefined;
              const ready = row?.id === executionId && Object.hasOwn(row, "remote_solver_auth_token") &&
                payload?.remoteProgressiveExecution?.contentSignature === envelope.contentSignature;
              if (ready) reads++;
              if (permitTimeout ? capacity && grouped === readiness : ready && reads === readiness) {
                reached();
                await barrier;
              }
              return rows;
            };
            return Reflect.get(target, key);
          },
        });
        const delayed = delayReadiness(connection);
        const shortAuthorization = vi.fn<typeof fetch>(async (url, options) => {
          const response = await authorization(url, options);
          const body = await response.json();
          body.decision.expiresAt = new Date(
            Date.parse(body.decision.authorizedAt) + grantMs,
          ).toISOString();
          // Spend part of the grant in transit, outside the admission permit's
          // separate 20-second wait. The barrier still tests the exact grant edge.
          now = permitTimeout ? 0 : Math.floor(grantMs / 2);
          return Response.json(body);
        });
        const submitPolar = vi.fn(async () => ({
          job_id: executionId,
          state: "pending" as const,
          total_cases: envelope.scope.units.length,
          completed_cases: 0,
          engine: {
            ...envelope.request.expected_engine!,
            build_id: "isolated-readiness-deadline",
            application_source_sha256: analysisContentHash({ fixture: executionId }),
          },
        }));
        const storage = engineStorageFixture();
        const submissionEngine = { submitPolar, ...storage } as unknown as EngineClient;
        const submit = () => submitProgressiveRemoteJob(
          delayed, submissionEngine, executionId, shortAuthorization,
        );
        const pending = submit();
        try {
          await Promise.race([
            blocked,
            pending.then(() => { throw new Error("Submission did not reach the readiness barrier"); }),
          ]);
          expect(submitPolar).not.toHaveBeenCalled();
          expect(grouped).toBe(readiness);
          expect(reads).toBe(permitTimeout ? readiness - 1 : readiness);
          // A durable intent that appeared during the current batch does
          // not double-charge the still-outstanding weighted start.
          expect(await remoteReservedCpuSlots(connection, binding, rolling)).toBe(initialSlots + remoteCpuBudget);
          expect(await remoteReservedCpuSlots(connection, binding)).toBe(
            initialSlots + (readiness === 3 ? remoteCpuBudget : 0),
          );
          now = elapsed;
          release();
          const outcome = await pending;
          const expired = elapsed >= grantMs;
          if (permitTimeout) {
            expect(outcome.kind).toBe(readiness === 2 ? "observe" : "waiting");
            expect(submitPolar).not.toHaveBeenCalled();
            expect(await connection.execute(sql`SELECT 1 FROM progressive_worker_submission_intents
              WHERE sim_job_id = ${executionId}::uuid`)).toHaveLength(0);
            expect(await connection.execute(sql`SELECT 1 FROM sim_jobs WHERE id = ${executionId}::uuid
              AND status = 'pending' AND engine_state IS NULL AND engine_job_id IS NULL`)).toHaveLength(1);
            expect(await connection.execute(caseBudgets)).toEqual(originalBudgets);
            throw rollback;
          }
          expect(outcome.kind).toBe(
            expired ? (readiness === 2 ? "observe" : "stop_required") : "submitted",
          );
          expect(submitPolar).toHaveBeenCalledTimes(expired ? 0 : 1);
          expect(storage.maintenanceDisk).toHaveBeenCalledTimes(readiness === 3 ? 1 : 0);
          const intents = await connection.execute(sql`
            SELECT assignment_signature, "authorization" FROM progressive_worker_submission_intents
            WHERE sim_job_id = ${executionId}::uuid
          `);
          expect(intents).toHaveLength(readiness === 2 ? 0 : 1);
          if (readiness === 3) {
            expect(intents[0].assignment_signature).toBe(envelope.contentSignature);
            const grant = intents[0].authorization as {
              authorizedAt: string; expiresAt: string;
            };
            expect(Date.parse(grant.expiresAt) - Date.parse(grant.authorizedAt)).toBe(grantMs);
            expect(await solverQueuePressure(connection, { jobIds: [executionId] })).toBe(remoteCpuBudget);
            // Restart/replay observes the committed intent, even after expiry.
            expect(await submit()).toMatchObject({ kind: "observe" });
            expect(shortAuthorization).toHaveBeenCalledTimes(1);
          }
          if (expired && readiness === 3) {
            // This is the admission caller's existing cancellation transition.
            // It must bypass the submission grace period, but cannot free CPU.
            await connection.execute(sql`UPDATE sim_jobs SET status = 'cancelled', engine_state = 'cancel_pending' WHERE id = ${executionId}::uuid`);
            expect(await solverQueuePressure(connection, { jobIds: [executionId] })).toBe(remoteCpuBudget);
            const proof = {
              ...stopProof(executionId),
              ownership_basis: "never_started_cancellation_fence" as const,
              fence: "cancel_marker" as const,
            };
            const cancellation = {
              getExecutionStopProof: vi.fn(async () => proof).mockRejectedValueOnce(
                new EngineError("not registered", 404),
              ),
              cancelJob: vi.fn(async () => ({ job_id: executionId, cancelled: true })),
              getJob: vi.fn(async () => ({
                job_id: executionId, state: "cancelled" as const,
                total_cases: 0, completed_cases: 0,
              })),
              getResult: vi.fn(async () => { throw new Error("A no-call cancellation has no result"); }),
            };
            const noContinuation = vi.fn<typeof fetch>(async () => {
              throw new Error("No new authorization or continuation is needed to stop");
            });
            expect(await reconcileProgressiveRemoteWorker(
              connection, cancellation as unknown as EngineClient,
              { jobIds: [executionId], fetcher: noContinuation },
            )).toMatchObject({ inspected: 1, stopped: 1, errors: [] });
            expect(cancellation.cancelJob).toHaveBeenCalledWith(executionId, expect.objectContaining({
              expectedEngine: envelope.request.expected_engine,
              expectedExecutionPool: envelope.request.expected_execution_pool,
            }));
            expect(noContinuation).not.toHaveBeenCalled();
            expect(cancellation.getResult).not.toHaveBeenCalled();
            expect(await solverQueuePressure(connection, { jobIds: [executionId] })).toBe(0);
          }
          const [unchanged] = await connection.execute(sql`
            SELECT request_payload, admission_cpu_slots FROM sim_jobs WHERE id = ${executionId}::uuid
          `);
          const payload = unchanged.request_payload as Record<string, unknown>;
          expect(payload.engineRequest).toEqual(envelope.request);
          expect(payload.remoteProgressiveExecution).toEqual(envelope);
          expect(unchanged.admission_cpu_slots).toBe(remoteCpuBudget);
          expect(await connection.execute(caseBudgets)).toEqual(originalBudgets);
        } finally {
          release();
          await pending.catch(() => {});
        }
        throw rollback;
      })).rejects.toBe(rollback);
    } finally {
      clock.mockRestore();
    }
  }
}

export async function verifyProgressiveWorkerSubmission(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  sourcePromiseId: string,
  stopProof: (executionId: string) => EngineExecutionStopProof,
  mode: "timeout" | "success",
  includeInvalidUnicodeDiagnostics = false,
  remoteCpuBudget = 1,
) {
  const executionId = envelope.scope.executionId;
  const [settings] = await db.execute(
    sql`SELECT remote_solver_enabled, remote_solver_cpu_budget FROM sync_api_settings WHERE id = 1`,
  );
  const sourcePoints = await db.execute(
    sql`SELECT id, status FROM sync_sweep_promise_points WHERE promise_id = ${sourcePromiseId}::uuid`,
  );
  const engineSubmit = vi.fn(async (request: PolarRequest) => {
    const [intent] = await db.execute(sql`
      SELECT assignment_signature FROM progressive_worker_submission_intents WHERE sim_job_id = ${executionId}::uuid
    `);
    expect(intent?.assignment_signature).toBe(envelope.contentSignature);
    if (mode === "timeout")
      throw new Error("isolated ambiguous engine timeout");
    return {
      job_id: executionId,
      state: "pending" as const,
      total_cases: envelope.scope.units.length,
      completed_cases: 0,
      engine: {
        ...request.expected_engine!,
        build_id: "isolated-progressive-worker-submit",
        application_source_sha256: analysisContentHash({
          fixture: executionId,
        }),
      },
    };
  });
  const storage = engineStorageFixture();
  const engine = { submitPolar: engineSubmit, ...storage } as unknown as EngineClient;
  const authorization = vi.fn<typeof fetch>(async (url, options) => {
    expect(String(url)).toContain(
      `/progressive-executions/${executionId}/start`,
    );
    expect(JSON.parse(String(options?.body))).toEqual({
      contentSignature: envelope.contentSignature,
    });
    const now = Date.now();
    return Response.json({
      checkedAt: new Date(now).toISOString(),
      decision: {
        kind: "authorized",
        executionId,
        contentSignature: envelope.contentSignature,
        authorizedAt: new Date(now).toISOString(),
        expiresAt: new Date(
          now + PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS,
        ).toISOString(),
      },
    });
  });
  try {
    const queued = await db.execute(
      sql`SELECT id FROM sim_jobs WHERE id=${executionId}::uuid AND ${queuedDiskJobScope()}`,
    );
    expect(queued.map((row) => row.id)).toEqual([executionId]);
    await db.execute(
      sql`UPDATE sync_sweep_promise_points SET status = 'expired' WHERE promise_id = ${sourcePromiseId}::uuid AND status = 'active'`,
    );
    await db.execute(
      sql`UPDATE sync_sweep_promise_points SET status = 'active' WHERE promise_id = ${envelope.promiseId}::uuid`,
    );
    await db.execute(
      sql`UPDATE sync_sweep_promises SET status = 'active', "expiresAt" = clock_timestamp() + interval '1 hour' WHERE id = ${envelope.promiseId}::uuid`,
    );
    await db.execute(
      sql`UPDATE sync_api_settings SET remote_solver_enabled = true, remote_solver_cpu_budget = 0 WHERE id = 1`,
    );
    expect(
      await submitProgressiveRemoteJob(db, engine, executionId, authorization),
    ).toMatchObject({ kind: "waiting" });
    expect(engineSubmit).not.toHaveBeenCalled();
    expect(authorization).not.toHaveBeenCalled();
    const [unreserved] = await db.execute(
      sql`SELECT count(*)::integer AS count FROM progressive_worker_submission_intents WHERE sim_job_id = ${executionId}::uuid`,
    );
    expect(unreserved.count).toBe(0);
    await db.execute(
      sql`UPDATE sync_api_settings SET remote_solver_cpu_budget = ${remoteCpuBudget} WHERE id = 1`,
    );
    // The old promise's point holds were cleared above. That cannot revive a
    // replacement whose own lease has already expired or spend its attempts.
    const expiredReplacement = new Error("Restore expired replacement lease");
    await expect(db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const budgets = sql`
        SELECT id, state, attempts, active_seconds, active_budget_seconds
        FROM progressive_cfd_units WHERE id IN (${sql.join(
          envelope.scope.units.map((unit) => sql`${unit.unitId}::uuid`), sql`, `,
        )}) ORDER BY id
      `;
      const before = await connection.execute(budgets);
      await connection.execute(sql`UPDATE sync_sweep_promises SET "expiresAt" = clock_timestamp() - interval '1 second' WHERE id = ${envelope.promiseId}::uuid`);
      expect(await submitProgressiveRemoteJob(connection, engine, executionId, authorization)).toMatchObject({ kind: "waiting" });
      expect(authorization).not.toHaveBeenCalled();
      expect(engineSubmit).not.toHaveBeenCalled();
      expect(await connection.execute(budgets)).toEqual(before);
      throw expiredReplacement;
    })).rejects.toBe(expiredReplacement);
    const expiredAuthorization: typeof fetch = async (url, options) => {
      const response = await authorization(url, options);
      const body = await response.json();
      body.decision.authorizedAt = new Date(
        Date.parse(body.checkedAt) -
          PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS -
          1,
      ).toISOString();
      body.decision.expiresAt = new Date(
        Date.parse(body.decision.authorizedAt) +
          PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS,
      ).toISOString();
      return Response.json(body);
    };
    expect(
      await submitProgressiveRemoteJob(
        db,
        engine,
        executionId,
        expiredAuthorization,
      ),
    ).toMatchObject({ kind: "stop_required" });
    for (const checkedAt of [
      undefined,
      "not-a-clock",
      new Date(0).toISOString(),
    ]) {
      const invalidClock: typeof fetch = async (url, options) => {
        const response = await authorization(url, options);
        return Response.json({ ...(await response.json()), checkedAt });
      };
      await expect(
        submitProgressiveRemoteJob(db, engine, executionId, invalidClock),
      ).rejects.toThrow("current authorization clock");
    }
    expect(engineSubmit).not.toHaveBeenCalled();
    const [stillUnreserved] = await db.execute(
      sql`SELECT count(*)::integer AS count FROM progressive_worker_submission_intents WHERE sim_job_id = ${executionId}::uuid`,
    );
    expect(stillUnreserved.count).toBe(0);
    await verifyReadinessDeadlines(db, envelope, authorization, stopProof, remoteCpuBudget);
    if (mode === "success") {
      const previousToken = process.env.ENGINE_CONTROL_PLANE_TOKEN;
      const busyPromise = randomUUID();
      const [before] = await db.execute(sql`
        INSERT INTO sync_sweep_promises (id, registered_solver_id, source_base_url, airfoil_id, simulation_preset_revision_id,
          aoa_count, "expiresAt", "lastHeartbeatAt", request_payload)
        SELECT ${busyPromise}::uuid, registered_solver_id, source_base_url, airfoil_id, simulation_preset_revision_id,
          1, clock_timestamp() + interval '30 minutes', NULL, '{"remoteSolver":true,"executionContract":"progressive-cfd-v1"}'::jsonb
        FROM sync_sweep_promises WHERE id=${envelope.promiseId}::uuid
        RETURNING "expiresAt"::text AS expiry, "lastHeartbeatAt" AS beat
      `);
      await db.execute(
        sql`UPDATE sync_sweep_promises SET "lastHeartbeatAt"=NULL WHERE id=${envelope.promiseId}::uuid`,
      );
      let busyAttempts = 0;
      let healthyRenewals = 0;
      const upstream = vi
        .spyOn(globalThis, "fetch")
        .mockImplementation(async (url, options) => {
          const { pathname } = new URL(String(url));
          if (pathname.endsWith(`/sweeps/${busyPromise}/heartbeat`)) {
            busyAttempts++;
            const body = JSON.stringify({
              code: "sync_capacity_busy",
              retryAfterMs: 60000,
            });
            return new Response(body, {
              status: 503,
              headers: {
                "content-type": "application/json",
                "content-length": String(Buffer.byteLength(body)),
                "retry-after": "60",
              },
            });
          }
          if (pathname.endsWith(`/sweeps/${envelope.promiseId}/heartbeat`)) {
            healthyRenewals++;
            return Response.json({
              expiresAt: new Date(Date.now() + 3600000).toISOString(),
            });
          }
          if (pathname.endsWith("/progressive-executions"))
            return Response.json({
              items: [],
              cycleStartedAt: new Date().toISOString(),
              nextCursor: null,
              nextCreatedAt: null,
            });
          if (pathname.endsWith(`/solvers/${envelope.solverId}/heartbeat`))
            return Response.json({});
          return authorization(url, options);
        });
      process.env.ENGINE_CONTROL_PLANE_TOKEN =
        "isolated-progressive-control-plane-token";
      const log = vi.spyOn(console, "log").mockImplementation(() => {});
      try {
        // The production tick calls this before it may request the exact start.
        // A capacity refusal for a sibling neither renews it nor holds admission.
        expect(await reconcileRemoteSolverTick(db, engine)).toBe(true);
        expect(await reconcileRemoteSolverTick(db, engine)).toBe(true);
        expect([busyAttempts, healthyRenewals]).toEqual([1, 1]);
        const [after] =
          await db.execute(sql`SELECT "expiresAt"::text AS expiry, "lastHeartbeatAt" AS beat
          FROM sync_sweep_promises WHERE id=${busyPromise}::uuid`);
        expect(after).toEqual(before);
        const admissions = await Promise.all([
          admitRemoteSolverTick(db, engine, {
            kind: "allow",
            meshRecoveryVersion:
              envelope.request.expected_mesh_recovery_version!,
          }),
          admitRemoteSolverTick(db, engine, {
            kind: "allow",
            meshRecoveryVersion:
              envelope.request.expected_mesh_recovery_version!,
          }),
        ]);
        expect(admissions).toContain(true);
        const starts = log.mock.calls.map(([line]) => String(line))
          .filter(line => line.includes('"progressive-remote-start"'));
        expect(starts).toHaveLength(1);
        expect(JSON.parse(starts[0])).toMatchObject({
          outcome: "submitted", phase: "persist", permitResult: "accepted", remainingMs: expect.any(Number),
          phasesMs: {
            ready_queue: expect.any(Number), authorization: expect.any(Number),
            intent_queue: expect.any(Number), intent_operation: expect.any(Number), intent_commit: expect.any(Number),
            submit_queue: expect.any(Number), submit_disk: expect.any(Number), submit_operation: expect.any(Number),
          },
        });
        for (const sensitive of [executionId, envelope.contentSignature, envelope.promiseId, envelope.solverId])
          expect(starts[0]).not.toContain(sensitive);
      } finally {
        log.mockRestore();
        upstream.mockRestore();
        await db.execute(
          sql`DELETE FROM sync_sweep_promises WHERE id=${busyPromise}::uuid`,
        );
        if (previousToken === undefined)
          delete process.env.ENGINE_CONTROL_PLANE_TOKEN;
        else process.env.ENGINE_CONTROL_PLANE_TOKEN = previousToken;
      }
    } else {
      const submissions = await Promise.all([
        submitProgressiveRemoteJob(db, engine, executionId, authorization),
        submitProgressiveRemoteJob(db, engine, executionId, authorization),
      ]);
      expect(submissions.map((outcome) => outcome.kind)).toEqual([
        "observe",
        "observe",
      ]);
    }
    expect(engineSubmit).toHaveBeenCalledTimes(1);
    expect(storage.maintenanceDisk).toHaveBeenCalled();
    expect(engineSubmit.mock.calls[0]?.[0]).toEqual(envelope.request);
    expect(await solverQueuePressure(db, { jobIds: [executionId] })).toBe(
      remoteCpuBudget,
    );
    expect(
      (await loadDiskAdmissionExposure(db)).activeLocalJobCount,
    ).toBeGreaterThanOrEqual(1);
    const reservedPending = await db.execute(sql`WITH sim_jobs AS (
      SELECT id,request_payload,'pending'::text AS status,NULL::text AS engine_state,NULL::text AS engine_job_id
      FROM public.sim_jobs WHERE id=${executionId}::uuid
    ) SELECT id FROM sim_jobs WHERE ${queuedDiskJobScope()}`);
    expect(reservedPending).toEqual([]);
    await db.execute(
      sql`UPDATE sim_jobs SET status = 'cancelled', engine_state = 'cancelled' WHERE id = ${executionId}::uuid`,
    );
    await db.execute(
      sql`UPDATE sync_sweep_promises SET status = 'expired', "expiresAt" = clock_timestamp() - interval '1 second' WHERE id = ${envelope.promiseId}::uuid`,
    );
    expect(await solverQueuePressure(db, { jobIds: [executionId] })).toBe(
      remoteCpuBudget,
    );
    await expect(
      db.execute(
        sql`UPDATE progressive_worker_submission_intents SET token = ${randomUUID()}::uuid WHERE sim_job_id = ${executionId}::uuid`,
      ),
    ).rejects.toThrow();
    await expect(
      db.execute(sql`DELETE FROM sim_jobs WHERE id = ${executionId}::uuid`),
    ).rejects.toThrow();
    expect(
      await submitProgressiveRemoteJob(db, engine, executionId, authorization),
    ).toMatchObject({ kind: "observe" });
    expect(engineSubmit).toHaveBeenCalledTimes(1);
    await verifyProgressiveWorkerObservation(
      db,
      envelope,
      stopProof,
      mode,
      includeInvalidUnicodeDiagnostics,
      remoteCpuBudget,
    );
  } finally {
    await db.execute(
      sql`DELETE FROM progressive_worker_reports WHERE sim_job_id = ${executionId}::uuid`,
    );
    await db.execute(
      sql`DELETE FROM progressive_worker_submission_intents WHERE sim_job_id = ${executionId}::uuid`,
    );
    await db.execute(
      sql`UPDATE sync_sweep_promise_points SET status = 'expired' WHERE promise_id = ${envelope.promiseId}::uuid`,
    );
    for (const point of sourcePoints)
      await db.execute(
        sql`UPDATE sync_sweep_promise_points SET status = ${point.status} WHERE id = ${point.id}::uuid`,
      );
    await db.execute(
      sql`UPDATE sync_api_settings SET remote_solver_enabled = ${settings.remote_solver_enabled}, remote_solver_cpu_budget = ${settings.remote_solver_cpu_budget} WHERE id = 1`,
    );
  }
}
