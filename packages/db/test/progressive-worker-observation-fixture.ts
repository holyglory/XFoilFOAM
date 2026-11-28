import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import {
  EngineError,
  type EngineExecutionStopProof,
  type JobResult,
  type JobStatus,
} from "../../engine-client/src";
import type { DB } from "../src/client";
import type { ProgressiveRemoteExecutionEnvelope } from "../src/progressive-remote-execution";
import { analysisContentHash } from "../src/analysis-target";
import { acknowledgeProgressiveWorkerReport } from "../src/progressive-worker-reports";
import { normalizeProgressiveRemoteReportJson } from "../src/progressive-remote-report";
import { observeProgressiveRemoteJob } from "../../../apps/sweeper/src/progressive-remote-observation";
import { solverQueuePressure } from "../../../apps/sweeper/src/submit-lifecycle";
import { reconcileProgressiveRemoteWorker } from "../../../apps/sweeper/src/progressive-remote-reconciliation";
import type { EngineClient } from "../../engine-client/src";
import { assertProgressiveWorkerEvidenceJob } from "../../../apps/sweeper/src/progressive-remote-jobs";
import { verifyProgressiveWorkerEvidence } from "./progressive-worker-evidence-fixture";
import { verifyProgressiveRestartRetention } from "./progressive-restart-retention-fixture";
import { verifyProgressivePublicationOwner } from "./progressive-publication-owner-fixture";
import {
  progressiveArchiveManifestBytes,
  progressiveArchiveManifestSha256,
} from "./progressive-archive-data";

export async function verifyProgressiveWorkerObservation(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  proofFactory: (executionId: string) => EngineExecutionStopProof,
  mode: "timeout" | "success",
  includeInvalidUnicodeDiagnostics = false,
  remoteCpuBudget = 1,
) {
  const executionId = envelope.scope.executionId;
  const runtime = {
    ...envelope.request.expected_engine!,
    build_id: "isolated-progressive-worker-submit",
    application_source_sha256: analysisContentHash({ fixture: executionId }),
  };
  const status: JobStatus = {
    job_id: executionId,
    state: "running",
    total_cases: envelope.scope.units.length,
    completed_cases: mode === "success" ? 1 : 0,
    engine: runtime,
  };
  const result: JobResult = {
    job_id: executionId,
    state: "running",
    engine: runtime,
    execution_pool: envelope.request.expected_execution_pool,
    polars: [
      {
        chord: envelope.request.chord_lengths![0],
        speed: envelope.request.speeds![0],
        reynolds: 2_000_000,
        points: [],
        attempts: [
          {
            aoa_deg: envelope.scope.units[0].alpha,
            case_slug: "isolated-reported-case",
            cl: 0.4,
            cd: 0.03,
            unsteady: false,
            converged: false,
            first_order_fallback: false,
            images: {},
            engine: runtime,
            error: "isolated unconverged observer fixture",
            failure_disposition: "hard_solver",
            solver_active_seconds: 48,
            evidence_artifacts: [
              {
                kind: "manifest",
                path: "isolated-case/evidence_manifest.json",
                mime_type: "application/json",
                sha256: progressiveArchiveManifestSha256,
                byte_size: progressiveArchiveManifestBytes.byteLength,
                metadata: { localEvidenceDisposition: "volume" },
              },
            ],
          },
        ],
      },
    ],
  };
  if (includeInvalidUnicodeDiagnostics) {
    status.message = "engine status\u0000diagnostic";
    result.message = "engine result\u0000diagnostic";
  }
  const persistedResult = () =>
    normalizeProgressiveRemoteReportJson(result) as JobResult;
  const proof = proofFactory(executionId);
  const engine = {
    baseUrl: "http://isolated-progressive-engine.invalid",
    getJob: vi.fn(async () => structuredClone(status)),
    getResult: vi.fn(async () => structuredClone(result)),
    cancelJob: vi.fn(async () => ({ job_id: executionId, cancelled: true })),
    getExecutionStopProof: vi.fn(async () => structuredClone(proof)),
  };
  await db.execute(
    sql`UPDATE sync_api_settings SET remote_solver_enabled = false WHERE id = 1`,
  );
  const hubDispatchRollback = new Error(
    "Restore hub outbound role-isolation fixture",
  );
  await expect(
    db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      await connection.execute(sql`
        INSERT INTO progressive_remote_dispatches(
          sim_job_id, promise_id, solver_id, cpu_slots, content_signature, envelope
        ) VALUES (
          ${executionId}::uuid, ${envelope.promiseId}::uuid,
          ${envelope.solverId}::uuid, 1, ${envelope.contentSignature},
          ${JSON.stringify(envelope)}::jsonb
        )
      `);
      engine.getJob.mockClear();
      engine.getResult.mockClear();
      engine.cancelJob.mockClear();
      engine.getExecutionStopProof.mockClear();
      expect(
        await reconcileProgressiveRemoteWorker(
          connection,
          engine as unknown as EngineClient,
          { jobIds: [executionId] },
        ),
      ).toMatchObject({
        inspected: 0,
        reported: 0,
        stopped: 0,
        errors: [],
      });
      expect(engine.cancelJob).not.toHaveBeenCalled();
      throw hubDispatchRollback;
    }),
  ).rejects.toBe(hubDispatchRollback);
  engine.getJob.mockRejectedValueOnce(
    new EngineError("isolated missing engine job", 404),
  );
  await expect(
    observeProgressiveRemoteJob(db, engine, executionId),
  ).rejects.toThrow("engine job is missing");
  expect(await solverQueuePressure(db, { jobIds: [executionId] })).toBe(
    remoteCpuBudget,
  );
  if (mode === "success") {
    const rollback = new Error("isolated status-only observation rollback");
    await expect(
      db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        await connection.execute(sql`
          UPDATE sim_jobs SET status = 'submitted', engine_state = 'pending' WHERE id = ${executionId}::uuid
        `);
        engine.getJob.mockResolvedValueOnce({ ...status, completed_cases: 0 });
        engine.getResult.mockRejectedValueOnce(
          new EngineError("first result not ready", 409),
        );
        expect(
          await observeProgressiveRemoteJob(connection, engine, executionId),
        ).toMatchObject({
          sequence: 1,
          stopped: false,
          completedCases: 0,
        });
        const [pending] = await connection.execute(sql`
        SELECT report FROM progressive_worker_reports WHERE sim_job_id = ${executionId}::uuid
      `);
        expect(pending.report).toMatchObject({
          status: { state: "running", completed_cases: 0 },
          result: null,
          stopProof: null,
        });
        const [running] = await connection.execute(sql`
          SELECT status, engine_state, completed_cases FROM sim_jobs WHERE id = ${executionId}::uuid
        `);
        expect(running).toMatchObject({
          status: "running",
          engine_state: "running",
          completed_cases: 0,
        });
        expect(
          await solverQueuePressure(connection, { jobIds: [executionId] }),
        ).toBe(remoteCpuBudget);
        throw rollback;
      }),
    ).rejects.toBe(rollback);
    for (const statusCode of [404, 409]) {
      engine.getResult.mockRejectedValueOnce(
        new EngineError("isolated incomplete result publication", statusCode),
      );
      await expect(
        observeProgressiveRemoteJob(db, engine, executionId),
      ).rejects.toThrow("incomplete result publication");
    }
    engine.getJob.mockResolvedValueOnce({
      ...status,
      state: "completed",
      completed_cases: 0,
    });
    engine.getResult.mockRejectedValueOnce(
      new EngineError("terminal result not ready", 409),
    );
    await expect(
      observeProgressiveRemoteJob(db, engine, executionId),
    ).rejects.toThrow("terminal result not ready");
    const receipt = await observeProgressiveRemoteJob(db, engine, executionId);
    expect(receipt).toMatchObject({
      sequence: 1,
      stopped: false,
      completedCases: 1,
    });
    expect(
      await observeProgressiveRemoteJob(db, engine, executionId),
    ).toMatchObject({ sequence: 1, replayed: true });
    const projectionRollback = new Error(
      "Restore running-report projection fixture",
    );
    await expect(
      db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        await connection.execute(sql`
        UPDATE sim_jobs SET status = 'submitted', engine_state = 'pending' WHERE id = ${executionId}::uuid
      `);
        expect(
          await observeProgressiveRemoteJob(connection, engine, executionId),
        ).toMatchObject({ replayed: true });
        const [running] = await connection.execute(sql`
        SELECT status, engine_state, completed_cases, total_cases FROM sim_jobs WHERE id = ${executionId}::uuid
      `);
        expect(running).toMatchObject({
          status: "running",
          engine_state: "running",
          completed_cases: 1,
          total_cases: status.total_cases,
        });
        const token = randomUUID();
        await connection.execute(sql`
        UPDATE sim_jobs SET status = 'ingesting', engine_state = 'pending', ingest_lease_token = ${token},
          ingest_lease_previous_status = 'submitted', ingest_lease_expires_at = clock_timestamp() + interval '10 minutes'
        WHERE id = ${executionId}::uuid
      `);
        expect(
          await observeProgressiveRemoteJob(connection, engine, executionId),
        ).toMatchObject({ replayed: true });
        const [importing] = await connection.execute(sql`
        SELECT status, engine_state, ingest_lease_token, ingest_lease_previous_status FROM sim_jobs WHERE id = ${executionId}::uuid
      `);
        expect(importing).toMatchObject({
          status: "ingesting",
          engine_state: "running",
          ingest_lease_token: token,
          ingest_lease_previous_status: "running",
        });
        await connection.execute(sql`
        UPDATE sim_jobs SET engine_state = 'cancelled', ingest_lease_previous_status = 'cancelled'
        WHERE id = ${executionId}::uuid
      `);
        await observeProgressiveRemoteJob(connection, engine, executionId);
        const [terminalImport] = await connection.execute(sql`
        SELECT status, engine_state, ingest_lease_previous_status FROM sim_jobs WHERE id = ${executionId}::uuid
      `);
        expect(terminalImport).toMatchObject({
          status: "ingesting",
          engine_state: "cancelled",
          ingest_lease_previous_status: "cancelled",
        });
        for (const terminalState of ["cancelled", "failed", "done"] as const) {
          await connection.execute(sql`
          UPDATE sim_jobs SET status = ${terminalState}::sim_job_status WHERE id = ${executionId}::uuid
        `);
          await observeProgressiveRemoteJob(connection, engine, executionId);
          const [unchanged] = await connection.execute(
            sql`SELECT status FROM sim_jobs WHERE id = ${executionId}::uuid`,
          );
          expect(unchanged.status).toBe(terminalState);
        }
        await connection.execute(sql`
        UPDATE sim_jobs SET status = 'submitted', engine_state = 'cancel_pending' WHERE id = ${executionId}::uuid
      `);
        await observeProgressiveRemoteJob(connection, engine, executionId);
        const [cancelling] = await connection.execute(
          sql`SELECT status,engine_state FROM sim_jobs WHERE id = ${executionId}::uuid`,
        );
        expect(cancelling).toMatchObject({
          status: "submitted",
          engine_state: "cancel_pending",
        });
        await connection.execute(sql`
        UPDATE sim_jobs SET engine_job_id = ${randomUUID()} WHERE id = ${executionId}::uuid
      `);
        await expect(
          observeProgressiveRemoteJob(connection, engine, executionId),
        ).rejects.toThrow("Foreign engine identity");
        throw projectionRollback;
      }),
    ).rejects.toBe(projectionRollback);
    const [stored] = await db.execute(
      sql`SELECT report FROM progressive_worker_reports WHERE sim_job_id = ${executionId}::uuid AND sequence = 1`,
    );
    expect((stored.report as { result: JobResult }).result).toEqual(
      persistedResult(),
    );
    const evidenceInput = {
      simJobId: executionId,
      engineJobId: executionId,
      result: persistedResult(),
      reportSequence: 1,
    };
    expect(await assertProgressiveWorkerEvidenceJob(db, evidenceInput)).toBe(
      true,
    );
    await expect(
      assertProgressiveWorkerEvidenceJob(db, {
        ...evidenceInput,
        reportSequence: undefined,
      }),
    ).rejects.toThrow("exact owned report");
    await expect(
      assertProgressiveWorkerEvidenceJob(db, {
        ...evidenceInput,
        engineJobId: randomUUID(),
      }),
    ).rejects.toThrow("exact owned report");
    const changedResult = structuredClone(persistedResult());
    changedResult.polars[0].attempts![0].cl = 99;
    await expect(
      assertProgressiveWorkerEvidenceJob(db, {
        ...evidenceInput,
        result: changedResult,
      }),
    ).rejects.toThrow("stored report bytes");
    const ordinaryId = randomUUID();
    try {
      await db.execute(sql`INSERT INTO sim_jobs(id, airfoil_id, bc_ids, simulation_preset_revision_id, reference_chord_m, status, request_payload)
        SELECT ${ordinaryId}::uuid, airfoil_id, bc_ids, simulation_preset_revision_id, reference_chord_m, 'cancelled', NULL FROM sim_jobs WHERE id = ${executionId}::uuid`);
      expect(
        await assertProgressiveWorkerEvidenceJob(db, {
          simJobId: ordinaryId,
          engineJobId: ordinaryId,
          result: persistedResult(),
        }),
      ).toBe(false);
      await expect(
        assertProgressiveWorkerEvidenceJob(db, {
          ...evidenceInput,
          simJobId: ordinaryId,
          engineJobId: ordinaryId,
        }),
      ).rejects.toThrow("ordinary solver job");
    } finally {
      await db.execute(
        sql`DELETE FROM sim_jobs WHERE id = ${ordinaryId}::uuid`,
      );
    }
    expect(await solverQueuePressure(db, { jobIds: [executionId] })).toBe(
      remoteCpuBudget,
    );
    await db.execute(
      sql`UPDATE sync_api_settings SET remote_solver_enabled = true WHERE id = 1`,
    );
    await db.execute(
      sql`UPDATE sim_jobs SET status = 'submitted' WHERE id = ${executionId}::uuid`,
    );
    await db.execute(
      sql`UPDATE sync_sweep_promises SET status = 'active', "expiresAt" = clock_timestamp() + interval '1 hour' WHERE id = ${envelope.promiseId}::uuid`,
    );
    const fetchControl: typeof fetch = async (url, options) => {
      expect(String(url)).toContain(
        `/progressive-executions/${executionId}/control`,
      );
      expect(options?.redirect).toBe("error");
      return Response.json({
        executionId,
        contentSignature: envelope.contentSignature,
        continuation: { kind: "continue" },
      });
    };
    engine.getResult.mockRejectedValueOnce(
      new EngineError("isolated result file not yet published", 404),
    );
    const missingResult = await reconcileProgressiveRemoteWorker(
      db,
      engine as unknown as EngineClient,
      { jobIds: [executionId], fetcher: fetchControl },
    );
    expect(missingResult).toMatchObject({
      inspected: 1,
      reported: 0,
      stopped: 0,
      errors: [
        {
          executionId,
          error: expect.stringContaining("result file not yet published"),
        },
      ],
    });
    expect(engine.cancelJob).not.toHaveBeenCalled();
    const offline = await reconcileProgressiveRemoteWorker(
      db,
      engine as unknown as EngineClient,
      {
        jobIds: [executionId],
        fetcher: async () => {
          throw new Error("isolated hub unavailable");
        },
      },
    );
    expect(offline).toMatchObject({
      inspected: 1,
      stopped: 0,
      errors: [{ executionId, error: "isolated hub unavailable" }],
    });
    expect(engine.cancelJob).not.toHaveBeenCalled();
    expect(await solverQueuePressure(db, { jobIds: [executionId] })).toBe(
      remoteCpuBudget,
    );
    await db.execute(
      sql`UPDATE sync_api_settings SET remote_solver_enabled = false WHERE id = 1`,
    );
    await db.execute(
      sql`UPDATE sim_jobs SET status = 'cancelled' WHERE id = ${executionId}::uuid`,
    );
    await db.execute(
      sql`UPDATE sync_sweep_promises SET status = 'expired', "expiresAt" = clock_timestamp() - interval '1 second' WHERE id = ${envelope.promiseId}::uuid`,
    );
  } else {
    proof.ownership_basis = "never_started_cancellation_fence";
    proof.fence = "cancel_marker";
    status.total_cases = 0;
    delete status.engine;
  }
  status.state = "cancelled";
  result.state = "cancelled";
  if (mode === "success") {
    const restore = new Error("Restore stopped partial-result repair fixture");
    for (const foreignReply of [false, true]) {
      await expect(
        db.transaction(async (transaction) => {
          // The last producer write can update the same case after the first
          // partial read. Preserve those actual final values, not a fabricated
          // extra case or a relabelled copy of the earlier 48-second snapshot.
          const lateResult = structuredClone(result);
          const latePoint = lateResult.polars[0].attempts![0];
          latePoint.solver_active_seconds = 67;
          latePoint.cl = 0.43;
          latePoint.error = "later same-case unconverged history";
          const repairingEngine = {
            getJob: vi.fn(async () => structuredClone(status)),
            getExecutionStopProof: vi.fn(async () => structuredClone(proof)),
            getResult: vi
              .fn()
              .mockResolvedValueOnce({
                ...structuredClone(result),
                state: "running",
              })
              .mockResolvedValueOnce({
                ...structuredClone(result),
                state: "running",
              })
              .mockResolvedValue(lateResult),
            cancelJob: vi.fn(async () => ({
              job_id: foreignReply ? randomUUID() : executionId,
              cancelled: true,
            })),
          };
          const observation = observeProgressiveRemoteJob(
            transaction as unknown as DB,
            repairingEngine,
            executionId,
            { stop: true },
          );
          if (foreignReply) {
            await expect(observation).rejects.toThrow(
              "exact progressive execution",
            );
          } else {
            expect(await observation).toMatchObject({ stopped: true });
            const [sealed] =
              await transaction.execute(sql`SELECT report FROM progressive_worker_reports
            WHERE sim_job_id=${executionId}::uuid ORDER BY sequence DESC LIMIT 1`);
            expect(
              (sealed.report as unknown as { result: JobResult }).result,
            ).toEqual(normalizeProgressiveRemoteReportJson(lateResult));
            const finalPoint = (sealed.report as unknown as { result: JobResult })
              .result.polars[0].attempts![0];
            expect(finalPoint).toMatchObject({
              case_slug: result.polars[0].attempts![0].case_slug,
              aoa_deg: result.polars[0].attempts![0].aoa_deg,
              solver_active_seconds: 67,
              cl: 0.43,
              converged: false,
            });
            expect((sealed.report as unknown as { result: JobResult })
              .result.polars[0].attempts).toHaveLength(1);
          }
          expect(repairingEngine.cancelJob).toHaveBeenCalledTimes(1);
          throw restore;
        }),
      ).rejects.toBe(restore);
    }
  }
  engine.getExecutionStopProof.mockResolvedValueOnce({
    ...proof,
    job_id: randomUUID(),
  });
  await expect(
    observeProgressiveRemoteJob(db, engine, executionId, { stop: true }),
  ).rejects.toThrow("foreign execution-stop");
  expect(await solverQueuePressure(db, { jobIds: [executionId] })).toBe(
    remoteCpuBudget,
  );
  engine.getExecutionStopProof.mockResolvedValueOnce({
    ...proof,
    namespace_verified: false,
  });
  await expect(
    observeProgressiveRemoteJob(db, engine, executionId, { stop: true }),
  ).rejects.toThrow("verified execution-stop proof");
  expect(await solverQueuePressure(db, { jobIds: [executionId] })).toBe(
    remoteCpuBudget,
  );
  engine.getExecutionStopProof.mockResolvedValueOnce({
    ...proof,
    execution_stopped: false,
  });
  if (mode === "success") {
    engine.getResult.mockResolvedValueOnce({
      ...structuredClone(result),
      state: "running",
    });
    engine.getResult.mockResolvedValueOnce({
      ...structuredClone(result),
      state: "running",
    });
  }
  const stopped = await reconcileProgressiveRemoteWorker(
    db,
    engine as unknown as EngineClient,
    { jobIds: [executionId] },
  );
  expect(stopped).toMatchObject({
    inspected: 1,
    reported: 1,
    stopped: 1,
    errors: [],
  });
  if (mode === "success") {
    expect(await solverQueuePressure(db, { jobIds: [executionId] })).toBe(0);
    engine.getResult.mockResolvedValueOnce({
      ...structuredClone(result),
      state: "running",
    });
    expect(
      await reconcileProgressiveRemoteWorker(
        db,
        engine as unknown as EngineClient,
        {
          jobIds: [executionId],
        },
      ),
    ).toMatchObject({ inspected: 1, reported: 1, stopped: 1, errors: [] });
    const [latest] =
      await db.execute(sql`SELECT report FROM progressive_worker_reports
      WHERE sim_job_id = ${executionId}::uuid ORDER BY sequence DESC LIMIT 1`);
    expect((latest.report as { result: JobResult }).result.state).toBe(
      "cancelled",
    );
    const [projected] = await db.execute(sql`
      SELECT status, engine_state, error FROM sim_jobs WHERE id = ${executionId}::uuid
    `);
    expect(projected).toEqual({
      status: "cancelled",
      engine_state: "cancelled",
      error: "engine statusdiagnostic",
    });
  }
  expect(
    await reconcileProgressiveRemoteWorker(
      db,
      engine as unknown as EngineClient,
      { jobIds: [executionId] },
    ),
  ).toMatchObject({ inspected: 0, reported: 0, stopped: 0, errors: [] });
  expect(await solverQueuePressure(db, { jobIds: [executionId] })).toBe(0);
  const projections = await db.execute(sql`
    SELECT assignment_signature = report->>'assignmentSignature' AS assignment_matches,
      stopped_engine_job_id IS NOT DISTINCT FROM
        CASE WHEN report#>>'{stopProof,execution_stopped}' = 'true'
          THEN report#>>'{stopProof,job_id}' END AS stop_matches
    FROM progressive_worker_reports WHERE sim_job_id = ${executionId}::uuid
  `);
  expect(projections.length).toBeGreaterThan(0);
  expect(
    projections.every((row) => row.assignment_matches && row.stop_matches),
  ).toBe(true);
  await expect(
    db.execute(sql`
    UPDATE progressive_worker_reports SET stopped_engine_job_id = ${randomUUID()}
    WHERE sim_job_id = ${executionId}::uuid
  `),
  ).rejects.toThrow(
    'column "stopped_engine_job_id" can only be updated to DEFAULT',
  );
  if (mode === "timeout") expect(engine.getResult).not.toHaveBeenCalled();
  expect(engine.cancelJob).toHaveBeenCalledWith(
    executionId,
    expect.objectContaining({
      unregisteredExecution: {
        expected_engine: envelope.request.expected_engine,
        expected_execution_pool: envelope.request.expected_execution_pool,
      },
    }),
  );
  engine.cancelJob.mockClear();
  expect(
    await observeProgressiveRemoteJob(db, engine, executionId, { stop: true }),
  ).toMatchObject({ stopped: true, replayed: true });
  expect(engine.cancelJob).not.toHaveBeenCalled();
  engine.getExecutionStopProof.mockClear();
  engine.getExecutionStopProof.mockRejectedValueOnce(
    new EngineError("worker execution-stop inspection is unavailable", 503),
  );
  await expect(
    observeProgressiveRemoteJob(db, engine, executionId, { stop: true }),
  ).rejects.toThrow("worker execution-stop inspection is unavailable");
  expect(engine.getExecutionStopProof).toHaveBeenCalledOnce();
  const replayRollback = new Error("Restore unacknowledged observer reports");
  try {
    await expect(
      db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        const reports =
          await connection.execute(sql`SELECT sequence, content_signature
        FROM progressive_worker_reports WHERE sim_job_id = ${executionId}::uuid ORDER BY sequence`);
        for (const report of reports)
          await acknowledgeProgressiveWorkerReport(connection, {
            executionId,
            solverId: envelope.solverId,
            sequence: Number(report.sequence),
            contentSignature: String(report.content_signature),
          });
        engine.getExecutionStopProof.mockClear();
        engine.getExecutionStopProof.mockRejectedValueOnce(
          new EngineError(
            "worker execution-stop inspection is unavailable",
            503,
          ),
        );
        expect(
          await observeProgressiveRemoteJob(connection, engine, executionId, {
            stop: true,
          }),
        ).toMatchObject({ stopped: true, replayed: true });
        expect(engine.getExecutionStopProof).not.toHaveBeenCalled();
        throw replayRollback;
      }),
    ).rejects.toBe(replayRollback);
  } finally {
    engine.getExecutionStopProof
      .mockReset()
      .mockImplementation(async () => structuredClone(proof));
  }
  proof.observed_at = "2026-09-07T19:40:00Z";
  expect(
    await observeProgressiveRemoteJob(db, engine, executionId, { stop: true }),
  ).toMatchObject({ stopped: true, replayed: true });
  if (mode === "success") {
    const changed = structuredClone(result);
    changed.polars[0].attempts![0].cl = 0.987654;
    engine.getResult
      .mockResolvedValueOnce(changed)
      .mockResolvedValueOnce(changed);
    await expect(
      observeProgressiveRemoteJob(db, engine, executionId, { stop: true }),
    ).rejects.toThrow("Final remote execution evidence cannot change");
  }
  const [evidence] = await db.execute(
    sql`SELECT count(*)::integer AS count FROM results WHERE sim_job_id = ${executionId}::uuid`,
  );
  expect(evidence.count).toBe(0);
  if (mode === "success")
    await verifyProgressivePublicationOwner(db, executionId);
  if (mode === "success")
    await verifyProgressiveWorkerEvidence(
      db,
      engine as unknown as EngineClient,
      envelope,
    );
  if (mode === "success")
    await verifyProgressiveRestartRetention(db, executionId);
  await db.execute(
    sql`UPDATE sim_jobs SET engine_job_id = ${randomUUID()} WHERE id = ${executionId}::uuid`,
  );
  engine.getJob.mockClear();
  engine.cancelJob.mockClear();
  await expect(
    observeProgressiveRemoteJob(db, engine, executionId, { stop: true }),
  ).rejects.toThrow("Foreign engine identity");
  expect(engine.getJob).not.toHaveBeenCalled();
  expect(engine.cancelJob).not.toHaveBeenCalled();
  expect(await solverQueuePressure(db, { jobIds: [executionId] })).toBe(
    remoteCpuBudget,
  );
}
