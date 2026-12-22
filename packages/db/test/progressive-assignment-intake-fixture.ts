import { performance } from "node:perf_hooks";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { assignmentAdmissionFixture } from "../../../apps/api/test/progressive-assignment-admission-fixture";
import { readProgressiveAssignment } from "../../../apps/sweeper/src/progressive-assignment-read";
import { fetchProgressiveRemote } from "../../../apps/sweeper/src/progressive-remote-http";
import { runWithConcurrency } from "../../../apps/sweeper/src/reconcile";
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import type { DB } from "../src/client";
import {
  sealProgressiveRemoteExecution,
  type ProgressiveRemoteExecutionEnvelope,
} from "../src/progressive-remote-execution";
import { receiveProgressiveAssignmentPage } from "../../../apps/sweeper/src/progressive-remote-intake";
import { mirrorProgressiveRemoteJob } from "../../../apps/sweeper/src/progressive-remote-jobs";
import { receiveProgressiveCampaignAssignments } from "../../../apps/sweeper/src/remote-solver";
import type { EngineClient } from "../../engine-client/src";

export async function verifyProgressiveAssignmentIntake(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
) {
  const executionId = envelope.scope.executionId;
  const [settings] = await db.execute(
    sql`SELECT remote_solver_enabled, remote_solver_transfer_paused FROM sync_api_settings WHERE id = 1`,
  );
  const [originalCursor] = await db.execute(
    sql`SELECT * FROM progressive_worker_assignment_cursors WHERE settings_id = 1`,
  );
  const assignments = [
    envelope,
    ...Array.from({ length: 51 }, () => {
      const assignedId = randomUUID();
      return sealProgressiveRemoteExecution({
        solverId: envelope.solverId,
        promiseId: randomUUID(),
        scope: { ...envelope.scope, executionId: assignedId },
        request: { ...envelope.request, execution_id: assignedId },
      });
    }),
  ].sort((left, right) =>
    left.scope.executionId < right.scope.executionId ? -1 : 1,
  );
  const createdAtByExecutionId = new Map(
    assignments.map((item, index) => [
      item.scope.executionId,
      new Date(Date.UTC(2026, 0, 1, 0, 0, index)).toISOString(),
    ]),
  );
  const fullReads: string[] = [];
  const importedExecutionId = randomUUID();
  const importedPromiseId = randomUUID();
  const sourceFetcher: typeof fetch = async (input, options) => {
    const url = new URL(String(input));
    expect(options?.redirect).toBe("error");
    expect(options?.headers).toHaveProperty("x-xfoilfoam-solver-token");
    if (url.pathname.endsWith("/progressive-executions")) {
      expect(url.searchParams.get("limit")).toBe("50");
      expect(url.searchParams.has("currentCampaignOnly")).toBe(false);
      const beforeCreatedAt = url.searchParams.get("beforeCreatedAt");
      const after = url.searchParams.get("after");
      const afterCreatedAt = url.searchParams.get("afterCreatedAt");
      const cycleStartedAt =
        beforeCreatedAt ?? new Date(Date.UTC(2026, 0, 1, 0, 1)).toISOString();
      const remaining = assignments.filter((item) => {
        const createdAt = createdAtByExecutionId.get(item.scope.executionId)!;
        if (createdAt > cycleStartedAt) return false;
        if (after === null || afterCreatedAt === null) return true;
        return (
          createdAt > afterCreatedAt ||
          (createdAt === afterCreatedAt && item.scope.executionId > after)
        );
      });
      const page = remaining
        .sort((left, right) => {
          const createdAt = createdAtByExecutionId.get(left.scope.executionId)!;
          const otherCreatedAt = createdAtByExecutionId.get(
            right.scope.executionId,
          )!;
          return createdAt.localeCompare(otherCreatedAt);
        })
        .slice(0, 50);
      return Response.json({
        cycleStartedAt,
        items: page.map((item) => ({
          executionId: item.scope.executionId,
          promiseId: item.promiseId,
          contentSignature: item.contentSignature,
          cpuSlots: item.request.resources?.solver_processes ?? 1,
          createdAt: createdAtByExecutionId.get(item.scope.executionId),
        })),
        nextCursor:
          remaining.length > 50 ? page.at(-1)!.scope.executionId : null,
        nextCreatedAt:
          remaining.length > 50
            ? createdAtByExecutionId.get(page.at(-1)!.scope.executionId)
            : null,
      });
    }
    const assignedId = url.pathname.split("/").at(-1)!;
    fullReads.push(assignedId);
    const assigned = assignments.find(
      (item) => item.scope.executionId === assignedId,
    );
    if (!assigned) throw new Error("Unexpected isolated assignment URL");
    return Response.json({
      assignment: {
        envelope: assigned,
        promise: { id: assigned.promiseId },
        executionStopped: assignedId !== executionId,
      },
    });
  };
  const gate = await assignmentAdmissionFixture(sourceFetcher);
  const fetcher = gate.fetcher;
  const receive = vi.fn(
    async (document: { envelope: ProgressiveRemoteExecutionEnvelope }) => {
      await mirrorProgressiveRemoteJob(db, {
        envelope: document.envelope,
        assignment: {
          solverId: envelope.solverId,
          promiseId: envelope.promiseId,
          executionId,
          contentSignature: envelope.contentSignature,
        },
      });
    },
  );
  try {
    await db.execute(
      sql`UPDATE sync_api_settings SET remote_solver_enabled = true, remote_solver_transfer_paused = false WHERE id = 1`,
    );
    await db.execute(
      sql`DELETE FROM progressive_worker_assignment_cursors WHERE settings_id = 1`,
    );
    const removed =
      await db.execute(sql`DELETE FROM sim_jobs WHERE id = ${executionId}::uuid
      AND NOT EXISTS (SELECT 1 FROM progressive_worker_submission_intents WHERE sim_job_id = ${executionId}::uuid) RETURNING id`);
    expect(removed).toHaveLength(1);
    // Compare the old 32-way burst with the shared reader using the same real
    // hub gate, immutable physical assignments, retries and eventual outcomes.
    const benchmarkGate = await assignmentAdmissionFixture(sourceFetcher, 500);
    const measurements: Array<Record<string, unknown>> = [];
    try {
      for (const limited of [false, true]) {
        const before = benchmarkGate.stats();
        const started = performance.now();
        const found = new Map<string, string>();
        let errors = 0, rounds = 0;
        while (found.size < assignments.length && rounds++ < 12) {
          await runWithConcurrency(assignments.filter(item => !found.has(item.scope.executionId)), 32, async (item) => {
            const signal = AbortSignal.timeout(30_000);
            const request = () => fetchProgressiveRemote(benchmarkGate.fetcher,
              `https://assignment-fixture.invalid/api/sync/v1/progressive-executions/${item.scope.executionId}`, {
                redirect: "error", signal, headers: { "x-xfoilfoam-solver-token": "isolated-fixture" },
              });
            const consume = async (response: Response) => {
              const body = await response.json();
              if (!response.ok) { errors++; return; }
              expect(body.assignment.envelope).toEqual(item);
              found.set(item.scope.executionId, body.assignment.envelope.contentSignature);
            };
            if (limited) await readProgressiveAssignment(db,
              "https://assignment-fixture.invalid/api/sync/v1", signal, request, consume);
            else await consume(await request());
          });
        }
        expect(found.size).toBe(assignments.length);
        expect([...found.entries()].sort()).toEqual(assignments.map(item =>
          [item.scope.executionId, item.contentSignature]).sort());
        const after = benchmarkGate.stats();
        measurements.push({ limited, elapsedMs: Math.round(performance.now()-started),
          admitted: after.admitted-before.admitted, refused: after.refused-before.refused,
          maxActive: after.maxActive, errors, rounds, outcomes: found.size, handlerDelayMs: 500, dispatchConcurrency: 32 });
        if (limited) {
          expect(after.refused-before.refused).toBe(0);
          expect(errors).toBe(0);
        } else expect(after.refused-before.refused).toBeGreaterThan(0);
      }
      expect(benchmarkGate.stats().maxActive).toBe(1);
      console.log("assignment-backpressure-paired", JSON.stringify(measurements));
      if (process.env.DEVCOORDINATOR_OUTPUT_DIR)
        await writeFile(join(process.env.DEVCOORDINATOR_OUTPUT_DIR, "assignment-backpressure.json"),
          JSON.stringify({ fixture: "52 exact physical assignments; 51 stopped, one mirror", measurements }, null, 2));
    } finally { await benchmarkGate.close(); }
    fullReads.length = 0;
    for (const expectedSeen of [50, 2]) {
      const receipt = await receiveProgressiveAssignmentPage(
        db,
        receive,
        fetcher,
      );
      expect(receipt).toMatchObject({
        seen: expectedSeen,
        cursorAdvanced: true,
        errors: [],
      });
    }
    expect(receive).toHaveBeenCalledTimes(1);
    expect(fullReads).toHaveLength(52);
    const [wrapped] = await db.execute(
      sql`SELECT after_execution_id FROM progressive_worker_assignment_cursors WHERE settings_id = 1`,
    );
    expect(wrapped.after_execution_id).toBeNull();
    const repeated = [];
    for (const expectedSeen of [50, 2]) {
      const receipt = await receiveProgressiveAssignmentPage(
        db,
        receive,
        fetcher,
      );
      expect(receipt.seen).toBe(expectedSeen);
      repeated.push(receipt);
    }
    expect(repeated.reduce((total, item) => total + item.existing, 0)).toBe(1);
    expect(receive).toHaveBeenCalledTimes(1);
    expect(fullReads.filter((id) => id === executionId)).toHaveLength(1);
    const readCursor = () =>
      db.execute(sql`SELECT * FROM progressive_worker_assignment_cursors
      WHERE settings_id = 1`);
    const pageItems = assignments.slice(0, 2).map((item) => ({
      executionId: item.scope.executionId,
      promiseId: item.promiseId,
      contentSignature: item.contentSignature,
      createdAt: createdAtByExecutionId.get(item.scope.executionId),
    }));
    for (const malformed of [
      { items: pageItems.toReversed(), nextCursor: null },
      { items: [pageItems[0], pageItems[0]], nextCursor: null },
      { items: [], nextCursor: 123 },
      { items: [] },
      {
        items: Array.from({ length: 51 }, () => pageItems[0]),
        nextCursor: null,
      },
    ]) {
      const beforeCursor = await readCursor();
      const received = receive.mock.calls.length;
      const fetchPage = vi.fn(async () => Response.json(malformed));
      await expect(
        receiveProgressiveAssignmentPage(db, receive, fetchPage),
      ).rejects.toThrow(/invalid assignment page|unordered or malformed/);
      expect(fetchPage).toHaveBeenCalledOnce();
      expect(receive).toHaveBeenCalledTimes(received);
      expect(await readCursor()).toEqual(beforeCursor);
    }
    const [source] =
      await db.execute(sql`SELECT airfoil.slug, airfoil.name, airfoil.source, airfoil.point_format, airfoil.points,
      revision.signature_hash, revision.snapshot FROM sim_jobs job JOIN airfoils airfoil ON airfoil.id = job.airfoil_id
      JOIN simulation_preset_revisions revision ON revision.id = job.simulation_preset_revision_id WHERE job.id = ${executionId}::uuid`);
    const importedEnvelope = sealProgressiveRemoteExecution({
      solverId: envelope.solverId,
      promiseId: importedPromiseId,
      scope: { ...envelope.scope, executionId: importedExecutionId },
      request: { ...envelope.request, execution_id: importedExecutionId },
    });
    const recoveryQueries: URL[] = [];
    const recoveryFetcher: typeof fetch = async (input, options) => {
      const url = new URL(String(input));
      if (url.pathname.endsWith("/progressive-executions")) {
        recoveryQueries.push(url);
        expect(url.searchParams.get("limit")).toBe("4");
        expect(url.searchParams.get("expiredPending")).toBe("true");
        const offset = url.searchParams.has("after") ? 4 : 0;
        const items = assignments
          .slice(offset, Math.min(offset + 4, 6))
          .map((item) => ({
            executionId: item.scope.executionId,
            promiseId: item.promiseId,
            contentSignature: item.contentSignature,
            createdAt: createdAtByExecutionId.get(item.scope.executionId),
          }));
        return Response.json({
          items,
          cycleStartedAt: new Date(Date.UTC(2026, 0, 1, 0, 1)).toISOString(),
          nextCursor: offset === 0 ? items.at(-1)!.executionId : null,
          nextCreatedAt: offset === 0 ? items.at(-1)!.createdAt : null,
        });
      }
      // One refusal must not monopolize subsequent bounded recovery pages.
      if (url.pathname.endsWith(assignments[0]!.scope.executionId))
        return Response.json({ error: "retained refusal" }, { status: 409 });
      const response = await fetcher(input, options);
      const body = await response.json();
      body.assignment.executionStopped = true;
      return Response.json(body);
    };
    const normalCursor = await readCursor();
    for (const expectedSeen of [4, 2, 4]) {
      const receipt = await receiveProgressiveAssignmentPage(
        db,
        receive,
        recoveryFetcher,
        { expiredPending: true },
      );
      expect(receipt.seen).toBe(expectedSeen);
      expect(receipt.errors).toHaveLength(expectedSeen === 4 ? 1 : 0);
      expect(await readCursor()).toEqual(normalCursor);
    }
    expect(recoveryQueries[0]!.searchParams.has("after")).toBe(false);
    expect(recoveryQueries[1]!.searchParams.get("after")).toBe(
      assignments[3]!.scope.executionId,
    );
    expect(recoveryQueries[2]!.searchParams.has("after")).toBe(false);
    const proof = {
      version: 1,
      job_id: importedExecutionId,
      execution_stopped: true,
      producer_stopped: true,
      namespace_verified: true,
      remaining: [],
      observed_at: new Date().toISOString(),
      error: null,
      fence: "cancel_marker",
      ownership_basis: "never_started_cancellation_fence",
    };
    const engine = {
      getExecutionStopProof: vi.fn(async () => proof),
      getJob: vi.fn(async () => ({
        job_id: importedExecutionId,
        state: "cancelled",
        completed_cases: 0,
        total_cases: 0,
      })),
    } as unknown as EngineClient;
    const imported = await receiveProgressiveCampaignAssignments(
      db,
      engine,
      async (url) => {
        if (String(url).includes("?limit="))
          return Response.json({
            items: [
              {
                executionId: importedExecutionId,
                promiseId: importedPromiseId,
                contentSignature: importedEnvelope.contentSignature,
                createdAt: new Date(Date.UTC(2026, 0, 1)).toISOString(),
              },
            ],
            cycleStartedAt: new Date(Date.UTC(2026, 0, 1, 0, 1)).toISOString(),
            nextCursor: null,
            nextCreatedAt: null,
          });
        return Response.json({
          assignment: {
            envelope: importedEnvelope,
            executionStopped: false,
            promise: {
              id: importedPromiseId,
              status: "expired",
              expired: true,
              expiresAt: new Date(Date.now() - 1000).toISOString(),
              airfoil: {
                slug: source.slug,
                name: source.name,
                source: source.source,
                pointFormat: source.point_format,
                points: source.points,
              },
              setupRevision: {
                signatureHash: source.signature_hash,
                snapshot: source.snapshot,
              },
              aoas: envelope.scope.units.map((unit) => unit.alpha),
            },
          },
        });
      },
    );
    expect(imported).toMatchObject({ seen: 1, mirrored: 1, errors: [] });
    const [importedJob] =
      await db.execute(sql`SELECT job.request_payload, promise.status FROM sim_jobs job
      JOIN sync_sweep_promises promise ON promise.id = ${importedPromiseId}::uuid WHERE job.id = ${importedExecutionId}::uuid`);
    expect(importedJob.status).toBe("expired");
    expect(
      (importedJob.request_payload as Record<string, unknown>).engineRequest,
    ).toEqual(importedEnvelope.request);
    const [noExecution] = await db.execute(sql`SELECT
      (SELECT count(*)::integer FROM results WHERE sim_job_id = ${importedExecutionId}::uuid) AS points,
      (SELECT count(*)::integer FROM progressive_worker_submission_intents WHERE sim_job_id = ${importedExecutionId}::uuid) AS intents,
      (SELECT count(*)::integer FROM progressive_worker_reports WHERE sim_job_id = ${importedExecutionId}::uuid) AS reports`);
    expect(noExecution).toEqual({ points: 0, intents: 0, reports: 1 });
    await expect(
      receiveProgressiveAssignmentPage(db, receive, async () =>
        Response.json({
          items: [],
          cycleStartedAt: new Date(Date.UTC(2026, 0, 1, 0, 1)).toISOString(),
          nextCursor: randomUUID(),
          nextCreatedAt: new Date(Date.UTC(2026, 0, 1)).toISOString(),
        }),
      ),
    ).rejects.toThrow("cursor would skip");
    const futureCursor = "ffffffff-ffff-ffff-ffff-ffffffffffff";
    const changed = await receiveProgressiveAssignmentPage(
      db,
      receive,
      async () => {
        await db.execute(
          sql`UPDATE progressive_worker_assignment_cursors SET after_execution_id = ${futureCursor}::uuid WHERE settings_id = 1`,
        );
        return Response.json({
          items: [],
          cycleStartedAt: new Date(Date.UTC(2026, 0, 1, 0, 1)).toISOString(),
          nextCursor: null,
          nextCreatedAt: null,
        });
      },
    );
    expect(changed.cursorAdvanced).toBe(false);
    const [kept] = await db.execute(
      sql`SELECT after_execution_id FROM progressive_worker_assignment_cursors WHERE settings_id = 1`,
    );
    expect(kept.after_execution_id).toBe(futureCursor);
  } finally {
    await gate.close();
    await db.execute(
      sql`DELETE FROM progressive_worker_reports WHERE sim_job_id = ${importedExecutionId}::uuid`,
    );
    await db.execute(
      sql`DELETE FROM sim_jobs WHERE id = ${importedExecutionId}::uuid`,
    );
    await db.execute(
      sql`DELETE FROM sync_sweep_promises WHERE id = ${importedPromiseId}::uuid`,
    );
    await db.execute(sql`UPDATE sync_api_settings SET remote_solver_enabled = ${settings.remote_solver_enabled},
      remote_solver_transfer_paused = ${settings.remote_solver_transfer_paused} WHERE id = 1`);
    await db.execute(
      sql`DELETE FROM progressive_worker_assignment_cursors WHERE settings_id = 1`,
    );
    if (originalCursor)
      await db.execute(sql`INSERT INTO progressive_worker_assignment_cursors
      (settings_id, solver_id, upstream_base_url, cycle_started_at, after_created_at, after_execution_id, updated_at) VALUES
      (1, ${originalCursor.solver_id}::uuid, ${originalCursor.upstream_base_url},
        ${originalCursor.cycle_started_at}::timestamptz,
        ${originalCursor.after_created_at}::timestamptz,
        ${originalCursor.after_execution_id}::uuid,
        ${originalCursor.updated_at}::timestamptz)`);
  }
}
