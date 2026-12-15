import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import type { DB } from "../src/client";
import type { ProgressiveCfdLease } from "../src/progressive-cfd";
import type { EngineExecutionStopProof, PolarRequest } from "../../engine-client/src/types";
import { EngineClient } from "../../engine-client/src/client";
import { claimProgressiveCfdBatch } from "../src/progressive-cfd";
import { acknowledgeProgressiveCfdExecutionStop, settleProgressiveCfdExecution } from "../src/progressive-cfd-settlement";
import { analysisContentHash } from "../src/analysis-target";
import { sealProgressiveRemoteExecution } from "../src/progressive-remote-execution";
import { bindProgressiveRemoteDispatch } from "../src/progressive-remote-dispatch";
import { authorizeProgressiveRemoteStart } from "../src/progressive-remote-start";
import { readProgressiveRemoteContinuation } from "../src/progressive-remote-continuation";
import { progressiveCheckpointRetentionHoldSql } from "../src/progressive-checkpoint-authority";
import { prepareProgressiveRemoteDispatch } from "../../../apps/sweeper/src/progressive-remote-admission";
import { admitProgressiveCfdBatch } from "../../../apps/sweeper/src/progressive-admission";
import { REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION } from "../../../apps/sweeper/src/build-request";
import { verifyRegisteredCheckpointRetention } from "../../../apps/api/test/registered-checkpoint-retention-fixture";

type Source = {
  campaignId: string;
  engineJobId: string;
  leases: ProgressiveCfdLease[];
  composed: { jobId: string; request: PolarRequest };
  save(seconds: unknown, regime: "urans", alpha: number, payload: Record<string, unknown>): Promise<string>;
  record(ids: string[]): Promise<unknown>;
};

/** Use the existing campaign/evidence fixture, then exercise the real claim,
 * composition, dispatch, start and submission controllers. Only the external
 * engine submission is intercepted; database ownership and receipts are real. */
export async function verifyProgressiveCheckpointAuthority(
  db: DB,
  source: Source,
  remoteSource: boolean,
  stopProof: (id: string) => EngineExecutionStopProof,
) {
  const lease = source.leases[0];
  const resultId = await source.save(lease.remainingActiveSeconds, "urans", lease.alpha, {
    fidelity: "urans_full",
    force_history: { t: [0, 0.1, 0.2], cl: [0.2, 0.3, 0.2], cd: [0.02, 0.03, 0.02], cm: [0, 0.01, 0] },
    continuation_transient_subdir: "transient_a5",
  });
  await db.execute(sql`UPDATE result_attempts SET engine_case_slug='c1_u90',
    error='URANS integration stopped by the wall-clock budget guard',
    quality_warnings=ARRAY['stopped by the wall-clock budget guard']::text[] WHERE id=${resultId}::uuid`);
  await source.record([resultId]);

  const rollback = new Error("restore checkpoint authority integration fixture");
  try {
    await db.transaction(async raw => {
      const tx = raw as unknown as DB;
      const solverId = randomUUID();
      const otherSolverId = randomUUID();
      await tx.execute(sql`UPDATE sweeper_state SET enabled=true,admission_fence_active=false,
        disk_admission_blocked=false,cpu_slots=8,max_concurrent_jobs=8 WHERE id=1`);
      await tx.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_enabled=false WHERE id=1`);
      await tx.execute(sql`INSERT INTO sync_api_permissions(data_type,can_fetch,can_push)
        VALUES ('sweeps',true,true),('polars',true,true) ON CONFLICT(data_type)
        DO UPDATE SET can_fetch=true,can_push=true`);
      await tx.execute(sql`UPDATE solver_execution_pools SET enabled=true WHERE id=(
        SELECT solver_execution_pool_id FROM sim_jobs WHERE id=${source.composed.jobId}::uuid)`);
      const capability = {
        version: 1, solverBudgetVersion: 2, meshRecoveryVersion: 1, checkpointArchiveVersion: 1,
        uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION, localTimeStepVersion: 1,
        engine: source.composed.request.expected_engine,
        executionPools: [source.composed.request.expected_execution_pool],
      };
      for (const id of [solverId, otherSolverId])
        await tx.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget,
          max_active_polar_promises,auth_token_hash,credential_version,last_heartbeat_at,metadata)
          VALUES (${id}::uuid,${randomUUID()},'isolated checkpoint authority worker',96,96,96,
            ${"a".repeat(64)},1,clock_timestamp(),${JSON.stringify({ progressiveExecution: capability,
              progressiveExecutionObservedAt: new Date().toISOString() })}::jsonb)`);

      // Reconstruct the persisted source authority before settling its final
      // evidence. Worker UUIDs and the immutable envelope remain exact.
      if (remoteSource) {
        const [job] = await tx.execute(sql`SELECT airfoil_id,simulation_preset_revision_id,request_payload
          FROM sim_jobs WHERE id=${source.composed.jobId}::uuid`);
        const promiseId = randomUUID();
        const envelope = sealProgressiveRemoteExecution({ solverId, promiseId,
          request: source.composed.request,
          scope: (job.request_payload as Record<string, unknown>).progressive });
        await tx.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,
          simulation_preset_revision_id,aoa_count,"expiresAt",status)
          VALUES (${promiseId}::uuid,${solverId}::uuid,${job.airfoil_id}::uuid,
            ${job.simulation_preset_revision_id}::uuid,1,clock_timestamp()+interval '1 hour','cancelled')`);
        await tx.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,
          content_signature,envelope) VALUES (${source.composed.jobId}::uuid,${promiseId}::uuid,${solverId}::uuid,1,
          ${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
        // Until settlement creates the allocation, the producer's running hub
        // attempt protects saved state without blocking ordinary archive custody.
        await verifyRegisteredCheckpointRetention(tx, source.composed.jobId, true, false);
      }
      await acknowledgeProgressiveCfdExecutionStop(tx, { simJobId: source.composed.jobId,
        proof: stopProof(source.engineJobId) });
      await tx.execute(sql`UPDATE sim_jobs SET status='failed',engine_state='failed',"ingestedAt"=clock_timestamp()
        WHERE id=${source.composed.jobId}::uuid`);
      expect(await settleProgressiveCfdExecution(tx, source.composed.jobId))
        .toMatchObject({ complete: 0, retry: 1, gaps: 0 });
      const [extension] = await tx.execute(sql`SELECT * FROM progressive_cfd_budget_extensions WHERE unit_id=${lease.id}::uuid`);
      expect(extension).toMatchObject({ state: "pending", source_attempt_token: lease.token,
        source_result_attempt_id: resultId, source_engine_job_id: source.engineJobId, source_engine_case_slug: "c1_u90" });
      const originalSource = await tx.execute(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(receipt) AS receipt,
        source.request_payload FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
        JOIN sim_jobs source ON source.id=raw.sim_job_id WHERE raw.id=${resultId}::uuid`);
      const originalSourceDigest = analysisContentHash(originalSource);
      const held = async () => {
        const [state] = await tx.execute(sql`SELECT ${progressiveCheckpointRetentionHoldSql(sql`${source.composed.jobId}`, sql`${source.engineJobId}`)} AS held`);
        return state.held;
      };
      expect(await held()).toBe(true);
      if (remoteSource) await verifyRegisteredCheckpointRetention(tx, source.composed.jobId, true);
      expect(await tx.execute(sql`SELECT id FROM sim_jobs
        WHERE parent_job_id=${source.composed.jobId}::uuid`)).toEqual([]);
      const claimInput = { owner: "checkpoint-authority-integration", leaseSeconds: 120,
        solverBudgetVersion: 2, localTimeStepVersion: 1, preferredWorkId: lease.workId };
      const history = () => tx.execute(sql`SELECT token,outcome,active_seconds FROM progressive_cfd_attempts
        WHERE unit_id=${lease.id}::uuid ORDER BY token`);
      const beforeClaims = await history();
      expect(await claimProgressiveCfdBatch(tx, { ...claimInput, remoteSolverId: otherSolverId })).toEqual([]);
      expect(await claimProgressiveCfdBatch(tx, { ...claimInput,
        ...(remoteSource ? {} : { remoteSolverId: solverId }) })).toEqual([]);
      expect(await history()).toEqual(beforeClaims);
      expect(await prepareProgressiveRemoteDispatch(tx, otherSolverId)).toMatchObject({ kind: "waiting" });
      const previewRollback = new Error("restore unbound checkpoint claim");
      try {
        await tx.transaction(async previewRaw => {
          const preview = previewRaw as unknown as DB;
          expect(await claimProgressiveCfdBatch(preview, { ...claimInput,
            ...(remoteSource ? { remoteSolverId: solverId } : {}) })).toHaveLength(1);
          expect(await preview.execute(sql`SELECT state FROM progressive_cfd_budget_extensions WHERE unit_id=${lease.id}::uuid`))
            .toEqual([{ state: "claimed" }]);
          expect(await preview.execute(sql`SELECT id FROM sim_jobs WHERE parent_job_id=${source.composed.jobId}::uuid`)).toEqual([]);
          const [retained] = await preview.execute(sql`SELECT ${progressiveCheckpointRetentionHoldSql(sql`${source.composed.jobId}`, sql`${source.engineJobId}`)} AS held`);
          expect(retained.held).toBe(true);
          if (remoteSource) await verifyRegisteredCheckpointRetention(preview, source.composed.jobId, true);
          throw previewRollback;
        });
      } catch (error) { if (error !== previewRollback) throw error; }
      const mismatchRollback = new Error("restore damaged checkpoint identity");
      try {
        await tx.transaction(async mismatchRaw => {
          const mismatch = mismatchRaw as unknown as DB;
          await mismatch.execute(sql`UPDATE progressive_cfd_budget_extensions SET source_engine_job_id=${randomUUID()}
            WHERE unit_id=${lease.id}::uuid`);
          expect(await claimProgressiveCfdBatch(mismatch, claimInput)).toEqual([]);
          expect(await claimProgressiveCfdBatch(mismatch, { ...claimInput, remoteSolverId: solverId })).toEqual([]);
          const [retained] = await mismatch.execute(sql`SELECT ${progressiveCheckpointRetentionHoldSql(sql`${source.composed.jobId}`, sql`${source.engineJobId}`)} AS held`);
          expect(retained.held).toBe(true);
          throw mismatchRollback;
        });
      } catch (error) { if (error !== mismatchRollback) throw error; }

      let childId: string;
      let request: PolarRequest;
      if (remoteSource) {
        // Even the exact owner must advertise the archived-checkpoint reader
        // before admission can spend this continuation's single claim.
        await tx.execute(sql`UPDATE registered_remote_solvers
          SET metadata=metadata #- '{progressiveExecution,checkpointArchiveVersion}'
          WHERE id=${solverId}::uuid`);
        expect(await prepareProgressiveRemoteDispatch(tx, solverId)).toMatchObject({ kind: "waiting" });
        expect(await history()).toEqual(beforeClaims);
        expect(await tx.execute(sql`SELECT * FROM progressive_cfd_budget_extensions WHERE unit_id=${lease.id}::uuid`))
          .toEqual([extension]);
        expect(await tx.execute(sql`SELECT id FROM sim_jobs WHERE parent_job_id=${source.composed.jobId}::uuid`))
          .toEqual([]);
        await tx.execute(sql`UPDATE registered_remote_solvers
          SET metadata=jsonb_set(metadata,'{progressiveExecution,checkpointArchiveVersion}','1'::jsonb)
          WHERE id=${solverId}::uuid`);
        const prepared = await prepareProgressiveRemoteDispatch(tx, solverId);
        expect(prepared.kind).toBe("prepared");
        if (prepared.kind !== "prepared") throw new Error("Original checkpoint owner did not receive its continuation");
        childId = prepared.envelope.scope.executionId;
        request = prepared.envelope.request;
        const identity = { solverId, executionId: childId, contentSignature: prepared.envelope.contentSignature };
        expect(await authorizeProgressiveRemoteStart(tx, identity)).toMatchObject({ kind: "authorized" });
        expect(await readProgressiveRemoteContinuation(tx, identity)).toMatchObject({ kind: "continue" });
        expect(await bindProgressiveRemoteDispatch(tx, { simJobId: childId, solverId,
          promiseId: prepared.envelope.promiseId })).toMatchObject({ replayed: true });
        // A disabled transfer permission still wins over correct checkpoint ownership.
        await tx.execute(sql`UPDATE sync_api_permissions SET can_push=false WHERE data_type='polars'`);
        expect(await authorizeProgressiveRemoteStart(tx, identity)).toMatchObject({ kind: "wait" });
        await tx.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type='polars'`);
      } else {
        const engine = new EngineClient("http://unused.invalid");
        const submit = vi.spyOn(engine, "submitPolar").mockImplementation(async submitted => ({
          job_id: submitted.execution_id!, state: "pending", total_cases: 1, completed_cases: 0,
        }) as never);
        try {
          // HZ has free slots and fresh credentials, but only the hub owns this source.
          expect(await admitProgressiveCfdBatch(tx, engine, { owner: claimInput.owner,
            meshRecoveryVersion: 1, uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION,
            solverBudgetVersion: 2, localTimeStepVersion: 1 }))
            .toMatchObject({ kind: "attempted", outcome: { kind: "submitted" } });
          expect(submit).toHaveBeenCalledTimes(1);
          request = submit.mock.calls[0][0];
          childId = request.execution_id!;
        } finally { submit.mockRestore(); }
        expect(await tx.execute(sql`SELECT sim_job_id FROM progressive_remote_dispatches WHERE sim_job_id=${childId}::uuid`))
          .toEqual([]);
        // Binding cannot turn a native checkpoint into a new remote assignment.
        await tx.execute(sql`UPDATE sim_jobs SET status='pending',engine_job_id=NULL,engine_state=NULL WHERE id=${childId}::uuid`);
        const promiseId = randomUUID();
        await expect(bindProgressiveRemoteDispatch(tx, { simJobId: childId, solverId, promiseId }))
          .rejects.toThrow("checkpoint");
        const [child] = await tx.execute(sql`SELECT airfoil_id,simulation_preset_revision_id,request_payload,
          admission_cpu_slots FROM sim_jobs WHERE id=${childId}::uuid`);
        const envelope = sealProgressiveRemoteExecution({ solverId, promiseId, request,
          scope: (child.request_payload as Record<string, unknown>).progressive });
        // Model an already persisted bad dispatch from the previous release:
        // neither a fresh start nor an old valid start receipt may keep it alive.
        await tx.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,
          simulation_preset_revision_id,aoa_count,"expiresAt") VALUES (${promiseId}::uuid,${solverId}::uuid,
          ${child.airfoil_id}::uuid,${child.simulation_preset_revision_id}::uuid,1,clock_timestamp()+interval '1 hour')`);
        await tx.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,
          content_signature,envelope) VALUES (${childId}::uuid,${promiseId}::uuid,${solverId}::uuid,
          ${child.admission_cpu_slots},${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
        const identity = { solverId, executionId: childId, contentSignature: envelope.contentSignature };
        expect(await authorizeProgressiveRemoteStart(tx, identity))
          .toMatchObject({ kind: "stop", reason: expect.stringContaining("checkpoint") });
        const authorizedAt = new Date().toISOString();
        await tx.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{remoteStartAuthorization}',
          ${JSON.stringify({ kind: "authorized", executionId: identity.executionId,
            contentSignature: identity.contentSignature, authorizedAt,
            expiresAt: new Date(Date.parse(authorizedAt) + 60_000).toISOString() })}::jsonb) WHERE id=${childId}::uuid`);
        expect(await readProgressiveRemoteContinuation(tx, identity))
          .toMatchObject({ kind: "stop", reason: expect.stringContaining("checkpoint") });
      }
      expect(request.continue_from).toEqual({ engine_job_id: source.engineJobId, case_slug: "c1_u90" });
      for (const key of ["expected_engine", "airfoil", "fluid", "flow_state", "roughness", "mesh",
        "urans_mesh", "urans_precalc_mesh", "solver", "speeds", "chord_lengths"] as const)
        expect(request[key]).toEqual(source.composed.request[key]);
      expect(request.budget_override_s).toBe(Number(extension.extension_seconds));
      expect(request.resources?.case_solver_budget_seconds).toBe(Number(extension.extension_seconds));
      expect(await held()).toBe(true);
      expect(await tx.execute(sql`SELECT state FROM progressive_cfd_budget_extensions WHERE unit_id=${lease.id}::uuid`))
        .toEqual([{ state: "claimed" }]);

      // Reconstruct the historical wrong-host, zero-work stop. The real
      // settlement controller exhausts the existing allocation; retention
      // must preserve its producer until the explicit bounded rearm decides.
      if (remoteSource) {
        const [dispatch] = await tx.execute(sql`SELECT promise_id,envelope,cpu_slots FROM progressive_remote_dispatches WHERE sim_job_id=${childId}::uuid`);
        const original = dispatch.envelope as { scope: unknown; request: PolarRequest };
        const wrongHost = sealProgressiveRemoteExecution({ solverId: otherSolverId, promiseId: String(dispatch.promise_id),
          scope: original.scope, request: original.request });
        await tx.execute(sql`UPDATE sync_sweep_promises SET registered_solver_id=${otherSolverId}::uuid,status='cancelled'
          WHERE id=${dispatch.promise_id}::uuid`);
        await tx.execute(sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${childId}::uuid`);
        await tx.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
          VALUES (${childId}::uuid,${dispatch.promise_id}::uuid,${otherSolverId}::uuid,${dispatch.cpu_slots},
            ${wrongHost.contentSignature},${JSON.stringify(wrongHost)}::jsonb)`);
      }
      await tx.execute(sql`UPDATE sim_jobs SET engine_job_id=id::text,status='failed',engine_state='failed',completed_cases=0,
        "ingestedAt"=clock_timestamp(),error='continuation_source_permanent: continuation source case directory not found'
        WHERE id=${childId}::uuid`);
      await acknowledgeProgressiveCfdExecutionStop(tx, { simJobId: childId, proof: stopProof(childId) });
      expect(await settleProgressiveCfdExecution(tx, childId)).toMatchObject({ gaps: 1 });
      expect(await tx.execute(sql`SELECT state FROM progressive_cfd_budget_extensions WHERE unit_id=${lease.id}::uuid`))
        .toEqual([{ state: "exhausted" }]);
      expect(await held()).toBe(true);
      if (remoteSource) await verifyRegisteredCheckpointRetention(tx, source.composed.jobId, true);
      const failedToken = (await tx.execute(sql`SELECT claim_attempt_token FROM progressive_cfd_budget_extensions WHERE unit_id=${lease.id}::uuid`))[0].claim_attempt_token;
      for (const change of ["same-host", "spent", "closed-scope"] as const) {
        const restore = new Error("restore retention exclusion " + change);
        try {
          await tx.transaction(async nested => {
            const check = nested as unknown as DB;
            if (change === "spent")
              await check.execute(sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE token=${failedToken}::uuid`);
            else if (change === "closed-scope")
              await check.execute(sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${lease.generationId}::uuid`);
            else if (remoteSource) {
              const [d] = await check.execute(sql`SELECT promise_id,cpu_slots,envelope FROM progressive_remote_dispatches WHERE sim_job_id=${childId}::uuid`);
              const old = d.envelope as { scope: unknown; request: PolarRequest };
              const sameHost = sealProgressiveRemoteExecution({ solverId, promiseId: String(d.promise_id), scope: old.scope, request: old.request });
              await check.execute(sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${childId}::uuid`);
              await check.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
                VALUES (${childId}::uuid,${d.promise_id}::uuid,${solverId}::uuid,${d.cpu_slots},
                  ${sameHost.contentSignature},${JSON.stringify(sameHost)}::jsonb)`);
            }
            else await check.execute(sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${childId}::uuid`);
            const [state] = await check.execute(sql`SELECT ${progressiveCheckpointRetentionHoldSql(sql`${source.composed.jobId}`, sql`${source.engineJobId}`)} AS held`);
            expect(state.held).toBe(false);
            if (remoteSource) await verifyRegisteredCheckpointRetention(check, source.composed.jobId, false);
            throw restore;
          });
        } catch (error) { if (error !== restore) throw error; }
      }
      // Rearm is an operator action owned by Mill. Pending is its existing
      // handoff state; the hold must bridge exhausted -> pending without a gap.
      await tx.execute(sql`UPDATE progressive_cfd_budget_extensions SET state='pending',claim_attempt_token=NULL,
        claimed_at=NULL,consumed_at=NULL WHERE unit_id=${lease.id}::uuid`);
      expect(await held()).toBe(true);
      if (remoteSource) await verifyRegisteredCheckpointRetention(tx, source.composed.jobId, true);
      const retainedSource = await tx.execute(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(receipt) AS receipt,
        source.request_payload FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
        JOIN sim_jobs source ON source.id=raw.sim_job_id WHERE raw.id=${resultId}::uuid`);
      expect(retainedSource).toEqual(originalSource);
      expect(analysisContentHash(retainedSource)).toBe(originalSourceDigest);
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw error;
  }
}
