import { sql } from "drizzle-orm";
import { validateProgressiveExecutionScope } from "../../engine-client/src/progressive-execution";
import type { PolarRequest } from "../../engine-client/src/types";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import type { DB } from "./client";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";

export type FastV2BenchmarkRemovalInput = {
  campaignId: string;
  benchmarkId: string;
  sourceCampaignId: string;
} & (
  | { mode: "dry-run" }
  | { mode: "apply"; expectedProofHash: string }
);

export interface FastV2BenchmarkRemovalInventory {
  count: number;
  sha256: string;
  unsettled: number;
}

export interface FastV2BenchmarkRemovalResult {
  mode: "dry-run" | "apply";
  status: "ready" | "removed";
  campaignId: string;
  benchmarkId: string;
  sourceCampaignId: string;
  proofHash: string;
  retainedGenerationIds: string[];
  retainedPlanRevisionIds: string[];
  counts: { jobs: number; resultAttempts: number; currentResults: number };
  dependencies: Record<string, FastV2BenchmarkRemovalInventory>;
  retained: Record<string, FastV2BenchmarkRemovalInventory>;
}

/**
 * Remove only a proven finished fast-v2 experiment's scheduling ownership.
 * Both modes take the same locks and perform the same dependency checks.
 * Apply must use a reviewed dry-run hash; a changed fact or serialization
 * conflict refuses the operation rather than silently accepting a new scope.
 * Original plans, both benchmark-only generations and all solver evidence
 * remain under immutable retained ownership. The proof fingerprints every
 * relevant archive version, its blob and its member mappings as full rows.
 * No replacement campaign is made.
 */
export async function removeFinishedFastV2Benchmark(
  db: DB,
  input: FastV2BenchmarkRemovalInput,
): Promise<FastV2BenchmarkRemovalResult> {
  const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
  if (
    !uuid.test(input.campaignId) ||
    !uuid.test(input.sourceCampaignId) ||
    input.campaignId.toLowerCase() === input.sourceCampaignId.toLowerCase() ||
    !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,119}$/.test(input.benchmarkId) ||
    !["dry-run", "apply"].includes(input.mode) ||
    (input.mode === "apply" && !/^[a-f0-9]{64}$/.test(input.expectedProofHash))
  ) {
    throw new Error("An exact benchmark identity and reviewed apply proof are required");
  }
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    await connection.execute(sql`SET LOCAL lock_timeout = '5s'`);
    await connection.execute(sql`
      SELECT pg_advisory_xact_lock(hashtextextended('fast-v2-benchmark-launch', 0))
    `);
    await connection.execute(sql`SELECT id FROM sim_campaigns WHERE id=${input.campaignId}::uuid FOR UPDATE`);
    // Reuse the normal typed execution and stop-proof validators. Terminal
    // status and a syntactically valid signature are not physical stop proof.
    const jobs = await connection.execute<{
      id: string;
      engine_job_id: string | null;
      request_payload: { engineRequest: PolarRequest; progressive: unknown } | null;
      envelope: unknown;
      solver_id: string | null;
      promise_id: string | null;
      content_signature: string | null;
    }>(sql`
      SELECT job.id,job.engine_job_id,job.request_payload,dispatch.envelope,
        dispatch.solver_id,dispatch.promise_id,dispatch.content_signature
      FROM sim_jobs job LEFT JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=job.id
      WHERE job.campaign_id=${input.campaignId}::uuid ORDER BY job.id FOR UPDATE OF job
    `);
    for (const job of jobs) {
      const payload = job.request_payload;
      if (!payload?.engineRequest || !payload.progressive)
        throw new Error("Benchmark job has no exact progressive execution request");
      validateProgressiveExecutionScope(payload.engineRequest, payload.progressive);
      if (job.engine_job_id !== null)
        assertProgressiveExecutionIdentity(job.id, job.engine_job_id, payload);
      if (job.promise_id !== null) {
        if (!job.solver_id || !job.content_signature)
          throw new Error("Benchmark remote execution ownership is unresolved");
        const envelope = verifyProgressiveRemoteExecution(job.envelope, {
          executionId: job.id,
          solverId: job.solver_id,
          promiseId: job.promise_id,
          contentSignature: job.content_signature,
        });
        if (
          canonicalAnalysisJson(envelope.request) !== canonicalAnalysisJson(payload.engineRequest) ||
          canonicalAnalysisJson(envelope.scope) !== canonicalAnalysisJson(payload.progressive)
        ) throw new Error("Benchmark job differs from its immutable remote assignment");
      }
    }
    const stops = await connection.execute<{
      sim_job_id: string;
      proof: Parameters<typeof validateProgressiveExecutionStopProof>[0];
      proof_signature: string;
    }>(sql`
      SELECT stopped.sim_job_id,stopped.proof,stopped.proof_signature
      FROM progressive_cfd_execution_stops stopped JOIN sim_jobs job ON job.id=stopped.sim_job_id
      WHERE job.campaign_id=${input.campaignId}::uuid ORDER BY stopped.sim_job_id FOR SHARE OF stopped
    `);
    for (const stopped of stops) {
      validateProgressiveExecutionStopProof(stopped.proof);
      if (stopped.proof.job_id !== stopped.sim_job_id ||
          analysisContentHash(stopped.proof) !== stopped.proof_signature)
        throw new Error("Benchmark engine-stop proof does not match its exact stored identity");
    }
    const [row] = await connection.execute<{ result: FastV2BenchmarkRemovalResult }>(sql`
      SELECT remove_finished_fast_v2_benchmark(
        ${input.campaignId}::uuid,
        ${input.benchmarkId},
        ${input.sourceCampaignId}::uuid,
        ${input.mode},
        ${input.mode === "apply" ? input.expectedProofHash : null}
      ) AS result
    `);
    if (!row?.result) throw new Error("Benchmark removal returned no proof");
    return row.result;
  }, { isolationLevel: "serializable" });
}
