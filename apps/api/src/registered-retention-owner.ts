import { verifyProgressiveRemoteExecution, type DB } from "@aerodb/db";
import { sql } from "drizzle-orm";
import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { z } from "zod";
import type { HistoricalRawOwner } from "./historical-raw-source";
import {
  CHECKPOINT_RETENTION_CAPABILITY,
  CHECKPOINT_RETENTION_HEADER,
  progressiveCheckpointRetentionHoldSql,
} from "@aerodb/db/progressive-checkpoint-authority";

/** Report only the current registered worker's exact dispatch. Historical custody remains read-only. */
export function registerRetentionOwnerRead(
  app: FastifyInstance, db: DB,
  principal: (req: FastifyRequest, reply: FastifyReply) => Promise<HistoricalRawOwner | null>,
) {
  app.get("/api/sync/v1/progressive-executions/:executionId/historical-raw-archives/retention-owner", async (req,reply) => {
    const owner = await principal(req,reply);
    if (!owner) return;
    const params = z.object({executionId:z.string().uuid()}).strict().safeParse(req.params);
    const query = z.object({ checkpoint: z.literal(CHECKPOINT_RETENTION_CAPABILITY).optional(),
      workingFileReverification: z.literal("v1").optional(),
      cancelledZeroOutput: z.literal("v1").optional(),
    }).strict().safeParse(req.query);
    if (!params.success || !query.success)
      return reply.code(400).send({error:"Invalid registered retention owner"});
    if (query.data.workingFileReverification && !query.data.checkpoint)
      return reply.code(400).send({error:"Working-file re-verification requires checkpoint affirmation"});
    if (query.data.cancelledZeroOutput && !query.data.workingFileReverification)
      return reply.code(400).send({error:"Zero-output cancellation requires current dispatch affirmation"});
    const [row] = await db.transaction(async raw => {
      const tx = raw as unknown as DB;
      await tx.execute(sql`SET LOCAL statement_timeout = '10s'`);
      const rows = await tx.execute(sql`SELECT d.sim_job_id AS "executionId",d.promise_id AS "promiseId",
      d.solver_id AS "solverId",d.content_signature AS "assignmentSignature",
      EXISTS(SELECT FROM progressive_historical_raw_archives c WHERE c.sim_job_id=d.sim_job_id) AS "historicalRaw",
      ${progressiveCheckpointRetentionHoldSql(sql`d.sim_job_id`)} AS "checkpointHeld",
      ${query.data.workingFileReverification ? sql`d.envelope AS "dispatchEnvelope",` : sql``}
      ${query.data.checkpoint ? sql`EXISTS (SELECT 1 FROM sim_jobs source WHERE source.id=d.sim_job_id AND (
        source.status IN ('pending','submitted','running','ingesting') OR source."ingestedAt" IS NULL
        OR source.ingest_lease_expires_at > clock_timestamp()
        OR EXISTS(SELECT 1 FROM progressive_cfd_attempts attempt WHERE attempt.sim_job_id=source.id AND attempt.outcome='running')
        OR EXISTS(SELECT 1 FROM sim_jobs child WHERE child.status IN ('pending','submitted','running','ingesting')
          AND (child.parent_job_id=source.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=source.engine_job_id))
      ))` : sql`false`} AS "checkpointUnsettled"
      FROM progressive_remote_dispatches d JOIN registered_remote_solvers s ON s.id=d.solver_id
      WHERE d.sim_job_id=${params.data.executionId}::uuid AND d.solver_id=${owner.id}::uuid AND s.instance_id=${owner.instanceId}
        ${query.data.cancelledZeroOutput ? sql`AND EXISTS (SELECT 1 FROM sim_jobs zero WHERE zero.id=d.sim_job_id
          AND zero.status='cancelled' AND zero.engine_state='cancelled' AND zero.engine_job_id=zero.id::text
          AND zero.completed_cases=0 AND zero."finishedAt" IS NOT NULL AND zero."ingestedAt" IS NOT NULL
          AND NOT EXISTS (SELECT FROM result_attempts attempt WHERE attempt.sim_job_id=zero.id)
          AND NOT EXISTS (SELECT FROM result_attempts attempt WHERE attempt.engine_job_id=zero.id::text)
          AND NOT EXISTS (SELECT FROM results result WHERE result.sim_job_id=zero.id)
          AND NOT EXISTS (SELECT FROM results result WHERE result.engine_job_id=zero.id::text)
          AND NOT EXISTS (SELECT FROM progressive_remote_evidence_receipts receipt WHERE receipt.sim_job_id=zero.id)
          AND NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads upload WHERE upload.engine_job_id=zero.id::text)
          AND NOT EXISTS (SELECT FROM sync_remote_result_deliveries delivery
            WHERE delivery.sim_job_id=zero.id AND delivery.state NOT IN ('delivered','superseded'))
          AND NOT EXISTS (SELECT FROM sync_remote_promise_cancellations cancellation
            WHERE cancellation.promise_id=d.promise_id AND cancellation.state<>'delivered'))` : sql``}
        AND s.revoked_at IS NULL AND s.auth_token_hash=${owner.authTokenHash}`);
      if (!query.data.workingFileReverification || !rows[0]) return rows;
      const source = rows[0];
      const envelope = verifyProgressiveRemoteExecution(source.dispatchEnvelope, {
        executionId: String(source.executionId), solverId: String(source.solverId),
        promiseId: String(source.promiseId), contentSignature: String(source.assignmentSignature),
      });
      // The hub owns current epoch/generation truth. An old signed dispatch or
      // a worker's cached epoch alone cannot affirm this separate read path.
      const [affirmation] = await tx.execute(sql`SELECT epoch.id AS "epochId",generation.id AS "generationId",
        generation.campaign_id AS "campaignId",generation.plan_revision_id AS "planRevisionId",
        solver.instance_id AS "workerInstance",clock_timestamp() AS "checkedAt"
        FROM progressive_remote_dispatches dispatch
        JOIN registered_remote_solvers solver ON solver.id=dispatch.solver_id AND solver.revoked_at IS NULL
        JOIN sim_jobs job ON job.id=dispatch.sim_job_id AND job.engine_job_id=job.id::text
        JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id AND promise.registered_solver_id=solver.id
        JOIN progressive_generations generation ON generation.id=${envelope.scope.generationId}::uuid
        JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
        JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id AND campaign.id=job.campaign_id
        WHERE dispatch.sim_job_id=${envelope.scope.executionId}::uuid AND dispatch.solver_id=${owner.id}::uuid
          AND solver.instance_id=${owner.instanceId} AND solver.auth_token_hash=${owner.authTokenHash}
          AND dispatch.content_signature=${envelope.contentSignature}
          AND dispatch.envelope=${JSON.stringify(envelope)}::jsonb
          AND epoch.id=${envelope.scope.epochId}::uuid AND generation.status='active'
          AND NOT generation.benchmark_only AND generation.retained_benchmark_campaign_id IS NULL
          AND generation.plan_revision_id=campaign.current_plan_revision_id
          AND campaign.status IN ('active','attention','paused')
          AND job.request_payload->'progressive'=${JSON.stringify(envelope.scope)}::jsonb
          AND job.request_payload->'engineRequest'=${JSON.stringify(envelope.request)}::jsonb
          AND job.status IN ('done','failed','cancelled') AND job."ingestedAt" IS NOT NULL
          AND promise.status IN ('cancelled','expired')`);
      return [{...source, epochAffirmation: affirmation ?? null} as Record<string,unknown>];
    }, {isolationLevel:"repeatable read",accessMode:"read only"});
    if (!row) return reply.code(404).send({error:"Registered execution is unavailable"});
    reply.header("cache-control", "private, no-store")
      .header(CHECKPOINT_RETENTION_HEADER, CHECKPOINT_RETENTION_CAPABILITY);
    if (row.checkpointHeld !== false || row.checkpointUnsettled !== false)
      return reply.code(409).send({code:"progressive_checkpoint_retained",
        error:"A continuation or unsettled source still owns this execution's checkpoint", executionId: row.executionId});
    if (query.data.workingFileReverification && (!row.epochAffirmation || row.historicalRaw !== false))
      return reply.code(409).send({code:"working_file_epoch_unavailable",
        error:"The current non-benchmark campaign no longer owns this signed execution"});
    const { checkpointHeld: _held, checkpointUnsettled: _unsettled,
      dispatchEnvelope: _envelope, epochAffirmation, ...ownership } = row;
    // Keep the v1 success body unchanged so existing workers still accept it.
    return reply.send({version:1,...ownership,
      ...(query.data.workingFileReverification ? {workingFileReverification:{version:1,...epochAffirmation as object}} : {}),
    });
  });
}
