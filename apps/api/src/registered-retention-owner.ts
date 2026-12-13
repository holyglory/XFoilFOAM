import type { DB } from "@aerodb/db";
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
    const query = z.object({ checkpoint: z.literal(CHECKPOINT_RETENTION_CAPABILITY).optional() }).strict().safeParse(req.query);
    if (!params.success || !query.success)
      return reply.code(400).send({error:"Invalid registered retention owner"});
    const [row] = await db.transaction(async raw => {
      const tx = raw as unknown as DB;
      await tx.execute(sql`SET LOCAL statement_timeout = '10s'`);
      return tx.execute(sql`SELECT d.sim_job_id AS "executionId",d.promise_id AS "promiseId",
      d.solver_id AS "solverId",d.content_signature AS "assignmentSignature",
      EXISTS(SELECT FROM progressive_historical_raw_archives c WHERE c.sim_job_id=d.sim_job_id) AS "historicalRaw",
      ${progressiveCheckpointRetentionHoldSql(sql`d.sim_job_id`)} AS "checkpointHeld",
      ${query.data.checkpoint ? sql`EXISTS (SELECT 1 FROM sim_jobs source WHERE source.id=d.sim_job_id AND (
        source.status IN ('pending','submitted','running','ingesting') OR source."ingestedAt" IS NULL
        OR source.ingest_lease_expires_at > clock_timestamp()
        OR EXISTS(SELECT 1 FROM progressive_cfd_attempts attempt WHERE attempt.sim_job_id=source.id AND attempt.outcome='running')
        OR EXISTS(SELECT 1 FROM sim_jobs child WHERE child.status IN ('pending','submitted','running','ingesting')
          AND (child.parent_job_id=source.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=source.engine_job_id))
      ))` : sql`false`} AS "checkpointUnsettled"
      FROM progressive_remote_dispatches d JOIN registered_remote_solvers s ON s.id=d.solver_id
      WHERE d.sim_job_id=${params.data.executionId}::uuid AND d.solver_id=${owner.id}::uuid AND s.instance_id=${owner.instanceId}
        AND s.revoked_at IS NULL AND s.auth_token_hash=${owner.authTokenHash}`);
    });
    if (!row) return reply.code(404).send({error:"Registered execution is unavailable"});
    reply.header("cache-control", "private, no-store")
      .header(CHECKPOINT_RETENTION_HEADER, CHECKPOINT_RETENTION_CAPABILITY);
    if (row.checkpointHeld !== false || row.checkpointUnsettled !== false)
      return reply.code(409).send({code:"progressive_checkpoint_retained",
        error:"A continuation or unsettled source still owns this execution's checkpoint", executionId: row.executionId});
    const { checkpointHeld: _held, checkpointUnsettled: _unsettled, ...ownership } = row;
    // Keep the v1 success body unchanged so existing workers still accept it.
    return reply.send({version:1,...ownership});
  });
}
