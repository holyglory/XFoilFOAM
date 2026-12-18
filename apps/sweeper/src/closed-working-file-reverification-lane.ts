import type { DB } from "@aerodb/db";
import { sql } from "drizzle-orm";
import {
  reverifyClosedWorkingFileRead,
  type ClosedWorkingFileReverification,
} from "./closed-progressive-retention";
import { configuredDeploymentRole } from "./config";
import { FileRetentionHold, RetentionFiles } from "./retention-files";

const sha = /^[a-f0-9]{64}$/;
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;

export type ClosedWorkingFileReverificationCandidate = {
  job: string;
  plan: string;
  epochId: string;
  campaignId: string;
};

export type ClosedWorkingFileReverificationReceipt = {
  version: 1;
  kind: "closed-working-file-reverification";
  job: string;
  status: "registered";
  plan: string;
  files: number;
  verifiedArchives: number;
};

type CandidateRow = {
  job: string;
  plan: string;
  epochId: string;
  campaignId: string;
};

/**
 * Select only legacy, nonautomatic completed ordinary receipts whose persisted
 * dispatch still resolves to a current campaign and epoch. The re-verifier
 * repeats the complete eligibility proof and the registered hub affirmation.
 */
export async function findNextClosedWorkingFileReverification(
  db: DB,
): Promise<ClosedWorkingFileReverificationCandidate | null> {
  if (configuredDeploymentRole() !== "remote-solver") return null;
  const [candidate] = await db.transaction(async (tx) => {
    await tx.execute(
      sql`SELECT set_config('statement_timeout','8000',true),set_config('jit','off',true)`,
    );
    return tx.execute<CandidateRow>(sql`SELECT j.id::text AS job,
        j.strip_report#>>'{closedProgressiveFiles,planSha256}' AS plan,
        generation.epoch_id::text AS "epochId",generation.campaign_id::text AS "campaignId"
      FROM sim_jobs j
      JOIN sync_sweep_promises promise ON promise.id::text=j.request_payload->>'syncPromiseId'
      JOIN sync_api_settings settings ON settings.id=1
        AND promise.registered_solver_id=settings.remote_solver_registered_id
        AND promise.source_base_url=settings.upstream_base_url
        AND j.request_payload->>'upstreamBaseUrl'=settings.upstream_base_url
      JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=j.id
        AND dispatch.promise_id=promise.id
        AND dispatch.solver_id=settings.remote_solver_registered_id
        AND dispatch.content_signature=j.request_payload#>>'{remoteProgressiveExecution,contentSignature}'
        AND dispatch.envelope=j.request_payload->'remoteProgressiveExecution'
      JOIN progressive_generations generation
        ON generation.id=(j.request_payload#>>'{remoteProgressiveExecution,scope,generationId}')::uuid
      JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
      JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id AND campaign.id=j.campaign_id
      WHERE j.status='cancelled' AND j.engine_state='failed' AND j."ingestedAt" IS NOT NULL
        AND j.stripped_at IS NULL AND j.engine_job_id=j.id::text
        AND j.request_payload->>'remoteSolver'='true'
        AND j.request_payload->'progressive'=dispatch.envelope->'scope'
        AND j.request_payload->'engineRequest'=dispatch.envelope->'request'
        AND promise.status IN ('cancelled','expired')
        AND NOT settings.remote_solver_transfer_paused
        AND generation.epoch_id=(j.request_payload#>>'{remoteProgressiveExecution,scope,epochId}')::uuid
        AND generation.status='active' AND NOT generation.benchmark_only
        AND generation.retained_benchmark_campaign_id IS NULL
        AND generation.plan_revision_id=campaign.current_plan_revision_id
        AND campaign.status IN ('active','attention','paused')
        AND j.strip_report#>>'{closedProgressiveFiles,outcome}'='duplicate-files'
        AND j.strip_report#>>'{closedProgressiveFiles,complete}'='true'
        AND j.strip_report#>>'{closedProgressiveFiles,planSha256}' ~ '^[a-f0-9]{64}$'
        AND NOT (j.strip_report->'closedProgressiveFiles' ? 'automaticVerification')
        AND NOT (j.strip_report->'closedProgressiveFiles' ? 'mediaSha256')
        AND NOT (j.strip_report ? 'closedWorkingFileReverification')
        AND coalesce((j.strip_report#>>'{closedWorkingFileReverificationRetry,after}')::timestamptz,
          '-infinity'::timestamptz)<=clock_timestamp()
      ORDER BY coalesce(j."finishedAt",j."ingestedAt",j."updatedAt",j."createdAt") NULLS FIRST,j.id
      LIMIT 1`);
  });
  if (
    !candidate ||
    !uuid.test(candidate.job) ||
    !sha.test(candidate.plan) ||
    !uuid.test(candidate.epochId) ||
    !uuid.test(candidate.campaignId)
  )
    return null;
  return candidate;
}

function retryReason(error: unknown) {
  if (error instanceof FileRetentionHold) return "local ownership or content";
  const message = error instanceof Error ? error.message : "";
  if (
    /checkpoint|continuation|epoch|campaign|assignment|authority|ownership|active/i.test(
      message,
    )
  )
    return "custody or checkpoint";
  if (/archive|restore|generation|member|readback|native/i.test(message))
    return "archive or readback";
  return "archive or database";
}

async function recordRetry(
  db: DB,
  candidate: ClosedWorkingFileReverificationCandidate,
  reason: string,
) {
  await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report ||
    jsonb_build_object('closedWorkingFileReverificationRetry',jsonb_build_object(
      'reason',${reason}::text,'after',clock_timestamp()+interval '30 minutes'))
    WHERE id=${candidate.job}::uuid
      AND strip_report#>>'{closedProgressiveFiles,planSha256}'=${candidate.plan}
      AND NOT (strip_report ? 'closedWorkingFileReverification')`);
}

/** Run one full legacy readback. A null result means this candidate was held. */
export async function reverifyClosedWorkingFileCandidate(
  db: DB,
  candidate: ClosedWorkingFileReverificationCandidate,
  signal: AbortSignal,
  volume: string,
): Promise<ClosedWorkingFileReverificationReceipt | null> {
  if (signal.aborted) return null;
  const deadline = AbortSignal.any([signal, AbortSignal.timeout(30 * 60_000)]);
  try {
    const peer = new RetentionFiles(volume, deadline);
    if (!peer.available())
      throw Error("Verified working-file reader preparation is unavailable");
    const result = await reverifyClosedWorkingFileRead(
      db,
      peer,
      candidate.job,
      {
        plan: candidate.plan,
        epochId: candidate.epochId,
        campaignId: candidate.campaignId,
      },
      deadline,
      false,
      30_000,
    );
    if (
      !result.registered ||
      result.receipt.kind !== "closed-working-file-reverification"
    )
      throw Error("Legacy working-file re-verification did not register");
    await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report-'closedWorkingFileReverificationRetry'
      WHERE id=${candidate.job}::uuid
        AND strip_report#>>'{closedProgressiveFiles,planSha256}'=${candidate.plan}
        AND strip_report ? 'closedWorkingFileReverification'`);
    const receipt: ClosedWorkingFileReverification = result.receipt;
    return {
      version: 1,
      kind: "closed-working-file-reverification",
      job: candidate.job,
      status: "registered",
      plan: receipt.planSha256,
      files: receipt.files,
      verifiedArchives: receipt.verifiedArchives,
    };
  } catch (error) {
    if (signal.aborted) return null;
    await recordRetry(
      db,
      candidate,
      deadline.aborted ? "timeout" : retryReason(error),
    );
    console.warn(
      JSON.stringify({
        component: "remote-workspace-retention",
        operation: "closed-working-file-reverification",
        job: candidate.job,
        held: true,
      }),
    );
    return null;
  }
}
