import { sql } from "drizzle-orm";
import type { DB } from "./client";
import {
  verifyProgressiveRemoteExecution,
  type ProgressiveRemoteExecutionEnvelope,
} from "./progressive-remote-execution";
import { readProgressiveFailedContinuationSetSignature, readProgressiveFailedRenderSetSignature } from "./progressive-render-receipts";

// pauseCampaign can cancel the pending hub projection before the worker has
// received its dispatch. Only discover that expired assignment for the existing
// worker fence. Neither the pause nor absence of a start grant proves a stop.
// Gate payload comparisons and history probes on the narrow lifecycle shape.
const pausedBeforeRemoteStart = sql`CASE WHEN
    job.status = 'cancelled' AND job.engine_state = 'cancelled'
    AND job.error = 'campaign paused before engine submission'
    AND job."submittedAt" IS NULL AND job."ingestedAt" IS NULL AND job."finishedAt" IS NOT NULL
    AND job.ingest_lease_token IS NULL AND job.ingest_lease_expires_at IS NULL
    AND job.ingest_lease_previous_status IS NULL AND job.ingest_lease_claimed_at IS NULL
    AND job.completed_cases = 0 AND job.total_cases BETWEEN 1 AND 512
  THEN
    promise.airfoil_id = job.airfoil_id
    AND promise.simulation_preset_revision_id = job.simulation_preset_revision_id
    AND promise.aoa_count = job.total_cases
    AND dispatch.envelope->>'solverId' = dispatch.solver_id::text
    AND dispatch.envelope->>'promiseId' = promise.id::text
    AND dispatch.envelope#>>'{scope,executionId}' = job.id::text
    AND NOT (job.request_payload ? 'remoteStartAuthorization')
    AND job.request_payload->'progressive' = dispatch.envelope->'scope'
    AND job.request_payload->'engineRequest' = dispatch.envelope->'request'
    AND job.total_cases = CASE WHEN jsonb_typeof(dispatch.envelope#>'{scope,units}') = 'array'
      THEN jsonb_array_length(dispatch.envelope#>'{scope,units}') END
    AND EXISTS (
      SELECT 1 FROM sim_campaigns c
      JOIN progressive_generations g ON g.campaign_id = c.id AND g.plan_revision_id = c.current_plan_revision_id
      JOIN calculation_epochs epoch ON epoch.id = g.epoch_id AND epoch.current
      WHERE c.id = job.campaign_id AND c.status = 'paused' AND g.status = 'active'
        AND g.id::text = dispatch.envelope#>>'{scope,generationId}'
        AND epoch.id::text = dispatch.envelope#>>'{scope,epochId}'
        AND EXISTS (SELECT 1 FROM sim_campaign_lifecycle_events event
          WHERE event.campaign_id = c.id AND event.action = 'pause'
            AND event.from_status IN ('active', 'attention') AND event.to_status = 'paused'
            AND event."createdAt" >= job."createdAt")
    )
    AND NOT EXISTS (SELECT 1 FROM progressive_cfd_execution_stops s WHERE s.sim_job_id = job.id)
    AND (SELECT count(*) = job.total_cases AND bool_and((
        a.finished_at IS NULL AND a.lease_until <= clock_timestamp()
        AND u.lease_owner = a.owner
        AND a.execution_recipe_id = dispatch.envelope#>>'{scope,recipeId}'
        AND w.generation_id::text = dispatch.envelope#>>'{scope,generationId}'
        AND w.target_id = dispatch.envelope#>>'{scope,targetId}'
        AND w.stage::text = dispatch.envelope#>>'{scope,stage}' AND w.state = 'pending'
        AND dispatch.envelope#>'{scope,units}' @> jsonb_build_array(jsonb_build_object(
          'token', a.token, 'unitId', u.id, 'alpha', u.aoa_deg))) IS TRUE)
      FROM progressive_cfd_attempts a
      JOIN progressive_cfd_units u ON u.id = a.unit_id
      JOIN progressive_work w ON w.id = u.work_id
      WHERE a.sim_job_id = job.id)
  ELSE false END`;

export async function listProgressiveRemoteAssignments(
  db: DB,
  input: {
    solverId: string;
    beforeCreatedAt?: string;
    afterCreatedAt?: string;
    after?: string;
    limit?: number;
    expiredPending?: boolean;
  },
) {
  const limit = input.limit ?? (input.expiredPending ? 4 : 25);
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 50)
    throw new Error("Remote assignment page size must be between 1 and 50");
  if (input.expiredPending && limit > 4)
    throw new Error(
      "Expired pending assignment page size must be between 1 and 4",
    );
  if (Boolean(input.afterCreatedAt) !== Boolean(input.after))
    throw new Error("Remote assignment cursor requires created time and id");
  const cycleStartedAt = input.beforeCreatedAt ?? new Date().toISOString();
  const rows = await db.execute(sql`
    SELECT dispatch.sim_job_id AS "executionId", dispatch.promise_id AS "promiseId",
      dispatch.content_signature AS "contentSignature", dispatch.cpu_slots AS "cpuSlots",
      date_trunc('milliseconds', dispatch.created_at) AS "createdAt"
    FROM progressive_remote_dispatches dispatch
    JOIN registered_remote_solvers solver ON solver.id = dispatch.solver_id AND solver.revoked_at IS NULL
    JOIN sync_sweep_promises promise
      ON promise.id = dispatch.promise_id
      AND promise.registered_solver_id = dispatch.solver_id
    JOIN sim_jobs job ON job.id = dispatch.sim_job_id
    WHERE dispatch.solver_id = ${input.solverId}::uuid
      ${
        input.expiredPending
          ? sql`
        AND promise.status IN ('active', 'expired') AND promise."expiresAt" <= clock_timestamp()
        AND job.engine_job_id IS NULL
        AND ((job.status = 'pending' AND job.engine_state IS NULL) OR ${pausedBeforeRemoteStart})
        AND EXISTS (SELECT 1 FROM progressive_cfd_attempts a WHERE a.sim_job_id = job.id)
        AND NOT EXISTS (
          SELECT 1 FROM progressive_cfd_attempts a
          LEFT JOIN progressive_cfd_units u ON u.id = a.unit_id
          WHERE a.sim_job_id = job.id AND (a.outcome <> 'running' OR a.active_seconds <> 0
            OR u.state IS DISTINCT FROM 'leased' OR u.lease_token IS DISTINCT FROM a.token
            OR u.lease_until IS NULL OR u.lease_until > clock_timestamp()))
        AND NOT EXISTS (SELECT 1 FROM progressive_remote_reports r WHERE r.sim_job_id = job.id)
        AND NOT EXISTS (SELECT 1 FROM result_attempts r WHERE r.sim_job_id = job.id)
        AND NOT EXISTS (SELECT 1 FROM progressive_cfd_runtime_progress p
          JOIN progressive_cfd_attempts a ON a.token = p.attempt_token WHERE a.sim_job_id = job.id)
        AND NOT EXISTS (SELECT 1 FROM progressive_cfd_evidence e
          JOIN progressive_cfd_attempts a ON a.token = e.attempt_token WHERE a.sim_job_id = job.id)
      `
          : sql`AND promise.status = 'active' AND promise."expiresAt" > clock_timestamp()`
      }
      AND date_trunc('milliseconds', dispatch.created_at) <= ${cycleStartedAt}::timestamptz
      ${
        input.after && input.afterCreatedAt
          ? sql`AND (date_trunc('milliseconds', dispatch.created_at), dispatch.sim_job_id) > (${input.afterCreatedAt}::timestamptz, ${input.after}::uuid)`
          : sql``
      }
      AND NOT EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
        WHERE stopped.sim_job_id = dispatch.sim_job_id AND stopped.engine_job_id = dispatch.sim_job_id::text)
    ORDER BY date_trunc('milliseconds', dispatch.created_at) ASC, dispatch.sim_job_id ASC LIMIT ${limit + 1}
  `);
  const items = rows.slice(0, limit).map((row) => ({
    executionId: String(row.executionId),
    promiseId: String(row.promiseId),
    contentSignature: String(row.contentSignature),
    cpuSlots: Number(row.cpuSlots),
    createdAt: new Date(row.createdAt as string | Date).toISOString(),
  }));
  return {
    items,
    cycleStartedAt,
    nextCursor: rows.length > limit ? items.at(-1)!.executionId : null,
    nextCreatedAt: rows.length > limit ? items.at(-1)!.createdAt : null,
  };
}

export async function readProgressiveRemoteAssignment(
  db: DB,
  input: { solverId: string; executionId: string; failedRenderReceipts?: boolean; failedContinuationReceipts?: boolean },
) {
  if (input.failedRenderReceipts && input.failedContinuationReceipts)
    throw new Error("Failed receipt custody modes cannot be combined");
  const [row] = await db.execute(sql`
    SELECT dispatch.promise_id, dispatch.content_signature, dispatch.envelope, dispatch.cpu_slots,
      promise.status AS promise_status, promise."expiresAt" AS expires_at,
      promise."expiresAt" <= clock_timestamp() AS expired,
      job.status AS job_status, job.engine_state,
      airfoil.id AS airfoil_id, airfoil.slug, airfoil.name, airfoil.source, airfoil.point_format, airfoil.points,
      revision.id AS revision_id, revision.signature_hash, revision.snapshot,
      stopped.proof_signature AS stop_signature,
      CASE WHEN stopped.proof_signature IS NOT NULL AND promise.status='cancelled' THEN (
        SELECT encode(sha256(string_agg(sha256(convert_to(d.receipt::text,'UTF8')),''::bytea
          ORDER BY d.point_content_signature COLLATE "C")),'hex')
        FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=dispatch.sim_job_id
      ) END AS diagnostic_receipt_signature,
      latest.sequence AS received_sequence, latest.content_signature AS received_signature
    FROM progressive_remote_dispatches dispatch
    JOIN registered_remote_solvers solver ON solver.id = dispatch.solver_id AND solver.revoked_at IS NULL
    JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
      AND promise.registered_solver_id = dispatch.solver_id
    JOIN sim_jobs job ON job.id = dispatch.sim_job_id
    LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=dispatch.sim_job_id
      AND stopped.engine_job_id=dispatch.sim_job_id::text
    LEFT JOIN LATERAL (SELECT sequence,content_signature FROM progressive_remote_reports
      WHERE sim_job_id=dispatch.sim_job_id ORDER BY sequence DESC LIMIT 1) latest ON true
    JOIN airfoils airfoil ON airfoil.id = job.airfoil_id
    JOIN simulation_preset_revisions revision ON revision.id = job.simulation_preset_revision_id
    WHERE dispatch.solver_id = ${input.solverId}::uuid AND dispatch.sim_job_id = ${input.executionId}::uuid
  `);
  if (!row) return null;
  const envelope = verifyProgressiveRemoteExecution(row.envelope, {
    solverId: input.solverId,
    promiseId: String(row.promise_id),
    executionId: input.executionId,
    contentSignature: String(row.content_signature),
  });
  const failedRenderSetSignature = input.failedRenderReceipts === true &&
    row.promise_status === "cancelled" && row.stop_signature && row.received_signature
    ? await readProgressiveFailedRenderSetSignature(db, {
        envelope,
        sequence: Number(row.received_sequence),
        reportSignature: String(row.received_signature),
        stopProofSignature: String(row.stop_signature),
        ...(row.diagnostic_receipt_signature
          ? { diagnosticReceiptSetSignature: String(row.diagnostic_receipt_signature) }
          : {}),
      })
    : undefined;
  const failedContinuationSetSignature = input.failedContinuationReceipts === true &&
    row.promise_status === "cancelled" && row.stop_signature && row.received_signature
    ? await readProgressiveFailedContinuationSetSignature(db, {
        envelope,
        sequence: Number(row.received_sequence),
        reportSignature: String(row.received_signature),
        stopProofSignature: String(row.stop_signature),
        ...(row.diagnostic_receipt_signature
          ? { diagnosticReceiptSetSignature: String(row.diagnostic_receipt_signature) }
          : {}),
      })
    : undefined;
  return {
    envelope,
    cpuSlots: Number(row.cpu_slots),
    executionStopped: Boolean(row.stop_signature),
    terminalReceipt:
      row.stop_signature && row.received_signature
        ? {
            reportSignature: String(row.received_signature),
            stopProofSignature: String(row.stop_signature),
            ...(failedRenderSetSignature ? { failedRenderSetSignature } : {}),
            ...(failedContinuationSetSignature ? { failedContinuationSetSignature } : {}),
            ...(row.diagnostic_receipt_signature
              ? {
                  diagnosticReceiptSetSignature: String(
                    row.diagnostic_receipt_signature,
                  ),
                }
              : {}),
          }
        : null,
    receivedSequence: Number(row.received_sequence ?? 0),
    job: { status: String(row.job_status), engineState: row.engine_state },
    promise: {
      id: String(row.promise_id),
      status: String(row.promise_status),
      expiresAt: new Date(row.expires_at as string | Date).toISOString(),
      expired: Boolean(row.expired),
      airfoil: {
        id: String(row.airfoil_id),
        slug: String(row.slug),
        name: String(row.name),
        source: row.source,
        pointFormat: String(row.point_format),
        points: row.points,
      },
      setupRevision: {
        id: String(row.revision_id),
        signatureHash: String(row.signature_hash),
        snapshot: row.snapshot,
      },
      aoas: envelope.scope.units.map((unit) => unit.alpha),
    },
  };
}

export type ProgressiveCancelledPartialAuthority = {
  version: 1;
  executionId: string;
  solverId: string;
  promiseId: string;
  assignmentSignature: string;
  epochId: string;
  generationId: string;
  campaignId: string;
  planRevisionId: string;
  scope: ProgressiveRemoteExecutionEnvelope["scope"];
  request: ProgressiveRemoteExecutionEnvelope["request"];
  terminal: {
    sequence: number;
    reportSignature: string;
    stopProofSignature: string;
  };
};

/**
 * Read the hub-only portion of the cancelled-partial retention proof.
 *
 * HZ keeps the signed assignment and its local custody rows, while the hub
 * owns the dispatch, campaign, generation and current epoch. This query is
 * deliberately opt-in and returns no partial authority when any member of
 * that two-sided identity is absent or changed.
 */
export async function readProgressiveCancelledPartialAuthority(
  db: DB,
  input: {
    solverId: string;
    executionId: string;
    envelope: ProgressiveRemoteExecutionEnvelope;
  },
): Promise<ProgressiveCancelledPartialAuthority | null> {
  const [row] = await db.execute(sql`
    SELECT dispatch.promise_id, dispatch.solver_id, dispatch.content_signature,
      dispatch.envelope, promise.status AS promise_status,
      job.status AS job_status, job.engine_state, job.engine_job_id,
      job.request_payload,
      generation.id AS generation_id, generation.epoch_id,
      generation.campaign_id, generation.plan_revision_id,
      generation.status AS generation_status, generation.benchmark_only,
      generation.retained_benchmark_campaign_id,
      epoch.current AS epoch_current,
      campaign.current_plan_revision_id, campaign.status AS campaign_status,
      stop.proof_signature AS stop_proof_signature,
      latest.sequence AS report_sequence, latest.content_signature AS report_signature
    FROM progressive_remote_dispatches dispatch
    JOIN registered_remote_solvers solver
      ON solver.id = dispatch.solver_id AND solver.revoked_at IS NULL
    JOIN sync_sweep_promises promise
      ON promise.id = dispatch.promise_id
      AND promise.registered_solver_id = dispatch.solver_id
    JOIN sim_jobs job ON job.id = dispatch.sim_job_id
    JOIN progressive_generations generation
      ON generation.id = ${input.envelope.scope.generationId}::uuid
      AND generation.epoch_id = ${input.envelope.scope.epochId}::uuid
    JOIN calculation_epochs epoch
      ON epoch.id = generation.epoch_id AND epoch.current
    JOIN sim_campaigns campaign
      ON campaign.id = generation.campaign_id
      AND campaign.id = job.campaign_id
    JOIN progressive_cfd_execution_stops stop
      ON stop.sim_job_id = job.id AND stop.engine_job_id = job.engine_job_id
    JOIN LATERAL (
      SELECT sequence, content_signature
      FROM progressive_remote_reports
      WHERE sim_job_id = job.id
      ORDER BY sequence DESC
      LIMIT 1
    ) latest ON true
    WHERE dispatch.sim_job_id = ${input.executionId}::uuid
      AND dispatch.solver_id = ${input.solverId}::uuid
      AND dispatch.promise_id = ${input.envelope.promiseId}::uuid
      AND dispatch.content_signature = ${input.envelope.contentSignature}
      AND dispatch.envelope = ${JSON.stringify(input.envelope)}::jsonb
      AND job.engine_job_id = ${input.executionId}
      AND job.status IN ('cancelled', 'done', 'failed')
      AND job.engine_state IN ('cancelled', 'completed', 'failed')
      AND job.request_payload->'progressive' = dispatch.envelope->'scope'
      AND job.request_payload->'engineRequest' = dispatch.envelope->'request'
      AND promise.status IN ('cancelled', 'expired')
      AND generation.status = 'active'
      AND NOT generation.benchmark_only
      AND generation.retained_benchmark_campaign_id IS NULL
      AND generation.plan_revision_id = campaign.current_plan_revision_id
      AND campaign.status IN ('active', 'attention', 'paused')
      AND stop.acknowledged_at IS NOT NULL
  `);
  if (!row || !["cancelled", "done", "failed"].includes(String(row.job_status)) ||
      !["cancelled", "completed", "failed"].includes(String(row.engine_state)) ||
      row.engine_job_id !== input.executionId || row.promise_status !== "cancelled" && row.promise_status !== "expired" ||
      row.epoch_current !== true || row.generation_status !== "active" || row.benchmark_only === true ||
      row.retained_benchmark_campaign_id !== null ||
      !["active", "attention", "paused"].includes(String(row.campaign_status)) ||
      String(row.current_plan_revision_id) !== String(row.plan_revision_id) ||
      String(row.generation_id) !== input.envelope.scope.generationId ||
      String(row.epoch_id) !== input.envelope.scope.epochId ||
      String(row.solver_id) !== input.solverId || String(row.promise_id) !== input.envelope.promiseId ||
      String(row.content_signature) !== input.envelope.contentSignature ||
      !Number.isSafeInteger(Number(row.report_sequence)) || Number(row.report_sequence) < 1 ||
      !/^[a-f0-9]{64}$/.test(String(row.report_signature)) ||
      !/^[a-f0-9]{64}$/.test(String(row.stop_proof_signature)))
    return null;
  return {
    version: 1,
    executionId: input.executionId,
    solverId: input.solverId,
    promiseId: input.envelope.promiseId,
    assignmentSignature: input.envelope.contentSignature,
    epochId: String(row.epoch_id),
    generationId: String(row.generation_id),
    campaignId: String(row.campaign_id),
    planRevisionId: String(row.plan_revision_id),
    scope: input.envelope.scope,
    request: input.envelope.request,
    terminal: {
      sequence: Number(row.report_sequence),
      reportSignature: String(row.report_signature),
      stopProofSignature: String(row.stop_proof_signature),
    },
  };
}
