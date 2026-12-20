import { sql } from "drizzle-orm";
import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import {
  PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS,
  settleProgressiveWorkerFinalReport,
  settleProgressiveWorkerExpiredFinalReport,
  workerEvidenceDeliverySettled,
  type DB,
} from "@aerodb/db";
import {
  ENGINE_SUBMIT_TIMEOUT_MS,
  type EngineClient,
} from "@aerodb/engine-client";
import {
  observeProgressiveRemoteJob,
  ProgressiveRemoteJobMissingError,
} from "./progressive-remote-observation";
import {
  activeReconcileJobLimit,
  activeReconcileConcurrency,
  runWithConcurrency,
} from "./reconcile";
import { fetchProgressiveRemote } from "./progressive-remote-http";

const configuredProgressiveRemoteStaleGraceMs = Number(
  process.env.SWEEPER_PROGRESSIVE_REMOTE_STALE_GRACE_MS ?? 30 * 60 * 1000,
);
const PROGRESSIVE_REMOTE_STALE_GRACE_MS =
  Number.isFinite(configuredProgressiveRemoteStaleGraceMs) &&
  configuredProgressiveRemoteStaleGraceMs > 0
    ? configuredProgressiveRemoteStaleGraceMs
    : 30 * 60 * 1000;

const PROGRESSIVE_REMOTE_CONTROL_TIMEOUT_MS = Number(
  process.env.SWEEPER_PROGRESSIVE_REMOTE_CONTROL_TIMEOUT_MS ?? 30_000,
);

export const staleRemoteExecutionSql = (jobId: unknown) => sql`EXISTS (
  SELECT 1
  FROM (
    SELECT report.report, report.created_at
    FROM progressive_worker_reports report
    WHERE report.sim_job_id = ${jobId}
    ORDER BY report.sequence DESC
    LIMIT 1
  ) stale_report
  WHERE stale_report.report #>> '{status,state}' = 'running'
    AND jsonb_array_length(
      CASE
        WHEN jsonb_typeof(stale_report.report #> '{status,active_pids}') = 'array'
          THEN stale_report.report #> '{status,active_pids}'
        ELSE '[]'::jsonb
      END
    ) = 0
    AND (
      CASE
        WHEN COALESCE(stale_report.report #>> '{status,last_progress_at}', '') ~
          '^[0-9]{4}-[0-9]{2}-[0-9]{2}T'
          THEN (stale_report.report #>> '{status,last_progress_at}')::timestamptz
        ELSE stale_report.created_at
      END
    ) <= clock_timestamp() -
      (${PROGRESSIVE_REMOTE_STALE_GRACE_MS}::double precision * interval '1 millisecond')
)`;

export async function reconcileProgressiveRemoteWorker(
  db: DB,
  engine: EngineClient,
  options: {
    jobIds?: string[];
    limit?: number;
    concurrency?: number;
    fetcher?: typeof fetch;
  } = {},
) {
  const limit = options.limit ?? activeReconcileJobLimit();
  if (
    !Number.isSafeInteger(limit) ||
    limit < 1 ||
    limit > 64 ||
    (options.jobIds &&
      (options.jobIds.length > 64 ||
        new Set(options.jobIds).size !== options.jobIds.length))
  )
    throw new Error("Invalid progressive remote reconciliation scope");
  const concurrency = options.concurrency ?? activeReconcileConcurrency();
  if (!Number.isSafeInteger(concurrency) || concurrency < 1 || concurrency > 16)
    throw new Error("Invalid progressive remote reconciliation concurrency");
  const receipt = {
    inspected: 0,
    reported: 0,
    stopped: 0,
    errors: [] as Array<{ executionId: string; error: string }>,
  };
  if (options.jobIds?.length === 0) return receipt;

  const finalMirrors = await db.execute(sql`
    WITH active_jobs AS MATERIALIZED (
      SELECT id, request_payload, "updatedAt", status, engine_state,
        "ingestedAt", "finishedAt", ingest_lease_token,
        ingest_lease_previous_status, ingest_lease_expires_at,
        status IN ('done','failed','cancelled') AND "ingestedAt" IS NULL
          AND coalesce(engine_state IN ('completed','failed','cancelled'),false) AS terminal_uningested
      FROM sim_jobs
      WHERE status IN ('pending', 'submitted', 'running', 'ingesting')
        OR (status IN ('done', 'failed', 'cancelled') AND "ingestedAt" IS NULL)
        OR engine_state IN ('cancelling', 'cancel_pending')
    )
    SELECT job.id,job.terminal_uningested FROM active_jobs job
    JOIN sync_sweep_promises promise ON promise.id::text = job.request_payload->>'syncPromiseId'
    JOIN sync_api_settings settings ON settings.id = 1
    WHERE job.request_payload->>'remoteSolver' = 'true' AND job.request_payload ? 'remoteProgressiveExecution'
      AND NOT EXISTS (
        SELECT 1 FROM progressive_remote_dispatches dispatch
        WHERE dispatch.sim_job_id = job.id
      )
      AND promise.registered_solver_id = settings.remote_solver_registered_id
      AND promise.source_base_url = job.request_payload->>'upstreamBaseUrl'
      -- A terminal report can briefly leave its already-ingested job in the
      -- ingesting state while a historical evidence staging lease is live.
      -- Its exact receipts and archived final body are already durable, so
      -- loading that body again here only competes with the staging writer.
      -- Keep every other ingesting or stopped shape on the normal path.
      AND (
        job.status = 'ingesting'
        AND job."ingestedAt" IS NOT NULL
        AND job."finishedAt" IS NOT NULL
        AND job.engine_state IN ('completed','failed')
        AND job.ingest_lease_token IS NOT NULL
        AND job.ingest_lease_expires_at > clock_timestamp()
        AND job.ingest_lease_previous_status IN ('done','failed')
        AND promise.status IN ('fulfilled','expired','cancelled')
        AND ${workerEvidenceDeliverySettled(sql`job.id`)}
        AND NOT EXISTS (
          SELECT 1 FROM progressive_worker_evidence_delivery_claims claim
          WHERE claim.sim_job_id = job.id
            AND (claim.claim_expires_at IS NULL OR claim.claim_expires_at > clock_timestamp())
        )
        AND EXISTS (
          SELECT 1 FROM LATERAL (
            SELECT report.report, report.acknowledged_at, report.archived_at,
              report.archive_bundle_id, report.stopped_engine_job_id
            FROM progressive_worker_reports report
            WHERE report.sim_job_id = job.id
            ORDER BY report.sequence DESC
            LIMIT 1
          ) final_report
          WHERE final_report.acknowledged_at IS NOT NULL
            AND final_report.archived_at IS NOT NULL
            AND final_report.archive_bundle_id IS NOT NULL
            AND final_report.stopped_engine_job_id = job.id::text
            AND final_report.report->>'executionId' = job.id::text
            AND final_report.report->>'assignmentSignature' =
              job.request_payload#>>'{remoteProgressiveExecution,contentSignature}'
            AND final_report.report#>>'{status,state}' = job.engine_state
            AND final_report.report#>>'{result,state}' = job.engine_state
            AND ((job.engine_state = 'completed' AND job.ingest_lease_previous_status = 'done')
              OR (job.engine_state = 'failed' AND job.ingest_lease_previous_status = 'failed'))
            AND final_report.report#>>'{stopProof,execution_stopped}' = 'true'
            AND final_report.report#>>'{stopProof,ownership_basis}' =
              'recorded_execution_namespace'
        )
      ) IS NOT TRUE
      AND (NOT job.terminal_uningested OR (
        promise.status IN ('expired','cancelled') AND ${workerEvidenceDeliverySettled(sql`job.id`)}
      ))
      AND EXISTS (SELECT 1 FROM progressive_worker_reports report WHERE report.sim_job_id = job.id
        AND report.stopped_engine_job_id = job.id::text)
      ${
        options.jobIds
          ? sql`AND job.id IN (${sql.join(
              options.jobIds.map((id) => sql`${id}::uuid`),
              sql`, `,
            )})`
          : sql``
      }
    ORDER BY job."updatedAt", job.id LIMIT ${limit}
  `);
  await runWithConcurrency(finalMirrors, concurrency, async (job) => {
    const executionId = String(job.id);
    try {
      if (job.terminal_uningested === true) {
        if (await settleProgressiveWorkerExpiredFinalReport(db, executionId)) {
          receipt.inspected += 1;
          receipt.stopped += 1;
        }
        return;
      }
      if (await settleProgressiveWorkerFinalReport(db, executionId)) {
        receipt.inspected += 1;
        receipt.stopped += 1;
        await settleProgressiveWorkerExpiredFinalReport(db, executionId);
      }
    } catch (error) {
      receipt.errors.push({
        executionId,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  });
  const candidates = await db.execute(sql`
    SELECT job.id, job.engine_job_id, job.request_payload,
      coalesce(intent.assignment_signature, job.request_payload#>>'{remoteProgressiveExecution,contentSignature}') AS assignment_signature,
      settings.remote_solver_auth_token AS auth_token, settings.upstream_base_url,
      promise.source_base_url,
      (NOT settings.remote_solver_enabled OR job.status = 'cancelled'
        OR promise.status <> 'active' OR promise."expiresAt" <= clock_timestamp()
      ) AS stop_required,
      ${staleRemoteExecutionSql(sql`job.id`)} AS stale_worker_report
    FROM sim_jobs job LEFT JOIN progressive_worker_submission_intents intent ON intent.sim_job_id = job.id
    JOIN sync_sweep_promises promise ON promise.id::text = job.request_payload->>'syncPromiseId'
    JOIN sync_api_settings settings ON settings.id = 1
    WHERE NOT settings.remote_solver_transfer_paused
      AND job.request_payload->>'remoteSolver' = 'true'
      AND job.request_payload ? 'remoteProgressiveExecution'
      AND NOT EXISTS (
        SELECT 1 FROM progressive_remote_dispatches dispatch
        WHERE dispatch.sim_job_id = job.id
      )
      AND promise.registered_solver_id = settings.remote_solver_registered_id
      AND (job.engine_job_id IS NOT NULL OR intent.created_at <= clock_timestamp() - ${PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS + ENGINE_SUBMIT_TIMEOUT_MS} * interval '1 millisecond'
        OR NOT settings.remote_solver_enabled OR job.status IN ('done', 'failed', 'cancelled')
        OR promise.status <> 'active' OR promise."expiresAt" <= clock_timestamp())
      AND ((job.engine_job_id IS NOT NULL AND job.engine_job_id <> job.id::text) OR NOT EXISTS (
        SELECT 1 FROM progressive_worker_reports report WHERE report.sim_job_id = job.id
          AND report.stopped_engine_job_id = job.id::text
          AND (report.report#>>'{stopProof,ownership_basis}' = 'never_started_cancellation_fence'
            OR report.report#>>'{result,state}' IN ('completed', 'failed', 'cancelled')
            OR (report.report->'result' = 'null'::jsonb
              AND report.report#>>'{status,state}' = 'failed'
              AND report.report#>>'{status,total_cases}' = '0'
              AND report.report#>>'{status,completed_cases}' = '0'
              AND (report.report#>>'{status,failure_disposition}' IN ('deterministic_mesh', 'infrastructure')
                OR report.report#>>'{status,continuation_failure_kind}' = 'permanent'
                OR report.report#>>'{status,message}' LIKE '%continuation_source_permanent:%'))
            OR (report.report->'result' = 'null'::jsonb
              AND report.report#>>'{status,state}' = 'cancelled'
              AND report.report#>>'{status,completed_cases}' = '0'))
          AND report.assignment_signature = coalesce(intent.assignment_signature, job.request_payload#>>'{remoteProgressiveExecution,contentSignature}')))
      ${
        options.jobIds
          ? sql`AND job.id IN (${sql.join(
              options.jobIds.map((id) => sql`${id}::uuid`),
              sql`, `,
            )})`
          : sql``
      }
    ORDER BY job."updatedAt", job.id LIMIT ${limit}
  `);
  const staleIds = candidates
    .filter((candidate) => candidate.stale_worker_report === true)
    .map((candidate) => String(candidate.id));
  const staleRuntimeById = new Map<
    string,
    {
      process_count: number;
      runtime_heartbeat_age_sec?: number | null;
      status_state?: string | null;
    }
  >();
  if (staleIds.length) {
    try {
      const runtime = await engine.getJobRuntimes(staleIds);
      for (const row of runtime.jobs) {
        staleRuntimeById.set(String(row.job_id), row);
      }
    } catch (error) {
      receipt.errors.push({
        executionId: "",
        error: `stale runtime probe failed: ${error instanceof Error ? error.message : String(error)}`,
      });
    }
  }
  await runWithConcurrency(candidates, concurrency, async (candidate) => {
    const executionId = String(candidate.id);
    receipt.inspected += 1;
    try {
      if (
        candidate.engine_job_id !== null &&
        candidate.engine_job_id !== executionId
      )
        throw new Error(
          "Foreign engine identity requires explicit reconciliation; CPU ownership is retained",
        );
      const payload = candidate.request_payload as Record<string, unknown>;
      const baseUrl = canonicalRemoteHubBaseUrl(
        String(candidate.upstream_base_url ?? ""),
      );
      if (
        baseUrl !== candidate.source_base_url ||
        baseUrl !== payload.upstreamBaseUrl
      )
        throw new Error(
          "Progressive observation upstream differs from the registered assignment",
        );
      const runtime = staleRuntimeById.get(executionId);
      const staleRuntimeConfirmed =
        candidate.stale_worker_report === true &&
        runtime != null &&
        runtime.status_state === "running" &&
        runtime.process_count === 0 &&
        (runtime.runtime_heartbeat_age_sec == null ||
          Number(runtime.runtime_heartbeat_age_sec) > 120);
      let stop = Boolean(candidate.stop_required) || staleRuntimeConfirmed;
      if (!stop) {
        try {
          if (!candidate.auth_token)
            throw new Error("The registered worker credential is unavailable");
          const response = await fetchProgressiveRemote(
            options.fetcher ?? fetch,
            `${baseUrl}/progressive-executions/${executionId}/control`,
            {
              headers: {
                "x-xfoilfoam-solver-token": String(candidate.auth_token),
              },
              redirect: "error",
              signal: AbortSignal.timeout(
                PROGRESSIVE_REMOTE_CONTROL_TIMEOUT_MS,
              ),
            },
          );
          if ([401, 403, 404].includes(response.status)) stop = true;
          else {
            if (!response.ok)
              throw new Error(
                `Progressive continuation control failed (${response.status})`,
              );
            const body = (await response.json()) as {
              executionId?: unknown;
              contentSignature?: unknown;
              continuation?: { kind?: unknown };
            } | null;
            if (
              body?.executionId !== executionId ||
              body.contentSignature !== candidate.assignment_signature ||
              !["continue", "stop"].includes(String(body.continuation?.kind))
            )
              throw new Error(
                "The hub returned invalid exact-execution continuation control",
              );
            stop = body.continuation?.kind === "stop";
          }
        } catch (error) {
          receipt.errors.push({
            executionId,
            error: error instanceof Error ? error.message : String(error),
          });
        }
      }
      let observed;
      try {
        observed = await observeProgressiveRemoteJob(db, engine, executionId, {
          stop,
        });
      } catch (error) {
        if (stop || !(error instanceof ProgressiveRemoteJobMissingError))
          throw error;
        observed = await observeProgressiveRemoteJob(db, engine, executionId, {
          stop: true,
        });
      }
      if (!observed.replayed) receipt.reported += 1;
      if (observed.stopped) receipt.stopped += 1;
    } catch (error) {
      receipt.errors.push({
        executionId,
        error: error instanceof Error ? error.message : String(error),
      });
    } finally {
      try {
        await db.execute(
          sql`UPDATE sim_jobs SET "updatedAt" = clock_timestamp() WHERE id = ${executionId}::uuid`,
        );
      } catch (error) {
        receipt.errors.push({
          executionId,
          error: error instanceof Error ? error.message : String(error),
        });
      }
    }
  });
  return receipt;
}
