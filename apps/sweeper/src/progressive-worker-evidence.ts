import { resolveStoredProgressiveReport } from "@aerodb/db/progressive-report-reader";
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import {
  simJobs,
  simulationPresetRevisions,
  resolveProgressiveReportedPoint,
  type DB,
  type ProgressiveRemoteReport,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db";
import type { SimulationSetupSnapshot } from "@aerodb/db/simulation-setup";
import type { EngineClient, JobResult } from "@aerodb/engine-client";
import { assertProgressiveWorkerEvidenceJob } from "./progressive-remote-jobs";
import {
  hasRegisteredWorkerJob,
  progressiveStagingSelectionSql,
  priorPromiseStagingClaimSql,
  withStagingSelection,
  workerReportWithoutStagingProof,
} from "./progressive-staging-selection";
import type {
  ProgressivePriorStagingPriority,
  PriorPromiseStagingHint,
} from "./progressive-prior-staging";
import { ingestResult } from "./ingest";
import { coverHistoricalWorkerStagingCopies } from "./progressive-worker-staging-copies";
import {
  prepareHistoricalWorkerStagingCopies,
  coverPreparedHistoricalWorkerStagingCopies,
  coverIsolatedHistoricalWorkerStagingCopies,
} from "./progressive-worker-cold-staging-copies";
import { reusableProgressiveReportAttempts } from "./progressive-evidence-reuse";
import {
  DEFAULT_INGEST_LEASE_MS,
  IngestLeaseLostError,
  ingestLeaseOwnedWhere,
  renewIngestLeaseOrThrow,
} from "./ingest-lease";

const INGEST_LEASE_RENEW_INTERVAL_MS = 20_000;

export async function withPeriodicIngestLeaseRenewal<T>(
  operation: () => Promise<T>,
  renew: () => Promise<void>,
): Promise<T> {
  let renewalInFlight: Promise<void> | null = null;
  let renewalError: unknown;
  let rejectRenewalFailure!: (reason: unknown) => void;
  const renewalFailure = new Promise<never>((_resolve, reject) => {
    rejectRenewalFailure = reject;
  });
  const renewOnce = () => {
    if (renewalInFlight || renewalError) return;
    renewalInFlight = Promise.resolve()
      .then(renew)
      .catch((error) => {
        renewalError = error;
        rejectRenewalFailure(error);
        throw error;
      })
      .finally(() => {
        renewalInFlight = null;
      });
    void renewalInFlight.catch(() => {});
  };
  const timer = setInterval(renewOnce, INGEST_LEASE_RENEW_INTERVAL_MS);
  timer.unref?.();
  try {
    return await Promise.race([operation(), renewalFailure]);
  } finally {
    clearInterval(timer);
    const pendingRenewal = renewalInFlight;
    await Promise.resolve(pendingRenewal).catch((error: unknown) => {
      renewalError ??= error;
    });
    if (renewalError) throw renewalError;
  }
}

async function claimProgressiveWorkerEvidence(
  db: DB,
  executionId: string,
  reportSequence?: number,
  background = false,
  prior?: PriorPromiseStagingHint,
) {
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [candidate] = await connection.execute(sql`
      SELECT job.id, report.sequence, report.content_signature, resolve_progressive_report(to_jsonb(report.*)) AS report
      FROM sim_jobs job JOIN sync_api_settings settings ON settings.id = 1
      JOIN progressive_worker_staging_candidates eligible ON eligible.sim_job_id = job.id
      JOIN progressive_worker_reports report ON report.sim_job_id = eligible.sim_job_id AND report.sequence = eligible.sequence
        AND report.acknowledged_at IS NOT NULL
      WHERE job.id = ${executionId}::uuid AND NOT settings.remote_solver_transfer_paused
        AND (${reportSequence ?? null}::bigint IS NULL OR report.sequence = ${reportSequence ?? null}::bigint)
        AND NOT EXISTS (SELECT 1 FROM progressive_worker_report_conflicts conflict
          WHERE conflict.sim_job_id = report.sim_job_id AND conflict.sequence = report.sequence)
        AND NOT EXISTS (SELECT 1 FROM progressive_worker_evidence_receipts receipt
          WHERE receipt.sim_job_id = report.sim_job_id AND receipt.sequence = report.sequence)
        AND ${background ? workerReportWithoutStagingProof : sql`true`}
        AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at <= clock_timestamp())
      ORDER BY report.sequence LIMIT 1 FOR UPDATE OF job SKIP LOCKED
    `);
    if (!candidate) return null;
    if (prior) {
      const [owner] = await connection.execute(
        priorPromiseStagingClaimSql(prior, Number(candidate.sequence)),
      );
      if (!owner) return null;
    }
    if (background) {
      const [uncovered] = await connection.execute(sql`
        SELECT 1 FROM progressive_worker_reports report
        WHERE report.sim_job_id=${executionId}::uuid AND report.sequence=${candidate.sequence}
          AND ${workerReportWithoutStagingProof}
      `);
      if (!uncovered) return null;
    }
    const report = await resolveStoredProgressiveReport(
      connection,
      "worker",
      candidate,
      executionId,
    );
    const sequence = Number(candidate.sequence);
    const result = report.result as JobResult;
    await assertProgressiveWorkerEvidenceJob(connection, {
      simJobId: executionId,
      engineJobId: executionId,
      reportSequence: sequence,
      result,
    });
    const [job] = await connection
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, executionId));
    if (!job?.simulationPresetRevisionId)
      throw new Error("Worker evidence requires its immutable setup revision");
    const restoreStatus =
      job.status === "ingesting" ? job.ingestLeasePreviousStatus : job.status;
    if (!restoreStatus || restoreStatus === "ingesting")
      throw new Error(
        "Worker evidence lease has no recoverable prior job state",
      );
    const [revision] = await connection
      .select()
      .from(simulationPresetRevisions)
      .where(eq(simulationPresetRevisions.id, job.simulationPresetRevisionId));
    if (!revision) throw new Error("Worker evidence setup revision is missing");
    const setup = revision.snapshot as unknown as SimulationSetupSnapshot;
    const envelope = (
      job.requestPayload as {
        remoteProgressiveExecution: ProgressiveRemoteExecutionEnvelope;
      }
    ).remoteProgressiveExecution;
    if (!setup.preset.legacyBoundaryConditionId)
      throw new Error(
        "Worker evidence setup has no physical boundary identity",
      );
    const token = randomUUID();
    await connection.execute(sql`
      UPDATE sim_jobs SET status = 'ingesting', engine_job_id = ${executionId}, ingest_lease_token = ${token},
        ingest_lease_previous_status = ${restoreStatus}::sim_job_status,
        ingest_lease_claimed_at = clock_timestamp(),
        ingest_lease_expires_at = clock_timestamp() + ${DEFAULT_INGEST_LEASE_MS} * interval '1 millisecond'
      WHERE id = ${executionId}::uuid
    `);
    return {
      job,
      restoreStatus,
      setup,
      envelope,
      sequence,
      result,
      report,
      token,
      signature: String(candidate.content_signature),
    };
  });
}

export async function stageProgressiveWorkerEvidence(
  db: DB,
  engine: EngineClient,
  executionId: string,
  hooks: {
    afterEvidenceStaged?: () => Promise<void>;
    reportSequence?: number;
  } = {},
) {
  const claimed = await claimProgressiveWorkerEvidence(
    db,
    executionId,
    hooks.reportSequence,
  );
  if (!claimed) return { kind: "idle" as const };
  return stageClaimedProgressiveWorkerEvidence(db, engine, claimed, hooks);
}

async function stageClaimedProgressiveWorkerEvidence(
  db: DB,
  engine: EngineClient,
  claimed: NonNullable<
    Awaited<ReturnType<typeof claimProgressiveWorkerEvidence>>
  >,
  hooks: {
    afterEvidenceStaged?: () => Promise<void>;
    afterEvidenceClaimed?: (executionId: string) => Promise<void>;
  },
) {
  const executionId = claimed.job.id;
  const lease = { jobId: executionId, token: claimed.token };
  try {
    await hooks.afterEvidenceClaimed?.(executionId);
    const reuse = await reusableProgressiveReportAttempts(
      db,
      claimed.report,
      claimed.envelope,
    );
    const ingested = reuse?.complete
      ? { resultAttemptIds: [...reuse.bySignature.values()] }
      : await withPeriodicIngestLeaseRenewal(
          () =>
            ingestResult({
              db,
              engine,
              engineJobId: executionId,
              simJobId: executionId,
              airfoilId: claimed.job.airfoilId,
              speedMap: [
                {
                  speed: claimed.setup.flowState.speedMps,
                  bcId: claimed.setup.preset.legacyBoundaryConditionId!,
                  presetRevisionId: claimed.job.simulationPresetRevisionId,
                  mach: claimed.setup.flowState.mach,
                },
              ],
              jobAoas: claimed.envelope.scope.units.map((unit) => unit.alpha),
              uransFidelity:
                claimed.job.wave === 2
                  ? claimed.envelope.request.solver?.urans_fidelity
                  : undefined,
              result: claimed.result,
              remoteProgressiveReportSequence: claimed.sequence,
              previouslyStagedWorkerPoints: reuse?.bySignature,
              ingestLeaseToken: claimed.token,
              heartbeat: () => renewIngestLeaseOrThrow(db, lease),
            }),
          () => renewIngestLeaseOrThrow(db, lease),
        );
    await hooks.afterEvidenceStaged?.();
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const [owned] = await connection
        .select({ id: simJobs.id })
        .from(simJobs)
        .where(ingestLeaseOwnedWhere(executionId, claimed.token))
        .for("update");
      if (!owned) throw new IngestLeaseLostError(executionId);
      await renewIngestLeaseOrThrow(connection, lease);
      await assertProgressiveWorkerEvidenceJob(connection, {
        simJobId: executionId,
        engineJobId: executionId,
        result: claimed.result,
        reportSequence: claimed.sequence,
      });
      await connection.execute(sql`
        INSERT INTO progressive_worker_evidence_receipts (sim_job_id, sequence, content_signature)
        VALUES (${executionId}::uuid, ${claimed.sequence}, ${claimed.signature})
      `);
      for (const attemptId of ingested.resultAttemptIds) {
        const [attempt] =
          await connection.execute(sql`SELECT aoa_deg, engine_case_slug FROM result_attempts
          WHERE id = ${attemptId}::uuid AND sim_job_id = ${executionId}::uuid AND engine_job_id = ${executionId}`);
        if (!attempt)
          throw new Error(
            "Worker evidence attempt belongs to another execution",
          );
        const source = resolveProgressiveReportedPoint(claimed.result, {
          alpha: Number(attempt.aoa_deg),
          caseSlug:
            attempt.engine_case_slug === null
              ? null
              : String(attempt.engine_case_slug),
          speed: claimed.setup.flowState.speedMps,
          chord: claimed.setup.referenceGeometry.referenceLengthM,
        });
        const [bound] = await connection.execute(sql`
          INSERT INTO progressive_worker_evidence_attempts (sim_job_id, sequence, result_attempt_id, point_content_signature)
          SELECT ${executionId}::uuid, ${claimed.sequence}, id, ${source.contentSignature} FROM result_attempts
          WHERE id = ${attemptId}::uuid AND sim_job_id = ${executionId}::uuid AND engine_job_id = ${executionId}
          RETURNING result_attempt_id
        `);
        if (!bound)
          throw new Error(
            "Worker evidence attempt belongs to another execution",
          );
      }
      await connection.execute(sql`DELETE FROM progressive_worker_staging_failures
        WHERE sim_job_id = ${executionId}::uuid AND sequence = ${claimed.sequence}`);
      await connection
        .update(simJobs)
        .set({
          status: sql`coalesce(${simJobs.ingestLeasePreviousStatus}, ${claimed.restoreStatus}::sim_job_status)`,
          ingestLeaseToken: null,
          ingestLeasePreviousStatus: null,
          ingestLeaseClaimedAt: null,
          ingestLeaseExpiresAt: null,
          updatedAt: new Date(),
        })
        .where(ingestLeaseOwnedWhere(executionId, claimed.token));
    });
    await db.execute(
      sql`SELECT pg_notify('progressive_worker_evidence_changed', ${executionId})`,
    );
    return {
      kind: "staged" as const,
      executionId,
      sequence: claimed.sequence,
      contentSignature: claimed.signature,
      resultAttemptIds: ingested.resultAttemptIds,
      ...(reuse?.complete ? { reusedEvidence: true } : {}),
    };
  } catch (error) {
    await db
      .update(simJobs)
      .set({
        status: sql`coalesce(${simJobs.ingestLeasePreviousStatus}, ${claimed.restoreStatus}::sim_job_status)`,
        ingestLeaseToken: null,
        ingestLeasePreviousStatus: null,
        ingestLeaseClaimedAt: null,
        ingestLeaseExpiresAt: null,
        updatedAt: new Date(),
      })
      .where(ingestLeaseOwnedWhere(executionId, claimed.token));
    throw error;
  }
}

export async function stageNextProgressiveWorkerEvidence(
  db: DB,
  engine: EngineClient,
  hooks: {
    afterEvidenceStaged?: () => Promise<void>;
    afterEvidenceClaimed?: (executionId: string) => Promise<void>;
    preferActive?: boolean;
    signal?: AbortSignal;
    priorStaging?: ProgressivePriorStagingPriority;
  } = {},
): Promise<boolean> {
  if (hooks.signal?.aborted) return false;
  let pending: { sim_job_id: string; sequence: number } | undefined;
  try {
    const preferActive = hooks.preferActive === true;
    const claimed = await withStagingSelection(db, preferActive, async () => {
      if (hooks.signal?.aborted) return undefined;
      if (!(await hasRegisteredWorkerJob(db))) return undefined;
      const prior = hooks.priorStaging?.next(preferActive);
      // Keep planner tuning local to this selector-only read transaction. The
      // subsequent claim and upload paths use their own transactions/settings.
      const [selected] = await db.transaction(async (selector) => {
        await selector.execute(sql`SET LOCAL jit = off`);
        return selector.execute(sql`
          SELECT pick.*,j.status IN ('done','failed','cancelled') AND j."ingestedAt" IS NOT NULL AS closed_history,
            r.archived_at IS NOT NULL AS cold_history
          FROM (${progressiveStagingSelectionSql(preferActive, prior)}) pick
          JOIN public.sim_jobs j ON j.id=pick.sim_job_id
          JOIN public.progressive_worker_reports r ON r.sim_job_id=pick.sim_job_id AND r.sequence=pick.sequence`);
      });
      if (!selected) return undefined;
      if (hooks.signal?.aborted) return undefined;
      pending = {
        sim_job_id: String(selected.sim_job_id),
        sequence: Number(selected.sequence),
      };
      if (selected.closed_history === true) {
        const { sim_job_id, sequence } = pending;
        // Cold originals, codecs and attempt read-through are prepared before
        // entering the owner transaction. Optional failures leave ordinary
        // staging available and never create failure/scientific receipts.
        if (selected.cold_history === true) {
          const isolated = await coverIsolatedHistoricalWorkerStagingCopies(
            db,
            sim_job_id,
            sequence,
            { signal: hooks.signal },
          ).catch(() => 0);
          if (isolated !== null) {
            if (isolated > 0) return { covered: isolated };
          } else {
            const prepared = await prepareHistoricalWorkerStagingCopies(
              db,
              sim_job_id,
              sequence,
              { signal: hooks.signal },
            ).catch(() => null);
            if (prepared) {
              const covered = await coverPreparedHistoricalWorkerStagingCopies(
                db,
                prepared,
              ).catch(() => 0);
              if (covered > 0) return { covered };
            }
          }
        } else {
          const covered = await db
            .transaction((tx) =>
              coverHistoricalWorkerStagingCopies(
                tx as unknown as DB,
                sim_job_id,
                sequence,
              ),
            )
            .catch(() => 0);
          if (covered > 0) return { covered };
        }
      }
      if (hooks.signal?.aborted) return undefined;
      return claimProgressiveWorkerEvidence(
        db,
        pending.sim_job_id,
        pending.sequence,
        true,
        prior?.executionId === pending.sim_job_id ? prior : undefined,
      );
    });
    if (!claimed) return false;
    const changed =
      "covered" in claimed ||
      (await stageClaimedProgressiveWorkerEvidence(db, engine, claimed, hooks))
        .kind === "staged";
    if (changed && pending && !hooks.signal?.aborted)
      hooks.priorStaging?.progressed(pending.sim_job_id);
    return changed;
  } catch (error) {
    if (!pending) throw error;
    const failed = pending;
    await db.transaction(async (transaction) => {
      await transaction.execute(
        sql`SELECT id FROM sim_jobs WHERE id = ${failed.sim_job_id}::uuid FOR UPDATE`,
      );
      await transaction.execute(sql`
      INSERT INTO progressive_worker_staging_failures(sim_job_id, sequence, attempt_count, retry_after, last_error)
      SELECT ${failed.sim_job_id}::uuid, ${failed.sequence}::bigint, 1, clock_timestamp() + interval '2 seconds',
        ${(error instanceof Error ? error.message : String(error)).slice(0, 1000)}
      WHERE NOT EXISTS (SELECT 1 FROM progressive_worker_evidence_receipts staged
        WHERE staged.sim_job_id = ${failed.sim_job_id}::uuid AND staged.sequence = ${failed.sequence}::bigint)
      ON CONFLICT (sim_job_id, sequence) DO UPDATE SET
        attempt_count = progressive_worker_staging_failures.attempt_count + 1,
        retry_after = clock_timestamp() + make_interval(secs => LEAST(60, power(2, LEAST(6, progressive_worker_staging_failures.attempt_count + 1)))::double precision),
        last_error = excluded.last_error, updated_at = clock_timestamp()
    `);
    });
    throw error;
  }
}
