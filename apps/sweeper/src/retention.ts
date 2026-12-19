import {
  URANS_BUDGET_STOP_MARKER,
  URANS_CONTINUATION_REQUIRED_MARKER,
} from "@aerodb/core";
import {
  acquireSyncBlobStripeLock,
  CONTINUABLE_SQL,
  type DB,
  remoteAssetReferences,
  resultMedia,
  simJobs,
  syncBlobLockStripe,
  solverEvidenceArtifacts,
  solverDirectLifecycleSql,
} from "@aerodb/db";
import { EngineError, type EngineClient } from "@aerodb/engine-client";
import { eq, inArray, sql } from "drizzle-orm";
import { readdir, stat, unlink } from "node:fs/promises";
import { join } from "node:path";

import {
  removeClosedProgressiveRoots,
  stripClosedProgressiveJobs as stripVerifiedClosedJobs,
  type ClosedProgressiveBackend,
} from "./closed-progressive-retention";
import { configuredDeploymentRole } from "./config";
import { RetentionFiles } from "./retention-files";
import { prepareClosedFrameImageCustody } from "./worker-retirement";
import { DISK_PRESSURE_CANCELLATION_MARKER } from "./disk-admission";

export const DEFAULT_STRIP_MIN_AGE_MS = 30 * 60 * 1000;
export const DEFAULT_RETENTION_CONTINUABLE_DAYS = 14;
export const DEFAULT_STRIP_MAX_PER_TICK = 5;
export const DEFAULT_ORPHAN_SWEEP_MS = 60 * 60 * 1000;
export const DEFAULT_ORPHAN_MIN_AGE_MS = 48 * 60 * 60 * 1000;
export const DEFAULT_SYNC_IMPORT_TMP_MIN_AGE_MS = 24 * 60 * 60 * 1000;
export const DEFAULT_SYNC_IMPORT_BLOB_MIN_AGE_MS = 48 * 60 * 60 * 1000;
export const DEFAULT_SYNC_IMPORT_GC_MAX_PER_SWEEP = 20_000;
export const DEFAULT_SYNC_IMPORT_GC_INTERVAL_MS = 5 * 60 * 1000;
export const DEFAULT_SYNC_IMPORT_GC_DELETE_BATCH_SIZE = 250;
export const DEFAULT_RETENTION_QUERY_TIMEOUT_MS = 10_000;
export const DEFAULT_STRIP_INTERVAL_MS = 5 * 60_000;

const LIVE_URANS_REQUEST_STATES = [
  "pending",
  "submitted",
  "running",
  "ingesting",
];

export interface RetentionConfig {
  stripMinAgeMs: number;
  retentionContinuableDays: number;
  stripMaxPerTick: number;
  orphanSweepMs: number;
  orphanMinAgeMs: number;
}

export interface RetentionTickOptions extends Partial<RetentionConfig> {
  now?: Date;
  closedProgressiveBackend?: ClosedProgressiveBackend;
  fileMaintenance?: Pick<RetentionFiles, "discard" | "strip">;
  mediaDir?: string;
  signal?: AbortSignal;
  forceOrphanSweep?: boolean;
  /** Forecast pressure evicts unrequested restart caches, never live owners. */
  reclaimOptionalCaseState?: boolean;
  /** Exact media must be durably bound before its producing directory moves. */
  requireDurableMediaBinding?: boolean;
}

interface StripCandidate {
  id: string;
  engine_job_id: string;
  keep_case_state: boolean;
  delete_job_dir: boolean;
}

let lastOrphanSweepAtMs = 0;
let lastSyncImportGcAtMs = 0;
let lastStripAtMs = -Infinity;

export interface SyncImportGcOptions {
  now?: Date;
  mediaDir?: string;
  tmpMinAgeMs?: number;
  blobMinAgeMs?: number;
  maxPerSweep?: number;
  deleteBatchSize?: number;
}

function envNumber(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw == null || raw.trim() === "") return fallback;
  const parsed = Number(raw);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback;
}

export function retentionConfigFromEnv(
  overrides: Partial<RetentionConfig> = {},
): RetentionConfig {
  return {
    stripMinAgeMs:
      overrides.stripMinAgeMs ??
      envNumber("SWEEPER_STRIP_MIN_AGE_MS", DEFAULT_STRIP_MIN_AGE_MS),
    retentionContinuableDays:
      overrides.retentionContinuableDays ??
      envNumber(
        "RETENTION_CONTINUABLE_DAYS",
        DEFAULT_RETENTION_CONTINUABLE_DAYS,
      ),
    stripMaxPerTick: Math.floor(
      overrides.stripMaxPerTick ??
        envNumber("SWEEPER_STRIP_MAX_PER_TICK", DEFAULT_STRIP_MAX_PER_TICK),
    ),
    orphanSweepMs:
      overrides.orphanSweepMs ??
      envNumber("SWEEPER_ORPHAN_SWEEP_MS", DEFAULT_ORPHAN_SWEEP_MS),
    orphanMinAgeMs:
      overrides.orphanMinAgeMs ??
      envNumber("ORPHAN_MIN_AGE_MS", DEFAULT_ORPHAN_MIN_AGE_MS),
  };
}

export function resetRetentionMemory(): void {
  lastOrphanSweepAtMs = 0;
  lastSyncImportGcAtMs = 0;
  lastStripAtMs = -Infinity;
}

function mb(bytes: number): string {
  return (bytes / 1024 / 1024).toFixed(1);
}

function gb(bytes: number): string {
  return (bytes / 1024 / 1024 / 1024).toFixed(1);
}

function pct(value: number): string {
  return Number.isFinite(value)
    ? value.toFixed(1).replace(/\.0$/, "")
    : "unknown";
}

async function stampStrip(
  db: DB,
  jobId: string,
  now: Date,
  report: {
    bytes_freed?: number;
    files_removed?: number;
    kept_case_state?: boolean;
    note?: string;
  },
): Promise<void> {
  await db
    .update(simJobs)
    .set({ strippedAt: now, stripReport: report })
    .where(eq(simJobs.id, jobId));
}

function extraProgressiveOwner(job: string) {
  const row = sql.identifier(job);
  return sql`(EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=${row}.id)
    OR EXISTS(SELECT FROM progressive_worker_submission_intents i WHERE i.sim_job_id=${row}.id)
    OR EXISTS(SELECT FROM progressive_worker_reports r WHERE r.sim_job_id=${row}.id)
    OR EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=${row}.id))`;
}

/** Recheck stable database IDs as well as path-only and historical owners immediately before file maintenance. */
async function protectedDirectory(db: DB, key: string, managedId: string | null, discard: boolean) {
  // The indexed path component is one directory, never a nested path. Keep
  // malformed maintenance identities rather than miss one of their owners.
  if (key.includes("/")) return true;
  const prefix = `jobs/${key}/`;
  const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(key) ? key : null;
  const [state] = await db.execute(sql`SELECT
    EXISTS(SELECT FROM sim_jobs j WHERE (j.id=${uuid}::uuid OR j.engine_job_id=${key})
      AND (j.id IS DISTINCT FROM ${managedId}::uuid OR NOT ${solverDirectLifecycleSql("j")} OR ${extraProgressiveOwner("j")}))
    OR EXISTS(SELECT FROM progressive_remote_dispatches d WHERE d.sim_job_id=${uuid}::uuid)
    OR EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=${uuid}::uuid)
    OR EXISTS(SELECT FROM progressive_worker_reports r WHERE r.sim_job_id=${uuid}::uuid)
    OR EXISTS(SELECT FROM progressive_worker_submission_intents i WHERE i.sim_job_id=${uuid}::uuid)
    OR EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=${uuid}::uuid)
    OR (${managedId}::uuid IS NULL AND EXISTS(SELECT FROM result_attempts a WHERE a.engine_job_id=${key}))
    OR EXISTS(SELECT FROM solver_evidence_incomplete_quarantines q WHERE q.engine_job_id=${key})
    OR EXISTS(SELECT FROM solver_evidence_orphan_quarantines q WHERE q.engine_job_id=${key})
    ${discard ? sql`OR EXISTS(SELECT FROM solver_evidence_artifacts a WHERE a.engine_job_id=${key})
      OR EXISTS(SELECT FROM solver_evidence_artifacts a
        WHERE starts_with(a.storage_key,'jobs/')
          AND a.engine_job_id IS DISTINCT FROM split_part(a.storage_key,'/',2)
          AND split_part(a.storage_key,'/',2)=${key} AND starts_with(a.storage_key,${prefix}))
      OR EXISTS(SELECT FROM result_media m WHERE starts_with(m.storage_key,'jobs/')
        AND split_part(m.storage_key,'/',2)=${key} AND starts_with(m.storage_key,${prefix}))
      OR EXISTS(SELECT FROM field_render_cache c WHERE starts_with(c.storage_key,'jobs/')
        AND split_part(c.storage_key,'/',2)=${key} AND starts_with(c.storage_key,${prefix}))
      OR EXISTS(SELECT FROM remote_asset_references a WHERE starts_with(a.local_storage_key,'jobs/')
        AND split_part(a.local_storage_key,'/',2)=${key} AND starts_with(a.local_storage_key,${prefix}))
      OR EXISTS(SELECT FROM remote_asset_references a WHERE starts_with(a.cached_storage_key,'jobs/')
        AND split_part(a.cached_storage_key,'/',2)=${key} AND starts_with(a.cached_storage_key,${prefix}))` : sql``}
    AS protected`);
  return state?.protected !== false;
}

function localFiles(options: RetentionTickOptions) {
  return new RetentionFiles(options.mediaDir ?? process.env.MEDIA_DIR ?? "/data/airfoilfoam", options.signal);
}

export async function stripTerminalJobs(
  db: DB,
  engine: EngineClient,
  options: RetentionTickOptions = {},
): Promise<number> {
  const config = retentionConfigFromEnv(options);
  if (config.stripMaxPerTick <= 0) return 0;
  const now = options.now ?? new Date();
  const queryTimeoutMs = Math.max(
    1_000,
    Math.floor(
      envNumber(
        "SWEEPER_RETENTION_QUERY_TIMEOUT_MS",
        DEFAULT_RETENTION_QUERY_TIMEOUT_MS,
      ),
    ),
  );
  const native = localFiles(options);
  if (!options.closedProgressiveBackend && !options.fileMaintenance && !native.available()) return 0;
  const fileMaintenance = options.fileMaintenance ?? native;
  const backend = options.closedProgressiveBackend ?? (configuredDeploymentRole() === "remote-solver" ? native : undefined);
  const progressiveStripped = backend
    ? await stripVerifiedClosedJobs(db,backend,now,config.stripMinAgeMs,config.stripMaxPerTick,queryTimeoutMs,options.signal,
        configuredDeploymentRole() === "remote-solver"
          ? (job, points, signal) => prepareClosedFrameImageCustody(
              db,
              job,
              options.mediaDir ?? process.env.MEDIA_DIR ?? "/data/airfoilfoam",
              points,
              signal,
            )
          : undefined)
    : 0;
  const remainingStripMax = config.stripMaxPerTick - progressiveStripped;
  if (remainingStripMax <= 0) return progressiveStripped;
  const progressiveRootsRemoved = backend
    ? await removeClosedProgressiveRoots(db, backend, now, config.stripMinAgeMs, remainingStripMax, queryTimeoutMs, options.signal)
    : 0;
  const remainingAfterRoots = remainingStripMax - progressiveRootsRemoved;
  if (remainingAfterRoots <= 0) return progressiveStripped + progressiveRootsRemoved;
  const reclaimOptionalCaseState = options.reclaimOptionalCaseState === true;
  const requireDurableMediaBinding =
    options.requireDurableMediaBinding ??
    Boolean(process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim());
  const candidateScanLimit = Math.min(64, Math.max(8, remainingAfterRoots * 4));
  const candidates = (await db.transaction(async (rawTransaction) => {
    const transaction = rawTransaction as unknown as DB;
    await transaction.execute(
      sql`SET LOCAL statement_timeout = ${sql.raw(String(queryTimeoutMs))}`,
    );
    return transaction.execute(sql`
    WITH candidate_jobs AS MATERIALIZED (
      SELECT queued.id
      FROM (
        SELECT j.id,
          COALESCE(j."finishedAt", j."ingestedAt", j."updatedAt", j."createdAt") AS terminal_at
        FROM sim_jobs j
        WHERE j.status IN ('done', 'failed', 'cancelled')
          AND ${solverDirectLifecycleSql("j")}
        AND NOT ${extraProgressiveOwner("j")}
        AND coalesce((j.strip_report#>>'{normalFileHold,retryAfter}')::timestamptz,'-infinity')<=clock_timestamp()
          AND j.engine_job_id IS NOT NULL
          AND (
            j.error = ${DISK_PRESSURE_CANCELLATION_MARKER}
            OR (
              (
                NOT (COALESCE(j.request_payload, '{}'::jsonb) ? 'syncPromiseId')
                OR EXISTS (
                  SELECT 1
                  FROM sync_remote_result_deliveries remote_delivery
                  WHERE remote_delivery.sim_job_id = j.id
                    AND remote_delivery.result_id IS NULL
                    AND remote_delivery.state IN ('delivered', 'superseded')
                )
                OR EXISTS (
                  SELECT 1
                  FROM sync_sweep_promises closed_promise
                  WHERE closed_promise.id::text =
                      COALESCE(j.request_payload, '{}'::jsonb) ->> 'syncPromiseId'
                    AND closed_promise.status = 'cancelled'
                )
              )
              AND COALESCE(j."finishedAt", j."ingestedAt", j."updatedAt", j."createdAt") <=
                ${now.toISOString()}::timestamptz - (${config.stripMinAgeMs}::double precision * interval '1 millisecond')
            )
          )
      ) queued
      ORDER BY queued.terminal_at, queued.id
      LIMIT ${candidateScanLimit}
    ), candidates AS (
      SELECT
        j.id,
        j.engine_job_id,
        j.error,
        j.stripped_at,
        j.strip_report,
        j.request_payload,
        COALESCE(j."finishedAt", j."ingestedAt", j."updatedAt", j."createdAt") AS terminal_at,
        CASE WHEN COALESCE(j.request_payload, '{}'::jsonb) ? 'remoteProgressiveExecution'
          THEN false
          ELSE EXISTS (
          SELECT 1
          FROM results r
          LEFT JOIN result_classifications rc ON rc.result_id = r.id
          WHERE (r.sim_job_id = j.id OR (j.engine_job_id IS NOT NULL AND r.engine_job_id = j.engine_job_id))
            AND ${CONTINUABLE_SQL}
          ) END AS has_continuable,
        CASE WHEN COALESCE(j.request_payload, '{}'::jsonb) ? 'remoteProgressiveExecution'
          THEN false
          ELSE EXISTS (
          SELECT 1
          FROM sim_urans_requests req
          JOIN results r ON r.id = req.continue_from_result_id
          WHERE req.state IN (${sql.join(
            LIVE_URANS_REQUEST_STATES.map((state) => sql`${state}`),
            sql`, `,
          )})
            AND (r.sim_job_id = j.id OR (j.engine_job_id IS NOT NULL AND r.engine_job_id = j.engine_job_id))
          ) END AS has_live_continuation,
        CASE WHEN COALESCE(j.request_payload, '{}'::jsonb) ? 'remoteProgressiveExecution'
          THEN false
          ELSE EXISTS (
          SELECT 1
          FROM sim_precalc_obligation_attempts obligation_attempt
          JOIN sim_precalc_obligations obligation
            ON obligation.id = obligation_attempt.obligation_id
          JOIN result_attempts attempt
            ON attempt.id = obligation_attempt.result_attempt_id
          WHERE obligation.state IN ('pending', 'running')
            AND attempt.engine_job_id IS NOT NULL
            AND attempt.engine_case_slug IS NOT NULL
            AND attempt.evidence_payload ->> 'fidelity' = 'urans_precalc'
            AND EXISTS (
              SELECT 1
              FROM unnest(COALESCE(attempt.quality_warnings, ARRAY[]::text[])) warning
              WHERE warning LIKE ${"%" + URANS_BUDGET_STOP_MARKER + "%"}
                 OR warning LIKE ${"%" + URANS_CONTINUATION_REQUIRED_MARKER + "%"}
            )
            AND (
              attempt.sim_job_id = j.id
              OR (j.engine_job_id IS NOT NULL AND attempt.engine_job_id = j.engine_job_id)
            )
          ) END AS has_live_precalc_continuation
        ,
        CASE WHEN COALESCE(j.request_payload, '{}'::jsonb) ? 'remoteProgressiveExecution'
          THEN false
          ELSE EXISTS (
          SELECT 1
          FROM sim_precalc_obligation_attempts obligation_attempt
          JOIN sim_precalc_obligations obligation
            ON obligation.id = obligation_attempt.obligation_id
          JOIN result_attempts attempt
            ON attempt.id = obligation_attempt.result_attempt_id
          WHERE obligation.state = 'running'
            AND attempt.engine_job_id IS NOT NULL
            AND attempt.engine_case_slug IS NOT NULL
            AND attempt.evidence_payload ->> 'fidelity' = 'urans_precalc'
            AND EXISTS (
              SELECT 1
              FROM unnest(COALESCE(attempt.quality_warnings, ARRAY[]::text[])) warning
              WHERE warning LIKE ${"%" + URANS_BUDGET_STOP_MARKER + "%"}
                 OR warning LIKE ${"%" + URANS_CONTINUATION_REQUIRED_MARKER + "%"}
            )
            AND (
              attempt.sim_job_id = j.id
              OR (j.engine_job_id IS NOT NULL AND attempt.engine_job_id = j.engine_job_id)
            )
          ) END AS has_running_precalc_continuation
        ,
        CASE WHEN COALESCE(j.request_payload, '{}'::jsonb) ? 'remoteProgressiveExecution'
          THEN false
          ELSE EXISTS (
          SELECT 1
          FROM sim_urans_verify_queue verify
          JOIN result_attempts attempt
            ON attempt.id = verify.latest_result_attempt_id
          WHERE verify.state IN ('pending', 'running')
            AND verify.last_outcome IN (
              'continuation_pending',
              'continuation_retry_wait'
            )
            AND attempt.engine_job_id IS NOT NULL
            AND attempt.engine_case_slug IS NOT NULL
            AND attempt.evidence_payload ->> 'fidelity' = 'urans_full'
            AND (
              attempt.sim_job_id = j.id
              OR (
                j.engine_job_id IS NOT NULL
                AND attempt.engine_job_id = j.engine_job_id
              )
            )
          ) END AS has_live_final_continuation,
        CASE WHEN COALESCE(j.request_payload, '{}'::jsonb) ? 'remoteProgressiveExecution'
          THEN false
          ELSE EXISTS (
          SELECT 1
          FROM result_attempts attempt
          JOIN result_classifications attempt_classification
            ON attempt_classification.result_attempt_id = attempt.id
           AND attempt_classification.state = 'rejected'
          JOIN simulation_preset_revisions attempt_revision
            ON attempt_revision.id = attempt.simulation_preset_revision_id
          WHERE attempt.engine_job_id IS NOT NULL
            AND attempt.engine_case_slug IS NOT NULL
            AND attempt.status IN ('done', 'failed')
            AND attempt.source = 'solved'
            AND attempt.evidence_payload ->> 'fidelity' = 'urans_precalc'
            AND attempt.solver_implementation_id IS NOT NULL
            AND attempt_revision.solver_implementation_id IS NOT NULL
            AND attempt.solver_implementation_id =
                attempt_revision.solver_implementation_id
            AND EXISTS (
              SELECT 1
              FROM unnest(COALESCE(attempt.quality_warnings, ARRAY[]::text[])) warning
              WHERE warning LIKE ${"%" + URANS_BUDGET_STOP_MARKER + "%"}
                 OR warning LIKE ${"%" + URANS_CONTINUATION_REQUIRED_MARKER + "%"}
            )
            AND (
              SELECT count(*) = 1
                AND bool_and(
                  artifact.airfoil_id = attempt.airfoil_id
                  AND artifact.sim_job_id IS NOT DISTINCT FROM attempt.sim_job_id
                  AND artifact.engine_job_id IS NOT DISTINCT FROM attempt.engine_job_id
                  AND artifact.engine_case_slug IS NOT DISTINCT FROM attempt.engine_case_slug
                  AND artifact.aoa_deg IS NOT DISTINCT FROM attempt.aoa_deg
                  AND artifact.sha256 ~ '^[0-9a-fA-F]{64}$'
                  AND artifact.byte_size > 0
                  AND length(trim(artifact.storage_key)) > 0
                  AND length(trim(artifact.mime_type)) > 0
                )
              FROM solver_evidence_artifacts artifact
              WHERE artifact.result_id = attempt.result_id
                AND artifact.result_attempt_id = attempt.id
                AND artifact.kind = 'manifest'
            )
            AND (
              attempt.sim_job_id = j.id
              OR (
                j.engine_job_id IS NOT NULL
                AND attempt.engine_job_id = j.engine_job_id
              )
            )
          ) END AS has_attempt_continuable
        ,
        EXISTS (
          SELECT 1
          FROM result_attempts media_attempt
          JOIN result_media media
            ON media.result_attempt_id = media_attempt.id
           AND media.result_id = media_attempt.result_id
          LEFT JOIN result_media_storage_bindings media_binding
            ON media_binding.result_media_id = media.id
          WHERE (
              media_attempt.sim_job_id = j.id
              OR (
                j.engine_job_id IS NOT NULL
                AND media_attempt.engine_job_id = j.engine_job_id
              )
            )
            AND media.sha256 ~ '^[0-9a-fA-F]{64}$'
            AND media.byte_size > 0
            AND media_binding.result_media_id IS NULL
        ) AS has_unbound_result_media
        ,
        (
          j.error = ${DISK_PRESSURE_CANCELLATION_MARKER}
          OR (
            COALESCE(j.request_payload, '{}'::jsonb) ? 'syncPromiseId'
            AND (
              EXISTS (
                SELECT 1
                FROM sync_remote_result_deliveries terminal_delivery
                WHERE terminal_delivery.sim_job_id = j.id
                  AND terminal_delivery.result_id IS NULL
                  AND terminal_delivery.state IN ('delivered', 'superseded', 'blocked')
              )
              OR EXISTS (
                SELECT 1
                FROM sync_sweep_promises closed_promise
                WHERE closed_promise.id::text =
                    COALESCE(j.request_payload, '{}'::jsonb) ->> 'syncPromiseId'
                  AND closed_promise.status = 'cancelled'
              )
            )
          )
        ) AS delete_job_dir
      FROM sim_jobs j
      JOIN candidate_jobs selected ON selected.id = j.id
      WHERE j.status IN ('done', 'failed', 'cancelled')
        AND ${solverDirectLifecycleSql("j")}
        AND NOT ${extraProgressiveOwner("j")}
        AND j.engine_job_id IS NOT NULL
        -- A remote-solver job owns upload source bytes until the hub has
        -- acknowledged every exact generation and the delivery loop has
        -- written its job-level terminal row. Generic stripping currently
        -- retains packaged evidence too, but this explicit fence prevents a
        -- future retention expansion from racing the federation ACK.
        AND (
          j.error = ${DISK_PRESSURE_CANCELLATION_MARKER}
          OR (
            (
              NOT (COALESCE(j.request_payload, '{}'::jsonb) ? 'syncPromiseId')
              OR EXISTS (
                SELECT 1
                FROM sync_remote_result_deliveries remote_delivery
                WHERE remote_delivery.sim_job_id = j.id
                  AND remote_delivery.result_id IS NULL
                  AND remote_delivery.state IN ('delivered', 'superseded')
              )
              OR EXISTS (
                SELECT 1
                FROM sync_sweep_promises closed_promise
                WHERE closed_promise.id::text =
                    COALESCE(j.request_payload, '{}'::jsonb) ->> 'syncPromiseId'
                  AND closed_promise.status = 'cancelled'
              )
            )
            AND COALESCE(j."finishedAt", j."ingestedAt", j."updatedAt", j."createdAt") <=
              ${now.toISOString()}::timestamptz - (${config.stripMinAgeMs}::double precision * interval '1 millisecond')
          )
        )
    )
    SELECT
      id,
      engine_job_id,
      CASE
        WHEN error = ${DISK_PRESSURE_CANCELLATION_MARKER}
          THEN false
        WHEN ${reclaimOptionalCaseState}
          THEN (
            has_live_continuation
            OR has_running_precalc_continuation
            OR has_live_final_continuation
          )
        WHEN stripped_at IS NOT NULL
          AND strip_report ->> 'kept_case_state' = 'true'
          AND NOT has_live_continuation
          AND NOT has_live_precalc_continuation
          AND NOT has_live_final_continuation
          AND (
            NOT (has_continuable OR has_attempt_continuable)
            OR terminal_at <= ${now.toISOString()}::timestamptz - (${config.retentionContinuableDays}::double precision * interval '1 day')
          )
          THEN false
        ELSE (
          has_continuable
          OR has_attempt_continuable
          OR has_live_continuation
          OR has_live_precalc_continuation
          OR has_live_final_continuation
        )
      END AS keep_case_state
      ,
      delete_job_dir
    FROM candidates
    WHERE (
        stripped_at IS NULL
        OR (
          strip_report ->> 'kept_case_state' = 'true'
          AND NOT has_live_continuation
          AND (
            NOT has_live_precalc_continuation
            OR (
              ${reclaimOptionalCaseState}
              AND NOT has_running_precalc_continuation
            )
          )
          AND NOT has_live_final_continuation
          AND (
            ${reclaimOptionalCaseState}
            OR NOT (has_continuable OR has_attempt_continuable)
            OR terminal_at <= ${now.toISOString()}::timestamptz - (${config.retentionContinuableDays}::double precision * interval '1 day')
          )
        )
      )
      AND NOT (COALESCE(request_payload, '{}'::jsonb) ? 'remoteProgressiveExecution')
      AND (NOT ${requireDurableMediaBinding} OR NOT has_unbound_result_media
           OR error = ${DISK_PRESSURE_CANCELLATION_MARKER})
    ORDER BY terminal_at ASC, id ASC
    LIMIT ${remainingAfterRoots}
  `);
  })) as unknown as StripCandidate[];

  let stripped = 0;
  for (const candidate of candidates) {
    try {
      if (options.signal?.aborted) break;
      const effect = await db.transaction(async raw => {
        const tx = raw as unknown as DB;
        await tx.execute(sql`SELECT set_config('statement_timeout',${String(queryTimeoutMs)},true),set_config('lock_timeout','500ms',true)`);
        const [owner] = await tx.execute(sql`SELECT j.id FROM sim_jobs j WHERE j.id=${candidate.id}::uuid
          AND j.engine_job_id=${candidate.engine_job_id} AND j.status IN ('done','failed','cancelled')
          AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
          AND ${solverDirectLifecycleSql("j")} AND NOT ${extraProgressiveOwner("j")} FOR UPDATE SKIP LOCKED`);
        if (!owner) return null;
        if (await protectedDirectory(tx,candidate.engine_job_id,candidate.id,candidate.delete_job_dir))
          throw Error("A registered source still owns this directory");
        let nativeResult;
        if (candidate.delete_job_dir) {
          const removed = await fileMaintenance.discard(candidate.engine_job_id);
          if (removed) nativeResult = {bytes_freed:removed.allocatedBytes,files_removed:removed.files,kept_case_state:false,
            note:"verified disposable engine job directory deleted"};
        } else {
          nativeResult = await fileMaintenance.strip(candidate.engine_job_id,candidate.keep_case_state);
        }
        if (!nativeResult) return "absent" as const;
        await stampStrip(tx,candidate.id,now,nativeResult);
        return nativeResult;
      });
      if (!effect) continue;
      if (effect === "absent") {
        // A gateway 404 corroborates the absent shared-volume path. A live
        // gateway result means this sweeper cannot prove the directory's identity.
        await engine.getJob(candidate.engine_job_id);
        throw Error("Native directory absent for a present engine job");
      }
      console.log(`[sweeper] RETENTION: released ${candidate.engine_job_id}, ${mb(effect.bytes_freed)} MB`);
      stripped++;
    } catch (error) {
      if (error instanceof EngineError && error.status === 409) continue;
      if (error instanceof EngineError && error.status === 404) {
        const report = {bytes_freed:0, files_removed:0, kept_case_state:false, note:"engine job not found"};
        const recorded = await db.execute(sql`UPDATE sim_jobs j SET stripped_at=${now.toISOString()}::timestamptz,
          strip_report=${JSON.stringify(report)}::jsonb WHERE j.id=${candidate.id}::uuid AND j.engine_job_id=${candidate.engine_job_id}
          AND j.status IN ('done','failed','cancelled') AND ${solverDirectLifecycleSql("j")} AND NOT ${extraProgressiveOwner("j")}
          RETURNING j.id`);
        stripped += recorded.length;
        continue;
      }
      await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(coalesce(strip_report,'{}'::jsonb),'{normalFileHold}',
        jsonb_build_object('reason','native-or-registered-source','retryAfter',clock_timestamp()+interval '1 hour'))
        WHERE id=${candidate.id}::uuid AND stripped_at IS NULL`);
      console.error(
        `[sweeper] RETENTION: ${candidate.delete_job_dir ? "delete" : "strip"} failed for job ${candidate.engine_job_id}: ${
          error instanceof Error ? error.message : String(error)
        }`,
      );
    }
  }
  return progressiveStripped + stripped;
}

export async function runOrphanSweep(
  db: DB,
  engine: EngineClient,
  options: RetentionTickOptions = {},
): Promise<number> {
  const config = retentionConfigFromEnv(options);
  const nowMs = (options.now ?? new Date()).getTime();
  try {
    const disk = await engine.maintenanceDisk();
    const line = `[sweeper] DISK: ${pct(disk.used_pct)}% used, ${gb(disk.free_bytes)} GB free`;
    console.log(line);
    if (disk.used_pct >= 80)
      console.warn(
        `[sweeper] DISK WARNING: ${pct(disk.used_pct)}% used, ${gb(disk.free_bytes)} GB free`,
      );
  } catch (error) {
    console.error(
      `[sweeper] DISK: maintenance disk probe failed: ${error instanceof Error ? error.message : String(error)}`,
    );
  }

  let engineJobs;
  try {
    engineJobs = await engine.maintenanceJobs();
  } catch (error) {
    console.error(
      `[sweeper] RETENTION: orphan sweep failed to list engine jobs: ${error instanceof Error ? error.message : String(error)}`,
    );
    return 0;
  }

  const native = localFiles(options);
  if (!options.fileMaintenance && !native.available()) return 0;
  const fileMaintenance = options.fileMaintenance ?? native;
  const knownRows = (await db.execute(sql`
    SELECT id::text AS id,engine_job_id FROM sim_jobs
  `)) as unknown as Array<{ id: string; engine_job_id: string | null }>;
  const knownIds = new Set(
    knownRows
      .flatMap((row) => [row.id,row.engine_job_id])
      .filter((id): id is string => Boolean(id)),
  );

  let deleted = 0;
  let known = 0;
  let young = 0;
  let bytesFreed = 0;
  const oldestAllowedMtime = (nowMs - config.orphanMinAgeMs) / 1000;
  for (const item of engineJobs.items) {
    if (knownIds.has(item.job_id)) {
      known++;
      continue;
    }
    if (
      !Number.isFinite(item.mtime_epoch) ||
      item.mtime_epoch > oldestAllowedMtime
    ) {
      young++;
      continue;
    }
    try {
      if (options.signal?.aborted) break;
      if (await protectedDirectory(db,item.job_id,null,true)) { known++; continue; }
      const response = await fileMaintenance.discard(item.job_id, oldestAllowedMtime);
      if (!response) continue;
      deleted++;
      bytesFreed += response.allocatedBytes;
      console.log(`[sweeper] RETENTION: deleted verified disposable orphan ${item.job_id}, ${mb(response.allocatedBytes)} MB`);
    } catch (error) {
      if (
        error instanceof EngineError &&
        (error.status === 404 || error.status === 409)
      )
        continue;
      console.error(
        `[sweeper] RETENTION: orphan delete failed for job ${item.job_id}: ${
          error instanceof Error ? error.message : String(error)
        }`,
      );
    }
  }
  console.log(
    `[sweeper] RETENTION: orphan sweep deleted ${deleted} job(s), freed ${mb(bytesFreed)} MB ` +
      `(known=${known}, young=${young})`,
  );
  return deleted;
}

export async function sweepSyncImportOrphans(
  db: DB,
  options: SyncImportGcOptions = {},
): Promise<number> {
  const nowMs = (options.now ?? new Date()).getTime();
  const mediaDir =
    options.mediaDir ?? process.env.MEDIA_DIR ?? "/data/airfoilfoam";
  const root = join(mediaDir, "sync-imports");
  const maxPerSweep = Math.max(
    0,
    Math.floor(
      options.maxPerSweep ??
        envNumber(
          "SYNC_IMPORT_GC_MAX_PER_SWEEP",
          DEFAULT_SYNC_IMPORT_GC_MAX_PER_SWEEP,
        ),
    ),
  );
  if (!maxPerSweep) return 0;
  const deleteBatchSize = Math.max(
    1,
    Math.floor(
      options.deleteBatchSize ??
        envNumber(
          "SYNC_IMPORT_GC_DELETE_BATCH_SIZE",
          DEFAULT_SYNC_IMPORT_GC_DELETE_BATCH_SIZE,
        ),
    ),
  );
  const tmpMinAgeMs =
    options.tmpMinAgeMs ??
    envNumber("SYNC_IMPORT_TMP_MIN_AGE_MS", DEFAULT_SYNC_IMPORT_TMP_MIN_AGE_MS);
  const blobMinAgeMs =
    options.blobMinAgeMs ??
    envNumber(
      "SYNC_IMPORT_BLOB_MIN_AGE_MS",
      DEFAULT_SYNC_IMPORT_BLOB_MIN_AGE_MS,
    );
  let removed = 0;

  const tmpDir = join(root, "tmp");
  const entries = await readdir(tmpDir, { withFileTypes: true }).catch(
    () => [],
  );
  entries.sort((left, right) => left.name.localeCompare(right.name));
  for (const entry of entries) {
    if (removed >= maxPerSweep) break;
    if (!entry.isFile()) continue;
    const full = join(tmpDir, entry.name);
    const info = await stat(full).catch(() => null);
    if (!info || nowMs - info.mtimeMs < tmpMinAgeMs) continue;
    await unlink(full).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT") throw error;
    });
    removed += 1;
  }

  const candidates: Array<{
    full: string;
    storageKey: string;
    sha256: string;
  }> = [];
  const buckets = await readdir(root, { withFileTypes: true }).catch(() => []);
  buckets.sort((left, right) => left.name.localeCompare(right.name));
  for (const bucket of buckets) {
    if (!bucket.isDirectory() || bucket.name === "tmp") continue;
    const bucketDir = join(root, bucket.name);
    const bucketEntries = await readdir(bucketDir, {
      withFileTypes: true,
    }).catch(() => []);
    bucketEntries.sort((left, right) => left.name.localeCompare(right.name));
    for (const entry of bucketEntries) {
      if (!entry.isFile()) continue;
      const full = join(bucketDir, entry.name);
      const info = await stat(full).catch(() => null);
      if (!info || nowMs - info.mtimeMs < blobMinAgeMs) continue;
      candidates.push({
        full,
        storageKey: `sync-imports/${bucket.name}/${entry.name}`,
        sha256: entry.name.match(/^[0-9a-fA-F]{64}/)?.[0] ?? entry.name,
      });
    }
  }
  if (!candidates.length) return removed;
  // Referenced candidates do not consume the deletion quota. Continue
  // through deterministic batches until the quota is actually filled, so a
  // stable prefix of referenced blobs cannot starve a later orphan forever.
  // Delete candidates in lock-safe set-based transactions: the former one
  // transaction plus four queries per file could remove only 1,000 files per
  // hour while production accumulated more than 560,000 stale files.
  for (let offset = 0; offset < candidates.length; offset += 1_000) {
    if (removed >= maxPerSweep) break;
    const scanBatch = candidates.slice(offset, offset + 1_000);
    const keys = scanBatch.map((candidate) => candidate.storageKey);
    const [artifacts, media, remote] = await Promise.all([
      db
        .select({ storageKey: solverEvidenceArtifacts.storageKey })
        .from(solverEvidenceArtifacts)
        .where(inArray(solverEvidenceArtifacts.storageKey, keys)),
      db
        .select({ storageKey: resultMedia.storageKey })
        .from(resultMedia)
        .where(inArray(resultMedia.storageKey, keys)),
      db
        .select({ storageKey: remoteAssetReferences.localStorageKey })
        .from(remoteAssetReferences)
        .where(inArray(remoteAssetReferences.localStorageKey, keys)),
    ]);
    const referenced = new Set(
      [...artifacts, ...media, ...remote].map((row) => row.storageKey),
    );
    const eligible = scanBatch.filter(
      (candidate) => !referenced.has(candidate.storageKey),
    );
    for (
      let batchOffset = 0;
      batchOffset < eligible.length && removed < maxPerSweep;
      batchOffset += deleteBatchSize
    ) {
      const deleteBatch = eligible.slice(
        batchOffset,
        batchOffset + Math.min(deleteBatchSize, maxPerSweep - removed),
      );
      if (!deleteBatch.length) continue;
      const deletedCount = await db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as DB;
        // Importers acquire exactly one of these stripes. Cleanup can own
        // several only in globally sorted order, so concurrent cleanup passes
        // cannot deadlock and publication always gets a final reference
        // recheck before unlink.
        const stripeRepresentatives = new Map<number, string>();
        for (const candidate of deleteBatch) {
          const stripe = syncBlobLockStripe(candidate.sha256);
          if (!stripeRepresentatives.has(stripe))
            stripeRepresentatives.set(stripe, candidate.sha256);
        }
        for (const [, sha256] of [...stripeRepresentatives.entries()].sort(
          ([left], [right]) => left - right,
        )) {
          await acquireSyncBlobStripeLock(tx, sha256);
        }
        const lockedKeys = deleteBatch.map((candidate) => candidate.storageKey);
        const lockedArtifacts = await tx
          .select({ storageKey: solverEvidenceArtifacts.storageKey })
          .from(solverEvidenceArtifacts)
          .where(inArray(solverEvidenceArtifacts.storageKey, lockedKeys));
        const lockedMedia = await tx
          .select({ storageKey: resultMedia.storageKey })
          .from(resultMedia)
          .where(inArray(resultMedia.storageKey, lockedKeys));
        const lockedRemote = await tx
          .select({ storageKey: remoteAssetReferences.localStorageKey })
          .from(remoteAssetReferences)
          .where(inArray(remoteAssetReferences.localStorageKey, lockedKeys));
        const lockedReferences = new Set(
          [...lockedArtifacts, ...lockedMedia, ...lockedRemote].map(
            (row) => row.storageKey,
          ),
        );
        let batchRemoved = 0;
        for (const candidate of deleteBatch) {
          if (lockedReferences.has(candidate.storageKey)) continue;
          await unlink(candidate.full).catch((error: NodeJS.ErrnoException) => {
            if (error.code !== "ENOENT") throw error;
          });
          batchRemoved += 1;
        }
        return batchRemoved;
      });
      removed += deletedCount;
    }
  }
  if (removed) {
    console.log(
      `[sweeper] RETENTION: removed ${removed} stale sync import staging/blob file(s)`,
    );
  }
  return removed;
}

async function runRetentionPass(
  db: DB,
  engine: EngineClient,
  options: RetentionTickOptions = {},
): Promise<void> {
  const config = retentionConfigFromEnv(options);
  const nowMs = (options.now ?? new Date()).getTime();
  const stripIntervalMs = Math.max(
    1_000,
    Math.floor(
      envNumber("SWEEPER_STRIP_INTERVAL_MS", DEFAULT_STRIP_INTERVAL_MS),
    ),
  );
  if (
    options.reclaimOptionalCaseState ||
    nowMs - lastStripAtMs >= stripIntervalMs
  ) {
    lastStripAtMs = nowMs;
    try {
      await stripTerminalJobs(db, engine, options);
    } catch (error) {
      console.error(
        `[sweeper] RETENTION: strip reaper failed: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }

  if (
    options.forceOrphanSweep ||
    nowMs - lastOrphanSweepAtMs >= config.orphanSweepMs
  ) {
    lastOrphanSweepAtMs = nowMs;
    try {
      await runOrphanSweep(db, engine, options);
    } catch (error) {
      console.error(
        `[sweeper] RETENTION: orphan sweep failed: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }

  const syncImportGcIntervalMs = envNumber(
    "SYNC_IMPORT_GC_INTERVAL_MS",
    DEFAULT_SYNC_IMPORT_GC_INTERVAL_MS,
  );
  if (
    options.forceOrphanSweep ||
    nowMs - lastSyncImportGcAtMs >= syncImportGcIntervalMs
  ) {
    lastSyncImportGcAtMs = nowMs;
    try {
      await sweepSyncImportOrphans(db, { now: options.now, mediaDir: options.mediaDir });
    } catch (error) {
      console.error(
        `[sweeper] RETENTION: sync import GC failed: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }
}

const pendingRetention = new WeakMap<DB, Promise<void>>();

export async function retentionTick(
  db: DB,
  engine: EngineClient,
  options: RetentionTickOptions = {},
): Promise<void> {
  const previous = pendingRetention.get(db);
  const operation = (previous ?? Promise.resolve())
    .catch(() => {})
    .then(() => runRetentionPass(db, engine, options));
  pendingRetention.set(db, operation);
  try {
    await operation;
  } finally {
    if (pendingRetention.get(db) === operation) pendingRetention.delete(db);
  }
}
