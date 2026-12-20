import { randomUUID } from "node:crypto";
import { is, sql } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import { ProgressiveReportIdentityConflict,withProgressiveReportReadSignal } from "./progressive-report-reader";
import { ProgressiveRemoteEvidenceConflict } from "./progressive-remote-evidence";
import {
  prepareDiagnosticRetryReviewPlans,
  TargetedDiagnosticPreparationStale,
  type DiagnosticRetryReviewIdentity,
} from "./progressive-targeted-diagnostic-recovery";
import {
  TargetedDiagnosticRecoveryBusy,
  TargetedDiagnosticRecoveryRefused,
  targetedDiagnosticTransaction,
} from "./progressive-targeted-diagnostic-state";

const MAX_REVIEWS = 16;
const JOB_DEADLINE_MS = 15_000;
const REPEATED_TIMEOUT_ATTEMPTS = 4;
const SLOW_JOB_DEADLINE_MS = 40_000;
const REVIEW_TIMEOUT_REASON = "The operation was aborted due to timeout";
type Prepared = Awaited<ReturnType<typeof prepareDiagnosticRetryReviewPlans>>;
interface CachedReview { identity: string; expires: number; apply: Prepared }
// Only immutable prepared proofs survive admission contention. Every use still
// performs the full locked current-state comparison. No bodies or eligibility
// decisions are shared with claims, and expiry can only discard a preparation.
const preparedReviews = new WeakMap<DB, Map<string,CachedReview>>();
const ids = (rows: readonly { unit_id: string }[]) =>
  sql.join(rows.map(row => sql`${row.unit_id}::uuid`),sql`, `);

// Root readers get a directly bounded SQL statement without holding a
// transaction across an archive fetch. Selector transactions keep their own
// short timeout and signal checks, including the final mutation transaction.
function boundedReviewDb(db: DB, signal: AbortSignal): DB {
  return new Proxy(db,{ get(target,property) {
    if (property==="execute") return (query: Parameters<DB["execute"]>[0]) =>
      targetedDiagnosticTransaction(db,connection => connection.execute(query),signal);
    const value = Reflect.get(target,property,target);
    return typeof value==="function" ? value.bind(target) : value;
  } });
}

function contention(error: unknown) {
  const code = error && typeof error==="object" && "code" in error ? error.code : undefined;
  return error instanceof TargetedDiagnosticRecoveryBusy || ["55P03","40001","40P01"].includes(String(code));
}

/** A small pass over indexed NEW requeue obligations, never the old backlog.
 * Leasing is short and per physical parent. All cold work runs on the unlocked
 * root; a failed read is bounded and stays fenced while later parents progress.
 * The result counts exact units, including refused/stale reviewed identities. */
export async function processDiagnosticRetryReviews(
  db: DB, limit = 4,
): Promise<{ inspected:number; inserted:number; deferred:number; stale:number }> {
  if (is(db,PgTransaction)) throw new Error("Diagnostic retry review requires an unlocked root DB");
  if (!Number.isSafeInteger(limit) || limit<1) throw new Error("Diagnostic retry review requires a positive bounded limit");
  limit = Math.min(limit,MAX_REVIEWS);
  const result = { inspected:0,inserted:0,deferred:0,stale:0 };
  const due = await targetedDiagnosticTransaction(db,connection => connection.execute<DiagnosticRetryReviewIdentity>(sql`
    SELECT review.*,count(*) OVER (PARTITION BY review.parent_job_id)::integer AS due_parent_count
    FROM progressive_diagnostic_retry_reviews review
    WHERE review.state='pending' AND review.next_review_at<=clock_timestamp()
      AND (review.lease_until IS NULL OR review.lease_until<=clock_timestamp())
      AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews owned
        WHERE owned.parent_job_id=review.parent_job_id AND owned.lease_until>clock_timestamp())
    ORDER BY review.next_review_at,review.parent_job_id,review.unit_id LIMIT ${limit}
  `),AbortSignal.timeout(5_000));
  const groups = new Map<string,DiagnosticRetryReviewIdentity[]>();
  for (const row of due) {
    const group = groups.get(row.parent_job_id) ?? [];
    group.push(row);
    groups.set(row.parent_job_id,group);
  }
  let cache = preparedReviews.get(db);
  if (!cache) preparedReviews.set(db,cache=new Map());
  for (const [job,entry] of cache) if (entry.expires<=Date.now()) cache.delete(job);
  // One bounded parent at a time per client also supports transaction-backed
  // callers used by the PostgreSQL integration harness. Other processes may
  // review independent parents concurrently; the persisted lease is authority.
  let slowParentUsed = false;
  for (const [jobId,rows] of groups) {
    const slow = rows.length===rows[0].due_parent_count && rows.every(row =>
      row.review_attempts>=REPEATED_TIMEOUT_ATTEMPTS && row.reason===REVIEW_TIMEOUT_REASON);
    if (slow && slowParentUsed) continue;
    const outcome = await processParent(jobId,rows,slow);
    if (slow && outcome.inspected) slowParentUsed = true;
    for (const key of ["inspected","inserted","deferred","stale"] as const) result[key]+=outcome[key];
  }
  return result;

  async function processParent(jobId: string, rows: DiagnosticRetryReviewIdentity[], slow: boolean) {
    const token = randomUUID();
    const leased = await targetedDiagnosticTransaction(db,async connection => {
      const [lock] = await connection.execute(sql`SELECT pg_try_advisory_xact_lock(
        hashtextextended('progressive-diagnostic-retry-review:' || ${jobId},0)) AS acquired`);
      if (!lock?.acquired) return [];
      const [owned] = await connection.execute(sql`SELECT unit_id FROM progressive_diagnostic_retry_reviews
        WHERE parent_job_id=${jobId}::uuid AND lease_until>clock_timestamp() LIMIT 1`);
      if (owned) return [];
      return connection.execute<DiagnosticRetryReviewIdentity>(sql`WITH selected AS MATERIALIZED (
        SELECT unit_id FROM progressive_diagnostic_retry_reviews
        WHERE unit_id IN (${ids(rows)}) AND parent_job_id=${jobId}::uuid AND state='pending'
          AND next_review_at<=clock_timestamp() AND (lease_until IS NULL OR lease_until<=clock_timestamp())
        ORDER BY unit_id FOR UPDATE SKIP LOCKED
      ) UPDATE progressive_diagnostic_retry_reviews review
        SET lease_token=${token}::uuid,lease_until=clock_timestamp()+interval '60 seconds',
          next_review_at=clock_timestamp()+interval '60 seconds',review_attempts=review_attempts+1
        FROM selected WHERE review.unit_id=selected.unit_id RETURNING review.*`);
    },AbortSignal.timeout(5_000));
    if (!leased.length) return { inspected:0,inserted:0,deferred:0,stale:0 };
    const identity = analysisContentHash(leased.map(row => ({ unit_id:row.unit_id,review_id:row.review_id,
      parent_attempt_token:row.parent_attempt_token,parent_job_id:row.parent_job_id,last_attempt_token:row.last_attempt_token,
      point_content_signature:row.point_content_signature,unit_version:row.unit_version })).sort((a,b) => a.unit_id.localeCompare(b.unit_id)));
    const signal = AbortSignal.timeout(slow ? SLOW_JOB_DEADLINE_MS : JOB_DEADLINE_MS);
    try {
      let prepared = cache!.get(jobId);
      if (!prepared || prepared.identity!==identity || prepared.expires<=Date.now()) {
        cache!.delete(jobId);
        // Avoid slow proof when contention is already visible. This transaction
        // releases the mutex before any body read; the final comparison owns it.
        const available = await targetedDiagnosticTransaction(db,tryProgressiveAdmissionLock,signal);
        if (!available) throw new TargetedDiagnosticRecoveryBusy("Diagnostic retry review deferred while CFD admission is busy");
        const apply = await withProgressiveReportReadSignal(signal,
          () => prepareDiagnosticRetryReviewPlans(boundedReviewDb(db,signal),leased,signal));
        prepared = { identity,expires:Date.now()+5*60_000,apply };
        if (cache!.size>=MAX_REVIEWS) cache!.delete(cache!.keys().next().value!);
        cache!.set(jobId,prepared);
      }
      signal.throwIfAborted();
      const applied = await prepared.apply(token,signal);
      cache!.delete(jobId);
      return { inspected:leased.length,inserted:applied.inserted,deferred:0,stale:applied.stale };
    } catch (error) {
      const busy = contention(error);
      const stalePreparation = error instanceof TargetedDiagnosticPreparationStale;
      const refused = !busy && !stalePreparation && (error instanceof TargetedDiagnosticRecoveryRefused ||
        error instanceof ProgressiveReportIdentityConflict || error instanceof ProgressiveRemoteEvidenceConflict);
      if (!busy) cache!.delete(jobId);
      // Sibling drift invalidates the whole preparation, not the exact review
      // identity. Discard its cache; the next due pass rereads proof unlocked.
      // Unknown/archive failures are never interpreted as an absent diagnosis.
      // Retry with capped backoff; the indexed claim fence remains throughout.
      const reason = error instanceof Error ? error.message.slice(0,1000) : "Diagnostic proof is temporarily unavailable";
      const changed = await targetedDiagnosticTransaction(db,connection => connection.execute(sql`
        UPDATE progressive_diagnostic_retry_reviews SET state=${refused ? "refused" : "pending"},
          lease_token=NULL,lease_until=NULL,reason=${reason},
          next_review_at=clock_timestamp()+least(300,30*power(2,least(review_attempts-1,4))) * interval '1 second'
        WHERE lease_token=${token}::uuid AND unit_id IN (${ids(leased)})
          AND review_id IN (${sql.join(leased.map(row => sql`${row.review_id}::uuid`),sql`, `)})
        RETURNING unit_id
      `),AbortSignal.timeout(5_000));
      return { inspected:leased.length,inserted:0,deferred:refused ? 0 : changed.length,
        stale:refused ? leased.length : leased.length-changed.length };
    }
  }
}
