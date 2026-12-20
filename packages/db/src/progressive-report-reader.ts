import { sql, type SQL } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import { createHash } from "node:crypto";
import type { ProgressiveReportArchiveEntry } from "./progressive-report-archive";
import { AsyncLocalStorage } from "node:async_hooks";
import { LegacyOriginSigner } from "./legacy-report-signature";
import type { DB, Sql } from "./client";
import { analysisContentHash } from "./analysis-target";
import { registeredWorkerArchiveOwner } from "./registered-worker-archive-owner";
import {
  canonicalReportJson,
  parseReportJson,
  readWithWorkerDecode,
  reportTextIdentity,
  reportValidationValue,
  reportValidationValueWithNumberRange,
  type ProgressiveReportArchiveReadIdentity,
} from "./progressive-report-archive";
import type { ProgressiveRemoteReport } from "./progressive-remote-report";

export const DEFAULT_PROGRESSIVE_REPORT_READ_TIMEOUT_MS = 15_000;

// An outer bounded review may have less time than an individual archive read.
// This scope only limits I/O lifetime; it cannot establish source eligibility.
const reportReadSignal = new AsyncLocalStorage<AbortSignal>();
const progressiveReportReadTimeout = new AsyncLocalStorage<number>();
async function abortableReportRead<T>(signal: AbortSignal | undefined, action: () => Promise<T>): Promise<T> {
  signal?.throwIfAborted();
  if (!signal) return action();
  let abort!: () => void;
  const cancelled = new Promise<never>((_, reject) => {
    abort = () => reject(signal.reason);
    signal.addEventListener("abort",abort,{ once:true });
    if (signal.aborted) abort();
  });
  try { return await Promise.race([action(),cancelled]); }
  finally { signal.removeEventListener("abort",abort); }
}
export function withProgressiveReportReadSignal<T>(signal: AbortSignal, action: () => Promise<T>): Promise<T> {
  return reportReadSignal.run(signal,() => abortableReportRead(signal,action));
}

/** A delivery may opt into the installed reader's bounded maximum for one
 * operation. Custom lower installation limits remain authoritative. */
export function withProgressiveReportReadTimeout<T>(
  timeoutMs: number,
  action: () => Promise<T>,
): Promise<T> {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 30_000)
    throw new Error("Progressive report reads require a 1..30000ms deadline");
  return progressiveReportReadTimeout.run(timeoutMs, action);
}

/** A narrowly selected large local worker JSONL read may use the dedicated
 * repeated-timeout budget. Ordinary callers remain capped at 30 seconds. */
export function withLargeLocalProgressiveReportReadTimeout<T>(
  action: () => Promise<T>,
): Promise<T> {
  return progressiveReportReadTimeout.run(90_000, action);
}

export type ProgressiveReportSourceKind = "remote" | "worker";

export interface ProgressiveReportReference {
  sourceKind: ProgressiveReportSourceKind;
  executionId: string;
  sequence: number;
  contentSignature: string;
}

export interface ProgressiveReportArchiveIdentity extends ProgressiveReportArchiveReadIdentity {
  sourceKind: ProgressiveReportSourceKind;
  memberKind: "report";
  legacyInstanceId?: string;
  legacySolverId?: string;
  legacyScopeSha256?: string;
  legacyPageMemberCount?: number;
  legacyReadMode?: "registered-get" | "hub-local-reader";
  legacyLocalStorageKey?: string;
  signal: AbortSignal;
}

// Minted only after the exact generation, member bytes and signed content
// have all verified. A parsed report supplied by a caller has no such pin.
interface VerifiedArchiveMember {
  identity: ProgressiveReportArchiveReadIdentity;
  bundleId: string;
}
const archivedMembers = new WeakMap<ProgressiveRemoteReport, VerifiedArchiveMember>();
export function verifiedProgressiveReportMember(report: ProgressiveRemoteReport) {
  return archivedMembers.get(report);
}

export async function recheckRemoteReportMember(db: DB, proof: VerifiedArchiveMember, lock = false) {
  const i = proof.identity;
  const [row] = await db.execute(sql`SELECT 1 FROM progressive_remote_reports r
    JOIN public.progressive_report_archive_bundles b ON b.id=r.archive_bundle_id
      AND b.source_kind='remote' AND b.sim_job_id=r.sim_job_id AND b.verified_at IS NOT NULL
    JOIN public.progressive_report_archive_members m ON m.bundle_id=b.id AND m.source_kind=b.source_kind
      AND m.sim_job_id=r.sim_job_id AND m.member_kind='report' AND m.sequence=r.sequence AND m.content_signature=r.content_signature
    WHERE r.sim_job_id=${i.executionId}::uuid AND r.sequence=${i.sequence} AND r.content_signature=${i.signature}
      AND r.archived_at IS NOT NULL AND b.id=${proof.bundleId}::uuid AND b.bucket=${i.bucket}
      AND b.object_key=${i.objectKey} AND b.generation=${i.generation} AND b.crc32c=${i.crc32c}
      AND b.stored_sha256=${i.storedSha256} AND b.stored_byte_size=${i.storedByteSize}
      AND b.mime_type=${i.mimeType} AND b.archive_format=${i.archiveFormat} AND b.compression=${i.compression}
      AND b.member_count=${i.memberCount} AND b.first_sequence=${i.firstSequence} AND b.last_sequence=${i.lastSequence}
      AND m.report_sha256=${i.reportSha256} AND m.report_byte_size=${i.reportByteSize}
      ${lock ? sql`FOR SHARE OF r,b,m` : sql``}`);
  return Boolean(row);
}

/** The normal API logger records these verified identifiers. Its HTTP error
 * response contains only the message. Do not attach report bodies or credentials. */
export class ProgressiveReportArchiveTimeout extends Error {
  readonly member;
  constructor(identity: ProgressiveReportArchiveIdentity, archiveBundleId?: string) {
    super("Archived progressive full report read timed out");
    const { signal: _signal, ...pin } = identity;
    this.member = Object.freeze({
      sourceKind: identity.sourceKind,
      executionId: identity.executionId,
      sequence: identity.sequence,
      contentSignature: identity.signature,
      generation: identity.generation,
      reportSha256: identity.reportSha256,
      reportByteSize: identity.reportByteSize,
      archiveBundleId,
      archiveIdentity: analysisContentHash(pin),
      archiveFormat: identity.archiveFormat,
      storedByteSize: identity.storedByteSize,
    });
  }
}

const readerTimeouts = new WeakSet<ProgressiveReportArchiveTimeout>();
function archiveReadTimeout(identity: ProgressiveReportArchiveIdentity, bundle: string) {
  const error = new ProgressiveReportArchiveTimeout(identity, bundle);
  readerTimeouts.add(error);
  return error;
}

/** Only the installed reader's own deadline can authorize a delivery cooldown. */
export function workerReportArchiveTimeout(error: unknown) {
  return error instanceof ProgressiveReportArchiveTimeout && readerTimeouts.has(error) &&
    error.member.sourceKind === "worker" && UUID.test(error.member.archiveBundleId ?? "")
    ? error.member : undefined;
}

export interface ProgressiveReportArchiveReader {
  read(identity: ProgressiveReportArchiveIdentity, connection: DB,
    delivery?: { deadlineAtMs: number }): Promise<string>;
  /** Supervised adapters must reap cancellation before the delivery slot frees. */
  join?(signal: AbortSignal): Promise<void>;
  visitRemoteJsonl?(
    root: ProgressiveReportArchiveReadIdentity,
    owner: { executionId: string; solverId: string; promiseId: string; assignmentSignature: string },
    visit: (entry: ProgressiveReportArchiveEntry) => void,
    signal: AbortSignal,
  ): Promise<void>;
  visitRemoteSharedResult?(
    root: ProgressiveReportArchiveReadIdentity,
    owner: { executionId: string; solverId: string; promiseId: string; assignmentSignature: string },
    expected: readonly {
      sequence: number;
      signature: string;
      reportSha256: string;
      reportByteSize: number;
    }[],
    visit: (entry: ProgressiveReportArchiveEntry) => void,
    signal: AbortSignal,
  ): Promise<void>;
}

export function currentProgressiveReportReadTimeoutMs() {
  const installedTimeout = installed?.timeoutMs ?? DEFAULT_PROGRESSIVE_REPORT_READ_TIMEOUT_MS;
  const scopedTimeout = progressiveReportReadTimeout.getStore();
  return scopedTimeout !== undefined && installedTimeout === DEFAULT_PROGRESSIVE_REPORT_READ_TIMEOUT_MS
    ? scopedTimeout
    : installedTimeout;
}

/** The callback is provisional until the entire pinned root has passed its EOF checks. */
export async function visitInstalledRemoteJsonl(
  root: ProgressiveReportArchiveReadIdentity,
  owner: { executionId: string; solverId: string; promiseId: string; assignmentSignature: string },
  visit: (entry: ProgressiveReportArchiveEntry) => void,
): Promise<boolean> {
  const adapter = installed?.reader;
  if (!adapter?.visitRemoteJsonl || root.archiveFormat !== "jsonl") return false;
  const timeout = AbortSignal.timeout(currentProgressiveReportReadTimeoutMs());
  const outer = reportReadSignal.getStore();
  const signal = outer ? AbortSignal.any([timeout,outer]) : timeout;
  await abortableReportRead(outer,() => adapter.visitRemoteJsonl!(root, owner, visit, signal));
  signal.throwIfAborted();
  return true;
}

export async function visitInstalledRemoteSharedResult(
  root: ProgressiveReportArchiveReadIdentity,
  owner: { executionId: string; solverId: string; promiseId: string; assignmentSignature: string },
  expected: readonly {
    sequence: number;
    signature: string;
    reportSha256: string;
    reportByteSize: number;
  }[],
  visit: (entry: ProgressiveReportArchiveEntry) => void,
): Promise<boolean> {
  const adapter = installed?.reader;
  if (!adapter?.visitRemoteSharedResult || root.archiveFormat !== "shared-result-v1") return false;
  const timeout = AbortSignal.timeout(installed!.timeoutMs);
  const outer = reportReadSignal.getStore();
  const signal = outer ? AbortSignal.any([timeout, outer]) : timeout;
  await abortableReportRead(signal, () => adapter.visitRemoteSharedResult!(root, owner, expected, visit, signal));
  signal.throwIfAborted();
  return true;
}

const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;
const SHA256 = /^[a-f0-9]{64}$/;
const MAX_REPORT_BYTES = 512 * 1024 * 1024;
type ReportOwner = Pick<ProgressiveRemoteReport, "solverId" | "promiseId" | "assignmentSignature">;
interface InstalledReader {
  reader: ProgressiveReportArchiveReader;
  timeoutMs: number;
  pending: Map<string, Promise<ProgressiveRemoteReport>>;
  workerPending: WeakMap<DB, Map<string, Promise<ProgressiveRemoteReport>>>;
  workerPendingCount: number;
  workerPendingBytes: number;
}
let installed: InstalledReader | null = null;

const MAX_WORKER_PENDING = 16;
const MAX_WORKER_PENDING_BYTES = 128 * 1024 ** 2;
const MAX_WORKER_PREPARED = 4;
const MAX_WORKER_PREPARED_BYTES = 64 * 1024 ** 2;
export type WorkerReportReadPhase =
  | "worker_report_catalog" | "worker_report_owner"
  | "worker_report_restore" | "worker_report_verify"
  | "worker_report_sql"
  | "worker_report_prepared" | "worker_report_pending"
  | "worker_report_freeze" | "worker_report_clone";
type WorkerReportReadObserver = <T>(phase: WorkerReportReadPhase, action: () => Promise<T>) => Promise<T>;
interface WorkerDeliveryReads {
  root: DB;
  connections: Map<DB, number>;
  prepared: Map<string, { installed: InstalledReader; report: ProgressiveRemoteReport; bytes: number }>;
  bytes: number;
  closed: boolean;
  controllers: Set<AbortController>;
  joins: Set<Promise<void>>;
  readConnections: Map<DB, DB>;
  signal: AbortSignal;
  observe?: WorkerReportReadObserver;
}
interface WorkerSourceRead {
  controller: AbortController;
  deadlineAtMs: number;
  timeout: () => Error;
}
const workerDeliveryReads = new AsyncLocalStorage<WorkerDeliveryReads>();
const workerReadConnections = new WeakMap<DB, DB>();

type WorkerReadRows = Awaited<ReturnType<DB["execute"]>>;
interface WorkerReadQuery extends PromiseLike<WorkerReadRows> {
  execute(): WorkerReadQuery;
  resolve(rows: WorkerReadRows): void;
  reject(error: unknown): void;
  // postgres-js 3.4's public cancel() discards the cancellation socket promise.
  // Retain that same driver's canceller so BOTH the SQL and CancelRequest join.
  canceller: ((query: WorkerReadQuery) => Promise<unknown>) | null;
}

async function cancellableWorkerReadSql(db: DB, query: SQL, signal: AbortSignal,
  protectedTransaction = false): Promise<WorkerReadRows> {
  signal.throwIfAborted();
  db = workerReadConnections.get(db) ?? db;
  if (!protectedTransaction && db instanceof PgTransaction) {
    // PostgreSQL cancellation aborts the current transaction. Confine it to a
    // savepoint so a caller-owned transaction can still record failure/retry.
    return db.transaction(tx => cancellableWorkerReadSql(tx as unknown as DB, query, signal, true));
  }
  const pending = db.execute(query);
  const client = (db as unknown as { session?: { client?: Pick<Sql, "unsafe"> } }).session?.client;
  // Execute-only adapters retain their supplied database and join their work.
  // Native Drizzle queries expose the compiled, parameterized statement.
  if (!client || !("getQuery" in pending) || typeof pending.getQuery !== "function") {
    const rows = await pending;
    signal.throwIfAborted();
    return rows;
  }
  const compiled = pending.getQuery();
  const reading = client.unsafe(compiled.sql, compiled.params as never[]) as unknown as WorkerReadQuery;
  let finished = false;
  const resolve = reading.resolve, reject = reading.reject;
  reading.resolve = rows => { finished = true; resolve(rows); };
  reading.reject = error => { finished = true; reject(error); };
  const result = Promise.resolve(reading.execute());
  let cancellation: Promise<unknown> | undefined;
  const abort = () => {
    // A reply may already have settled the driver before its await resumes.
    // Cancelling that handle would leave a deferred CancelRequest unfulfilled.
    if (finished) return;
    const cancel = reading.canceller;
    if (!cancel) return;
    reading.canceller = null;
    cancellation = Promise.resolve(cancel(reading));
    // Observe rejection immediately; the promise is still joined below.
    void cancellation.catch(() => undefined);
  };
  try {
    // Let postgres-js enqueue its lazy query before cancelling a queued read.
    await Promise.resolve();
    signal.addEventListener("abort", abort, { once: true });
    if (signal.aborted) abort();
    const rows = await result;
    signal.throwIfAborted();
    return rows;
  } catch (error) {
    signal.throwIfAborted();
    throw error;
  } finally {
    signal.removeEventListener("abort", abort);
    if (cancellation) await Promise.allSettled([cancellation]);
  }
}

/** Cancel this statement, including pool admission, through its actual driver.
 * Keep the supplied pool/transaction and its existing server timeout settings.
 * Joining includes the query response and the driver's cancellation socket. */
export async function executeWorkerReportReadSql(db: DB, query: SQL, options: {
  signal: AbortSignal;
  deadlineAtMs: number;
}): Promise<WorkerReadRows> {
  const { signal, deadlineAtMs } = options;
  signal.throwIfAborted();
  if (Date.now() >= deadlineAtMs) throw new Error("Worker report SQL read deadline exceeded");
  return cancellableWorkerReadSql(db, query, AbortSignal.any([
    signal, AbortSignal.timeout(Math.max(1, deadlineAtMs - Date.now())),
  ]));
}

/** Use for source preparation/rechecks and their atomic receipt, never failure
 * persistence. Preserve the caller's pool/transaction and ordinary statement
 * limits behind a scoped cancellable view. */
export function workerReportDeliveryReadDatabase(db: DB): DB {
  const scope = workerDeliveryReads.getStore();
  if (!scope || scope.closed || !scope.connections.has(db)) return db;
  if (workerReadConnections.has(db)) return db;
  const existing = scope.readConnections.get(db);
  if (existing) return existing;
  const connection = Object.create(db) as DB;
  connection.execute = ((query: SQL) => {
    if (scope.closed) return Promise.reject(new Error("Worker delivery preparation ended"));
    // A member's shorter deadline must also stop SQL issued by its adapter.
    // Retain delivery cancellation for reads outside a particular member.
    const memberSignal = reportReadSignal.getStore();
    const signal = memberSignal ? AbortSignal.any([scope.signal, memberSignal]) : scope.signal;
    const reading = cancellableWorkerReadSql(db, query, signal);
    const joined = reading.then(() => undefined, () => undefined);
    scope.joins.add(joined);
    void joined.then(() => scope.joins.delete(joined));
    return reading;
  }) as unknown as DB["execute"];
  workerReadConnections.set(connection, db);
  scope.readConnections.set(db, connection);
  scope.connections.set(connection, 1);
  return connection;
}

export function workerReportDeliverySignal(): AbortSignal | undefined {
  return workerDeliveryReads.getStore()?.signal;
}

function observeWorkerReportRead<T>(phase: WorkerReportReadPhase, action: () => T | Promise<T>): Promise<T> {
  const observe = workerDeliveryReads.getStore()?.observe;
  return observe ? observe(phase, async () => action()) : Promise.resolve().then(action);
}

/** Prepared values live for exactly one delivery, never its next retry. */
export async function withWorkerReportDeliveryReads<T>(db: DB, action: () => Promise<T>, options: {
  signal?: AbortSignal;
  observe?: WorkerReportReadObserver;
} = {}): Promise<T> {
  options.signal?.throwIfAborted();
  const lifecycle = new AbortController();
  const scope: WorkerDeliveryReads = {
    root: db, connections: new Map([[db, 1]]), prepared: new Map(), bytes: 0, closed: false, controllers: new Set(),
    joins: new Set(), readConnections: new Map(), signal: lifecycle.signal, observe: options.observe,
  };
  return workerDeliveryReads.run(scope, async () => {
    const abort = () => {
      lifecycle.abort(options.signal?.reason);
      for (const controller of scope.controllers) controller.abort(options.signal?.reason);
    };
    options.signal?.addEventListener("abort", abort, { once: true });
    try { options.signal?.throwIfAborted(); return await action(); }
    finally {
      scope.closed = true;
      lifecycle.abort(new Error("Worker delivery preparation ended"));
      for (const controller of scope.controllers) controller.abort(new Error("Worker delivery preparation ended"));
      // Join source SQL and supervised readers before releasing preparation.
      while (scope.joins.size) await Promise.allSettled([...scope.joins]);
      options.signal?.removeEventListener("abort", abort);
      scope.controllers.clear();
      scope.prepared.clear();
      scope.connections.clear();
      scope.readConnections.clear();
      scope.bytes = 0;
    }
  });
}

/** Call only with the actual child returned by parent.transaction(). */
export async function withWorkerReportDeliveryConnection<T>(parent: DB, child: DB, action: () => Promise<T>): Promise<T> {
  const scope = workerDeliveryReads.getStore();
  if (!scope || scope.closed || !scope.connections.has(parent)) return action();
  scope.connections.set(child, (scope.connections.get(child) ?? 0) + 1);
  try { return await action(); }
  finally {
    const count = scope.connections.get(child) ?? 0;
    if (count > 1) scope.connections.set(child, count - 1);
    else {
      scope.connections.delete(child);
      const wrapper = scope.readConnections.get(child);
      if (wrapper) scope.connections.delete(wrapper);
      scope.readConnections.delete(child);
    }
  }
}

async function workerDeliveryOwner(db: DB, identity: Omit<ProgressiveReportArchiveIdentity, "signal">,
  bundleId: string, signal: AbortSignal) {
  signal.throwIfAborted();
  const owned = await registeredWorkerArchiveOwner(db, identity.executionId);
  signal.throwIfAborted();
  const owner = { solverId: owned.envelope.solverId, promiseId: owned.envelope.promiseId,
    assignmentSignature: owned.envelope.contentSignature };
  // The broker's native read path also requires current registration and its
  // exact local hub binding. Recheck these before every prepared/in-flight hit.
  const native = identity.archiveFormat === "shared-result-v1" || (identity.archiveFormat === "jsonl" &&
    identity.objectKey.endsWith(`/remote/${identity.executionId}/${identity.storedSha256}.jsonl.gz`));
  const [binding] = await db.execute(sql`SELECT encode(sha256(convert_to(jsonb_build_array(
      settings.instance_id,settings.remote_solver_registered_id,settings.upstream_base_url,
      settings.remote_solver_auth_token,registration.id,registration.instance_id,registration.revoked_at,
      job.request_payload->'remoteProgressiveExecution',job.request_payload->'upstreamBaseUrl',
      promise.id,promise.registered_solver_id,promise.source_base_url,
      link.hub_bundle_id,link.read_identity,link.worker_instance,link.registered_solver_id,link.promise_id,
      link.assignment_signature,link.upstream_base_url,link.inventory_signature,
      to_jsonb(link.*)->'shared_result_object',to_jsonb(link.*)->'point_anchors')::text,'UTF8')),'hex') AS worker_read_binding,
      (registration.id=${owner.solverId}::uuid AND registration.instance_id=settings.instance_id::text
       AND registration.revoked_at IS NULL AND link.worker_instance=settings.instance_id
       AND link.registered_solver_id=${owner.solverId}::uuid AND link.promise_id=${owner.promiseId}::uuid
       AND link.assignment_signature=${owner.assignmentSignature} AND link.upstream_base_url=${owned.baseUrl}
       AND link.read_identity=${JSON.stringify(identity)}::jsonb) AS native_binding_valid
    FROM sync_api_settings settings
    JOIN progressive_worker_reports report ON report.sim_job_id=${identity.executionId}::uuid AND report.sequence=${identity.sequence}
      AND report.content_signature=${identity.signature} AND report.assignment_signature=${owner.assignmentSignature}
      AND report.acknowledged_at IS NOT NULL AND report.archived_at IS NOT NULL
      AND report.archive_bundle_id=${bundleId}::uuid
    JOIN sim_jobs job ON job.id=report.sim_job_id AND job.request_payload->>'remoteSolver'='true'
      AND job.request_payload#>>'{remoteProgressiveExecution,contentSignature}'=${owner.assignmentSignature}
      AND job.request_payload->>'upstreamBaseUrl'=${owned.baseUrl}
    JOIN sync_sweep_promises promise ON promise.id::text=job.request_payload->>'syncPromiseId'
      AND promise.id=${owner.promiseId}::uuid AND promise.registered_solver_id=${owner.solverId}::uuid
      AND promise.source_base_url=${owned.baseUrl}
    JOIN public.progressive_report_archive_members member ON member.bundle_id=report.archive_bundle_id
      AND member.source_kind='worker' AND member.member_kind='report' AND member.sim_job_id=report.sim_job_id
      AND member.sequence=report.sequence AND member.content_signature=report.content_signature
      AND member.report_sha256=${identity.reportSha256} AND member.report_byte_size=${identity.reportByteSize}
    JOIN public.progressive_report_archive_bundles bundle ON bundle.id=member.bundle_id
      AND bundle.source_kind='worker' AND bundle.sim_job_id=report.sim_job_id AND bundle.verified_at IS NOT NULL
      AND bundle.bucket=${identity.bucket} AND bundle.object_key=${identity.objectKey} AND bundle.generation=${identity.generation}
      AND bundle.mime_type=${identity.mimeType} AND bundle.compression=${identity.compression} AND bundle.archive_format=${identity.archiveFormat}
      AND bundle.stored_sha256=${identity.storedSha256} AND bundle.stored_byte_size=${identity.storedByteSize}
      AND bundle.crc32c=${identity.crc32c} AND bundle.member_count=${identity.memberCount}
      AND bundle.first_sequence=${identity.firstSequence} AND bundle.last_sequence=${identity.lastSequence}
      ${identity.archiveFormat === "worker-result-ref-v1"
        ? sql`AND to_jsonb(bundle.*)->>'worker_result_sha256'=${identity.workerResultSha256}` : sql``}
      ${identity.archiveFormat === "legacy-jsonl" ? sql`
        AND to_jsonb(bundle.*)->>'legacy_instance_id'=${identity.legacyInstanceId}
        AND to_jsonb(bundle.*)->>'legacy_solver_id'=${identity.legacySolverId}
        AND to_jsonb(bundle.*)->>'legacy_scope_sha256'=${identity.legacyScopeSha256}
        AND to_jsonb(bundle.*)->>'legacy_page_member_count'=${String(identity.legacyPageMemberCount)}
        AND to_jsonb(bundle.*)->>'legacy_read_mode'=${identity.legacyReadMode}
        AND (to_jsonb(bundle.*)->>'legacy_local_storage_key') IS NOT DISTINCT FROM ${identity.legacyLocalStorageKey ?? null}` : sql``}
    LEFT JOIN registered_remote_solvers registration ON registration.id=settings.remote_solver_registered_id
    LEFT JOIN progressive_worker_hub_report_links link ON link.hub_source_kind='remote'
      AND link.sim_job_id=report.sim_job_id AND link.sequence=report.sequence
    WHERE settings.id=1 AND settings.instance_id=${owned.workerInstance}::uuid
      AND settings.remote_solver_registered_id=${owner.solverId}::uuid
      AND encode(sha256(convert_to(settings.remote_solver_auth_token,'UTF8')),'hex')=${createHash("sha256").update(owned.authToken).digest("hex")}`);
  signal.throwIfAborted();
  if (!SHA256.test(String(binding?.worker_read_binding)) || (native && binding.native_binding_valid !== true))
    throw new Error("Archived worker report lacks its current exact delivery owner binding");
  return { owner, key: analysisContentHash({ worker: owned.workerInstance, upstream: owned.baseUrl,
    assignment: owned.envelope, binding: binding.worker_read_binding }) };
}

export function freezeProgressiveReport(report: ProgressiveRemoteReport): void {
  const freeze = (v: unknown): void => {
    if (!v || typeof v !== "object" || Object.isFrozen(v)) return;
    Object.freeze(v);
    for (const item of Object.values(v)) freeze(item);
  };
  freeze(report);
}


/** Hub installs its exact object reader; workers install the authenticated hub broker.
 * This package neither creates object-store clients nor obtains credentials. */
export function installProgressiveReportArchiveReader(
  reader: ProgressiveReportArchiveReader | null,
  options: { timeoutMs?: number } = {},
): void {
  const timeoutMs = options.timeoutMs ?? DEFAULT_PROGRESSIVE_REPORT_READ_TIMEOUT_MS;
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 30_000)
    throw new Error("Progressive report reads require a 1..30000ms deadline");
  installed = reader ? { reader, timeoutMs, pending: new Map(), workerPending: new WeakMap(),
    workerPendingCount: 0, workerPendingBytes: 0 } : null;
}

/** A locally verified signature/owner mismatch, distinct from transport or
 * unknown archive failures. Callers may refuse this exact changed source. */
export class ProgressiveReportIdentityConflict extends Error {}
export function progressiveReportIdentityError(error: Error): Error {
  // Preserve existing consumers' exact errors outside the opted-in reviewer.
  return reportReadSignal.getStore() ? new ProgressiveReportIdentityConflict(error.message) : error;
}

function verifyBody(value: unknown, reference: ProgressiveReportReference, signature = analysisContentHash(value)): ProgressiveRemoteReport {
  const report = value as (Partial<ProgressiveRemoteReport> & { archivedReport?: unknown }) | null;
  if (!report || typeof report !== "object" || report.archivedReport === true ||
    report.executionId !== reference.executionId || report.sequence !== reference.sequence ||
    signature !== reference.contentSignature)
    throw progressiveReportIdentityError(new Error("Progressive full report differs from its exact stored identity"));
  return report as ProgressiveRemoteReport;
}

/** Independent of the transport cache. Only a signed, byte-identical root result
 * can reuse its canonical hash prefix. Each call still obtains a fresh product
 * value and reopens and verifies the physical generations through its reader. */
class WorkerResultReadPage {
  private signer?: LegacyOriginSigner;
  private scope?: string;
  private nativeJsonMatches = false;

  materialize(body: string, reference: ProgressiveReportReference, owner: ReportOwner, tokenSha256: string) {
    const scope = JSON.stringify([reference.executionId, owner.solverId, owner.promiseId, owner.assignmentSignature, tokenSha256]);
    if (!this.signer || scope !== this.scope) {
      this.signer = new LegacyOriginSigner();
      this.nativeJsonMatches = false;
      this.scope = scope;
    }
    let value: unknown;
    const signed = this.signer.matches(body, reference.executionId, owner.solverId, reference.sequence,
      reference.contentSignature, (envelope, token, repeated) => {
        if (typeof token !== "string" || envelope.promiseId !== owner.promiseId ||
            envelope.assignmentSignature !== owner.assignmentSignature)
          throw new Error("Worker report result belongs to another dispatch");
        if (repeated) {
          // The signer checked the complete original token before giving us the small envelope.
          const report = reportValidationValue(envelope) as Record<string, unknown>;
          report.result = this.nativeJsonMatches ? JSON.parse(token) : reportValidationValue(parseReportJson(token));
          value = report;
        } else {
          if (reportTextIdentity(token).sha256 !== tokenSha256)
            throw new Error("Worker report result differs from its registered token");
          const report = reportValidationValue({ ...envelope, result: null }) as Record<string, unknown>;
          const result = reportValidationValueWithNumberRange(envelope.result!);
          this.nativeJsonMatches = result.allNumbersFinite;
          report.result = result.decoded;
          value = report;
        }
      });
    if (!signed) throw new Error("Archived worker report differs from its exact stored signature");
    return verifyBody(value, reference, reference.contentSignature);
  }
}

const workerPage = new AsyncLocalStorage<WorkerResultReadPage>();

export function withWorkerReportPageReads<T>(read: () => Promise<T>): Promise<T> {
  return workerPage.run(new WorkerResultReadPage(), read);
}

/** Exactly one immutable sequence. Never substitutes a latest report or a compact header.
 * A tighter archive-member cap is checked against the selected catalog before storage I/O. */
export function readProgressiveReport(
  db: DB,
  reference: ProgressiveReportReference,
  preparedOwner?: ReportOwner,
  options: { maxArchiveReportBytes?: number } = {},
): Promise<ProgressiveRemoteReport> {
  const maximum = options.maxArchiveReportBytes ?? MAX_REPORT_BYTES;
  if (!Number.isSafeInteger(maximum) || maximum < 1 || maximum > MAX_REPORT_BYTES)
    throw new Error("Progressive report archive cap must stay within the full-report reader bound");
  const delivery = workerDeliveryReads.getStore();
  if (reference.sourceKind === "worker" && delivery?.closed)
    return Promise.reject(new Error("Worker delivery preparation ended"));
  if (reference.sourceKind === "worker" && delivery?.connections.has(db) && !delivery.closed) {
    const controller = new AbortController();
    const source: WorkerSourceRead = {
      controller, deadlineAtMs: Date.now() + currentProgressiveReportReadTimeoutMs(),
      timeout: () => new Error("Worker report source read timed out"),
    };
    delivery.controllers.add(controller);
    const outer = reportReadSignal.getStore();
    const abort = () => controller.abort(outer?.reason);
    outer?.addEventListener("abort", abort, { once: true });
    if (outer?.aborted) abort();
    if (delivery.signal?.aborted) controller.abort(delivery.signal.reason);
    const timer = setTimeout(() => controller.abort(source.timeout()),
      Math.max(1, source.deadlineAtMs - Date.now()));
    const read = materializeProgressiveReport(db, reference, preparedOwner, undefined, maximum, source)
      .then(report => {
        if (Date.now() >= source.deadlineAtMs) controller.abort(source.timeout());
        controller.signal.throwIfAborted();
        return report;
      })
      .finally(() => {
        clearTimeout(timer);
        outer?.removeEventListener("abort", abort);
        controller.abort();
        delivery.controllers.delete(controller);
      });
    const joined = read.then(() => undefined, () => undefined);
    delivery.joins.add(joined);
    void joined.then(() => delivery.joins.delete(joined));
    return read;
  }
  return abortableReportRead(reportReadSignal.getStore(),() => materializeProgressiveReport(db, reference, preparedOwner, undefined, maximum));
}

interface ArchivedReportText {
  text: string;
  bundleId: string;
  generation: string;
  storedSha256: string;
}

/** The same catalog, generation, member and signature checks as the stable-ID
 * reader, with the original PostgreSQL text for a guarded storage transition. */
export async function readArchivedProgressiveReportText(
  db: DB,
  reference: ProgressiveReportReference,
  preparedOwner?: ReportOwner,
): Promise<ArchivedReportText | null> {
  let restored: ArchivedReportText | null = null;
  await materializeProgressiveReport(db, reference, preparedOwner, (member) => { restored = member; });
  return restored;
}

async function materializeProgressiveReport(
  db: DB,
  reference: ProgressiveReportReference,
  preparedOwner?: ReportOwner,
  capture?: (member: ArchivedReportText) => void,
  maxArchiveReportBytes = MAX_REPORT_BYTES,
  source?: WorkerSourceRead,
): Promise<ProgressiveRemoteReport> {
  const outerSignal = source?.controller.signal ?? reportReadSignal.getStore();
  outerSignal?.throwIfAborted();
  if (!["remote", "worker"].includes(reference.sourceKind) || !UUID.test(reference.executionId) ||
    !Number.isSafeInteger(reference.sequence) || reference.sequence < 1 || !SHA256.test(reference.contentSignature))
    throw new Error("Progressive full report requires an exact execution, sequence and signature");
  const table = sql.identifier(reference.sourceKind === "remote" ? "progressive_remote_reports" : "progressive_worker_reports");
  const catalog = sql`
    SELECT CASE WHEN to_jsonb(report.*)->>'archived_at' IS NOT NULL
      OR to_jsonb(report.*)->>'archive_bundle_id' IS NOT NULL THEN report.report
      ELSE public.resolve_progressive_report(to_jsonb(report.*)) END AS report,
      to_jsonb(report.*)->>'archived_at' AS archived_at,
      to_jsonb(report.*)->>'archive_bundle_id' AS archive_bundle_id,
      member.report_sha256,member.report_byte_size,
      bundle.bucket,bundle.object_key,bundle.generation,bundle.mime_type,bundle.compression,bundle.archive_format,
      bundle.stored_sha256,bundle.stored_byte_size,bundle.crc32c,bundle.verified_at,
      bundle.member_count,bundle.first_sequence,bundle.last_sequence,
      to_jsonb(bundle.*)->>'worker_result_sha256' AS worker_result_sha256,
      to_jsonb(bundle.*)->>'legacy_instance_id' AS legacy_instance_id,
      to_jsonb(bundle.*)->>'legacy_solver_id' AS legacy_solver_id,
      to_jsonb(bundle.*)->>'legacy_scope_sha256' AS legacy_scope_sha256,
      to_jsonb(bundle.*)->>'legacy_page_member_count' AS legacy_page_member_count,
      to_jsonb(bundle.*)->>'legacy_read_mode' AS legacy_read_mode,
      to_jsonb(bundle.*)->>'legacy_local_storage_key' AS legacy_local_storage_key
    FROM ${table} report
    LEFT JOIN public.progressive_report_archive_members member
      ON member.bundle_id=(to_jsonb(report.*)->>'archive_bundle_id')::uuid
      AND member.source_kind=${reference.sourceKind} AND member.member_kind='report'
      AND member.sim_job_id=report.sim_job_id AND member.sequence=report.sequence
      AND member.content_signature=report.content_signature
    LEFT JOIN public.progressive_report_archive_bundles bundle
      ON bundle.id=member.bundle_id AND bundle.source_kind=member.source_kind
      AND bundle.sim_job_id=member.sim_job_id
      AND member.sequence BETWEEN bundle.first_sequence AND bundle.last_sequence
    WHERE report.sim_job_id=${reference.executionId}::uuid AND report.sequence=${reference.sequence}
      AND report.content_signature=${reference.contentSignature} LIMIT 1
  `;
  const [stored] = await observeWorkerReportRead("worker_report_catalog", () => source
    ? executeWorkerReportReadSql(db, catalog, { signal: source.controller.signal, deadlineAtMs: source.deadlineAtMs })
    : db.execute(catalog));
  outerSignal?.throwIfAborted();
  if (!stored) throw new Error("Exact progressive full report was not found");
  if (stored.archived_at == null && stored.archive_bundle_id == null)
    return verifyBody(stored.report, reference);
  const reportByteSize = Number(stored.report_byte_size);
  const storedByteSize = Number(stored.stored_byte_size);
  if (!stored.archived_at || !stored.archive_bundle_id || !stored.verified_at ||
    !SHA256.test(String(stored.report_sha256)) || !Number.isSafeInteger(reportByteSize) ||
    reportByteSize < 1 || reportByteSize > maxArchiveReportBytes ||
    typeof stored.bucket !== "string" || !stored.bucket || typeof stored.object_key !== "string" || !stored.object_key ||
    !/^[1-9][0-9]{0,19}$/.test(String(stored.generation)) || stored.mime_type !== "application/gzip" ||
    stored.compression !== "gzip" ||
    (stored.archive_format !== "jsonl" && !((stored.archive_format === "legacy-jsonl" || stored.archive_format === "worker-result-ref-v1") && reference.sourceKind === "worker")
      && stored.archive_format !== "shared-result-v1") ||
    !SHA256.test(String(stored.stored_sha256)) || !Number.isSafeInteger(storedByteSize) || storedByteSize < 1 ||
    !/^[A-Za-z0-9+/]{6}==$/.test(String(stored.crc32c)) ||
    !Number.isSafeInteger(Number(stored.member_count)) || Number(stored.member_count) < 1 ||
    !Number.isSafeInteger(Number(stored.first_sequence)) || Number(stored.first_sequence) < 1 ||
    !Number.isSafeInteger(Number(stored.last_sequence)) || Number(stored.last_sequence) < reference.sequence ||
    Number(stored.first_sequence) > reference.sequence)
    throw new Error("Archived progressive report lacks exact verified member custody");
  if (stored.archive_format === "worker-result-ref-v1" && !SHA256.test(String(stored.worker_result_sha256)))
    throw new Error("Archived worker report lacks its registered result identity");
  if (stored.archive_format === "legacy-jsonl" && (
    !UUID.test(String(stored.legacy_instance_id)) || !UUID.test(String(stored.legacy_solver_id)) ||
    !SHA256.test(String(stored.legacy_scope_sha256)) ||
    !Number.isSafeInteger(Number(stored.legacy_page_member_count)) ||
    Number(stored.legacy_page_member_count) < Number(stored.member_count) ||
    Number(stored.legacy_page_member_count) > 128 ||
    !["registered-get", "hub-local-reader"].includes(String(stored.legacy_read_mode)) ||
    (stored.legacy_read_mode === "hub-local-reader" && !stored.legacy_local_storage_key)
  )) throw new Error("Archived legacy report lacks its measured product-read identity");
  const active = installed;
  if (!active) throw new Error("Archived progressive full report reader is not installed");
  const storedIdentity = {
    sourceKind: reference.sourceKind, memberKind: "report" as const, executionId: reference.executionId,
    sequence: reference.sequence, signature: reference.contentSignature,
    reportSha256: String(stored.report_sha256), reportByteSize,
    bucket: String(stored.bucket), objectKey: String(stored.object_key), generation: String(stored.generation),
    mimeType: String(stored.mime_type), compression: String(stored.compression), archiveFormat: String(stored.archive_format),
    storedSha256: String(stored.stored_sha256), storedByteSize, crc32c: String(stored.crc32c),
    memberCount: Number(stored.member_count), firstSequence: Number(stored.first_sequence), lastSequence: Number(stored.last_sequence),
    ...(stored.archive_format === "worker-result-ref-v1" ? { workerResultSha256: String(stored.worker_result_sha256) } : {}),
    ...(stored.archive_format === "legacy-jsonl" ? {
      legacyInstanceId: String(stored.legacy_instance_id), legacySolverId: String(stored.legacy_solver_id),
      legacyScopeSha256: String(stored.legacy_scope_sha256), legacyPageMemberCount: Number(stored.legacy_page_member_count),
      legacyReadMode: stored.legacy_read_mode as "registered-get" | "hub-local-reader",
      ...(stored.legacy_local_storage_key ? { legacyLocalStorageKey: String(stored.legacy_local_storage_key) } : {}),
    } : {}),
  };
  const header = stored.report as Partial<ProgressiveRemoteReport> | null;
  if (preparedOwner && header && (
    (header.solverId !== undefined && header.solverId !== preparedOwner.solverId) ||
    (header.promiseId !== undefined && header.promiseId !== preparedOwner.promiseId) ||
    (header.assignmentSignature !== undefined && header.assignmentSignature !== preparedOwner.assignmentSignature)
  )) throw progressiveReportIdentityError(new Error("Archived report header belongs to another dispatch"));
  const scoped = reference.sourceKind === "remote" && preparedOwner &&
    header?.executionId === reference.executionId && header.sequence === reference.sequence &&
    header.solverId === preparedOwner.solverId && header.promiseId === preparedOwner.promiseId &&
    header.assignmentSignature === preparedOwner.assignmentSignature;

  const verifyRestored = (body: unknown, identity: ProgressiveReportArchiveIdentity,
    owner = preparedOwner, immutable = Boolean(scoped), decoded?: () => unknown) => {
    if (typeof body !== "string")
      throw new Error("Archived progressive full report reader must return exact JSON text");
    const raw = reportTextIdentity(body);
    if (raw.byteSize !== reportByteSize || raw.sha256 !== stored.report_sha256)
      throw progressiveReportIdentityError(new Error("Archived progressive full report member bytes changed"));
    let report: ProgressiveRemoteReport;
    const page = storedIdentity.archiveFormat === "worker-result-ref-v1" && owner ? workerPage.getStore() : undefined;
    if (decoded) {
      report = verifyBody(decoded(), reference, identity.signature);
    } else if (page && owner && storedIdentity.workerResultSha256) {
      report = page.materialize(body, reference, owner, storedIdentity.workerResultSha256);
    } else {
      const parsed = parseReportJson(body);
      const signature = createHash("sha256").update(canonicalReportJson(parsed), "utf8").digest("hex");
      report = verifyBody(reportValidationValue(parsed), reference, signature);
    }
    if (owner && (report.solverId !== owner.solverId || report.promiseId !== owner.promiseId ||
      report.assignmentSignature !== owner.assignmentSignature))
      throw progressiveReportIdentityError(new Error("Verified report belongs to another dispatch"));
    if (identity.sourceKind === "remote")
      archivedMembers.set(report, Object.freeze({ bundleId: String(stored.archive_bundle_id), identity: Object.freeze(storedIdentity) }));
    if (immutable) freezeProgressiveReport(report);
    capture?.({ text: body, bundleId: String(stored.archive_bundle_id),
      generation: storedIdentity.generation, storedSha256: storedIdentity.storedSha256 });
    return report;
  };

  const delivery = workerDeliveryReads.getStore();
  if (reference.sourceKind === "worker" && !capture && delivery?.closed)
    throw new Error("Worker delivery preparation ended");
  if (reference.sourceKind === "worker" && !capture && delivery && !delivery.closed && delivery.connections.has(db)) {
    const controller = new AbortController();
    delivery.controllers.add(controller);
    const abortSource = () => controller.abort(outerSignal?.reason);
    outerSignal?.addEventListener("abort", abortSource, { once: true });
    if (outerSignal?.aborted) abortSource();
    if (delivery.signal?.aborted) controller.abort(delivery.signal.reason);
    const identity = Object.freeze({ ...storedIdentity, signal: controller.signal });
    // This is the existing full read clock, including owner SQL and cleanup.
    // The isolated adapter receives its absolute end, never a fresh timeout.
    const deadlineAtMs = source?.deadlineAtMs ?? Date.now() + active.timeoutMs;
    if (source) source.timeout = () => archiveReadTimeout(identity, String(stored.archive_bundle_id));
    const sqlReads = new Set<Promise<WorkerReadRows>>();
    const readDb = { execute: (query: SQL) => {
      const reading = executeWorkerReportReadSql(db, query, { signal: controller.signal, deadlineAtMs });
      sqlReads.add(reading);
      void reading.then(() => sqlReads.delete(reading), () => sqlReads.delete(reading));
      return reading;
    } } as unknown as DB;
    const checkDeadline = () => {
      controller.signal.throwIfAborted();
      if (Date.now() >= deadlineAtMs) {
        const error = archiveReadTimeout(identity, String(stored.archive_bundle_id));
        controller.abort(error);
        throw error;
      }
    };
    let ownKey: string | undefined;
    let preparedKey: string | undefined;
    let ownMap: Map<string, Promise<ProgressiveRemoteReport>> | undefined;
    let sharedValue = false;
    let timer: ReturnType<typeof setTimeout>;
    let abort!: () => void;
    let bounded!: Promise<ProgressiveRemoteReport>;
    const cancelled = new Promise<never>((_, reject) => {
      abort = () => reject(controller.signal.reason);
      controller.signal.addEventListener("abort", abort, { once: true });
      if (controller.signal.aborted) abort();
    });
    const deadline = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        const error = archiveReadTimeout(identity, String(stored.archive_bundle_id));
        reject(error);
        controller.abort(error);
      }, Math.max(1, deadlineAtMs - Date.now()));
    });
    const work = async () => {
      checkDeadline();
      const proof = await observeWorkerReportRead("worker_report_owner", () =>
        workerDeliveryOwner(readDb, storedIdentity, String(stored.archive_bundle_id), controller.signal));
      checkDeadline();
      const owner = proof.owner;
      if ((preparedOwner && analysisContentHash(preparedOwner) !== analysisContentHash(owner)) ||
        (header && ((header.solverId !== undefined && header.solverId !== owner.solverId) ||
          (header.promiseId !== undefined && header.promiseId !== owner.promiseId) ||
          (header.assignmentSignature !== undefined && header.assignmentSignature !== owner.assignmentSignature))))
        throw progressiveReportIdentityError(new Error("Archived report header belongs to another dispatch"));
      const key = JSON.stringify([proof.key, stored.archive_bundle_id, storedIdentity]);
      preparedKey = key;
      let prepared = delivery.prepared.get(key);
      if (prepared && prepared.installed !== active) {
        delivery.prepared.delete(key);
        delivery.bytes -= prepared.bytes;
        prepared = undefined;
      }
      let report = prepared?.report;
      sharedValue = Boolean(report);
      if (report) await observeWorkerReportRead("worker_report_prepared", () => undefined);
      if (!report) {
        let pending = active.workerPending.get(delivery.root);
        if (!pending) active.workerPending.set(delivery.root, pending = new Map());
        const existing = pending.get(key);
        if (existing) {
          sharedValue = true;
          report = await observeWorkerReportRead("worker_report_pending", () => existing);
        }
        else {
          if (active.workerPendingCount < MAX_WORKER_PENDING &&
              active.workerPendingBytes + reportByteSize <= MAX_WORKER_PENDING_BYTES) {
            ownKey = key;
            ownMap = pending;
            active.workerPendingCount++;
            active.workerPendingBytes += reportByteSize;
            pending.set(key, bounded);
            sharedValue = true;
          }
          const { body, decoded } = await observeWorkerReportRead("worker_report_restore", () => {
            checkDeadline();
            const reading = readWithWorkerDecode(identity, () => reportReadSignal.run(identity.signal, () =>
              active.reader.read(identity, workerReportDeliveryReadDatabase(db), { deadlineAtMs })));
            if (active.reader.join) {
              const joined = active.reader.join(identity.signal);
              delivery.joins.add(joined);
              void joined.then(() => delivery.joins.delete(joined), () => delivery.joins.delete(joined));
            }
            return reading;
          });
          checkDeadline();
          report = await observeWorkerReportRead("worker_report_verify", () =>
            verifyRestored(body, identity, owner, sharedValue, decoded));
        }
      }
      checkDeadline();
      const after = await observeWorkerReportRead("worker_report_owner", () =>
        workerDeliveryOwner(readDb, storedIdentity, String(stored.archive_bundle_id), controller.signal));
      if (after.key !== proof.key) throw new Error("Archived worker delivery owner changed during preparation");
      checkDeadline();
      if (!delivery.closed && !delivery.prepared.has(key) && delivery.prepared.size < MAX_WORKER_PREPARED &&
          delivery.bytes + reportByteSize <= MAX_WORKER_PREPARED_BYTES) {
        await observeWorkerReportRead("worker_report_freeze", () => freezeProgressiveReport(report!));
        checkDeadline();
        sharedValue = true;
        delivery.prepared.set(key, { installed: active, report, bytes: reportByteSize });
        delivery.bytes += reportByteSize;
      }
      return report;
    };
    const working = Promise.resolve().then(work);
    bounded = Promise.race([working, deadline, cancelled]).finally(async () => {
      clearTimeout(timer);
      controller.signal.removeEventListener("abort", abort);
      controller.abort();
      try {
        // The losing branch may still own catalog/owner SQL or a restoration.
        // Cancel it, then join it before its pending/prepared slot can disappear.
        const joined = active.reader.join?.(controller.signal);
        void joined?.catch(() => undefined);
        await Promise.allSettled([...sqlReads]);
        await joined;
      } finally {
        outerSignal?.removeEventListener("abort", abortSource);
        delivery.controllers.delete(controller);
        if (ownKey && ownMap?.get(ownKey) === bounded) {
          ownMap.delete(ownKey);
          active.workerPendingCount--;
          active.workerPendingBytes -= reportByteSize;
        }
      }
    });
    return bounded.then(report => sharedValue
      ? observeWorkerReportRead("worker_report_clone", () => structuredClone(report)) : report, error => {
      const prepared = preparedKey ? delivery.prepared.get(preparedKey) : undefined;
      if (preparedKey && prepared?.installed === active) {
        delivery.prepared.delete(preparedKey);
        delivery.bytes -= prepared.bytes;
      }
      // Timeout metadata and its real-deadline provenance are caller-local too.
      if (workerReportArchiveTimeout(error)) throw archiveReadTimeout(identity, String(stored.archive_bundle_id));
      throw error;
    });
  }

  const restore = async () => {
    outerSignal?.throwIfAborted();
    const controller = new AbortController();
    const signal = outerSignal ? AbortSignal.any([controller.signal,outerSignal]) : controller.signal;
    const identity = Object.freeze({ ...storedIdentity, signal });
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeoutMs = currentProgressiveReportReadTimeoutMs();
    try {
      const { body, decoded } = await Promise.race([
        readWithWorkerDecode(identity, () => active.reader.read(identity, db)),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            reject(archiveReadTimeout(identity, String(stored.archive_bundle_id)));
            controller.abort();
          }, timeoutMs);
        }),
      ]);
      signal.throwIfAborted();
      return verifyRestored(body, identity, preparedOwner, Boolean(scoped), decoded);
    } finally {
      clearTimeout(timer);
      controller.abort();
    }
  };
  if (!scoped || capture || outerSignal) return restore();
  // Each preparer has independently selected this signed owner and catalog
  // member. Share only concurrent work of this installed reader, with the
  // original deadline. Nothing is reusable after success, abort or failure.
  const key = JSON.stringify([preparedOwner.solverId, preparedOwner.promiseId, preparedOwner.assignmentSignature,
    stored.archive_bundle_id, storedIdentity]);
  const pending = active.pending.get(key);
  if (pending) return pending;
  const read = restore().finally(() => active.pending.delete(key));
  active.pending.set(key, read);
  return read;
}

interface PreparedRemoteReads {
  executionId: string;
  additionalExecutionIds?: ReadonlySet<string>;
  requirePrepared?: boolean;
  read: (db: DB, sequence: number, signature: string, executionId: string) => Promise<ProgressiveRemoteReport>;
}
const preparedRemoteReads = new AsyncLocalStorage<PreparedRemoteReads>();
export function withPreparedRemoteReportReads<T>(scope: PreparedRemoteReads, action: () => Promise<T>) {
  return preparedRemoteReads.run(scope, action);
}

/** A caller-owned transaction cannot prepare cold storage after taking locks.
 * Preserve any outer preparation, but fail closed for every unprepared member. */
export function withRequiredPreparedRemoteReportReads<T>(action: () => Promise<T>) {
  const current = preparedRemoteReads.getStore();
  if (current?.requirePrepared) return action();
  return withPreparedRemoteReportReads(current ? { ...current, requirePrepared: true } : {
    executionId: "", requirePrepared: true,
    read: async () => { throw new Error("Cold remote report must be prepared before locking; prepare again"); },
  }, action);
}

/** Existing bounded selectors may already have reconstructed an inline body.
 * Existing consumer validation owns live bytes; compact bodies read through. */
export async function resolveStoredProgressiveReport(
  db: DB,
  sourceKind: ProgressiveReportSourceKind,
  stored: { report?: unknown; content_signature?: unknown },
  executionId: string,
  preparedOwner?: ReportOwner,
): Promise<ProgressiveRemoteReport> {
  reportReadSignal.getStore()?.throwIfAborted();
  if (sourceKind === "worker") workerDeliveryReads.getStore()?.signal.throwIfAborted();
  const value = stored.report as (Partial<ProgressiveRemoteReport> & { archivedReport?: unknown }) | null;
  // New headers carry an explicit marker, including null-result snapshots.
  // Retain detection for older headers that stripped null fields and polars.
  // Full and legacy fixture values keep their existing validator without a
  // second hash, query, or body detoast on the routinely live path.
  const compact = value?.archivedReport === true ||
    (value?.version === 1 && typeof value.executionId === "string" &&
      (!Object.hasOwn(value, "result") || !Object.hasOwn(value, "stopProof") ||
        (value.result !== null && !Array.isArray(value.result?.polars))));
  if (!compact) return stored.report as ProgressiveRemoteReport;
  if (value?.executionId !== executionId)
    throw progressiveReportIdentityError(new Error("Stored progressive report has a foreign execution identity"));
  const scoped = preparedRemoteReads.getStore();
  if (sourceKind === "remote" && scoped &&
      (scoped.executionId === executionId || scoped.additionalExecutionIds?.has(executionId))) {
    const report = await scoped.read(db,Number(value.sequence),String(stored.content_signature),executionId);
    if ((value.solverId !== undefined && value.solverId !== report.solverId) ||
        (value.promiseId !== undefined && value.promiseId !== report.promiseId) ||
        (value.assignmentSignature !== undefined && value.assignmentSignature !== report.assignmentSignature) ||
        (preparedOwner && (report.solverId!==preparedOwner.solverId || report.promiseId!==preparedOwner.promiseId ||
        report.assignmentSignature!==preparedOwner.assignmentSignature)))
      throw progressiveReportIdentityError(new Error("Archived report header belongs to another dispatch"));
    return report;
  }
  if (sourceKind === "remote" && scoped?.requirePrepared)
    throw new Error("Cold remote report must be prepared before locking; prepare again");
  return readProgressiveReport(db, {
    sourceKind, executionId, sequence: Number(value.sequence), contentSignature: String(stored.content_signature),
  }, preparedOwner);
}
