import type { DB } from "@aerodb/db/client";
import {
  executeWorkerReportReadSql,
  type ProgressiveReportArchiveReader,
} from "@aerodb/db/progressive-report-reader";
import type { ProgressiveReportArchiveReadIdentity } from "@aerodb/db/progressive-report-archive";
import type { SQL } from "drizzle-orm";
import { readStoredWorkerArchiveText } from "./report-archive-broker-client";
import { localQuery } from "./progressive-worker-cold-staging-copies";
import { historicalStagingSqlState, runHistoricalStagingProcess } from "./progressive-worker-cold-staging-supervisor";
import { measureRemoteReconciliationStep } from "./remote-reconciliation-timing";

// Match the existing worker in-flight preparation bounds. Busy or non-native
// reads retain their ordinary reader; neither eligibility nor codec caps change.
const MAX_PROCESSES = 16;
const MAX_BYTES = 128 * 1024 ** 2;
const MAX_NATIVE_REPORT_BYTES = 32 * 1024 ** 2;
let processes = 0;
let bytes = 0;
type ReadReservation = () => void;
const localAdmissionWaiters = new Set<() => void>();

function canReserve(reservedBytes: number) {
  return processes < MAX_PROCESSES && bytes + reservedBytes <= MAX_BYTES;
}

function wakeLocalAdmission() {
  localAdmissionWaiters.values().next().value?.();
}

function reserve(reservedBytes: number, local = false): ReadReservation | null {
  // Once a local full-page scan is queued, do not let a stream of smaller
  // native reads keep consuming the only bounded child lane.
  if (!local && localAdmissionWaiters.size) return null;
  if (!canReserve(reservedBytes)) return null;
  processes++;
  bytes += reservedBytes;
  let released = false;
  return () => {
    if (released) return;
    released = true;
    processes--;
    bytes -= reservedBytes;
    wakeLocalAdmission();
  };
}

async function waitForLocalAdmission(
  signal: AbortSignal,
  deadlineAtMs: number,
): Promise<ReadReservation> {
  signal.throwIfAborted();
  const immediate = reserve(MAX_BYTES, true);
  if (immediate) return immediate;
  if (Date.now() >= deadlineAtMs)
    throw new Error("Worker report read admission deadline exceeded");
  return new Promise<ReadReservation>((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let settled = false;
    const finish = (error?: unknown, release?: ReadReservation) => {
      if (settled) return;
      settled = true;
      localAdmissionWaiters.delete(wake);
      if (timer) clearTimeout(timer);
      signal.removeEventListener("abort", aborted);
      if (error !== undefined) reject(error);
      else resolve(release!);
    };
    const wake = () => {
      const release = reserve(MAX_BYTES, true);
      if (release) finish(undefined, release);
    };
    const aborted = () =>
      finish(signal.reason ?? new Error("Worker report read aborted"));
    localAdmissionWaiters.add(wake);
    signal.addEventListener("abort", aborted, { once: true });
    timer = setTimeout(
      () => finish(new Error("Worker report read admission deadline exceeded")),
      Math.max(1, deadlineAtMs - Date.now()),
    );
    if (signal.aborted) aborted();
  });
}

function localWorkerJsonl(identity: ProgressiveReportArchiveReadIdentity) {
  return identity.sourceKind === "worker" &&
    identity.archiveFormat === "jsonl" &&
    identity.objectKey.endsWith(
      `/worker/${identity.executionId}/${identity.storedSha256}.jsonl.gz`,
    );
}

/** Only operation-scoped native delivery reads opt in. Other reads keep the
 * installed storage database and existing product path. No new database client
 * or transfer lane is constructed by this adapter. */
export function makeWorkerDeliveryArchiveReader(db: DB): ProgressiveReportArchiveReader {
  const pending = new Map<AbortSignal, Set<Promise<string>>>();
  return {
    async read(identity, _connection, delivery) {
      identity.signal.throwIfAborted();
      const native = identity.sourceKind === "worker" &&
        (identity.archiveFormat === "shared-result-v1" ||
          (identity.archiveFormat === "jsonl" && identity.objectKey.endsWith(
            `/remote/${identity.executionId}/${identity.storedSha256}.jsonl.gz`)));
      // A verified worker-volume JSONL object is a delivery candidate too. It
      // still uses readStoredWorkerArchiveText in the child, so the existing
      // owner, member, signature, compressed checksum and EOF checks remain
      // unchanged. Keep this separate from `native`: the local object shape
      // must not change the registered-owner binding policy.
      const localVolume = localWorkerJsonl(identity);
      if (!delivery) return readStoredWorkerArchiveText(db, identity);
      const reservedBytes = localVolume ? MAX_BYTES : identity.reportByteSize;
      // The pin has no total decompressed-byte field. Reserve the complete
      // lane budget for a local scan rather than admitting several compressed
      // pages whose expanded JSONL bodies could exhaust the parent host.
      const canUseIsolatedReader = (native || localVolume) && Number.isSafeInteger(identity.reportByteSize) &&
          identity.reportByteSize >= 1 && identity.reportByteSize <= MAX_NATIVE_REPORT_BYTES;
      if (Date.now() >= delivery.deadlineAtMs)
        return Promise.reject(new Error("Worker report read deadline exceeded"));
      const { signal, ...pin } = identity;
      let reads = pending.get(signal);
      if (!reads) pending.set(signal, reads = new Set());
      const ownedReads = reads;
      const reading: Promise<string> = (async () => {
        // A local JSONL scan is the expensive full-page path. If its existing
        // child budget is occupied, wait for that exact bounded lane instead
        // of decoding the page in the parent and competing with the sweeper.
        const reservation = localVolume && canUseIsolatedReader
          ? await waitForLocalAdmission(signal, delivery.deadlineAtMs)
          : canUseIsolatedReader
            ? reserve(reservedBytes)
            : null;
        const isolated = reservation !== null;
        try {
          const connection = { execute: (query: SQL) => executeWorkerReportReadSql(db, query,
            { signal, deadlineAtMs: delivery.deadlineAtMs }) } as unknown as DB;
          return await (isolated ? runHistoricalStagingProcess<string>({
            kind: "start", operation: "report-read", job: identity.executionId,
            sequence: identity.sequence, expires: delivery.deadlineAtMs, identity: pin,
          }, {
            signal,
            // Sequential SQL RPC reuses exactly the pool used by the inline reader.
            // Driver messages and result rows never enter diagnostics or argv.
            execute: (query, sqlSignal) => measureRemoteReconciliationStep("worker_report_sql", async () =>
              [...await executeWorkerReportReadSql(db, localQuery(query),
                { signal: sqlSignal, deadlineAtMs: delivery.deadlineAtMs })]),
            result(message) {
              if (typeof message.text !== "string")
                throw new Error("Invalid isolated worker report text");
              return message.text;
            },
          }) : readStoredWorkerArchiveText(connection, identity));
        } catch (error: unknown) {
          // The supervisor already logged its fixed reason. Never propagate
          // arbitrary child/driver text into durable delivery failures.
          if (signal.aborted) throw signal.reason;
          if (!isolated) throw error;
          throw Object.assign(new Error("Worker report restoration process failed"), {
            code: historicalStagingSqlState(error),
          });
        } finally {
          // Supervisor returns only after BOTH process close and in-flight SQL.
          reservation?.();
        }
      })().finally(() => {
        ownedReads.delete(reading);
        if (!ownedReads.size) pending.delete(signal);
      });
      ownedReads.add(reading);
      return reading;
    },
    async join(signal) {
      await Promise.allSettled([...(pending.get(signal) ?? [])]);
    },
  };
}
