import type { DB } from "@aerodb/db/client";
import { executeWorkerReportReadSql, type ProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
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
      if (!delivery) return readStoredWorkerArchiveText(db, identity);
      const isolated = native && Number.isSafeInteger(identity.reportByteSize) &&
          identity.reportByteSize >= 1 && identity.reportByteSize <= MAX_NATIVE_REPORT_BYTES && processes < MAX_PROCESSES &&
          bytes + identity.reportByteSize <= MAX_BYTES;
      if (Date.now() >= delivery.deadlineAtMs)
        return Promise.reject(new Error("Worker report read deadline exceeded"));
      const { signal, ...pin } = identity;
      let reads = pending.get(signal);
      if (!reads) pending.set(signal, reads = new Set());
      const ownedReads = reads;
      if (isolated) {
        processes++;
        bytes += identity.reportByteSize;
      }
      const connection = { execute: (query: SQL) => executeWorkerReportReadSql(db, query,
        { signal, deadlineAtMs: delivery.deadlineAtMs }) } as unknown as DB;
      const reading: Promise<string> = (isolated ? runHistoricalStagingProcess<string>({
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
      }) : readStoredWorkerArchiveText(connection, identity)).catch((error: unknown) => {
        // The supervisor already logged its fixed reason. Never propagate
        // arbitrary child/driver text into durable delivery failures.
        if (signal.aborted) throw signal.reason;
        if (!isolated) throw error;
        throw Object.assign(new Error("Worker report restoration process failed"), {
          code: historicalStagingSqlState(error),
        });
      }).finally(() => {
        // Supervisor returns only after BOTH process close and in-flight SQL.
        ownedReads.delete(reading);
        if (!ownedReads.size) pending.delete(signal);
        if (isolated) {
          processes--;
          bytes -= identity.reportByteSize;
        }
      });
      ownedReads.add(reading);
      return reading;
    },
    async join(signal) {
      await Promise.allSettled([...(pending.get(signal) ?? [])]);
    },
  };
}
