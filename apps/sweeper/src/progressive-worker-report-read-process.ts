import type { WorkerReportReadProcessRequest } from "./progressive-worker-cold-staging-supervisor";
import { historicalStagingSqlState } from "./progressive-worker-cold-staging-supervisor";

// Fixed read-only entry. No database URL, loader, source or credential is
// accepted in argv. All SQL uses the parent's existing report-storage pool.
if (typeof process.send !== "function" || !process.connected)
  throw new Error("Worker report read requires its isolated process");

let replied = false;
let exitCode = 0;
process.once("disconnect", () => process.exit(replied ? exitCode : 1));
process.once("message", async (value: unknown) => {
  let response: object;
  try {
    const request = value as WorkerReportReadProcessRequest | null;
    if (!request || request.kind !== "start" || request.operation !== "report-read" ||
        typeof request.job !== "string" ||
        !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(request.job) ||
        !Number.isSafeInteger(request.sequence) || request.sequence < 1 ||
        !Number.isSafeInteger(request.expires) || request.expires <= Date.now() ||
        !request.identity || request.identity.sourceKind !== "worker" ||
        request.identity.memberKind !== "report" ||
        request.identity.executionId !== request.job || request.identity.sequence !== request.sequence)
      throw new Error("Invalid worker report read request");
    const { withHistoricalStagingReadDatabase } = await import("./progressive-worker-cold-staging-copies");
    const { readStoredWorkerArchiveText } = await import("./report-archive-broker-client");
    const signal = AbortSignal.timeout(Math.max(1, request.expires - Date.now()));
    signal.throwIfAborted();
    const text = await withHistoricalStagingReadDatabase(request.expires, (db) =>
      readStoredWorkerArchiveText(db, { ...request.identity, signal }));
    signal.throwIfAborted();
    response = { kind: "done", text };
  } catch (error) {
    exitCode = 1;
    response = { kind: "failed", code: historicalStagingSqlState(error) };
  }
  // The result is provisional until the parent reaps this child and drains SQL.
  try {
    process.send!(response, (error: Error | null) => {
      if (error) process.exit(1);
      replied = true;
      if (process.connected) process.disconnect();
    });
  } catch {
    process.exit(1);
  }
});
