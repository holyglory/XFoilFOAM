import {
  historicalStagingSqlState,
  type HistoricalStagingProcessRequest,
} from "./progressive-worker-cold-staging-supervisor";

// A tiny fixed entry: no source code, SQL, database URL or loader path is
// supplied through argv/IPC. Inherited installation configuration is used only
// by the exact default-pool ownership path; custom databases use SQL RPC.
if (typeof process.send !== "function" || !process.connected)
  throw new Error("Cold staging requires its isolated process");

// Parent death must not leave an orphan working on optional publication.
let replied = false;
let exitCode = 0;
process.once("disconnect", () => process.exit(replied ? exitCode : 1));
process.once("message", async (value: unknown) => {
  let response: object;
  try {
    const request = value as HistoricalStagingProcessRequest | null;
    if (
      !request || request.kind !== "start" ||
      (request.operation !== "cover" && request.operation !== "prepare") ||
      typeof request.job !== "string" ||
      !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(request.job) ||
      !Number.isSafeInteger(request.sequence) || request.sequence < 1 ||
      !Number.isSafeInteger(request.expires) || request.expires <= Date.now()
    )
      throw new Error("Invalid cold staging request");
    const module = await import("./progressive-worker-cold-staging-copies");
    if (request.operation === "cover") {
      const covered = await module.coverHistoricalWorkerStagingPageInWorker(
        request.job, request.sequence, request.expires,
      );
      response = { kind: "done", covered };
    } else {
      const page = await module.prepareHistoricalWorkerStagingPageInWorker(
        request.job, request.sequence, request.expires,
      );
      response = { kind: "done", page };
    }
  } catch (error) {
    exitCode = 1;
    response = { kind: "failed", code: historicalStagingSqlState(error) };
  }
  // The supervisor joins even on success. Never let a disconnected send throw
  // an error containing driver or connection details into a parent's output.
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
