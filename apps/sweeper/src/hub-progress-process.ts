import type { DB } from "@aerodb/db";
import { makeProgressAdmission } from "./progressive-hub-progress-service";
import { runSweeperProcess } from "./report-storage-process";

/** The worker sends a wakeup only. Claims run on the controller's DB instance,
 * so a slow report cannot hold up an open scheduling transaction. */
export async function runHubProgressProcess(
  db: DB,
  signal: AbortSignal,
  entry = new URL("./hub-progress-worker.ts", import.meta.url),
) {
  const admission = makeProgressAdmission(db, signal);
  try {
    await runSweeperProcess(signal, "hub progress", entry, (message) => {
      if (message === "reports-reconciled") admission.startAdmission();
    });
  } finally {
    await admission.settled();
  }
}
