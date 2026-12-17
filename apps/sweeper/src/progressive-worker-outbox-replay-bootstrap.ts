import type { DB } from "@aerodb/db/client";
import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { configuredDeploymentRole } from "./config";
import { readStoredWorkerArchiveText } from "./report-archive-broker-client";
import {
  ProgressiveWorkerOutboxReplayRefused,
  replayProgressiveWorkerOutbox,
  type ProgressiveWorkerOutboxReplayInput,
} from "./progressive-worker-outbox-replay";

/** The standalone CLI does not load the running sweeper's reader bootstrap.
 * Use the registered worker reader, including its local-copy and hub broker
 * checks. Attempt originals are already read by replay's worker archive reader. */
export async function replayProgressiveWorkerOutboxFromCli(
  db: DB,
  input: ProgressiveWorkerOutboxReplayInput,
  options: { apply?: boolean } = {},
) {
  if (configuredDeploymentRole() === "remote-solver") {
    installProgressiveReportArchiveReader({
      read: (identity, connection) => {
        if (identity.sourceKind !== "worker")
          throw new ProgressiveWorkerOutboxReplayRefused(
            "Worker outbox replay cannot read hub report archives",
          );
        return readStoredWorkerArchiveText(connection, identity);
      },
    });
  }
  return replayProgressiveWorkerOutbox(db, input, options);
}

export function progressiveWorkerOutboxReplayCliError(error: unknown): string {
  if (error instanceof ProgressiveWorkerOutboxReplayRefused) return error.message;
  // The DB package exposes this bootstrap failure as an ordinary Error. Match
  // only its fixed message; never print transport, database or operator data.
  if (
    error instanceof Error &&
    error.message === "Archived progressive full report reader is not installed"
  )
    return "worker_archive_reader_unavailable: Worker archive reader is not installed; check the worker replay CLI bootstrap. No selection was applied.";
  return "Worker outbox replay failed; no partial selection is applied. Check the manifest and local database.";
}
