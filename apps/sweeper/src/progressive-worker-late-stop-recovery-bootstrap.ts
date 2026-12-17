import type { DB } from "@aerodb/db/client";
import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { readStoredWorkerArchiveText } from "./report-archive-broker-client";
import { configuredDeploymentRole } from "./config";
import {
  ProgressiveWorkerLateStopRecoveryRefused,
  recoverProgressiveWorkerLateStopStorage,
  type ProgressiveWorkerLateStopRecoveryInput,
} from "./progressive-worker-late-stop-recovery";

/** Use the existing registered broker and verified local copies. The operator
 * command never receives cloud credentials or an alternate archive reader. */
export function recoverProgressiveWorkerLateStopStorageFromCli(
  db: DB,
  input: ProgressiveWorkerLateStopRecoveryInput,
  options: Parameters<typeof recoverProgressiveWorkerLateStopStorage>[2] = {},
): ReturnType<typeof recoverProgressiveWorkerLateStopStorage> {
  if (configuredDeploymentRole() === "remote-solver") installProgressiveReportArchiveReader({
    read: (identity, connection) => {
      if (identity.sourceKind !== "worker")
        throw new ProgressiveWorkerLateStopRecoveryRefused("Late-stop worker recovery cannot read hub report archives");
      return readStoredWorkerArchiveText(connection,identity);
    },
  });
  return recoverProgressiveWorkerLateStopStorage(db,input,options);
}

export function progressiveWorkerLateStopRecoveryCliError(error: unknown): string {
  if (error instanceof ProgressiveWorkerLateStopRecoveryRefused) return error.message;
  return "Late-stop storage recovery stopped without a completion receipt. Inspect authenticated receipt history before any further operator action.";
}
