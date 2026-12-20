import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { installProgressiveRetentionReader } from "@aerodb/db/progressive-remote-retention";
import { configuredDeploymentRole, makeIsolatedDatabase } from "./config";
import { sweeperAttemptArchiveReader } from "./attempt-evidence-consumer-reader";
import { ProgressiveReportArchiveStore } from "./progressive-report-archive-store";
import { drainHubReports } from "./progressive-hub-progress-service";

if (configuredDeploymentRole() !== "hub" || !process.send || !process.connected)
  throw new Error("Hub progress requires a connected hub controller");

const bucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET;
if (bucket)
  installProgressiveReportArchiveReader(new ProgressiveReportArchiveStore(bucket));
// Terminal settlement also authenticates original attempt archives. This
// isolated child cannot inherit remote-solver.ts's process bootstrap, so keep
// the same hub-scoped reader explicit here; missing or mismatched storage still
// fails closed inside sweeperAttemptArchiveReader().
installProgressiveRetentionReader(sweeperAttemptArchiveReader());

const stop = new AbortController();
for (const event of ["SIGTERM", "SIGINT", "disconnect"] as const)
  process.once(event, () => stop.abort());

const hub = makeIsolatedDatabase(4);
try {
  await drainHubReports(hub.db, hub.sql, stop.signal, () => {
    if (!process.connected || stop.signal.aborted) return;
    process.send!("reports-reconciled", (error: Error | null) => {
      if (error) stop.abort();
    });
  });
} finally {
  await hub.sql.end();
  if (process.connected) process.disconnect();
}
