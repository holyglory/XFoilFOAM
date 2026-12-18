import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { configuredDeploymentRole, makeIsolatedDatabase } from "./config";
import { ProgressiveReportArchiveStore } from "./progressive-report-archive-store";
import { drainHubReports } from "./progressive-hub-progress-service";

if (configuredDeploymentRole() !== "hub" || !process.send || !process.connected)
  throw new Error("Hub progress requires a connected hub controller");

const bucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET;
if (bucket)
  installProgressiveReportArchiveReader(new ProgressiveReportArchiveStore(bucket));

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
