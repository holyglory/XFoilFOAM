import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { installProgressiveRetentionReader } from "@aerodb/db/progressive-remote-retention";
import { configuredDeploymentRole, makeIsolatedDatabase } from "./config";
import { sweeperAttemptArchiveReader } from "./attempt-evidence-consumer-reader";
import { ProgressiveReportArchiveStore } from "./progressive-report-archive-store";
import { drainHubReports } from "./progressive-hub-progress-service";
import { createLiveReportAssistProcess } from "./live-report-assist-process";
import { claimLiveReportAssistJobs,releaseLiveReportAssistJobs,installLiveReportAssist,scheduleLiveReportLane } from "./progressive-remote-progress";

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

// postgres-js LISTEN owns a separate connection. Preserve the existing five
// total: three parent queries + one assist query + the one listener.
const hub = makeIsolatedDatabase(3);
const assist=createLiveReportAssistProcess({signal:stop.signal,
  claim:()=>claimLiveReportAssistJobs(hub.db),release:releaseLiveReportAssistJobs,
  fallback:(id,signal)=>scheduleLiveReportLane(hub.db,id,signal)});
const removeAssist=installLiveReportAssist(hub.db,assist);
try {
  await drainHubReports(hub.db, hub.sql, stop.signal, () => {
    if (!process.connected || stop.signal.aborted) return;
    process.send!("reports-reconciled", (error: Error | null) => {
      if (error) stop.abort();
    });
  });
} finally {
  removeAssist();await assist.close();
  await hub.sql.end();
  if (process.connected) process.disconnect();
}
