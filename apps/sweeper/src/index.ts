import { syncApiSettings } from "@aerodb/db";
import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { ProgressiveReportArchiveStore } from "./progressive-report-archive-store";
import { makeWorkerDeliveryArchiveReader } from "./progressive-worker-report-read";

import {
  assertRemoteSolverHubUrlContract,
  assertRemoteSolverNodeEvidenceContract,
  configuredDeploymentRole,
  makeContext,
  makeIsolatedDatabase,
  makeReportStorageDatabase,
} from "./config";
import { startHeartbeatTimer } from "./heartbeat";
import { runLoop } from "./loop";
import { runProgressiveBaselineService } from "./progressive-service";
import {
  configuredReportPublicationLanes,
  runProgressiveReportService,
} from "./progressive-report-service";
import { runProgressiveEvidenceService } from "./progressive-evidence-service";
import { makeDefaultHistoricalStagingDatabase } from "./progressive-worker-cold-staging-copies";
import { runProgressiveArchiveService } from "./progressive-archive-service";
import { runReportStorageProcess } from "./report-storage-process";
import { runArchiveReclaimService } from "./archive-reclaim-service";
import { runProgressiveWorkerCapabilityService } from "./progressive-worker-capabilities";
import { runRetentionService } from "./retention-service";
import { runProgressiveAssignmentIntakeService } from "./progressive-intake-service";
import { ProgressivePriorStagingPriority } from "./progressive-prior-staging";
import { runProgressiveRemoteObservationService } from "./progressive-observation-service";
import { runHubProgressProcess } from "./hub-progress-process";
import { runProgressiveHubProgressService } from "./progressive-hub-progress-service";
import { runSweeperServices } from "./service-lifecycle";
import { startRemoteSolverFleetHeartbeatTimer } from "./remote-solver";

const reportLaneCount = configuredReportPublicationLanes();
const { db, sql, engine } = makeContext();
const critical = makeIsolatedDatabase(2);
const hubProgress = configuredDeploymentRole() === "hub" ? null : makeIsolatedDatabase(4);
const retention = makeIsolatedDatabase(1);
const closedWorkerRetentionLease = configuredDeploymentRole() === "remote-solver"
  ? makeIsolatedDatabase(2)
  : null;
const evidence = makeDefaultHistoricalStagingDatabase(8);
const reports = makeIsolatedDatabase(reportLaneCount);
const archive = makeIsolatedDatabase(2);
const reportStorage = makeReportStorageDatabase("report-storage");
const priorStaging = new ProgressivePriorStagingPriority();
if (configuredDeploymentRole() === "remote-solver") {
  installProgressiveReportArchiveReader(makeWorkerDeliveryArchiveReader(reportStorage.db));
} else if (process.env.AIRFOILFOAM_EVIDENCE_BUCKET) {
  installProgressiveReportArchiveReader(
    new ProgressiveReportArchiveStore(process.env.AIRFOILFOAM_EVIDENCE_BUCKET),
  );
}
try {
  const [syncSettings] = await db
    .select({
      remoteSolverEnabled: syncApiSettings.remoteSolverEnabled,
      upstreamBaseUrl: syncApiSettings.upstreamBaseUrl,
    })
    .from(syncApiSettings)
    .limit(1);
  assertRemoteSolverHubUrlContract(syncSettings?.upstreamBaseUrl);
  assertRemoteSolverNodeEvidenceContract(
    syncSettings?.remoteSolverEnabled ?? false,
  );
} catch (error) {
  await Promise.all([
    sql.end(),
    critical.sql.end(),
    hubProgress?.sql.end(),
    retention.sql.end(),
    closedWorkerRetentionLease?.sql.end(),
    evidence.sql.end(),
    reports.sql.end(),
    archive.sql.end(),
    reportStorage.sql.end(),
  ]);
  throw error;
}
const ac = new AbortController();
for (const sig of ["SIGTERM", "SIGINT"] as const)
  process.on(sig, () => ac.abort());

console.log(
  `[sweeper] starting — engine=${engine.baseUrl}. Gated by sweeper_state.enabled.`,
);
// LIVENESS is an independent 15 s timer (2026-07-06: a hung engine call inside
// tick work starved the in-tick heartbeat >90 s and the web read a live
// process as "PROCESS NOT RUNNING"). Tick progress is stamped separately by
// the loop (lastTickStartedAt/lastTickCompletedAt).
const stopHeartbeat = startHeartbeatTimer(critical.db);
const stopRemoteFleetHeartbeat = startRemoteSolverFleetHeartbeatTimer(
  critical.db,
  undefined,
  db,
);
try {
  await runSweeperServices(ac.signal, [
    {
      name: "controller",
      run: (signal) => runLoop(db, engine, signal, retention.db),
    },
    {
      name: "progressive-hub-progress",
      run: (signal) =>
        hubProgress
          ? runProgressiveHubProgressService(hubProgress.db, hubProgress.sql, signal)
          : runHubProgressProcess(db, signal),
    },
    {
      name: "progressive-remote-observation",
      run: (signal) =>
        runProgressiveRemoteObservationService(db, engine, signal),
    },
    {
      name: "progressive-assignment-intake",
      run: (signal) =>
        runProgressiveAssignmentIntakeService(db, engine, signal, { priorStaging }),
    },
    {
      name: "progressive-expired-assignment-recovery",
      run: (signal) =>
        runProgressiveAssignmentIntakeService(db, engine, signal, {
          expiredPending: true,
          priorStaging,
        }),
    },
    {
      name: "retention",
      run: (signal) =>
        runRetentionService(
          retention.db,
          engine,
          signal,
          closedWorkerRetentionLease?.sql,
        ),
    },
    {
      name: "progressive-capabilities",
      run: (signal) =>
        runProgressiveWorkerCapabilityService(db, engine, signal),
    },
    {
      name: "progressive-polars",
      run: (signal) => runProgressiveBaselineService(db, sql, engine, signal),
    },
    ...Array.from({ length: reportLaneCount }, (_, lane) => ({
      name: `progressive-report-delivery-${lane}`,
      run: (signal: AbortSignal) =>
        runProgressiveReportService(reports.db, reports.sql, signal, {
          lane,
          laneCount: reportLaneCount,
        }),
    })),
    {
      name: "progressive-compact-evidence",
      run: (signal) =>
        runProgressiveEvidenceService(
          evidence.db,
          evidence.sql,
          engine,
          signal,
          { priorStaging },
        ),
    },
    {
      name: "progressive-archive-delivery",
      run: (signal) =>
        runProgressiveArchiveService(archive.db, archive.sql, engine, signal),
    },
    {
      name: "archive-reclamation",
      run: (signal) =>
        runArchiveReclaimService(archive.db, archive.sql, engine, signal),
    },
    ...(configuredDeploymentRole() === "remote-solver" ||
    process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim()
      ? [{ name: "report-storage", run: runReportStorageProcess }]
      : []),
  ]);
} finally {
  stopHeartbeat();
  await stopRemoteFleetHeartbeat();
  await Promise.all([
    sql.end(),
    critical.sql.end(),
    hubProgress?.sql.end(),
    retention.sql.end(),
    closedWorkerRetentionLease?.sql.end(),
    evidence.sql.end(),
    reports.sql.end(),
    archive.sql.end(),
    reportStorage.sql.end(),
  ]);
}
console.log("[sweeper] stopped");
