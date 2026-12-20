import type { DB, Sql } from "@aerodb/db";
import { acknowledgeProgressiveRemoteStops } from "./progressive-remote-stop-receipt";
import { reconcileProgressiveRemoteProgress } from "./progressive-remote-progress";
import { runNotificationDrain } from "./notification-drain";
import { prepareProgressiveRemoteFleet } from "./progressive-remote-admission";
import { observeSweeperPhase } from "./progressive-phase-diagnostics";

// The controller owns admission. Its normal tick and report notifications use
// the same DB object so prepareProgressiveRemoteFleet coalesces overlapping calls.
export function makeProgressAdmission(db: DB, signal: AbortSignal) {
  let lastAdmissionWaitReason: string | null = null;
  let admissionFlight: Promise<void> | null = null;
  const startAdmission = () => {
    if (signal.aborted || admissionFlight) return;
    admissionFlight = prepareProgressiveRemoteFleet(db)
      .then((admission) => {
        const waitReason = admission.waitingReasons
          .map((entry) => `${entry.solverId}:${entry.reason}`)
          .join("|");
        if (waitReason && waitReason !== lastAdmissionWaitReason) {
          lastAdmissionWaitReason = waitReason;
          console.log(
            JSON.stringify({
              component: "progressive-remote-admission-wait",
              waiting: admission.waiting,
              waitingReasons: admission.waitingReasons,
            }),
          );
        } else if (!waitReason) {
          lastAdmissionWaitReason = null;
        }
        if (admission.prepared || admission.deferred || admission.errors.length)
          console.log(
            JSON.stringify({
              component: "progressive-remote-admission",
              ...admission,
            }),
          );
      })
      .catch((error) =>
        console.error(
          "[sweeper] progressive remote admission failed:",
          error instanceof Error ? error.message : String(error),
        ),
      )
      .finally(() => {
        admissionFlight = null;
      });
  };
  return { startAdmission, settled: () => admissionFlight };
}

export async function runProgressiveHubProgressService(
  db: DB,
  notifications: Pick<Sql, "listen">,
  signal: AbortSignal,
) {
  const admission = makeProgressAdmission(db, signal);
  try {
    await drainHubReports(db, notifications, signal, admission.startAdmission);
  } finally {
    await admission.settled();
  }
}

export async function drainHubReports(
  db: DB,
  notifications: Pick<Sql, "listen">,
  signal: AbortSignal,
  startAdmission: () => void,
) {
  return runNotificationDrain(
    notifications,
    "progressive_remote_report_changed",
    signal,
    {
      drain: () => observeSweeperPhase("hub_progress_batch", async () => {
        const stops = await acknowledgeProgressiveRemoteStops(db);
        const progress = await observeSweeperPhase("report_reconciliation", () =>
          reconcileProgressiveRemoteProgress(db, { automatic: true, signal }));
        startAdmission();
        if (
          stops.acknowledged ||
          stops.errors.length ||
          progress.applied ||
          progress.indexed ||
          progress.stopped ||
          progress.settled ||
          progress.errors.length
        )
          console.log(
            JSON.stringify({
              component: "progressive-hub-progress",
              stops,
              progress,
            }),
          );
        return (
          stops.acknowledged +
            progress.applied +
            progress.indexed +
            progress.stopped +
            progress.settled - (progress.historicalSettled ?? 0) >
          0
        );
      }),
      nextWakeAt: async () => new Date(Date.now() + 5000),
      reportError: (error) =>
        console.error(
          "[sweeper] progressive hub progress failed:",
          error instanceof Error ? error.message : String(error),
        ),
    },
  );
}
