import type { WorkerReportReadPhase } from "@aerodb/db/progressive-report-reader";
import { observeSweeperPhase } from "./progressive-phase-diagnostics";

type Step = WorkerReportReadPhase
  | "capabilities"
  | "assignment_intake"
  | "lease_renewal"
  | "promise_expiry"
  | "rejected_results"
  | "fleet_heartbeat";

type Measurement = {
  component: "remote-reconciliation-step";
  step: Step;
  succeeded: boolean;
  durationMs: number;
  checkedAt: string;
  count?: 1;
};

export async function measureRemoteReconciliationStep<Result>(
  step: Step,
  operation: () => Promise<Result>,
  report: (measurement: Measurement) => void = (measurement) =>
    console.log(JSON.stringify(measurement)),
): Promise<Result> {
  const started = performance.now();
  let succeeded = false;
  const reportRead = step.startsWith("worker_report_");
  try {
    const result = await (reportRead
      ? observeSweeperPhase(step as WorkerReportReadPhase, operation)
      : operation());
    succeeded = true;
    return result;
  } finally {
    try {
      report({
        component: "remote-reconciliation-step",
        step,
        succeeded,
        durationMs: performance.now() - started,
        checkedAt: new Date().toISOString(),
        ...(reportRead ? { count: 1 as const } : {}),
      });
    } catch {}
  }
}
