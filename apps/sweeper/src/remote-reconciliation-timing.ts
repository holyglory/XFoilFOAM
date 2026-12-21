import type { WorkerReportReadPhase } from "@aerodb/db/progressive-report-reader";
import { observeSweeperPhase } from "./progressive-phase-diagnostics";

type Step = WorkerReportReadPhase
  | "main_reconcile"
  | "admission_prepare"
  | "admission_refill"
  | "capabilities"
  | "assignment_intake"
  | "lease_renewal"
  | "promise_expiry"
  | "rejected_results"
  | "fleet_heartbeat"
  | "fleet_activity"
  | "fleet_outcome_counters";

type Measurement = {
  component: "remote-reconciliation-step";
  step: Step;
  succeeded: boolean;
  durationMs: number;
  checkedAt: string;
  count?: 1;
};

export function startRemoteReconciliationStep(
  step: Step,
  report: (measurement: Measurement) => void = (measurement) =>
    console.log(JSON.stringify(measurement)),
) {
  const started = performance.now();
  return (succeeded: boolean) => {
    try {
      report({
        component: "remote-reconciliation-step",
        step,
        succeeded,
        durationMs: performance.now() - started,
        checkedAt: new Date().toISOString(),
        ...(step.startsWith("worker_report_") ? { count: 1 as const } : {}),
      });
    } catch {}
  };
}

export async function measureRemoteReconciliationStep<Result>(
  step: Step,
  operation: () => Promise<Result>,
  report?: (measurement: Measurement) => void,
): Promise<Result> {
  const finish = startRemoteReconciliationStep(step, report);
  let succeeded = false;
  try {
    const result = await (step.startsWith("worker_report_")
      ? observeSweeperPhase(step as WorkerReportReadPhase, operation)
      : operation());
    succeeded = true;
    return result;
  } finally {
    finish(succeeded);
  }
}

export type PermitPhase = "connection" | "lock" | "capacity" | "fence" | "disk" | "recheck" | "operation" | "commit";
type Permit = "ready" | "intent" | "submit";
type StartPhase = "owner" | "checkpoint" | "capability_preparation" | "authorization" | "file_recheck" | "release" | "persist"
  | `${Permit}_${PermitPhase | "queue"}`;

/** One bounded, payload-free record per start. A queued timeout can leave a
 * transaction draining. Late phases must not change the reported outcome. */
export class RemoteStartTiming {
  private readonly started = performance.now();
  private since = this.started;
  private phase: StartPhase = "owner";
  private lastPermit?: Permit;
  private readonly phasesMs: Partial<Record<StartPhase, number>> = {};
  private done = false;
  remainingMs?: number;
  permitResult?: "accepted" | "check_failed" | "denied" | "operation_error" | "accepted_gate_commit_failed";

  enter(next: StartPhase) {
    if (this.done) return;
    const now = performance.now();
    this.phasesMs[this.phase] = Math.round(now - this.since);
    this.since = now;
    this.phase = next;
  }

  permit(name: Permit) {
    this.enter(`${name}_queue`);
    this.lastPermit = name;
    this.permitResult = undefined;
    return (phase: PermitPhase) => this.enter(`${name}_${phase}`);
  }

  finish(outcome: "submitted" | "waiting" | "observe" | "stop_required" | "identity_conflict" | "error") {
    if (this.done) return;
    this.enter(this.phase);
    this.done = true;
    try {
      console.log(JSON.stringify({
        component: "progressive-remote-start", outcome, phase: this.phase,
        lastPermit: this.lastPermit, permitResult: this.permitResult,
        remainingMs: this.remainingMs, phasesMs: this.phasesMs,
        durationMs: Math.round(this.since - this.started), checkedAt: new Date().toISOString(),
      }));
    } catch {}
  }
}
