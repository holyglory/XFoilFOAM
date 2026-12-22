// Keep operator error formatting independent of database/client imports.
export class FastWakeAuthorityError extends Error {}

const workerFields = [
  "solverId", "workerInstanceId", "workerName", "credentialVersion", "workerBuild",
  "cpuCapacity", "cpuBudget", "maxActivePolarPromises", "computePolicy", "workerCapabilitiesSha256",
] as const;

/** A refusal, never an equivalence certificate or permission to transition.
 * Only fixed field names and booleans may leave the preview error boundary.
 * No registration values, signed bodies, SQL, paths or arbitrary error text. */
export class FastWakeWorkerIdentityError extends FastWakeAuthorityError {
  readonly previewDiagnostic;

  constructor(previous: Record<string, unknown>, current: Record<string, unknown> | null, gatewayReady: boolean) {
    super("Paid wake successor: worker identity or gateway changed");
    this.previewDiagnostic = Object.freeze({
      version: 1 as const,
      code: "paid_wake_predecessor_worker_mismatch" as const,
      currentBindingAvailable: current !== null,
      gatewayReady,
      currentBuildPresent: typeof current?.workerBuild === "string" && !!current.workerBuild,
      changedFields: Object.freeze(current ? workerFields.filter(field => !Object.is(previous[field], current[field])) : []),
      buildTransitionSupported: false as const,
    });
  }
}
