/** Diagnostic metadata only: no authority, retry decision or durable state.
 * Preserve original errors/instanceof and never expose their messages/causes. */
type RetentionStep = "selectRead" | "selectReverify" | "selectRetire" | "ownership" | "releaseCheck"
  | "archiveReplay" | "media" | "inventory" | "lookup" | "upload" | "challenge" | "preview" | "authorize" | "remove";
export type MeasureRetention = <T>(step: RetentionStep, work: () => Promise<T>) => Promise<T>;
export const unmeasuredRetention: MeasureRetention = (_, work) => work();

/** One automatic turn, including failures. Calls are inclusive (media contains
 * inventory and transfers, small challenges can overlap). Only elapsedMs is
 * wall time. Neither evidence nor identifiers enter these counters. */
export function workerRetentionTiming() {
  const start = performance.now();
  const steps: Partial<Record<RetentionStep, { calls: number; sumMs: number }>> = {};
  const measure: MeasureRetention = async (step, work) => {
    const began = performance.now();
    try { return await work(); }
    finally {
      const sample = steps[step] ??= { calls: 0, sumMs: 0 };
      sample.calls++;
      sample.sumMs += Math.round(performance.now() - began);
    }
  };
  return { measure, snapshot: () => ({ elapsedMs: Math.round(performance.now() - start), steps }) };
}

export type RetirementPhase = "retirement" | "local-ownership" | "checkpoint" | "source" | "receipt"
  | "upload" | "fresh-verification" | "archive-replay" | "native-preview" | "native-release"
  | "authorization" | "frame-images";
export type RetirementFailureCode = "verification" | "source-changed" | "checkpoint-held" | "receipt-mismatch"
  | "challenge-mismatch" | "generation-mismatch" | "protocol" | "local-ownership" | "database" | "timeout"
  | "cancelled" | "transport" | "authentication" | "pre-admission-busy" | "admission-replay-limit"
  | "admission-wait-limit" | "http-503" | "http-error" | "receipt-item-held" | "bounded-transfer" | "busy";
type Context = { phase: RetirementPhase; code?: RetirementFailureCode; httpStatus?: number;
  admissionReplays?: number; admissionWaitMs?: number; itemStatus?: 409 | 503 };
const contexts = new WeakMap<object, Context>();
const phases = new Set<RetirementPhase>(["retirement", "local-ownership", "checkpoint", "source", "receipt", "upload",
  "fresh-verification", "archive-replay", "native-preview", "native-release", "authorization", "frame-images"]);
const codes = new Set<RetirementFailureCode>(["verification", "source-changed", "checkpoint-held", "receipt-mismatch",
  "challenge-mismatch", "generation-mismatch", "protocol", "local-ownership", "database", "timeout", "cancelled",
  "transport", "authentication", "pre-admission-busy", "admission-replay-limit", "admission-wait-limit",
  "http-503", "http-error", "receipt-item-held", "bounded-transfer", "busy"]);
const field = (value: object, key: string): unknown => {
  try { return Object.getOwnPropertyDescriptor(value, key)?.value; } catch { return undefined; }
};
export function retirementSqlState(error: unknown): string | undefined {
  for (let depth = 0; depth < 8 && error && typeof error === "object"; depth++) {
    for (const candidate of [field(error, "code"), field(error, "sqlState")])
      if (typeof candidate === "string" && /^[0-9A-Z]{5}$/.test(candidate)) return candidate;
    error = field(error, "cause");
  }
  return undefined;
}
export function markRetirementFailure<T>(error: T, context: Context): T {
  if (error && typeof error === "object" && !contexts.has(error)) contexts.set(error, context);
  return error;
}
export function retirementFailure(phase: RetirementPhase, code: RetirementFailureCode, message: string): Error {
  return markRetirementFailure(new Error(message), { phase, code });
}
export async function inRetirementPhase<T>(phase: RetirementPhase, action: () => Promise<T>): Promise<T> {
  try { return await action(); }
  catch (error) { throw markRetirementFailure(error, { phase }); }
}
export function workerRetirementDiagnostic(error: unknown, fallback: RetirementPhase = "retirement") {
  let context: Context | undefined, inferred: RetirementFailureCode = "verification", transferBudget = false;
  for (let depth = 0, current = error; depth < 8 && current && typeof current === "object"; depth++) {
    context ??= contexts.get(current);
    const name = current instanceof Error ? current.name : undefined;
    if (name === "WorkerOriginalMediaTransferBudget") transferBudget = true;
    const code = field(current, "code");
    if (name === "TimeoutError" || code === "ETIMEDOUT") inferred = "timeout";
    else if (name === "AbortError" && inferred === "verification") inferred = "cancelled";
    else if (typeof code === "string" && ["ECONNRESET", "ECONNREFUSED", "EPIPE", "EAI_AGAIN", "UND_ERR_SOCKET"].includes(code)
      && inferred === "verification") inferred = "transport";
    else if (typeof code === "string" && ["ENOENT", "EACCES", "EPERM", "ELOOP", "EXDEV"].includes(code) && inferred === "verification")
      inferred = "local-ownership";
    current = field(current, "cause");
  }
  const database = retirementSqlState(error);
  const bounded = (value: unknown, max: number) => typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= max;
  const phase = transferBudget ? "upload" : context && phases.has(context.phase) ? context.phase : phases.has(fallback) ? fallback : "retirement";
  return {
    version: 1 as const,
    phase,
    code: transferBudget ? "bounded-transfer" : context?.code && codes.has(context.code) ? context.code : database ? "database"
      : inferred !== "verification" ? inferred : phase === "checkpoint" ? "checkpoint-held"
      : phase === "local-ownership" ? "local-ownership" : inferred,
    ...(database ? { database } : {}),
    ...(bounded(context?.httpStatus, 599) && context!.httpStatus! >= 100 ? { httpStatus: context!.httpStatus! } : {}),
    ...(context?.itemStatus === 409 || context?.itemStatus === 503 ? { itemStatus: context.itemStatus } : {}),
    ...(bounded(context?.admissionReplays, 8) ? { admissionReplays: context!.admissionReplays! } : {}),
    ...(bounded(context?.admissionWaitMs, 30000) ? { admissionWaitMs: context!.admissionWaitMs! } : {}),
  };
}

/** Shared by the manual failure catch; legacy keys/categories stay stable. */
export function workerRetirementFailureFields(error: unknown, flags: { busy?: "worker" | "archive"; native?: boolean } = {}) {
  const database = retirementSqlState(error);
  const name = error instanceof Error ? error.name : undefined;
  return {
    reason: flags.busy === "worker" ? "Closed worker retention busy" : flags.busy === "archive" ? "Archive admission busy"
      : flags.native ? "Local ownership or content verification held" : "custody check failed",
    failure: flags.busy ? "busy" : flags.native ? "native"
      : name && ["TimeoutError", "AbortError", "TypeError"].includes(name) ? name : "verification",
    diagnostic: workerRetirementDiagnostic(error, flags.native ? "local-ownership" : "retirement"),
    ...(database ? { database } : {}),
  };
}
