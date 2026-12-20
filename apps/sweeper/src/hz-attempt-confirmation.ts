/** Private wire vocabulary. Both ends select fields from these closed sets,
 * never from a request, SQL error message or signed document. */
const phases = [
  "request", "owner", "archive", "pins", "publication", "receipt", "signed_point",
  "fence", "lock", "scope", "scope_changed", "scope_missing", "selection",
  "decisions", "pending_event", "owner_proof", "readback",
] as const;
export interface ConfirmTrace {
  phase: typeof phases[number];
}

const states = new Set([
  "55P03", "40P01", "40001", "57014", "25P03", "P0001", "P0002", "21000", "23503",
  "23505", "23514", "22P02", "42501", "42703", "42883", "42P01", "53100", "53200",
  "53300", "08003", "08006", "57P01", "57P02", "57P03",
]);
export function confirmDiagnostic(phase: unknown, code: unknown) {
  return {
    phase: phases.find(p => p === phase) ?? "request",
    sqlstate: typeof code === "string" && states.has(code) ? code : null,
  };
}

export function isConfirmOwnerBusy(operation: string) {
  return operation === "attempt_confirm_ingest_active" || operation === "attempt_confirm_delivery_active";
}
