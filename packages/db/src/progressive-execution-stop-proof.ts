import type { EngineExecutionStopProof } from "../../engine-client/src/types";

// Report readers must validate stops without initializing settlement, which
// itself loads remote retention and report evidence in the isolated child.
export function validateProgressiveExecutionStopProof(
  proof: EngineExecutionStopProof,
): void {
  if (
    !proof ||
    proof.version !== 1 ||
    typeof proof.job_id !== "string" ||
    !proof.job_id ||
    proof.execution_stopped !== true ||
    proof.producer_stopped !== true ||
    proof.namespace_verified !== true ||
    !Array.isArray(proof.remaining) ||
    proof.remaining.length !== 0 ||
    proof.error !== null ||
    !["cancel_marker", "terminal_result"].includes(proof.fence ?? "") ||
    (proof.ownership_basis != null &&
      ![
        "recorded_execution_namespace",
        "never_started_cancellation_fence",
      ].includes(proof.ownership_basis)) ||
    (proof.ownership_basis === "never_started_cancellation_fence" &&
      proof.fence !== "cancel_marker") ||
    typeof proof.observed_at !== "string" ||
    !Number.isFinite(Date.parse(proof.observed_at))
  ) {
    throw new Error(
      "Progressive CFD settlement requires an exact verified execution-stop proof",
    );
  }
}
