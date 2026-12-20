import { setTimeout as delay } from "node:timers/promises";
import type { DB } from "@aerodb/db";
import type { EngineClient } from "@aerodb/engine-client";
import { receiveProgressiveCampaignAssignments } from "./remote-solver";
import { reconcileTerminalProgressiveMirror } from "./progressive-terminal-mirror";
import type { ProgressivePriorStagingPriority } from "./progressive-prior-staging";
import { requestPriorPromiseStaging } from "./progressive-staging-selection";

const priorPromises = new WeakMap<DB, Map<string, number>>();

// Intake has already rolled back before returning these named conflicts. Keep
// their verification off the normal start path and never replace mirror guards.
async function reconcilePriorPromise(
  db: DB,
  priority?: ProgressivePriorStagingPriority,
  signal?: AbortSignal,
) {
  const queue = priorPromises.get(db);
  const entry = queue && [...queue].find(([, next]) => next <= Date.now());
  if (!entry) return;
  const [promiseId] = entry;
  queue!.delete(promiseId);
  queue!.set(promiseId, Date.now() + 60_000);
  const receipt = await reconcileTerminalProgressiveMirror(db, {
    promiseId,
    bounded: true,
  });
  if (signal?.aborted) return;
  const missedTurn = receipt.outcome === "busy" &&
    "retryNextPass" in receipt && receipt.retryNextPass;
  if (priority && !missedTurn) {
    priority.clear(promiseId);
    // Missing original staging proof can block settlement before report proof
    // is scanned. Both outcomes need the same guarded native staging turn.
    if (
      (receipt.outcome === "unsettled" ||
        receipt.outcome === "unsettled-reports") &&
      receipt.promiseId === promiseId
    )
      await requestPriorPromiseStaging(db, priority, receipt, () => {
        // Only a committed native staging result earns another verification
        // turn. A failed/empty attempt leaves the existing backoff untouched.
        if (queue!.has(promiseId)) queue!.set(promiseId, 0);
      });
  }
  if (["reconciled", "no-candidate"].includes(receipt.outcome))
    queue!.delete(promiseId);
  // A contended handoff ran no proof. Keep its place in the rotation and
  // retry on the next ordinary poll, without dropping any staging request.
  else if (missedTurn) queue!.set(promiseId, 0);
  else if (
    receipt.outcome === "checking" &&
    "progressed" in receipt &&
    receipt.progressed === true
  )
    // Keep round-robin order and the ordinary loop's delay. Only verified
    // progress earns another bounded pass without the retry backoff.
    queue!.set(promiseId, 0);
  if (receipt.outcome !== "no-candidate")
    console.log(
      JSON.stringify({
        component: "progressive-intake-prior-promise",
        ...receipt,
      }),
    );
}

export async function runProgressiveAssignmentIntakeService(
  db: DB,
  engine: EngineClient,
  signal: AbortSignal,
  options: {
    expiredPending?: boolean;
    priorStaging?: ProgressivePriorStagingPriority;
  } = {},
): Promise<void> {
  while (!signal.aborted) {
    try {
      if (options.expiredPending)
        await reconcilePriorPromise(db, options.priorStaging, signal);
      if (signal.aborted) break;
      const receipt = options.expiredPending
        ? await receiveProgressiveCampaignAssignments(
            db,
            engine,
            undefined,
            { expiredPending: options.expiredPending },
          )
        : await receiveProgressiveCampaignAssignments(db, engine);
      const queue = priorPromises.get(db) ?? new Map<string, number>();
      for (const error of receipt.errors) {
        if (
          error.deferred === "unreconciled_promise" &&
          error.conflictingPromiseId &&
          !queue.has(error.conflictingPromiseId) &&
          queue.size < 64
        )
          queue.set(error.conflictingPromiseId, 0);
      }
      priorPromises.set(db, queue);
      if (receipt.mirrored || receipt.errors.length)
        console.log(
          JSON.stringify({
            component: options.expiredPending
              ? "progressive-expired-assignment-recovery"
              : "progressive-assignment-intake",
            ...receipt,
          }),
        );
    } catch (error) {
      console.error(
        "[sweeper] progressive assignment intake failed:",
        error instanceof Error ? error.message : String(error),
      );
    }
    if (signal.aborted) break;
    try {
      await delay(5000, undefined, { signal });
    } catch (error) {
      if (!signal.aborted) throw error;
    }
  }
}
