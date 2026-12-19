import { setTimeout as delay } from "node:timers/promises";
import { settleProgressiveWorkerExpiredFinalReport, type DB } from "@aerodb/db";
import type { EngineClient } from "@aerodb/engine-client";
import { reconcileProgressiveRemoteWorker } from "./progressive-remote-reconciliation";
import { reconcileTerminalProgressiveMirror } from "./progressive-terminal-mirror";
import { MAX_ACTIVE_RECONCILE_JOB_LIMIT } from "./reconcile";
import { createSingleFlightBackgroundRunner } from "./single-flight";

function progressiveObservationConcurrency(
  raw = process.env.SWEEPER_PROGRESSIVE_OBSERVATION_CONCURRENCY,
): number {
  if (raw == null || raw.trim() === "") return 8;
  const parsed = Number(raw);
  if (!Number.isSafeInteger(parsed) || parsed < 1) return 8;
  return Math.min(parsed, 16);
}

export async function runProgressiveRemoteObservationService(
  db: DB,
  engine: EngineClient,
  signal: AbortSignal,
  options: { fetcher?: typeof fetch } = {},
): Promise<void> {
  const terminalMirror = createSingleFlightBackgroundRunner((error) => {
    console.error(
      "[sweeper] progressive terminal mirror background pass failed:",
      error instanceof Error ? error.message : String(error),
    );
  });
  const scheduleTerminalMirror = () => {
    if (signal.aborted) return;
    terminalMirror(async () => {
      const receipt = await reconcileTerminalMirrorBackgroundPass(
        db,
        options.fetcher,
      );
      if (receipt.outcome !== "no-candidate")
        console.log(
          JSON.stringify({
            component: "progressive-terminal-mirror-observation",
            ...receipt,
          }),
        );
    });
  };
  const terminalMirrorLoop = (async () => {
    while (!signal.aborted) {
      try {
        await delay(5000, undefined, { signal });
      } catch (error) {
        if (signal.aborted) break;
        throw error;
      }
      scheduleTerminalMirror();
    }
  })();
  try {
    while (!signal.aborted) {
      try {
        const receipt = await reconcileProgressiveRemoteWorker(db, engine, {
          limit: MAX_ACTIVE_RECONCILE_JOB_LIMIT,
          concurrency: progressiveObservationConcurrency(),
          ...(options.fetcher ? { fetcher: options.fetcher } : {}),
        });
        if (receipt.inspected || receipt.errors.length)
          console.log(
            JSON.stringify({
              component: "progressive-remote-observation",
              ...receipt,
            }),
          );
      } catch (error) {
        console.error(
          "[sweeper] progressive remote observation failed:",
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
  } finally {
    try {
      await terminalMirrorLoop;
    } finally {
      await terminalMirror.join();
    }
  }
}

export async function reconcileTerminalMirrorBackgroundPass(
  db: DB,
  fetcher?: typeof fetch,
) {
  const mirror = await reconcileTerminalProgressiveMirror(db, {
    bounded: true,
    fetcher,
  });
  if (mirror.outcome !== "reconciled" || !("executionId" in mirror))
    return mirror;
  return {
    ...mirror,
    settled: await settleProgressiveWorkerExpiredFinalReport(
      db,
      mirror.executionId,
    ),
  };
}
