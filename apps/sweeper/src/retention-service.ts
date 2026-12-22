import { setTimeout as delay } from "node:timers/promises";
import type { DB } from "@aerodb/db";
import type { Sql } from "@aerodb/db/client";
import {
  COVERED_STRIP_UNSUPPORTED_CODE,
  type EngineClient,
} from "@aerodb/engine-client";
import { sql } from "drizzle-orm";
import { retentionConfigFromEnv, retentionTick } from "./retention";
import { reclaimProgressiveRestartState } from "./progressive-restart-retention";
import { configuredDeploymentRole } from "./config";
import { retireCancelledWorkers, retireNextWorkerJob, retireUnstartedWorkers } from "./worker-retirement";
import { workerRetentionTiming } from "./worker-retirement-diagnostics";

export async function runRetentionService(
  db: DB,
  engine: EngineClient,
  signal: AbortSignal,
  closedWorkerRetentionSql?: Sql,
): Promise<void> {
  // Large archive restores must never delay cleanup of ordinary completed files.
  await Promise.all([
    runFileRetention(db, engine, signal, closedWorkerRetentionSql),
    runWorkerRetirement(db, signal, closedWorkerRetentionSql),
    runCancellationRetirement(db, signal),
  ]);
}

async function runCancellationRetirement(db: DB, signal: AbortSignal) {
  if (configuredDeploymentRole() !== "remote-solver" || retentionConfigFromEnv().stripMaxPerTick < 1) return;
  while (!signal.aborted) {
    let wait = 30_000;
    const receipts = [] as Awaited<ReturnType<typeof retireCancelledWorkers>>;
    const deadline = AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
    try {
      receipts.push(...await retireCancelledWorkers(db, deadline));
    } catch {
      if (!signal.aborted) console.error("[sweeper] cancellation cleanup deferred");
    }
    try {
      receipts.push(...await retireUnstartedWorkers(db, deadline));
    } catch {
      if (!signal.aborted) console.error("[sweeper] cancellation cleanup deferred");
    }
    if (receipts.length) {
      const held = receipts.filter(row => row.status === "held").length;
      const removed = receipts.filter(row => row.status === "removed").length;
      console.log(JSON.stringify({ component:"cancelled-workspace-retention", checked:receipts.length, removed, held }));
      if (receipts.length === 16 && !held) wait = 2000;
    }
    if (!signal.aborted) await delay(wait, undefined, {signal}).catch(error => {
      if (!signal.aborted) throw error;
    });
  }
}

async function runWorkerRetirement(
  db: DB,
  signal: AbortSignal,
  closedWorkerRetentionSql?: Sql,
) {
  if (configuredDeploymentRole() !== "remote-solver" || retentionConfigFromEnv().stripMaxPerTick < 1) return;
  while (!signal.aborted) {
    let wait = 15_000;
    const timing = workerRetentionTiming();
    try {
      const receipt = await retireNextWorkerJob(
        db,
        signal,
        undefined,
        closedWorkerRetentionSql,
        timing,
      );
      if (receipt) {
        console.log(JSON.stringify({component:"remote-workspace-retention", ...receipt, timing:timing.snapshot()}));
        wait = 1000;
      }
    } catch {
      if (!signal.aborted) console.error(JSON.stringify({
        component:"remote-workspace-retention", deferred:true, timing:timing.snapshot(),
      }));
    }
    if (!signal.aborted) await delay(wait, undefined, {signal}).catch(error => {
      if (!signal.aborted) throw error;
    });
  }
}

async function runFileRetention(
  db: DB,
  engine: EngineClient,
  signal: AbortSignal,
  closedWorkerRetentionSql?: Sql,
) {
  while (!signal.aborted) {
    let reclaimOptionalCaseState = false;
    try {
      const [state] = await db.execute(
        sql`SELECT disk_admission_blocked FROM sweeper_state WHERE id = 1`,
      );
      if (signal.aborted) break;
      reclaimOptionalCaseState = state?.disk_admission_blocked === true;
      if (reclaimOptionalCaseState) {
        const { stripMaxPerTick } = retentionConfigFromEnv();
        for (
          let index = 0;
          index < stripMaxPerTick && !signal.aborted;
          index += 1
        ) {
          const reclaimed = await reclaimProgressiveRestartState(db, engine);
          if (reclaimed.bytesFreed || reclaimed.error || reclaimed.hold)
            console.log(
              JSON.stringify({
                component: "progressive-restart-retention",
                stripped: reclaimed.stripped,
                bytesFreed: reclaimed.bytesFreed,
                ...(reclaimed.error ? { error: "Restart reclamation deferred" } : {}),
                ...(reclaimed.hold
                  ? { hold: { code: COVERED_STRIP_UNSUPPORTED_CODE, requiredVersion: 1 } }
                  : {}),
              }),
            );
          if (!reclaimed.bytesFreed && !reclaimed.stripped) break;
        }
      }
    } catch {
      console.error("[sweeper] restart retention failed; continuing cleanup");
    }
    try {
      await retentionTick(db, engine, {
        signal,
        closedWorkerRetentionSql,
        reclaimOptionalCaseState,
      });
    } catch {
      console.error("[sweeper] retention service failed");
    }
    if (signal.aborted) break;
    try {
      await delay(5000, undefined, { signal });
    } catch (error) {
      if (!signal.aborted) throw error;
    }
  }
}
