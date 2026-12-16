import { setTimeout as delay } from "node:timers/promises";
import type { DB } from "@aerodb/db";
import {
  COVERED_STRIP_UNSUPPORTED_CODE,
  type EngineClient,
} from "@aerodb/engine-client";
import { sql } from "drizzle-orm";
import { retentionConfigFromEnv, retentionTick } from "./retention";
import { reclaimProgressiveRestartState } from "./progressive-restart-retention";

export async function runRetentionService(
  db: DB,
  engine: EngineClient,
  signal: AbortSignal,
): Promise<void> {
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
