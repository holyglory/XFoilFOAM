import { makeContext } from "./config";
import { installProgressiveRetentionReader } from "@aerodb/db/progressive-remote-retention";
import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { ProgressiveReportArchiveStore } from "./progressive-report-archive-store";
import { sweeperAttemptArchiveReader } from "./attempt-evidence-consumer-reader";
import { discoverRetainedFailedFastMedia } from "./retained-failed-fast-media";
import {
  discoverRecentlyIngestedResultMediaRepairs,
  prepareResultMediaRepairPass,
  repairNextResultMediaClaim,
} from "./media-repair";
import {
  configuredMediaRepairConcurrency,
  MEDIA_REPAIR_ACTIVE_DELAY_MS,
  MEDIA_REPAIR_IDLE_DELAY_MS,
  MEDIA_REPAIR_MAINTENANCE_DELAY_MS,
  MEDIA_REPAIR_RECENT_DISCOVERY_DELAY_MS,
  runUntilAborted,
} from "./media-repair-worker-policy";

const { db, sql, engine } = makeContext();
installProgressiveRetentionReader(sweeperAttemptArchiveReader());
if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE==="hub" && process.env.AIRFOILFOAM_EVIDENCE_BUCKET)
  installProgressiveReportArchiveReader(new ProgressiveReportArchiveStore(process.env.AIRFOILFOAM_EVIDENCE_BUCKET));
const ac = new AbortController();
for (const sig of ["SIGTERM", "SIGINT"] as const)
  process.on(sig, () => ac.abort());

const concurrency = configuredMediaRepairConcurrency();

function delay(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    signal.addEventListener(
      "abort",
      () => {
        clearTimeout(timer);
        resolve();
      },
      { once: true },
    );
  });
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

console.log(
  `[media-repair] starting — engine=${engine.baseUrl}, concurrency=${concurrency}. Durable rendering is isolated from scheduler ticks.`,
);
try {
  const recentDiscovery = runUntilAborted(ac.signal, async () => {
    try {
      const discovered = await discoverRecentlyIngestedResultMediaRepairs(db);
      if (discovered) {
        console.log(`[media-repair] recent ingestion: discovered ${discovered}`);
      }
    } catch (error) {
      console.error("[media-repair] recent discovery failed:", errorMessage(error));
    }
    await delay(MEDIA_REPAIR_RECENT_DISCOVERY_DELAY_MS, ac.signal);
  });
  const maintenance = runUntilAborted(ac.signal, async () => {
    try {
      const outcome = await prepareResultMediaRepairPass(db, {
        discoveryLimit: 1_000,
      });
      let retainedFailed=0;
      try { retainedFailed=await discoverRetainedFailedFastMedia(db); }
      catch { console.error("[media-repair] retained failed FAST discovery deferred"); }
      if (
        outcome.discovered ||
        outcome.finalized ||
        outcome.retrying ||
        outcome.blocked || retainedFailed
      ) {
        console.log(
          `[media-repair] maintenance: discovered ${outcome.discovered}, retained failed FAST ${retainedFailed}, ` +
            `finalized ${outcome.finalized}, ` +
            `retrying ${outcome.retrying}, blocked ${outcome.blocked}`,
        );
      }
    } catch (error) {
      console.error("[media-repair] maintenance failed:", errorMessage(error));
    }
    await delay(MEDIA_REPAIR_MAINTENANCE_DELAY_MS, ac.signal);
  });
  const lanes = Array.from({ length: concurrency }, (_, index) =>
    runUntilAborted(ac.signal, async () => {
      let claimed = false;
      try {
        const outcome = await repairNextResultMediaClaim(db, engine, {
          retainedFailedFastSql: sql,
          preferNewestLive: index === 0,
          preferUnavailable: index > 0,
        });
        claimed = outcome.claimed;
        if (
          outcome.claimed ||
          outcome.finalized ||
          outcome.retrying ||
          outcome.blocked
        ) {
          console.log(
            `[media-repair] lane ${index + 1}: claimed ${Number(outcome.claimed)}, ` +
              `finalized ${outcome.finalized}, rendered ${outcome.repairedMedia}, ` +
              `retrying ${outcome.retrying}, blocked ${outcome.blocked}`,
          );
        }
      } catch (error) {
        console.error(
          `[media-repair] lane ${index + 1} failed:`,
          errorMessage(error),
        );
      }
      await delay(
        claimed ? MEDIA_REPAIR_ACTIVE_DELAY_MS : MEDIA_REPAIR_IDLE_DELAY_MS,
        ac.signal,
      );
    }),
  );
  await Promise.all([recentDiscovery, maintenance, ...lanes]);
} finally {
  await sql.end();
}
console.log("[media-repair] stopped");
