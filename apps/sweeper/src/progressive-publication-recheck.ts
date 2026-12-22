import type { DB, Sql } from "@aerodb/db";
import {
  PUBLICATION_RECHECK_CHANNEL,
  recheckProgressivePublications,
} from "@aerodb/db/progressive-publication-recheck";
import { runNotificationDrain } from "./notification-drain";

/** Durable indexed work survives missed notifications, reconnects and restart.
 * Publication repair never waits for a new fit or changes solver scheduling. */
export async function runProgressivePublicationRecheckService(
  db: DB,
  notifications: Pick<Sql, "listen">,
  signal: AbortSignal,
  report: (receipt: Record<string, unknown>) => void,
): Promise<void> {
  let nextAt: Date | null = null;
  let retryAfter = 0;
  const failure = () => report({ component: "progressive-publication-recheck", reason: "recheck-pass-failed" });
  await runNotificationDrain(notifications, PUBLICATION_RECHECK_CHANNEL, signal, {
    drain: async () => {
      if (Date.now() < retryAfter) return false;
      try {
        const batch = await recheckProgressivePublications(db);
        nextAt = batch.nextAt;
        if (batch.checked || batch.deferred || batch.discarded)
          report({ component: "progressive-publication-recheck", ...batch });
        return Boolean(nextAt && nextAt.getTime() <= Date.now());
      } catch {
        failure();
        retryAfter = Date.now() + 30_000;
        nextAt = new Date(retryAfter);
        return false;
      }
    },
    nextWakeAt: async () => nextAt,
    reportError: failure,
  });
}
