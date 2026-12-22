import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import type { DB } from "@aerodb/db";

type Priority = "live" | "background";
type Waiter = { grant: () => void };
type Lane = {
  active: boolean;
  liveTurns: number;
  live: Waiter[];
  background: Waiter[];
};
const lanes = new WeakMap<DB, Map<string, Lane>>();

/** The hub reserves one connection for assignment GETs. Share that permit
 * across intake and recovery, without serializing local mirrors or control.
 * Four fresh reads give way to a waiting recovery read so neither can starve. */
async function acquire(
  db: DB,
  upstream: string,
  signal: AbortSignal,
  priority: Priority,
): Promise<() => void> {
  signal.throwIfAborted();
  const key = canonicalRemoteHubBaseUrl(upstream);
  let upstreams = lanes.get(db);
  if (!upstreams) lanes.set(db, (upstreams = new Map()));
  let lane = upstreams.get(key);
  if (!lane) {
    lane = { active: false, liveTurns: 0, live: [], background: [] };
    upstreams.set(key, lane);
  }
  const current = lane;
  const advance = () => {
    if (current.active) return;
    const queue = current.background.length &&
      (!current.live.length || current.liveTurns >= 4)
      ? current.background : current.live;
    const next = queue.shift();
    if (!next) {
      upstreams.delete(key);
      return;
    }
    current.active = true;
    current.liveTurns = queue === current.live
      ? Math.min(4, current.liveTurns + 1) : 0;
    next.grant();
  };
  await new Promise<void>((resolve, reject) => {
    const queue = current[priority];
    const abort = () => {
      const index = queue.indexOf(waiter);
      if (index >= 0) queue.splice(index, 1);
      signal.removeEventListener("abort", abort);
      reject(signal.reason);
      advance();
    };
    const waiter: Waiter = { grant: () => {
      signal.removeEventListener("abort", abort);
      resolve();
    } };
    queue.push(waiter);
    signal.addEventListener("abort", abort, { once: true });
    if (signal.aborted) abort();
    else advance();
  });
  return () => {
    current.active = false;
    advance();
  };
}

/** Consume the actual response inside the permit, including error bodies.
 * The caller creates its original deadline before enqueueing; queueing never
 * renews it. Existing HTTP retry and admission handling remain caller-owned. */
export async function readProgressiveAssignment<T>(
  db: DB,
  upstream: string,
  signal: AbortSignal,
  request: () => Promise<Response>,
  consume: (response: Response) => Promise<T>,
  priority: Priority = "live",
): Promise<T> {
  const release = await acquire(db, upstream, signal, priority);
  let response: Response | undefined;
  try {
    signal.throwIfAborted();
    response = await request();
    return await consume(response);
  } finally {
    try {
      await response?.body?.cancel().catch(() => undefined);
    } finally {
      release();
    }
  }
}
