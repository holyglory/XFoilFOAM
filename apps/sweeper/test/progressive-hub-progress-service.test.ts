import { afterEach, expect, it, vi } from "vitest";
import type { DB, Sql } from "@aerodb/db";
import { acknowledgeProgressiveRemoteStops } from "../src/progressive-remote-stop-receipt";
import { reconcileProgressiveRemoteProgress } from "../src/progressive-remote-progress";
import { runProgressiveHubProgressService } from "../src/progressive-hub-progress-service";
import { prepareProgressiveRemoteFleet } from "../src/progressive-remote-admission";
vi.mock("../src/progressive-remote-admission", () => ({
  prepareProgressiveRemoteFleet: vi.fn(),
}));

vi.mock("../src/progressive-remote-stop-receipt", () => ({
  acknowledgeProgressiveRemoteStops: vi.fn(),
}));
vi.mock("../src/progressive-remote-progress", () => ({
  reconcileProgressiveRemoteProgress: vi.fn(),
}));
afterEach(() => {
  vi.restoreAllMocks();
  vi.resetAllMocks();
  vi.useRealTimers();
});

function fixture() {
  vi.useFakeTimers();
  vi.spyOn(console, "log").mockImplementation(() => {});
  vi.mocked(prepareProgressiveRemoteFleet).mockResolvedValue({
    prepared: 0,
    deferred: 0,
    waiting: 1,
    waitingReasons: [],
    errors: [],
  });
  const listeners: Array<() => void> = [];
  const unlisten = vi.fn(async () => {});
  const notifications = {
    listen: vi.fn(async (_name: string, callback: () => void) => {
      listeners.push(callback);
      return { unlisten };
    }),
  } as unknown as Pick<Sql, "listen">;
  const db = {
    execute: vi.fn().mockResolvedValue([{ remote_solver_enabled: false }]),
  } as unknown as DB;
  vi.mocked(acknowledgeProgressiveRemoteStops).mockResolvedValue({
    acknowledged: 0,
    errors: [],
  });
  vi.mocked(reconcileProgressiveRemoteProgress).mockResolvedValue({
    applied: 0,
    indexed: 0,
    stopped: 0,
    settled: 0,
    waiting: 1,
    errors: [],
  });
  return {
    db,
    notifications,
    unlisten,
    notify: () => listeners.forEach((listener) => listener()),
  };
}

it("releases exact stop receipts before replay and drains available ordered reports without controller ticks", async () => {
  const scope = fixture();
  const order: string[] = [];
  vi.mocked(prepareProgressiveRemoteFleet).mockImplementation(async () => {
    order.push("admission");
    return {
      prepared: 0,
      deferred: 0,
      waiting: 1,
      waitingReasons: [],
      errors: [],
    };
  });
  vi.mocked(acknowledgeProgressiveRemoteStops).mockImplementation(async () => {
    order.push("stop");
    return { acknowledged: 0, errors: [] };
  });
  vi.mocked(reconcileProgressiveRemoteProgress)
    .mockImplementationOnce(async () => {
      order.push("progress");
      return {
        applied: 1,
        indexed: 0,
        stopped: 0,
        settled: 0,
        waiting: 0,
        errors: [],
      };
    })
    .mockImplementation(async () => {
      order.push("progress");
      return {
        applied: 0,
        indexed: 0,
        stopped: 0,
        settled: 0,
        waiting: 1,
        errors: [],
      };
    });
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(order).toEqual(
    expect.arrayContaining(["stop", "progress", "admission"]),
  );
  expect(order.indexOf("stop")).toBeLessThan(order.indexOf("progress"));
  expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledWith(scope.db, { automatic: true });
  expect(order.filter((entry) => entry === "admission").length).toBeGreaterThan(
    0,
  );
  await vi.advanceTimersByTimeAsync(4999);
  const beforeNotify = order.length;
  scope.notify();
  await vi.advanceTimersByTimeAsync(0);
  expect(order.length).toBeGreaterThan(beforeNotify);
  owner.abort();
  await running;
  expect(scope.unlisten).toHaveBeenCalledOnce();
});

it("keeps the remote admission service independent of stage bookkeeping", async () => {
  const scope = fixture();
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(5000);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledTimes(2);
  owner.abort();
  await running;
  expect(scope.unlisten).toHaveBeenCalledOnce();
});

it("paces an unchanged historical-only settlement until a notification or the timed wake", async () => {
  const scope = fixture();
  const historical = {
    applied: 0, indexed: 0, stopped: 0, settled: 2, historicalSettled: 2,
    waiting: 0, errors: [],
  };
  vi.mocked(reconcileProgressiveRemoteProgress).mockResolvedValueOnce(historical);
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(scope.db, scope.notifications, owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledOnce();
    await vi.advanceTimersByTimeAsync(4999);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledOnce();
    vi.mocked(reconcileProgressiveRemoteProgress).mockResolvedValueOnce(historical);
    scope.notify();
    await vi.advanceTimersByTimeAsync(0);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(4999);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(1);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(3);
  } finally {
    owner.abort();
    await running;
  }
  expect(scope.unlisten).toHaveBeenCalledOnce();
});

it.each(["applied", "indexed", "stopped", "settled", "acknowledged"] as const)(
  "keeps draining real %s work beside historical reviews",
  async (kind) => {
    const scope = fixture();
    vi.mocked(reconcileProgressiveRemoteProgress).mockResolvedValueOnce({
      applied: kind === "applied" ? 1 : 0,
      indexed: kind === "indexed" ? 1 : 0,
      stopped: kind === "stopped" ? 1 : 0,
      settled: kind === "settled" ? 3 : 2,
      historicalSettled: 2, waiting: 0, errors: [],
    });
    if (kind === "acknowledged") vi.mocked(acknowledgeProgressiveRemoteStops)
      .mockResolvedValueOnce({ acknowledged: 1, errors: [] });
    const owner = new AbortController();
    const running = runProgressiveHubProgressService(scope.db, scope.notifications, owner.signal);
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(2);
      expect(acknowledgeProgressiveRemoteStops).toHaveBeenCalledTimes(2);
    } finally {
      owner.abort();
      await running;
    }
  },
);

it("retains a notification arriving during an unchanged historical review", async () => {
  const scope = fixture();
  let release!: () => void;
  vi.mocked(reconcileProgressiveRemoteProgress).mockImplementationOnce(() => new Promise((resolve) => {
    release = () => resolve({
      applied: 0, indexed: 0, stopped: 0, settled: 2, historicalSettled: 2,
      waiting: 0, errors: [],
    });
  }));
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(scope.db, scope.notifications, owner.signal);
  await vi.advanceTimersByTimeAsync(0);
  scope.notify();
  release();
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(2);
  } finally {
    owner.abort();
    await running;
  }
});

it("retains notifications and drains an in-flight acknowledgement on shutdown", async () => {
  const scope = fixture();
  let release!: () => void;
  vi.mocked(acknowledgeProgressiveRemoteStops).mockImplementation(
    () =>
      new Promise((resolve) => {
        release = () => resolve({ acknowledged: 0, errors: [] });
      }),
  );
  const owner = new AbortController();
  let finished = false;
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  ).then(() => {
    finished = true;
  });
  await vi.advanceTimersByTimeAsync(0);
  scope.notify();
  scope.notify();
  owner.abort();
  expect(finished).toBe(false);
  expect(acknowledgeProgressiveRemoteStops).toHaveBeenCalledOnce();
  release();
  await running;
  expect(scope.unlisten).toHaveBeenCalledOnce();
  expect(finished).toBe(true);
  expect(prepareProgressiveRemoteFleet).not.toHaveBeenCalled();
});

it("keeps filling available assignments without waiting for another controller tick", async () => {
  const scope = fixture();
  vi.mocked(prepareProgressiveRemoteFleet).mockResolvedValueOnce({
    prepared: 2,
    deferred: 0,
    waiting: 1,
    waitingReasons: [],
    errors: [],
  });
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(5000);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledTimes(2);
  owner.abort();
  await running;
});

it("continues after deferring an owned target, then sleeps when no further progress is ready", async () => {
  const scope = fixture();
  vi.mocked(prepareProgressiveRemoteFleet).mockResolvedValueOnce({
    prepared: 0,
    deferred: 2,
    waiting: 0,
    waitingReasons: [],
    errors: [],
  });
  const owner = new AbortController();
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(5000);
  expect(prepareProgressiveRemoteFleet).toHaveBeenCalledTimes(2);
  owner.abort();
  await running;
  expect(scope.unlisten).toHaveBeenCalledOnce();
});

it("applies new reports while an assignment refill is still pending and waits for it on shutdown", async () => {
  const scope = fixture();
  let release!: () => void;
  vi.mocked(prepareProgressiveRemoteFleet).mockImplementation(
    () =>
      new Promise((resolve) => {
        release = () =>
          resolve({
            prepared: 0,
            deferred: 0,
            waiting: 1,
            waitingReasons: [],
            errors: [],
          });
      }),
  );
  const owner = new AbortController();
  let finished = false;
  const running = runProgressiveHubProgressService(
    scope.db,
    scope.notifications,
    owner.signal,
  ).then(() => {
    finished = true;
  });
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(prepareProgressiveRemoteFleet).toHaveBeenCalledOnce();
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledOnce();
    scope.notify();
    await vi.advanceTimersByTimeAsync(0);
    expect(reconcileProgressiveRemoteProgress).toHaveBeenCalledTimes(2);
    expect(prepareProgressiveRemoteFleet).toHaveBeenCalledOnce();
    owner.abort();
    await vi.advanceTimersByTimeAsync(0);
    expect(finished).toBe(false);
  } finally {
    owner.abort();
    release();
    await running;
  }
  expect(finished).toBe(true);
});
