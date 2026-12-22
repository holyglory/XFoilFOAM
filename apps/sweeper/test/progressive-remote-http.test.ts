import { afterEach, expect, it, vi } from "vitest";
import { fetchProgressiveRemote } from "../src/progressive-remote-http";

afterEach(() => vi.useRealTimers());

it("waits for hub report processing before retrying pending evidence", async () => {
  vi.useFakeTimers();
  let pendingResponse: Response | undefined;
  let calls = 0;
  const fetcher = vi.fn(async () => {
    calls += 1;
    if (calls === 1) {
      pendingResponse = new Response(
        JSON.stringify({
          code: "progressive_cfd_evidence_scope_pending",
          error:
            "Progressive CFD execution ownership is awaiting report processing",
        }),
        { status: 503, headers: { "retry-after": "2" } },
      );
      return pendingResponse;
    }
    return new Response("accepted", { status: 200 });
  });

  const response = fetchProgressiveRemote(
    fetcher,
    "https://hub.invalid/polars",
    {
      method: "POST",
      body: "immutable request",
    },
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(calls).toBe(1);
  expect(pendingResponse?.bodyUsed).toBe(true);
  await vi.advanceTimersByTimeAsync(1_999);
  expect(calls).toBe(1);
  await vi.advanceTimersByTimeAsync(1);
  await expect(response).resolves.toMatchObject({ status: 200 });
  expect(calls).toBe(2);
});

it("keeps permanent 503 responses bounded and leaves the final body available", async () => {
  vi.useFakeTimers();
  const responses: Response[] = [];
  const fetcher = vi.fn(async () => {
    const response = new Response("hub remains unavailable", {
      status: 503,
      headers: { "retry-after": "0" },
    });
    responses.push(response);
    return response;
  });

  const pending = fetchProgressiveRemote(fetcher, "https://hub.invalid/polars");
  await vi.runAllTimersAsync();
  const response = await pending;
  expect(fetcher).toHaveBeenCalledTimes(3);
  expect(responses.slice(0, 2).every((item) => item.bodyUsed)).toBe(true);
  expect(response.bodyUsed).toBe(false);
  await expect(response.text()).resolves.toBe("hub remains unavailable");
});

// Scheduling is intentionally isolated here; physical identity, stopped rows,
// cursor integrity and durable mirrors are covered by the DB intake fixture.
import type { DB } from "@aerodb/db";
import { readProgressiveAssignment } from "../src/progressive-assignment-read";

const hub = "https://hub.invalid/api/sync/v1";
const turn = () => new Promise<void>(resolve => setImmediate(resolve));
function latch() {
  let release!: () => void;
  const promise = new Promise<void>(resolve => { release = resolve; });
  return { promise, release };
}

it("holds the shared permit through JSON drain, then leaves downstream work parallel", async () => {
  const db = {} as DB;
  const body = latch(), processing = latch();
  const starts: string[] = [];
  let reading = false;
  const first = readProgressiveAssignment(db, hub, AbortSignal.timeout(5000), async () => {
    starts.push("first");
    return new Response(new ReadableStream({ start(controller) {
      controller.enqueue(new TextEncoder().encode('{"ok":'));
      body.promise.then(() => {
        controller.enqueue(new TextEncoder().encode('true}'));
        controller.close();
      });
    } }));
  }, response => response.json()).then(async value => {
    reading = true;
    await processing.promise;
    return value;
  });
  const next = readProgressiveAssignment(db, hub, AbortSignal.timeout(5000), async () => {
    starts.push("next");
    return Response.json({ ok: true });
  }, response => response.json());
  await turn();
  expect(starts).toEqual(["first"]);
  body.release();
  await next;
  expect(reading).toBe(true);
  expect(starts).toEqual(["first", "next"]);
  processing.release();
  await expect(first).resolves.toEqual({ ok: true });
});

it.each([false, true])("prioritizes fresh reads with bounded recovery turns regardless of enqueue order (%s)", async reverse => {
  const db = {} as DB, held = latch();
  const starts: string[] = [];
  const signal = AbortSignal.timeout(5000);
  const first = readProgressiveAssignment(db, hub, signal, async () => {
    await held.promise;
    return Response.json({});
  }, response => response.json());
  const enqueue = (name: string, priority: "live" | "background") =>
    readProgressiveAssignment(db, hub, AbortSignal.timeout(5000), async () => {
      starts.push(name);
      return Response.json({});
    }, response => response.json(), priority);
  const fresh = () => Array.from({ length: 10 }, (_, i) => enqueue(`live-${i}`, "live"));
  const recovery = () => Array.from({ length: 3 }, (_, i) => enqueue(`background-${i}`, "background"));
  const pending = reverse ? [...fresh(), ...recovery()] : [...recovery(), ...fresh()];
  held.release();
  await Promise.all([first, ...pending]);
  expect(starts.slice(0, 4)).toEqual(["live-0", "live-1", "live-2", "background-0"]);
  expect(starts.indexOf("background-1")).toBeLessThanOrEqual(8);
  expect(starts.filter(name => name.startsWith("background"))).toEqual([
    "background-0", "background-1", "background-2",
  ]);
});

it("removes a cancelled waiter without fetching it, renewing its deadline or blocking another scope", async () => {
  vi.useFakeTimers();
  const db = {} as DB, held = latch();
  const first = readProgressiveAssignment(db, hub, new AbortController().signal,
    async () => { await held.promise; return Response.json({}); }, response => response.json());
  const expiredFetch = vi.fn();
  const signal = AbortSignal.timeout(20);
  // Use an explicit controller for fake-clock determinism (native timeout
  // signals follow real time on supported Node versions).
  const owner = new AbortController();
  const timer = setTimeout(() => owner.abort(new Error("original deadline")), 20);
  const expired = readProgressiveAssignment(db, hub, owner.signal, expiredFetch, response => response.json());
  const rejection = expect(expired).rejects.toThrow("original deadline");
  const otherDb = readProgressiveAssignment({} as DB, hub, signal,
    async () => Response.json({ independent: true }), response => response.json());
  const otherHub = readProgressiveAssignment(db, "https://other.invalid/api/sync/v1", signal,
    async () => Response.json({ independent: true }), response => response.json());
  await Promise.all([otherDb, otherHub]);
  await vi.advanceTimersByTimeAsync(20);
  await rejection;
  clearTimeout(timer);
  expect(expiredFetch).not.toHaveBeenCalled();
  const liveFetch = vi.fn(async () => Response.json({ following: true }));
  const following = readProgressiveAssignment(db, hub, new AbortController().signal, liveFetch, response => response.json());
  held.release();
  await first;
  await expect(following).resolves.toEqual({ following: true });
  expect(liveFetch).toHaveBeenCalledOnce();
});

it.each(["fetch", "json", "status"])("releases after %s errors and drains unread error bodies", async kind => {
  const db = {} as DB;
  let cancelled = false;
  const response = kind === "status" ? new Response(new ReadableStream({ cancel() { cancelled = true; } }), { status: 409 })
    : new Response("broken JSON");
  await expect(readProgressiveAssignment(db, hub, AbortSignal.timeout(5000), async () => {
    if (kind === "fetch") throw new Error("network error");
    return response;
  }, async reply => {
    if (!reply.ok) throw new Error("refused");
    return reply.json();
  })).rejects.toThrow();
  if (kind === "status") expect(cancelled).toBe(true);
  const again = vi.fn(async () => Response.json({ fresh: true }));
  for (let i = 0; i < 2; i++)
    await expect(readProgressiveAssignment(db, hub, AbortSignal.timeout(5000), again,
      reply => reply.json())).resolves.toEqual({ fresh: true });
  expect(again).toHaveBeenCalledTimes(2);
});

it("keeps the existing Retry-After wait inside the assignment permit while control bypasses it", async () => {
  vi.useFakeTimers();
  const db = {} as DB;
  let calls = 0;
  const fetcher = vi.fn(async () => ++calls === 1
    ? Response.json({ code: "sync_capacity_busy", retryAfterMs: 2000 }, {
      status: 503, headers: { "retry-after": "2" },
    }) : Response.json({ ready: true }));
  const first = readProgressiveAssignment(db, hub, new AbortController().signal,
    () => fetchProgressiveRemote(fetcher, `${hub}/progressive-executions`), reply => reply.json());
  const follower = vi.fn(async () => Response.json({}));
  const next = readProgressiveAssignment(db, hub, new AbortController().signal,
    follower, reply => reply.json());
  await vi.advanceTimersByTimeAsync(1999);
  expect(fetcher).toHaveBeenCalledOnce();
  expect(follower).not.toHaveBeenCalled();
  const control = await fetchProgressiveRemote(async () => Response.json({ kind: "stop" }), `${hub}/progressive-executions/id/control`);
  expect(await control.json()).toEqual({ kind: "stop" });
  await vi.advanceTimersByTimeAsync(1);
  await Promise.all([first, next]);
  expect(fetcher).toHaveBeenCalledTimes(2);
  expect(follower).toHaveBeenCalledOnce();
});


it("releases a cancelled active body before admitting the next read", async () => {
  const db = {} as DB, owner = new AbortController(), entered = latch();
  const first = readProgressiveAssignment(db, hub, owner.signal, async () =>
    new Response(new ReadableStream({ start(controller) {
      controller.enqueue(new TextEncoder().encode('{"unfinished":'));
      owner.signal.addEventListener("abort", () => controller.error(owner.signal.reason), { once: true });
      entered.release();
    } })), reply => reply.json());
  const rejected = expect(first).rejects.toThrow("active cancelled");
  await entered.promise;
  const following = readProgressiveAssignment(db, hub, AbortSignal.timeout(5000),
    async () => Response.json({ following: true }), reply => reply.json());
  owner.abort(new Error("active cancelled"));
  await rejected;
  await expect(following).resolves.toEqual({ following: true });
});

it("keeps real HUB heartbeat, control and report admission moving during a held assignment read", async () => {
  const { assignmentAdmissionFixture } = await import("../../api/test/progressive-assignment-admission-fixture");
  const entered = latch(), held = latch();
  const gate = await assignmentAdmissionFixture(async () => {
    entered.release();
    await held.promise;
    return Response.json({ transport: "only" });
  }, 1);
  let finished = false;
  const pending = readProgressiveAssignment({} as DB, hub, AbortSignal.timeout(5000),
    () => gate.fetcher(`${hub}/progressive-executions/id`), reply => reply.json())
    .finally(() => { finished = true; });
  try {
    await entered.promise;
    const busy = await gate.fetcher(`${hub}/progressive-executions/other`);
    expect(busy.status).toBe(503);
    expect(busy.headers.get("retry-after")).not.toBeNull();
    expect(await busy.json()).toMatchObject({ code: "sync_capacity_busy" });
    const replies = await Promise.all([
      gate.fetcher(`${hub}/progressive-executions/id/control`),
      gate.fetcher(`${hub}/progressive-executions/id/reports`, { method: "POST" }),
      gate.fetcher(`${hub}/solvers/id/heartbeat`, { method: "POST" }),
    ]);
    for (const reply of replies) {
      expect(reply.status).toBe(200);
      await reply.json();
    }
    expect(finished).toBe(false);
    expect(gate.stats()).toMatchObject({ maxActive: 1, refused: 1 });
  } finally {
    held.release();
    await pending;
    await gate.close();
  }
});
