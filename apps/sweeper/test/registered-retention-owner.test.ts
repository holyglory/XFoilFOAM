import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { sealProgressiveRemoteExecution, type DB } from "@aerodb/db";
import { OPENCFD_2606_ENGINE } from "@aerodb/engine-client";
import { CHECKPOINT_RETENTION_CAPABILITY, CHECKPOINT_RETENTION_HEADER } from "@aerodb/db/progressive-checkpoint-authority";
import { ArchiveAdmissionBusy, assertOrdinaryRegisteredCustody, assertRegisteredCheckpointReleased } from "../src/registered-retention-owner";

// The DB barrel also exports a runtime client whose environment module loads
// .env on import. This wire fixture must neither read that file nor open a DB.
vi.mock("../../../packages/db/src/env", () => ({
  databaseUrl: () => { throw Error("Registered-owner wire tests must not open a runtime database"); },
}));

vi.mock("node:timers/promises", async importOriginal => {
  const timers = await importOriginal<typeof import("node:timers/promises")>();
  return { ...timers, setTimeout: vi.fn(timers.setTimeout) };
});
const timers = await vi.importActual<typeof import("node:timers/promises")>("node:timers/promises");
beforeEach(() => {
  vi.mocked(delay).mockImplementation(timers.setTimeout);
});
afterEach(() => {
  vi.mocked(delay).mockReset();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

// The campaign and closed-retention integration suites cover the real database
// lifecycle. This isolated fixture exercises the mixed-version wire contract.
function fixture() {
  const id = randomUUID(), solverId = randomUUID(), promiseId = randomUUID(), unitId = randomUUID(), token = randomUUID();
  const base = "https://hub.example/api/sync/v1";
  const envelope = sealProgressiveRemoteExecution({ solverId, promiseId,
    scope: { executionContract: "progressive-cfd-v1", executionId: id, epochId: randomUUID(), generationId: randomUUID(),
      targetId: "a".repeat(64), recipeId: "b".repeat(64), stage: 2,
      units: [{ unitId, token, alpha: 0, activeBudgetSeconds: 900 }], tokens: [token] },
    request: { execution_id: id, expected_engine: { ...OPENCFD_2606_ENGINE }, expected_execution_pool: "test-pool",
      expected_solver_budget_version: 2, expected_mesh_recovery_version: 1, airfoil: { name: "retention owner fixture" },
      chord_lengths: [1], speeds: [30], aoa: { angles: [0] }, solver: { warm_start: true },
      resources: { case_concurrency: 1, case_solver_budget_seconds: 900 } } });
  const row = { worker_instance: randomUUID(), solver_id: solverId, auth_token: "fixture-token",
    upstream_base_url: base, promise_id: promiseId, source_base_url: base,
    request_payload: { remoteSolver: true, upstreamBaseUrl: base, remoteProgressiveExecution: envelope } };
  const execute = vi.fn(async () => [row]);
  const db = { execute } as unknown as DB;
  const body = { version: 1, executionId: id, solverId, promiseId,
    assignmentSignature: envelope.contentSignature, historicalRaw: false };
  const response = (capability = true, overrides = {}) => Response.json({ ...body, ...overrides }, {
    headers: capability ? { [CHECKPOINT_RETENTION_HEADER]: CHECKPOINT_RETENTION_CAPABILITY } : {},
  });
  const fetcher = vi.fn(async () => response());
  vi.stubGlobal("fetch", fetcher);
  return { id, db, row, execute, body, fetcher, response, base };
}

it("keeps old v1 archive custody readable while refusing saved-case deletion against an older hub", async () => {
  const f = fixture();
  f.fetcher.mockImplementation(async () => f.response(false));
  expect(await assertOrdinaryRegisteredCustody(f.db, f.id, AbortSignal.timeout(1000))).toBe(f.body.assignmentSignature);
  await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(1000))).rejects.toThrow("has not enabled checkpoint checks");
});

it("requires the exact assignment and sends only the registered server credential", async () => {
  const f = fixture();
  expect(await assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(1000))).toBe(f.body.assignmentSignature);
  const [url, init] = f.fetcher.mock.calls[0] as unknown as [string, RequestInit];
  expect(url).toBe(`${f.base}/progressive-executions/${f.id}/historical-raw-archives/retention-owner?checkpoint=v1`);
  expect(new Headers(init.headers).get("x-xfoilfoam-solver-token")).toBe("fixture-token");
  expect(init.redirect).toBe("error");
  expect(init.signal).toBeInstanceOf(AbortSignal);
});

it.each([{}, { legacyAssignment: true }])("defers on a hub checkpoint hold in assignment mode %j", async options => {
  const f = fixture();
  const legacyOwner = { ...f.row, token: f.row.auth_token, base: f.base };
  f.execute.mockResolvedValue([legacyOwner]);
  f.fetcher.mockImplementation(async () => Response.json({ code: "progressive_checkpoint_retained" }, {
    status: 409, headers: { [CHECKPOINT_RETENTION_HEADER]: CHECKPOINT_RETENTION_CAPABILITY },
  }));
  await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(1000), options)).rejects.toThrow("HTTP 409");
});

it.each([
  { executionId: randomUUID() }, { solverId: randomUUID() }, { promiseId: randomUUID() },
  { assignmentSignature: "c".repeat(64) }, { assignmentSignature: "invalid" }, { historicalRaw: "false" },
])("refuses an ambiguous or changed owner %j", async override => {
  const f = fixture();
  f.fetcher.mockImplementation(async () => f.response(true, override));
  await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(1000))).rejects.toThrow("changed or was ambiguous");
});

it("retains historical custody unless its existing explicit path was selected", async () => {
  const f = fixture();
  f.fetcher.mockImplementation(async () => f.response(true, { historicalRaw: true }));
  await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(1000))).rejects.toThrow("Historical raw gateway");
  expect(await assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(1000), { historical: true }))
    .toBe(f.body.assignmentSignature);
});

it("bounds the owner response before decoding", async () => {
  const f = fixture();
  f.fetcher.mockImplementation(async () => new Response(" ".repeat(1025), { headers: {
    "content-type": "application/json", [CHECKPOINT_RETENTION_HEADER]: CHECKPOINT_RETENTION_CAPABILITY,
  } }));
  await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(1000))).rejects.toThrow("byte bound");
});

it("does not contact the hub after the stored assignment or upstream has changed", async () => {
  const f = fixture();
  f.row.request_payload.upstreamBaseUrl = "https://foreign.example/api/sync/v1";
  await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(1000))).rejects.toThrow("matching authenticated upstream");
  expect(f.fetcher).not.toHaveBeenCalled();
});

// Reuse the sealed assignment fixture, but cross the real HTTP boundary. No
// database lifecycle changes are involved in retrying this non-mutating probe.
async function withHub(
  reply: (request: number, f: ReturnType<typeof fixture>) => Response,
  work: (f: ReturnType<typeof fixture> & { requests: { method?: string; url?: string; token?: string }[] }) => Promise<void>,
) {
  const f = fixture();
  vi.unstubAllGlobals();
  const requests: { method?: string; url?: string; token?: string }[] = [];
  const server = createServer(async (req, res) => {
    requests.push({ method: req.method, url: req.url, token: req.headers["x-xfoilfoam-solver-token"] as string | undefined });
    const response = reply(requests.length, f);
    res.writeHead(response.status, Object.fromEntries(response.headers));
    res.end(Buffer.from(await response.arrayBuffer()));
  });
  try {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    if (!address || typeof address === "string") throw Error("Missing local retention-owner server");
    f.base = `http://127.0.0.1:${address.port}/api/sync/v1`;
    f.row.upstream_base_url = f.row.source_base_url = f.row.request_payload.upstreamBaseUrl = f.base;
    const row = { ...f.row, token: f.row.auth_token, base: f.base };
    f.execute.mockResolvedValue([row]);
    await work({ ...f, requests });
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
  }
}

function capacityBusy(seconds = 1) {
  const body = JSON.stringify({ code: "sync_capacity_busy", retryAfterMs: seconds * 1000 });
  return new Response(body, { status: 503, headers: {
    "content-type": "application/json", "content-length": String(Buffer.byteLength(body)), "retry-after": String(seconds),
  } });
}

it("finishes the checkpoint check after capacity contention outlasts the old ten-second window, without downloading again", async () => {
  await withHub((request, f) => request <= 4 ? capacityBusy(2) : f.response(), async f => {
    expect(await assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(20_000))).toBe(f.body.assignmentSignature);
    expect(f.execute).toHaveBeenCalledTimes(1);
    expect(f.requests).toEqual(Array.from({ length: 5 }, () => ({ method: "GET",
      url: `/api/sync/v1/progressive-executions/${f.id}/historical-raw-archives/retention-owner?checkpoint=v1`,
      token: "fixture-token" })));
    expect(vi.mocked(delay).mock.calls.map(call => call[0])).toEqual([2000, 2000, 4000, 2000]);
  });
}, 25_000);

it.each([{}, { legacyAssignment: true }, { historical: true }])("bounds capacity retries for checkpoint assignment mode %j", async options => {
  // Skip elapsed waits only for the attempt-count boundary; fetch and the
  // authenticated retention-owner response contract remain real HTTP.
  vi.mocked(delay).mockResolvedValue(undefined);
  await withHub(() => capacityBusy(), async f => {
    await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(5000), options))
      .rejects.toBeInstanceOf(ArchiveAdmissionBusy);
    expect(f.requests).toHaveLength(12);
    expect(delay).toHaveBeenCalledTimes(11);
    expect(f.execute).toHaveBeenCalledTimes(1);
  });
});

it("keeps ordinary archive custody on its existing retry policy", async () => {
  vi.mocked(delay).mockResolvedValue(undefined);
  await withHub(() => capacityBusy(), async f => {
    await expect(assertOrdinaryRegisteredCustody(f.db, f.id, AbortSignal.timeout(5000))).rejects.toBeInstanceOf(ArchiveAdmissionBusy);
    expect(f.requests).toHaveLength(4);
    expect(delay).toHaveBeenCalledTimes(3);
    expect(f.requests.every(request => !request.url?.includes("?checkpoint="))).toBe(true);
  });
});

it.each([401, 403, 404, 409, 500, 502, 503])("never sleeps or retries a permanent/unrecognized HTTP %i refusal", async status => {
  await withHub(() => Response.json({ code: "not_capacity", error: "refused" }, { status }), async f => {
    await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(5000))).rejects.toThrow(`HTTP ${status}`);
    expect(f.requests).toHaveLength(1);
    expect(delay).not.toHaveBeenCalled();
  });
});

it.each([
  { body: '{"code":"sync_capacity_busy","retryAfterMs":2000}', retry: "1" },
  { body: '{"code":"sync_capacity_busy","retryAfterMs":1000}', retry: "0" },
  { body: '{"code":"sync_capacity_busy","retryAfterMs":61000}', retry: "61" },
  { body: '{"code":"sync_capacity_busy","retryAfterMs":1000}', retry: "" },
  { body: "invalid JSON", retry: "1" },
])("does not retry a malformed capacity response %j", async ({ body, retry }) => {
  await withHub(() => new Response(body, { status: 503, headers: {
    "content-type": "application/json", "content-length": String(Buffer.byteLength(body)), "retry-after": retry,
  } }), async f => {
    await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(5000))).rejects.toThrow("HTTP 503");
    expect(f.requests).toHaveLength(1);
    expect(delay).not.toHaveBeenCalled();
  });
});

it.each([
  { capability: false, override: {}, error: "has not enabled checkpoint checks" },
  { capability: true, override: { assignmentSignature: "c".repeat(64) }, error: "changed or was ambiguous" },
  { capability: true, override: { solverId: randomUUID() }, error: "changed or was ambiguous" },
  { capability: true, override: { historicalRaw: true }, error: "Historical raw gateway" },
])("still requires affirmative exact authority after capacity recovery: %j", async ({ capability, override, error }) => {
  vi.mocked(delay).mockResolvedValue(undefined);
  await withHub((request, f) => request <= 4 ? capacityBusy() : f.response(capability, override), async f => {
    await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(5000))).rejects.toThrow(error);
    expect(f.requests).toHaveLength(5);
    expect(delay).toHaveBeenCalledTimes(4);
  });
});

it("honors cancellation during the checkpoint retry wait", async () => {
  const controller = new AbortController();
  vi.mocked(delay).mockResolvedValueOnce(undefined).mockResolvedValueOnce(undefined).mockResolvedValueOnce(undefined)
    .mockImplementationOnce((ms, value, options) => {
      controller.abort();
      return timers.setTimeout(ms, value, options);
    });
  await withHub(() => capacityBusy(), async f => {
    await expect(assertRegisteredCheckpointReleased(f.db, f.id, controller.signal)).rejects.toMatchObject({ name: "AbortError" });
    expect(f.requests).toHaveLength(4);
    expect(delay).toHaveBeenCalledTimes(4);
  });
});

it("uses one overall deadline even when capacity keeps deferring the checkpoint probe", async () => {
  const timeout = AbortSignal.timeout.bind(AbortSignal);
  const deadline = vi.spyOn(AbortSignal, "timeout").mockImplementation(ms => timeout(ms === 60_000 ? 1000 : ms));
  await withHub(() => capacityBusy(60), async f => {
    await expect(assertRegisteredCheckpointReleased(f.db, f.id, new AbortController().signal))
      .rejects.toMatchObject({ name: "AbortError" });
    expect(deadline).toHaveBeenCalledWith(60_000);
    expect(deadline).toHaveBeenCalledTimes(1);
    expect(f.requests).toHaveLength(1);
    expect(delay).toHaveBeenCalledTimes(1);
  });
});

it("honors a shorter caller deadline during capacity backoff", async () => {
  await withHub(() => capacityBusy(60), async f => {
    await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(1000)))
      .rejects.toMatchObject({ name: "AbortError" });
    expect(f.requests).toHaveLength(1);
    expect(delay).toHaveBeenCalledTimes(1);
  });
});

it("does not retry transport errors or an already aborted check", async () => {
  const f = fixture();
  f.fetcher.mockRejectedValue(new TypeError("network unavailable"));
  await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.timeout(5000))).rejects.toThrow("network unavailable");
  expect(f.fetcher).toHaveBeenCalledTimes(1);
  expect(delay).not.toHaveBeenCalled();
  f.execute.mockClear();
  f.fetcher.mockClear();
  await expect(assertRegisteredCheckpointReleased(f.db, f.id, AbortSignal.abort())).rejects.toMatchObject({ name: "AbortError" });
  expect(f.execute).not.toHaveBeenCalled();
  expect(f.fetcher).not.toHaveBeenCalled();
});
