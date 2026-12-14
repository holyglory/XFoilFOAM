import { randomUUID } from "node:crypto";
import { afterEach, expect, it, vi } from "vitest";
import { sealProgressiveRemoteExecution, type DB } from "@aerodb/db";
import { OPENCFD_2606_ENGINE } from "@aerodb/engine-client";
import { CHECKPOINT_RETENTION_CAPABILITY, CHECKPOINT_RETENTION_HEADER } from "@aerodb/db/progressive-checkpoint-authority";
import { assertOrdinaryRegisteredCustody, assertRegisteredCheckpointReleased } from "../src/registered-retention-owner";

afterEach(() => vi.unstubAllGlobals());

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
