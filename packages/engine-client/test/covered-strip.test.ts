import { afterEach, describe, expect, it, vi } from "vitest";
import {
  COVERED_STRIP_UNSUPPORTED_CODE,
  EngineClient,
  EngineError,
} from "../src/client";
import type { EngineStripJobRequest } from "../src/types";

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

const receipt = {
  job_id: "exact-job",
  covered_strip_version: 1,
  kept_case_state: false,
  bytes_freed: 42,
  files_removed: 1,
  unknown_entries: [],
};
const requests: EngineStripJobRequest[] = [
  {},
  { keep_case_state: false },
  { keep_case_state: true },
];

// Transport-only compatibility checks belong here; the API/retention suites
// exercise archive custody, the execution lock and persistent retry behavior.
describe.each(["stripCoveredJob", "stripJob"] as const)("%s covered-only transport", method => {
  it.each(requests)(
    "uses only the versioned URL and preserves request %j",
    async request => {
      const body = { ...receipt, kept_case_state: request.keep_case_state ?? false };
      const fetcher = vi.fn(async (_url: string, _init?: RequestInit) => Response.json(body));
      const timeout = vi.spyOn(AbortSignal, "timeout");
      vi.stubGlobal("fetch", fetcher);
      const client = new EngineClient("http://engine.invalid/");
      expect(await client[method]("job /#", request, { timeoutMs: 30000 })).toEqual(body);
      expect(fetcher).toHaveBeenCalledOnce();
      const [url, init] = fetcher.mock.calls[0];
      expect(url).toBe("http://engine.invalid/jobs/job%20%2F%23/strip-covered-v1");
      expect(init).toMatchObject({ method: "POST", body: JSON.stringify(request) });
      expect(init?.signal).toBeInstanceOf(AbortSignal);
      expect(timeout).toHaveBeenCalledWith(30000);
    },
  );

  it.each([404, 405, 501])("refuses an older engine answering %i without probing or fallback", async status => {
    const fetcher = vi.fn(async (_url: string, _init?: RequestInit) => new Response(
      JSON.stringify({ detail: `private URL, token and report: ${"x".repeat(10000)}` }),
      { status },
    ));
    vi.stubGlobal("fetch", fetcher);
    const client = new EngineClient("http://engine.invalid");
    await expect(client[method]("exact-job")).rejects.toMatchObject({
      name: "EngineError",
      status,
      code: COVERED_STRIP_UNSUPPORTED_CODE,
      message: "Engine does not support covered-only strip version 1",
    });
    expect(fetcher.mock.calls.map(([url]) => url)).toEqual([
      "http://engine.invalid/jobs/exact-job/strip-covered-v1",
    ]);
  });

  it.each([undefined, null, 0, 2, "1", true])(
    "requires an exact version acknowledgement, received %s",
    async version => {
      const fetcher = vi.fn(async () => Response.json({ ...receipt, covered_strip_version: version }));
      vi.stubGlobal("fetch", fetcher);
      await expect(new EngineClient("http://engine.invalid")[method]("exact-job"))
        .rejects.toMatchObject({ code: COVERED_STRIP_UNSUPPORTED_CODE });
      expect(fetcher).toHaveBeenCalledOnce();
    },
  );

  it("preserves archive refusal as a refusal and never retries the legacy URL", async () => {
    const fetcher = vi.fn(async () => new Response(
      JSON.stringify({ detail: "full strip refused: no exact authenticated archive coverage" }),
      { status: 409 },
    ));
    vi.stubGlobal("fetch", fetcher);
    await expect(new EngineClient("http://engine.invalid")[method]("exact-job"))
      .rejects.toMatchObject({ name: "EngineError", status: 409, code: undefined });
    expect(fetcher).toHaveBeenCalledOnce();
  });

  it("preserves connection failure without probing or an unsafe retry", async () => {
    const error = new Error("connection refused");
    const fetcher = vi.fn(async () => { throw error; });
    vi.stubGlobal("fetch", fetcher);
    await expect(new EngineClient("http://engine.invalid")[method]("exact-job")).rejects.toBe(error);
    expect(fetcher).toHaveBeenCalledOnce();
    expect(error).not.toBeInstanceOf(EngineError);
  });
});
