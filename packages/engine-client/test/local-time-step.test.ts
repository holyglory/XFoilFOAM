import { afterEach, describe, expect, it, vi } from "vitest";
import { ENGINE_IDENTITY_MISMATCH_CODE, EngineClient } from "../src/client";
import { OPENCFD_2606_ENGINE, OPENCFD_2606_NUMERICS2_ENGINE } from "../src/engine-identity";
import type { PolarRequest } from "../src/types";

const request: PolarRequest = {
  airfoil: {
    name: "isolated transport fixture",
    points: [
      [1, 0],
      [0, 0],
      [1, 0],
    ],
  },
  aoa: { angles: [0] },
  expected_local_time_step_version: 1,
  solver: {
    flow_solver_family: "rhoCentralFoam",
    force_transient: false,
    local_time_step_smoothing: 0.2,
  },
};

afterEach(() => vi.unstubAllGlobals());

function transport(version: unknown, ack = OPENCFD_2606_NUMERICS2_ENGINE) {
  const fetch = vi.fn(async (url: string, _init?: RequestInit) =>
    Response.json(
      url.endsWith("/health")
        ? {
            status: "ok",
            ...(version === undefined
              ? {}
              : { local_time_step_version: version }),
          }
        : {
            job_id: "isolated-transport",
            state: "pending",
            requested_engine: ack,
          },
    ),
  );
  vi.stubGlobal("fetch", fetch);
  return fetch;
}

describe("explicit local time-step submission", () => {
  it.each([undefined, null, 0, 2, "1", true])(
    "never sends modified numerics to engine capability %s",
    async (version) => {
      const fetch = transport(version);
      await expect(
        new EngineClient("http://isolated.invalid").submitPolar(request),
      ).rejects.toMatchObject({ code: "local_time_step_version_mismatch" });
      expect(fetch).toHaveBeenCalledTimes(1);
      expect(fetch.mock.calls[0][0]).toBe("http://isolated.invalid/health");
    },
  );

  it("preserves explicit numerics and version through the real client", async () => {
    const fetch = transport(1);
    await new EngineClient("http://isolated.invalid").submitPolar(request);
    expect(fetch.mock.calls.map(([url]) => url)).toEqual([
      "http://isolated.invalid/health",
      "http://isolated.invalid/polars",
    ]);
    expect(JSON.parse(String(fetch.mock.calls[1][1]?.body))).toMatchObject({
      ...request,
      expected_engine: OPENCFD_2606_NUMERICS2_ENGINE,
    });
  });

  it("refuses a revision 1 acknowledgement for the revision 2 request", async () => {
    const fetch = transport(1, OPENCFD_2606_ENGINE);
    await expect(
      new EngineClient("http://isolated.invalid").submitPolar(request),
    ).rejects.toMatchObject({ code: ENGINE_IDENTITY_MISMATCH_CODE });
    expect(fetch).toHaveBeenCalledTimes(2);
  });

  it("does not add a network preflight or new fields to old requests", async () => {
    const fetch = transport(undefined);
    const legacy = {
      ...request,
      expected_local_time_step_version: undefined,
      solver: { ...request.solver, local_time_step_smoothing: undefined },
    };
    await new EngineClient("http://isolated.invalid").submitPolar(legacy);
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(fetch.mock.calls[0][0]).toBe("http://isolated.invalid/polars");
    const body = JSON.parse(String(fetch.mock.calls[0][1]?.body));
    expect(body.expected_engine).toEqual(OPENCFD_2606_NUMERICS2_ENGINE);
    expect(body).not.toHaveProperty("expected_local_time_step_version");
    expect(body.solver).not.toHaveProperty("local_time_step_smoothing");
  });

  it.each([true, "0.2", NaN, Infinity, -1, 1.01])(
    "rejects invalid smoothing %s without any request",
    async (smoothing) => {
      const fetch = transport(1);
      await expect(
        new EngineClient("http://isolated.invalid").submitPolar({
          ...request,
          solver: {
            ...request.solver,
            local_time_step_smoothing: smoothing as number,
          },
        }),
      ).rejects.toThrow("Invalid explicit");
      expect(fetch).not.toHaveBeenCalled();
    },
  );
});
