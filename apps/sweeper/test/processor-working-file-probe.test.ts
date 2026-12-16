import { EventEmitter } from "node:events";
import { createHash } from "node:crypto";
import { PassThrough } from "node:stream";
import { PgDialect } from "drizzle-orm/pg-core";
import type { SQL } from "drizzle-orm";
import type { DB } from "@aerodb/db";
import { afterEach, beforeEach, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({ spawn: vi.fn(), preview: vi.fn() }));
vi.mock("node:child_process", () => ({ spawn: mocks.spawn }));
vi.mock("../src/closed-progressive-retention", () => ({ registerClosedWorkingFileRead: mocks.preview }));
import {
  MAX_PROCESSOR_FRAME_BYTES, NativeProcessorProbe, PROCESSOR_PROBE_URL, PROCESSOR_PROBE_DEADLINE_MS,
  parseProcessorProbeArguments, probeProcessorWorkingFiles, processorProbeContentLength,
  validateProcessorProbePins, type ProcessorProbePins, type ProcessorProbeResult,
} from "../src/processor-working-file-probe";
import type { ClosedProgressiveBackend } from "../src/closed-progressive-retention";

// Closed-retention integration tests exercise the genuine installed preview
// verifier. Native pytest coverage in this directory restores real archives.
// This isolated suite tests the new transport, exact SQL pins and lifecycle.
const pins: ProcessorProbePins = {
  source: {
    instanceId: "00000001-1111-4111-8111-111111111111", solverId: "00000002-1111-4111-8111-111111111111",
    engineJobId: "00000003-1111-4111-8111-111111111111", planSha256: "a".repeat(64),
    readbackSha256: "b".repeat(64), scientificSha256: "c".repeat(64), casePath: "cases/probe_consumer/transient_a0",
  },
  scopeSha256: "d".repeat(64), receiptSha256: "e".repeat(64),
  generation: "18446744073709551614", proofGeneration: "18446744073709551615",
};
const sha = (raw: string) => createHash("sha256").update(raw).digest("hex");
const result = (): ProcessorProbeResult => ({
  version: 1, preview: true, verified: true, requestSha256: sha(JSON.stringify(pins)), sourceSha256: "1".repeat(64),
  scopeSha256: pins.scopeSha256, receiptSha256: pins.receiptSha256, manifestSha256: "2".repeat(64),
  archiveSha256: "3".repeat(64), memberSetSha256: "4".repeat(64), authorizesRegistration: false, authorizesCleanup: false,
});
const opaque = Buffer.from('XFP1-binary\u0000{"mtimeNs":1700000000123456789,"generation":"18446744073709551614"}\u00ff', "utf8");
function binary(body: ConstructorParameters<typeof Response>[0] = opaque, overrides: Record<string, string> = {}, status = 200) {
  return new Response(body, { status, headers: {
    "content-type": "application/octet-stream", "content-length": String(opaque.length), "cache-control": "private,no-store", ...overrides,
  } });
}
const proof = { version: 1, plan: pins.source.planSha256, workerInstance: pins.source.instanceId,
  assignment: "f".repeat(64), filesSha256: "0".repeat(64), files: 4, bytes: 42, sources: [{ generation: pins.generation }] };
function fixture() {
  const execute = vi.fn(async (_query: SQL) => [{ state_sha256: "f".repeat(64) }]);
  const db = { execute } as unknown as DB;
  const files = {} as ClosedProgressiveBackend;
  const fetcher = vi.fn(async (_url: unknown, _init?: RequestInit) => binary());
  const native = { available: vi.fn(() => true), verify: vi.fn(async (_pins: ProcessorProbePins, _response: Response, _signal: AbortSignal) => result()) };
  const run = (signal = new AbortController().signal) => probeProcessorWorkingFiles(db, files, pins, native, signal, fetcher as typeof fetch);
  return { db, execute, files, fetcher, native, run };
}

beforeEach(() => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  vi.stubEnv("ENGINE_CONTROL_PLANE_TOKEN", "probe-fixture-local-control-plane-token-00000000");
  vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET", "");
  vi.stubEnv("AIRFOILFOAM_EVIDENCE_REMOTE_ONLY", "false");
  mocks.preview.mockReset().mockResolvedValue(proof);
  mocks.spawn.mockReset();
});
afterEach(() => { vi.unstubAllEnvs(); vi.useRealTimers(); vi.restoreAllMocks(); });

it("accepts one preview selector while preserving canonical uint64 strings", () => {
  expect(parseProcessorProbeArguments(["--preview", JSON.stringify(pins)])).toEqual(pins);
  expect(validateProcessorProbePins(pins).proofGeneration).toBe("18446744073709551615");
});
it.each([
  [], [JSON.stringify(pins)], ["--apply", JSON.stringify(pins)], ["--preview", JSON.stringify(pins), "extra"],
  ["--preview", JSON.stringify(pins) + "\n"], ["--preview", JSON.stringify(pins).replace('"source":', '"source": ')],
  ["--preview", JSON.stringify(pins).slice(0, -1) + ',"generation":"1"}'],
].map(args => ({ args })))("rejects malformed or unsupported probe arguments %#", ({ args }) => {
  expect(() => parseProcessorProbeArguments(args)).toThrow();
});
it.each([
  { extra: "no" }, { proofGeneration: undefined }, { generation: "0" }, { generation: "01" },
  { generation: "18446744073709551616" }, { proofGeneration: 1 }, { generation: "1e3" }, { scopeSha256: "A".repeat(64) },
])("rejects missing or noncanonical request pins %j", change => {
  expect(() => validateProcessorProbePins({ ...pins, ...change })).toThrow();
});
it.each([
  { instanceId: "hz-solver2" }, { solverId: "AAAAAAAA-1111-4111-8111-111111111111" },
  { engineJobId: null }, { readbackSha256: "b".repeat(63) }, { casePath: "cases/../transient_a0" },
  { casePath: "cases/foil/transient_a00" }, { casePath: "cases/foil/transient_a0/" }, { extra: "no" },
])("rejects source aliases and extra source fields %j", change => {
  expect(() => validateProcessorProbePins({ ...pins, source: { ...pins.source, ...change } })).toThrow();
});

it("allows only exact, uncompressed private binary success", () => {
  expect(processorProbeContentLength(binary())).toBe(BigInt(opaque.length));
  expect(processorProbeContentLength(binary(opaque, { "cache-control": "private, no-store" }))).toBe(BigInt(opaque.length));
});
it.each([
  { "content-type": "application/json" }, { "content-type": "application/octet-stream; charset=utf-8" },
  { "content-encoding": "gzip" }, { "content-encoding": "identity" }, { "transfer-encoding": "chunked" },
  { "cache-control": "public,max-age=60" }, { "cache-control": "private,no-store,immutable" },
  { "content-length": "024" }, { "content-length": "24" }, { "content-length": "0" },
  { "content-length": "" }, { "content-length": String(MAX_PROCESSOR_FRAME_BYTES + 1n) },
] as Record<string, string>[])("rejects a response outside the transport contract %j", headers => {
  expect(() => processorProbeContentLength(binary(opaque, headers))).toThrow();
});
it.each([201, 202, 206, 400, 503])("never treats HTTP %i as a successful probe", status => {
  expect(() => processorProbeContentLength(binary(opaque, {}, status))).toThrow();
});

it("uses preview verification twice and PostgreSQL's exact JSONB text hash before and after the opaque transfer", async () => {
  const f = fixture();
  expect(await f.run()).toEqual(result());
  expect(mocks.preview).toHaveBeenCalledTimes(2);
  for (const call of mocks.preview.mock.calls)
    expect(call).toEqual([f.db, f.files, pins.source.engineJobId, pins.source.planSha256, expect.any(AbortSignal), true]);
  expect(f.execute).toHaveBeenCalledTimes(3);
  const dialect = new PgDialect();
  for (const [query] of f.execute.mock.calls) {
    const compiled = dialect.sqlToQuery(query);
    expect(compiled.sql).toContain("current_setting('transaction_read_only')='on'");
    expect(compiled.sql).toContain("(j.strip_report->'closedWorkingFileRead')::text");
    expect(compiled.sql).toContain("'{closedProgressiveFiles,scientificSha256}'");
    expect(compiled.params).toContain(pins.source.readbackSha256);
    expect(compiled.params).toContain(pins.source.scientificSha256);
    expect(compiled.params).toContain(pins.source.instanceId);
    expect(compiled.params).toContain(pins.source.solverId);
    expect(compiled.sql).not.toMatch(/\b(?:UPDATE|DELETE|INSERT)\b/);
  }
  const [url, init] = f.fetcher.mock.calls[0]!;
  expect(url).toBe(PROCESSOR_PROBE_URL);
  expect(init).toMatchObject({ method: "POST", redirect: "error", body: JSON.stringify(pins) });
  const headers = new Headers(init!.headers);
  expect(headers.get("authorization")).toBe("Bearer probe-fixture-local-control-plane-token-00000000");
  expect(headers.get("accept-encoding")).toBe("identity");
  expect(f.native.verify).toHaveBeenCalledWith(pins, expect.any(Response), expect.any(AbortSignal));
  expect(mocks.preview.mock.invocationCallOrder[0]).toBeLessThan(f.fetcher.mock.invocationCallOrder[0]!);
  expect(f.native.verify.mock.invocationCallOrder[0]).toBeLessThan(mocks.preview.mock.invocationCallOrder[1]!);
});

it.each(["hub", "", "remote-solver-extra"])("does not probe in deployment role %j", async role => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", role);
  const f = fixture();
  await expect(f.run()).rejects.toThrow("remote solver");
  expect(f.execute).not.toHaveBeenCalled();
  expect(f.fetcher).not.toHaveBeenCalled();
});
it("does not contact the source without installed native verification or existing engine auth", async () => {
  const f = fixture();
  f.native.available.mockReturnValue(false);
  await expect(f.run()).rejects.toThrow("unavailable");
  expect(f.fetcher).not.toHaveBeenCalled();
  f.native.available.mockReturnValue(true);
  vi.stubEnv("ENGINE_CONTROL_PLANE_TOKEN", "");
  await expect(f.run()).rejects.toThrow("authorization");
  expect(f.execute).not.toHaveBeenCalled();
});
it("refuses missing DB pins before the genuine preview verifier or transfer", async () => {
  const f = fixture();
  f.execute.mockResolvedValueOnce([]);
  await expect(f.run()).rejects.toThrow("refused");
  expect(mocks.preview).not.toHaveBeenCalled();
  expect(f.fetcher).not.toHaveBeenCalled();
});
it("does not transfer after the installed preview verifier refuses", async () => {
  const f = fixture();
  mocks.preview.mockRejectedValueOnce(Error("private provider fixture detail"));
  await expect(f.run()).rejects.toThrow(/^Processor working-file probe refused or did not complete$/);
  expect(f.fetcher).not.toHaveBeenCalled();
});
it.each(["before", "after"])("refuses changed database authority %s transfer", async when => {
  const f = fixture();
  f.execute.mockResolvedValueOnce([{ state_sha256: "f".repeat(64) }]);
  if (when === "after") f.execute.mockResolvedValueOnce([{ state_sha256: "f".repeat(64) }]);
  f.execute.mockResolvedValueOnce([{ state_sha256: "a".repeat(64) }]);
  await expect(f.run()).rejects.toThrow("refused");
  expect(f.fetcher).toHaveBeenCalledTimes(when === "before" ? 0 : 1);
  expect(mocks.preview).toHaveBeenCalledTimes(when === "before" ? 1 : 2);
});
it("refuses a failed post-transfer preview without returning a successful native proof", async () => {
  const f = fixture();
  mocks.preview.mockResolvedValueOnce(proof).mockRejectedValueOnce(Error("changed inventory"));
  await expect(f.run()).rejects.toThrow("refused");
  expect(f.native.verify).toHaveBeenCalledTimes(1);
  expect(f.execute).toHaveBeenCalledTimes(2);
});
it("rejects concurrent cold probes and releases admission after the one-shot finishes", async () => {
  const f = fixture();
  let release!: () => void;
  mocks.preview.mockImplementationOnce(async () => { await new Promise<void>(done => { release = done; }); return proof; });
  const running = f.run();
  await expect(f.run()).rejects.toThrow("already in flight");
  await vi.waitFor(() => expect(release).toBeTypeOf("function"));
  release();
  await running;
  await expect(f.run()).resolves.toEqual(result());
});
it("aborts a pending source read and sanitizes transport errors", async () => {
  const f = fixture(), controller = new AbortController();
  f.fetcher.mockImplementation(async (_url, init) => await new Promise<Response>((_done, fail) => {
    init!.signal!.addEventListener("abort", () => fail(Error("provider secret must not escape")), { once: true });
  }));
  const pending = f.run(controller.signal);
  await vi.waitFor(() => expect(f.fetcher).toHaveBeenCalledTimes(1));
  controller.abort();
  await expect(pending).rejects.toThrow(/^Processor working-file probe refused or did not complete$/);
  expect(f.native.verify).not.toHaveBeenCalled();
});

function childPeer(options: { hang?: boolean; resistTerm?: boolean; output?: unknown; spawnError?: boolean } = {}) {
  const child = new EventEmitter() as EventEmitter & {
    stdin: PassThrough; stdout: PassThrough; kill: ReturnType<typeof vi.fn>;
  };
  child.stdin = new PassThrough();
  child.stdout = new PassThrough();
  const chunks: Buffer[] = [];
  let closed = false;
  const close = (code: number) => {
    if (closed) return;
    closed = true;
    child.stdin.destroy();
    child.stdout.end();
    child.emit("close", code);
  };
  child.stdin.on("data", chunk => chunks.push(Buffer.from(chunk)));
  child.stdin.on("finish", () => {
    if (options.hang || closed) return;
    setImmediate(() => {
      if (closed) return;
      child.stdout.end(JSON.stringify(options.output ?? { result: result() }));
      close(0);
    });
  });
  child.kill = vi.fn((kind: string) => {
    if (kind === "SIGKILL" || !options.resistTerm) setImmediate(() => close(1));
    return true;
  });
  mocks.spawn.mockImplementation(() => {
    if (options.spawnError) setImmediate(() => { child.emit("error", Error("spawn refused")); close(1); });
    return child;
  });
  return { child, bytes: () => Buffer.concat(chunks), closed: () => closed };
}

it("passes exact frame bytes to the isolated Python command without JS parsing or credentials", async () => {
  const peer = childPeer();
  const native = new NativeProcessorProbe("/data/airfoilfoam");
  expect(await native.verify(pins, binary(), new AbortController().signal)).toEqual(result());
  expect(peer.bytes()).toEqual(opaque);
  const [_python, argv, options] = mocks.spawn.mock.calls[0]!;
  expect(argv).toContain("-IB");
  expect(argv.slice(-2)).toEqual(["--preview", JSON.stringify(pins)]);
  expect(options.env).toEqual({ PATH: process.env.PATH, AIRFOILFOAM_DEPLOYMENT_ROLE: "remote-solver" });
  expect(options.stdio).toEqual(["pipe", "pipe", "ignore"]);
  expect(peer.closed()).toBe(true);
});
it.each([-1, 1])("rejects a stream whose byte count differs from Content-Length by %i", async difference => {
  const peer = childPeer();
  await expect(new NativeProcessorProbe("/data/airfoilfoam").verify(pins,
    binary(opaque, { "content-length": String(opaque.length + difference) }), new AbortController().signal)).rejects.toThrow("did not verify");
  expect(peer.closed()).toBe(true);
});
it.each([
  { result: { ...result(), authorizesCleanup: true } }, { result: { ...result(), authorizesRegistration: true } },
  { result: { ...result(), requestSha256: "0".repeat(64) } }, { result: { ...result(), scopeSha256: "0".repeat(64) } },
  { result: { ...result(), bucket: "private-provider" } }, { refused: "private-provider" },
])("rejects native metadata that grants authority, changes pins or exposes provider fields", async output => {
  const peer = childPeer({ output });
  await expect(new NativeProcessorProbe("/data/airfoilfoam").verify(pins, binary(), new AbortController().signal)).rejects.toThrow(/metadata|refused/);
  expect(peer.closed()).toBe(true);
});
it("bounds native stdout and reaps a refusing process", async () => {
  const peer = childPeer({ output: { result: "x".repeat(4097) } });
  await expect(new NativeProcessorProbe("/data/airfoilfoam").verify(pins, binary(), new AbortController().signal)).rejects.toThrow("did not verify");
  expect(peer.closed()).toBe(true);
});
it("cancels the upstream body and reaps the child on caller disconnect", async () => {
  const peer = childPeer({ hang: true }), controller = new AbortController(), cancel = vi.fn();
  const body = new ReadableStream<Uint8Array>({ start(c) { c.enqueue(opaque.subarray(0, 3)); }, cancel });
  const pending = new NativeProcessorProbe("/data/airfoilfoam").verify(pins, binary(body), controller.signal);
  controller.abort();
  await expect(pending).rejects.toThrow();
  expect(cancel).toHaveBeenCalledTimes(1);
  expect(peer.child.kill).toHaveBeenCalledWith("SIGTERM");
  expect(peer.closed()).toBe(true);
});
it("escalates cancellation to SIGKILL and waits for close if the peer ignores SIGTERM", async () => {
  vi.useFakeTimers();
  const peer = childPeer({ hang: true, resistTerm: true }), controller = new AbortController(), cancel = vi.fn();
  const body = new ReadableStream<Uint8Array>({ start(c) { c.enqueue(opaque.subarray(0, 3)); }, cancel });
  const pending = new NativeProcessorProbe("/data/airfoilfoam").verify(pins, binary(body), controller.signal);
  const rejected = expect(pending).rejects.toThrow();
  controller.abort();
  await vi.advanceTimersByTimeAsync(1001);
  await rejected;
  expect(cancel).toHaveBeenCalledTimes(1);
  expect(peer.child.kill).toHaveBeenCalledWith("SIGTERM");
  expect(peer.child.kill).toHaveBeenCalledWith("SIGKILL");
  expect(peer.closed()).toBe(true);
});
it("reaps a failed spawn without retaining the source stream", async () => {
  const peer = childPeer({ spawnError: true, hang: true });
  await expect(new NativeProcessorProbe("/data/airfoilfoam").verify(pins, binary(), new AbortController().signal)).rejects.toThrow("did not verify");
  expect(peer.closed()).toBe(true);
});


it("imposes the fixed transfer deadline and aborts the authenticated request when it expires", async () => {
  const expiry = new AbortController();
  const timeout = vi.spyOn(AbortSignal, "timeout").mockReturnValue(expiry.signal);
  const f = fixture();
  f.fetcher.mockImplementation(async (_url, init) => await new Promise<Response>((_done, fail) => {
    init!.signal!.addEventListener("abort", () => fail(Error("deadline")), { once: true });
  }));
  const pending = f.run();
  await vi.waitFor(() => expect(f.fetcher).toHaveBeenCalledTimes(1));
  expect(timeout).toHaveBeenCalledWith(PROCESSOR_PROBE_DEADLINE_MS);
  expiry.abort();
  await expect(pending).rejects.toThrow("refused");
  expect(f.fetcher.mock.calls[0]![1]!.signal!.aborted).toBe(true);
});

it("cancels the source if a peer claims success before consuming the complete frame", async () => {
  const peer = childPeer({ hang: true }), cancel = vi.fn();
  const body = new ReadableStream<Uint8Array>({ start(c) { c.enqueue(opaque.subarray(0, 3)); }, cancel });
  const pending = new NativeProcessorProbe("/data/airfoilfoam").verify(pins, binary(body), new AbortController().signal);
  peer.child.stdout.end(JSON.stringify({ result: result() }));
  peer.child.emit("close", 0);
  await expect(pending).rejects.toThrow("did not verify");
  expect(cancel).toHaveBeenCalledTimes(1);
});

it("refuses an already-consumed response without spawning a native process", async () => {
  const response = binary();
  const reader = response.body!.getReader();
  try {
    await expect(new NativeProcessorProbe("/data/airfoilfoam").verify(pins, response, new AbortController().signal))
      .rejects.toThrow("already being consumed");
    expect(mocks.spawn).not.toHaveBeenCalled();
  } finally { await reader.cancel(); reader.releaseLock(); }
});
