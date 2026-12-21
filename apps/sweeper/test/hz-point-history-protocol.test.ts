import { PassThrough } from "node:stream";
import { mkdtemp, rm, writeFile, access } from "node:fs/promises";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { HistorySshEndpoint, historyRpcFailureFields } from "../src/hz-point-history-relay";
import { hzAttemptRpcFailure } from "../src/hz-attempt-transfer-fence";
import {
  HistoryMessages,
  boundedPacked,
  HistoryOperationError,
} from "@aerodb/core/point-history-protocol";
import {
  PointHistoryHubStorage,
  runHistoryHubSession,
} from "../src/hz-point-history-hub";
import {
  pointHistoryCrc32c,
  type PointHistorySource,
} from "@aerodb/core/point-history-working-copy";

it("reads fragmented and combined messages without closing stdin after the first header", async () => {
  const input = new PassThrough(),
    output = new PassThrough(),
    channel = new HistoryMessages(input, output);
  input.write(Buffer.from('{"payload":"λ'));
  input.write(Buffer.from('🌬️"}\n{"id":2}\n'));
  expect(await channel.read()).toEqual({ payload: "λ🌬️" });
  expect(await channel.read()).toEqual({ id: 2 });
  input.end();
  await expect(channel.read()).rejects.toMatchObject({ category: "transport" });
  expect(() => boundedPacked("not base64")).toThrow();
});

/** Replace ssh completely with a local real Node child. No host/container,
 * network service, remote endpoint or credential is accessed by these tests. */
async function localHistoryChild(program: string, runtime: "node" | "tsx" = "node") {
  const root = await mkdtemp(join(tmpdir(), "history-child-"));
  const quote = (value: string) => "'" + value.replaceAll("'", "'\\''") + "'";
  // Only peers importing the real TypeScript wire need the loader.
  const loader = runtime === "tsx" ? " --import tsx" : "";
  await writeFile(join(root, "peer.mjs"), program);
  await writeFile(join(root, "ssh"), "#!/bin/sh\nexec " + quote(process.execPath)
    + loader + " " + quote(join(root, "peer.mjs")) + "\n", { mode: 0o700 });
  vi.stubEnv("PATH", root + ":" + process.env.PATH);
  return { root, async close() { vi.unstubAllEnvs(); await rm(root, { recursive: true, force: true }); } };
}

it("classifies a real peer's normal idle expiry without claiming a safe retry witness", async () => {
  const wire = new URL("../src/hz-attempt-wire.ts", import.meta.url).href;
  const fixture = await localHistoryChild(`
    import { writeFile } from 'node:fs/promises';
    const { attemptRpc } = await import(${JSON.stringify(wire)});
    await attemptRpc(async () => ({ready:true}), 'worker');
    await writeFile(new URL('./expired', import.meta.url), 'closed');
  `, "tsx");
  const endpoint = new HistorySshEndpoint("fixture-worker", "fixture-sweeper", "/app/fixture.ts", false, "worker");
  try {
    expect(await endpoint.ask({ operation: "bound", attemptReadSession: "worker" })).toEqual({ ready: true });
    // Let the actual unmodified attemptRpc exhaust its real 30-second idle
    // budget. The ordinary session wrapper rotates earlier; this directly
    // exercises the lost-peer boundary it can encounter after a stall.
    await vi.waitFor(() => access(join(fixture.root, "expired")), { timeout: 45_000, interval: 100 });
    const error = await endpoint.ask({ operation: "prepare", attemptReadSession: "worker" }).catch(error => error);
    expect(error).toBeInstanceOf(HistoryOperationError);
    expect(error).toMatchObject({ operation: "attempt_read_session_closed", category: "transport", retryable: false,
      rpc: { role: "worker", operation: "prepare", exitCode: 0, signal: null, reused: true,
        completedMessages: 1, readSessionAcknowledged: true } });
    expect(error.rpc.idleMs).toBeGreaterThanOrEqual(30_000);
    expect(error.rpc.sessionAgeMs).toBeGreaterThanOrEqual(30_000);
  } finally { await endpoint.close(); await fixture.close(); }
}, 60_000);

it.each([
  ["clean-unproven", "process.exit(0)", "attempt_read_session_closed", "transport"],
  ["crash", "throw Error('SECRET-auth-path-and-job')", "remote_helper", "input"],
  ["abort", "process.exit(134)", "remote_helper", "input"],
  ["auth", "process.stderr.write('Permission denied SECRET-auth-path-and-job');process.exit(255)", "ssh", "denied"],
  ["malformed", "process.stdout.write('SECRET-auth-path-and-job\\n');process.exit(0)", "message", "input"],
  ["wrong-shape", "process.stdout.write('null\\n');process.exit(0)", "response", "integrity"],
  ["wrong-id", "process.stdout.write(JSON.stringify({id:'SECRET-auth-path-and-job',result:{}})+'\\n');process.exit(0)", "response", "integrity"],
  ["remote-denial", "process.stdout.write(JSON.stringify({id:r.id,error:{operation:'attempt_prepare',category:'denied',retryable:false}})+'\\n');process.exit(0)", "attempt_prepare", "denied"],
  ["unknown-operation", "process.stdout.write(JSON.stringify({id:r.id,error:{operation:'SECRET-auth-path-and-job',category:'denied',retryable:false}})+'\\n');process.exit(0)", "remote_response", "denied"],
] as const)("keeps %s failures bounded and never reopens an ambiguous read", async (_name, failure, operation, category) => {
  const fixture = await localHistoryChild(`
    import { createInterface } from 'node:readline';
    let count=0;
    for await(const line of createInterface({input:process.stdin})) {
      const r=JSON.parse(line);
      if(++count===1) process.stdout.write(JSON.stringify({id:r.id,result:{ready:true},attemptReadSession:r.attemptReadSession})+'\\n');
      else { ${failure} }
    }
  `);
  const { AttemptReadSession } = await import("../src/hz-attempt-read-session");
  let opened = 0;
  const session = new AttemptReadSession("worker", () => {
    opened++;
    return new HistorySshEndpoint("fixture-worker", "fixture-sweeper", "/app/fixture.ts", false, "worker");
  });
  try {
    expect(await session.ask({ operation: "bound" })).toEqual({ ready: true });
    const error = await session.ask({ operation: "prepare", attemptId: "SECRET-auth-path-and-job" }).catch(error => error);
    expect(error).toMatchObject({ operation, category, retryable: false,
      rpc: { role: "worker", operation: "prepare", reused: true, completedMessages: 1, readSessionAcknowledged: true } });
    expect(opened).toBe(1);
    const diagnostic = historyRpcFailureFields(error);
    expect(JSON.stringify(diagnostic)).not.toContain("SECRET");
    expect(JSON.stringify(diagnostic)).not.toContain("fixture");
    expect(Buffer.byteLength(JSON.stringify(diagnostic))).toBeLessThan(1024);
    expect(Object.keys(error.rpc).sort()).toEqual(["version", "role", "operation", "stage", "exitCode", "signal",
      "spawnFailed", "reused", "readSessionAcknowledged", "completedMessages", "sessionAgeMs", "idleMs", "elapsedMs"].sort());
  } finally { await session.close(); await fixture.close(); }
});

it("keeps affirmative framed transport failures separate from clean child exit", async () => {
  const fixture = await localHistoryChild(`
    import { createInterface } from 'node:readline';
    for await(const line of createInterface({input:process.stdin})) {
      const r=JSON.parse(line);
      process.stdout.write(JSON.stringify({id:r.id,error:{operation:'hub_history_read_transport',category:'transport',retryable:true}})+'\\n');
      process.exitCode=0;process.stdin.destroy();break;
    }
  `);
  const endpoint = new HistorySshEndpoint("fixture-hub", "fixture-sweeper", "/app/fixture.ts", false, "hub");
  try {
    const error = await endpoint.ask({ operation: "read" }).catch(error => error);
    expect(error).toMatchObject({ operation: "hub_history_read_transport", category: "transport", retryable: true,
      rpc: { role: "hub", operation: "read", stage: "response", reused: false } });
  } finally { await endpoint.close(); await fixture.close(); }
});

it("retains an actual child termination signal without reopening its read session", async () => {
  const fixture = await localHistoryChild(`
    import { createInterface } from 'node:readline';
    let count=0;
    for await(const line of createInterface({input:process.stdin})) {
      const r=JSON.parse(line);
      if(++count===1) process.stdout.write(JSON.stringify({id:r.id,result:{ready:true},attemptReadSession:r.attemptReadSession})+'\\n');
      else process.kill(process.pid,'SIGTERM');
    }
  `);
  const { AttemptReadSession } = await import("../src/hz-attempt-read-session");
  let opened=0;
  const session = new AttemptReadSession("api", () => {
    opened++;
    return new HistorySshEndpoint("fixture-api", "fixture-api", "/app/fixture.ts", false, "api");
  });
  try {
    await session.ask({ operation: "api" });
    const error = await session.ask({ operation: "api" }).catch(error => error);
    expect(error.rpc).toMatchObject({ role: "api", operation: "api", stage: "read", exitCode: null,
      signal: "SIGTERM", reused: true, completedMessages: 1 });
    expect(opened).toBe(1);
  } finally { await session.close(); await fixture.close(); }
});

// A clean EOF requires a new process per scenario. Give each peer its own
// normal test deadline and check the session state that produced the refusal.
it.each([
  ["a fresh channel", false, true, false],
  ["a missing acknowledgement", true, false, false],
  ["a write", true, true, true],
] as const)("does not infer read expiry from %s", async (_name, first, ack, write) => {
  const fixture = await localHistoryChild(`
    import { createInterface } from 'node:readline';
    let count=0;
    for await(const line of createInterface({input:process.stdin})) {
      const r=JSON.parse(line);
      if(r.first && ++count===1) process.stdout.write(JSON.stringify({id:r.id,result:{ready:true},
        ...(r.ack?{attemptReadSession:r.attemptReadSession}:{})})+'\\n');
      else process.exit(0);
    }
  `);
  const endpoint = new HistorySshEndpoint("fixture-worker", "fixture-sweeper", "/app/fixture.ts", write, "worker");
  try {
    if (first) {
      expect(await endpoint.ask({ operation: "bound", first, ack, attemptReadSession: "worker" })).toEqual({ ready: true });
      expect(endpoint.continuesAttemptReadSession).toBe(ack);
    }
    const operation = write ? "commit" : "prepare";
    const error = await endpoint.ask({ operation, attemptReadSession: "worker" }).catch(error => error);
    expect(error).toMatchObject({ operation: "remote_helper", category: "input", retryable: false,
      rpc: { operation, stage: "read", exitCode: 0, signal: null, reused: first,
        completedMessages: first ? 1 : 0, readSessionAcknowledged: first && ack } });
  } finally { await endpoint.close(); await fixture.close(); }
});

it("prints only bounded RPC diagnostics from the actual watch CLI when a real child crashes", async () => {
  const fixture = await localHistoryChild(`
    import { createInterface } from 'node:readline';
    for await(const line of createInterface({input:process.stdin})) {
      const r=JSON.parse(line);
      if(r.operation!=='bound') throw Error('SECRET-auth-path-and-job');
      process.stdout.write(JSON.stringify({id:r.id,attemptReadSession:r.attemptReadSession,result:{
        instance:'72000000-2222-4222-8222-222222222222',solver:'73000000-2222-4222-8222-222222222222',
        high:'74000000-2222-4222-8222-222222222222',settled_receipt_contract:true,transfer_fence_protocol:1}})+'\\n');
    }
  `);
  try {
    const account = join(fixture.root, "account");
    await writeFile(account, "fixture@fixture-project.iam.gserviceaccount.com\n", { mode: 0o600 });
    const result = await promisify(execFile)(process.execPath, ["--import", "tsx",
      new URL("../src/hz-attempt-storage-cli.ts", import.meta.url).pathname,
      "watch", "--apply", "--include-settled-receipts", "--directory", join(fixture.root, "checkpoint"),
      "--bucket", "fixture-bucket", "--hub-account-file", account, "--limit", "32"], { timeout: 30_000, maxBuffer: 65536 })
      .then(() => null, error => error);
    expect(result.code).toBe(1);
    expect(result.stdout).toBe("");
    const failure = JSON.parse(result.stderr.trim());
    expect(failure).toMatchObject({ operation: "remote_helper", category: "input", retryable: false,
      rpc: { role: "worker", operation: "pending", exitCode: 1, reused: true, completedMessages: 1 } });
    for (const denied of ["SECRET", "fixture", fixture.root, "72000000", "73000000", "74000000", "account", "stack"])
      expect(result.stderr).not.toContain(denied);
    expect(Buffer.byteLength(result.stderr)).toBeLessThan(1024);
  } finally { await fixture.close(); }
}, 40_000);

it.each([
  ["ingest", "attempt_confirm_ingest_active", "database_busy", true, "owner_proof", null],
  ["delivery", "attempt_confirm_delivery_active", "database_busy", true, "owner_proof", null],
  ["legacy", "response", "integrity", false, "owner_proof", null],
  ["wrong-phase", "response", "integrity", false, "scope_changed", null],
  ["lock", "attempt_confirm_lock_timeout", "database_busy", true, "lock", "55P03"],
  ["timeout", "attempt_confirm", "integrity", false, "decisions", "57014"],
  ["private", "attempt_confirm", "integrity", false, "request", null],
] as const)("bounds %s confirmation evidence across a real worker RPC", async (kind, operation, category, retryable, phase, sqlstate) => {
  const wire = new URL("../src/hz-attempt-wire.ts", import.meta.url).href;
  const protocol = new URL("../../../packages/core/src/point-history-protocol.ts", import.meta.url).href;
  const fixture = await localHistoryChild(`
    const { attemptRpc } = await import(${JSON.stringify(wire)});
    const { HistoryOperationError } = await import(${JSON.stringify(protocol)});
    await attemptRpc(async (r,trace) => {
      trace.phase=r.kind==="private" ? "SECRET" : ${JSON.stringify(phase)};
      if (r.kind==="lock" || r.kind==="timeout" || r.kind==="private")
        throw new Error("SECRET", {cause:{code:${JSON.stringify(sqlstate ?? "SECRET")}}});
      throw new HistoryOperationError(r.kind==="delivery" ? "attempt_confirm_delivery_active" :
        "attempt_confirm_ingest_active","database_busy",true);
    }, "worker");
  `, "tsx");
  const endpoint = new HistorySshEndpoint("fixture-worker","fixture-sweeper","/app/fixture.ts",true,"worker");
  try {
    const error = await endpoint.ask({operation:"confirm",kind,attemptId:"SECRET",
      ...(kind === "legacy" ? {} : {confirmOwnerProtocol:1})}).catch(e => e);
    expect(error).toMatchObject({operation,category,retryable,rpc:{operation:"confirm",confirm:{phase,sqlstate}}});
    expect(JSON.stringify(error)).not.toContain("SECRET");
  } finally { await endpoint.close(); await fixture.close(); }
});

it.each([
  {
    name: "SQL lock timeout",
    wire: hzAttemptRpcFailure("attempt_replay", {cause:{code:"55P03"}}),
    expected: {operation:"attempt_replay_lock_timeout",category:"database_busy",retryable:true},
  },
  {
    name: "typed ingest owner",
    wire: hzAttemptRpcFailure("attempt_replay", new HistoryOperationError("attempt_replay_ingest_active", "database_busy", true)),
    expected: {operation:"attempt_replay_ingest_active",category:"database_busy",retryable:true},
  },
  {
    name: "untyped ingest message",
    wire: hzAttemptRpcFailure("attempt_replay", new Error("attempt_replay_ingest_active")),
    expected: {operation:"attempt_replay",category:"integrity",retryable:false},
  },
  {
    name: "integrity refusal",
    wire: hzAttemptRpcFailure("attempt_replay", new HistoryOperationError("attempt_replay", "integrity")),
    expected: {operation:"attempt_replay",category:"integrity",retryable:false},
  },
  {
    name: "ingest operation with integrity category",
    wire: {operation:"attempt_replay_ingest_active",category:"integrity",retryable:false},
    expected: {operation:"attempt_replay_ingest_active",category:"integrity",retryable:false},
  },
])("preserves replay retry classification over the history wire for $name", async ({wire, expected}) => {
  const fixture = await localHistoryChild(`
    import { createInterface } from 'node:readline';
    createInterface({input:process.stdin}).once('line', line => {
      process.stdout.write(JSON.stringify({id:JSON.parse(line).id,error:${JSON.stringify(wire)}})+'\\n');
      process.stdin.destroy();
    });
  `);
  const endpoint = new HistorySshEndpoint("fixture-worker", "fixture-sweeper", "/app/fixture.ts");
  try {
    const error = await endpoint.ask({operation:"replay"}).then(() => null, (error: unknown) => error);
    expect(error).toBeInstanceOf(HistoryOperationError);
    expect(error).toMatchObject({ ...expected, rpc: { operation:"replay", stage:"response", reused:false } });
  } finally { await endpoint.close(); await fixture.close(); }
});

it("acknowledges the real hub handshake before any upload, keeps exact generations and refuses wrong account/corruption", async () => {
  const account = "canonical@fixture-project.iam.gserviceaccount.com",
    objects = new Map<
      string,
      { bytes: Buffer; generation: string; crc32c: string; metadata: any }
    >();
  let interruptMedia: (() => Promise<never>) | undefined;
  let wrongAccount = false,
    corrupt = false,
    puts = 0;
  const requests: URL[] = [];
  const request = (async (
    input: string | URL | Request,
    init: RequestInit = {},
  ) => {
    const url = new URL(String(input));
    requests.push(url);
    expect(init.redirect).toBe("error");
    if (url.pathname.endsWith("/email"))
      return new Response(wrongAccount ? "other" : account, {
        headers: { "Metadata-Flavor": "Google" },
      });
    if (url.pathname.endsWith("/token"))
      return new Response(
        JSON.stringify({
          access_token: "never-log-token",
          token_type: "Bearer",
        }),
        { headers: { "Metadata-Flavor": "Google" } },
      );
    if (url.searchParams.get("uploadType") === "multipart") {
      expect(url.searchParams.get("ifGenerationMatch")).toBe("0");
      const bytes = Buffer.from(init.body as unknown as Buffer),
        boundary = (init.headers as Record<string, string>)[
          "Content-Type"
        ].split("boundary=")[1];
      const jsonStart = bytes.indexOf("\r\n\r\n") + 4,
        jsonEnd = bytes.indexOf(`\r\n--${boundary}`, jsonStart),
        metadata = JSON.parse(bytes.subarray(jsonStart, jsonEnd).toString());
      const start = bytes.indexOf("\r\n\r\n", jsonEnd + 4) + 4,
        end = bytes.indexOf(`\r\n--${boundary}--`, start),
        packed = bytes.subarray(start, end);
      if (objects.has(metadata.name)) return new Response("", { status: 412 });
      puts++;
      objects.set(metadata.name, {
        bytes: Buffer.from(packed),
        generation: "18446744073709551615",
        crc32c: pointHistoryCrc32c(packed),
        metadata,
      });
      return new Response("{}");
    }
    const key = decodeURIComponent(url.pathname.split("/o/")[1]),
      object = objects.get(key);
    if (!object) return new Response("missing", { status: 404 });
    if (url.searchParams.has("generation"))
      expect(url.searchParams.get("generation")).toBe(object.generation);
    if (url.searchParams.get("alt") === "media") {
      if (interruptMedia) {
        const fail = interruptMedia;
        interruptMedia = undefined;
        await fail();
      }
      return new Response(
        new Uint8Array(corrupt ? Buffer.from("bad") : object.bytes),
      );
    }
    return new Response(
      JSON.stringify({
        ...object.metadata,
        generation: object.generation,
        size: String(object.bytes.length),
        crc32c: object.crc32c,
      }),
    );
  }) as typeof fetch;
  const store = new PointHistoryHubStorage("fixture-bucket", account, request),
    toHub = new PassThrough(),
    fromHub = new PassThrough();
  const client = new HistoryMessages(fromHub, toHub),
    server = new HistoryMessages(toHub, fromHub);
  const session = runHistoryHubSession(
    server,
    "fixture-bucket",
    (_bucket, _account) => store,
  );
  await client.send({ id: "hello", bucket: "fixture-bucket", account });
  expect(await client.read()).toMatchObject({
    id: "hello",
    result: { ready: true },
  });
  const source: PointHistorySource = {
    sourceKind: "force_history",
    sourceId: "11111111-1111-4111-8111-111111111111",
    resultId: "22222222-2222-4222-8222-222222222222",
    resultAttemptId: null,
    payloadText:
      '{"t":[0,0.100000000000000000001],"cl":[0.4,0.41],"cd":[0.02,0.021],"cm":null}',
  };
  const first = await store.put("fixture-hz", source),
    second = await store.put("fixture-hz", source);
  await client.send({
    id: "wire-put",
    operation: "put",
    instance: "fixture-hz",
    source,
  });
  const putResponse = await client.read();
  expect(putResponse.id).toBe("wire-put");
  expect(boundedPacked(putResponse.result.packed).equals(first.packed)).toBe(
    true,
  );
  await client.send({
    id: "wire-read",
    operation: "read",
    identity: putResponse.result.identity,
  });
  const readResponse = await client.read();
  expect(boundedPacked(readResponse.result.packed).equals(first.packed)).toBe(
    true,
  );
  expect(puts).toBe(1);
  expect(second.identity.generation).toBe(first.identity.generation);
  expect((await store.read(first.identity)).equals(first.packed)).toBe(true);
  for (const fail of [
    async () => {
      const deadline = AbortSignal.timeout(2);
      await new Promise<void>((done) =>
        deadline.addEventListener("abort", () => done(), { once: true }),
      );
      throw deadline.reason;
    },
    async () => {
      throw new TypeError("private URL and secret", {
        cause: Object.assign(new Error("sensitive transport detail"), {
          code: "ECONNRESET",
        }),
      });
    },
  ]) {
    interruptMedia = fail;
    await client.send({
      id: "lost-after-upload",
      operation: "put",
      instance: "fixture-hz",
      source,
    });
    const lost = await client.read();
    expect(lost.error).toEqual({
      operation: "hub_history_put_transport",
      category: "transport",
      retryable: true,
    });
    await client.send({
      id: "retry-exact",
      operation: "read",
      identity: putResponse.result.identity,
    });
    const recovered = await client.read();
    expect(boundedPacked(recovered.result.packed)).toEqual(first.packed);
    expect(objects.size).toBe(1);
    expect(puts).toBe(1);
  }
  corrupt = true;
  await expect(store.read(first.identity)).rejects.toThrow();
  await client.send({
    id: "corrupt",
    operation: "read",
    identity: putResponse.result.identity,
  });
  expect((await client.read()).error).toEqual({
    operation: "hub_history",
    category: "integrity",
    retryable: false,
  });
  corrupt = false;
  wrongAccount = true;
  await expect(store.read(first.identity)).rejects.toThrow(/identity/);
  expect(
    requests.some(
      (url) => url.searchParams.get("generation") === "18446744073709551615",
    ),
  ).toBe(true);
  await client.send({ operation: "close" });
  await session;
});

it("keeps reads serial, rotates a full channel, and falls back to one-shot old peers", async () => {
  const { AttemptReadSession, MAX_ATTEMPT_READ_MESSAGES } = await import("../src/hz-attempt-read-session");
  for (const supports of [true, false]) {
    let opens = 0, closes = 0, active = 0;
    const seen: unknown[] = [];
    const session = new AttemptReadSession("worker", () => {
      opens++;
      return {
        continuesAttemptReadSession: supports,
        async ask(request) {
          expect(++active).toBe(1);
          seen.push(request.attemptReadSession);
          await Promise.resolve();
          active--;
          return request.index;
        },
        async close() { closes++; },
      };
    });
    const total = MAX_ATTEMPT_READ_MESSAGES + 1;
    const values = Array.from({ length: total }, (_, index) => index);
    expect(await Promise.all(values.map(index => session.ask({operation:"one",index})))).toEqual(values);
    expect(() => session.ask({operation:"commit"})).toThrow(/read operation/);
    await session.close();
    expect(opens).toBe(supports ? 2 : total);
    expect(closes).toBe(opens);
    expect(seen.filter(value => value === "worker")).toHaveLength(supports ? total : 1);
  }
});
