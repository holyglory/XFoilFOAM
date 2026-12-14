import { once } from "node:events";
import { mkdirSync, rmSync, writeFileSync, type ReadStream } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { afterAll, afterEach, expect, it, vi } from "vitest";

const mediaDir = join(
  tmpdir(),
  `remote-evidence-upload-${process.pid}-${Date.now()}`,
);
mkdirSync(mediaDir, { recursive: true });
process.env.MEDIA_DIR = mediaDir;

const { uploadBrokeredEvidenceFile } = await import("../src/remote-solver");
const expectedCapability = {
  bucket: "evidence-bucket",
  objectKey: "solver-evidence/v1/sha256/aa/abc.tar.zst",
};
const validCapability =
  "https://storage.googleapis.com/upload/storage/v1/b/evidence-bucket/o?uploadType=resumable&upload_id=opaque&ifGenerationMatch=0";

afterEach(() => vi.unstubAllGlobals());
afterAll(() => rmSync(mediaDir, { recursive: true, force: true }));

it("uploads exact tar.zst bytes through an opaque capability without credentials", async () => {
  const bytes = Buffer.from("exact-compressed-evidence");
  writeFileSync(join(mediaDir, "bundle.tar.zst"), bytes);
  const seen: Array<{ url: string; headers: Headers; body: Buffer }> = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init: RequestInit) => {
      const chunks: Buffer[] = [];
      for await (const chunk of init.body as unknown as AsyncIterable<Buffer>)
        chunks.push(Buffer.from(chunk));
      seen.push({
        url,
        headers: new Headers(init.headers),
        body: Buffer.concat(chunks),
      });
      expect(init.redirect).toBe("manual");
      return new Response(
        JSON.stringify({ generation: "9007199254740993123" }),
        {
          status: 200,
          headers: { "content-type": "application/json" },
        },
      );
    }),
  );

  const generation = await uploadBrokeredEvidenceFile(
    validCapability,
    expectedCapability,
    "bundle.tar.zst",
    bytes.length,
    async () => undefined,
  );

  expect(generation).toBe("9007199254740993123");
  expect(seen).toHaveLength(1);
  expect(seen[0]!.url).toBe(validCapability);
  expect(seen[0]!.headers.get("authorization")).toBeNull();
  expect(seen[0]!.headers.get("content-range")).toBe(
    `bytes 0-${bytes.length - 1}/${bytes.length}`,
  );
  expect(seen[0]!.headers.get("content-length")).toBe(String(bytes.length));
  expect(seen[0]!.body).toEqual(bytes);
});

it("resumes at the exact committed byte and rejects local size drift", async () => {
  const chunkSize = 8 * 1024 * 1024;
  const bytes = Buffer.alloc(chunkSize + 17, 0x5a);
  writeFileSync(join(mediaDir, "resumable.tar.zst"), bytes);
  const ranges: string[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (_url: string, init: RequestInit) => {
      const headers = new Headers(init.headers);
      expect(headers.get("authorization")).toBeNull();
      ranges.push(headers.get("content-range") ?? "");
      for await (const _chunk of init.body as unknown as AsyncIterable<Buffer>) {
        // Consume the exact file range before returning the committed offset.
      }
      if (ranges.length === 1) {
        // Node's native fetch interprets 308 as a redirect before callers can
        // inspect the resumable-protocol response when redirect="error".
        // The production regression only appears once a bundle exceeds the
        // 8 MiB chunk size, so model that behavior explicitly here.
        if (init.redirect === "error") throw new TypeError("fetch failed");
        expect(init.redirect).toBe("manual");
        return new Response(null, {
          status: 308,
          headers: { range: `bytes=0-${chunkSize - 1}` },
        });
      }
      expect(init.redirect).toBe("manual");
      return new Response(null, {
        status: 200,
        headers: { "x-goog-generation": "18446744073709551615" },
      });
    }),
  );

  await expect(
    uploadBrokeredEvidenceFile(
      validCapability,
      expectedCapability,
      "resumable.tar.zst",
      bytes.length + 1,
      async () => undefined,
    ),
  ).rejects.toThrow(/declared size/);
  expect(fetch).not.toHaveBeenCalled();

  await expect(
    uploadBrokeredEvidenceFile(
      validCapability,
      expectedCapability,
      "resumable.tar.zst",
      bytes.length,
      async () => undefined,
    ),
  ).resolves.toBe("18446744073709551615");
  expect(ranges).toEqual([
    `bytes 0-${chunkSize - 1}/${bytes.length}`,
    `bytes ${chunkSize}-${bytes.length - 1}/${bytes.length}`,
  ]);
});

it("rejects redirects and never follows the capability to another host", async () => {
  const bytes = Buffer.from("redirect-evidence");
  writeFileSync(join(mediaDir, "redirect.tar.zst"), bytes);
  const fetchMock = vi.fn(async (_url: string, init: RequestInit) => {
    expect(init.redirect).toBe("manual");
    for await (const _chunk of init.body as unknown as AsyncIterable<Buffer>) {
      // A real fetch consumes the request stream before returning a response.
    }
    return new Response(null, {
      status: 302,
      headers: { location: "https://evil.example/exfiltrate" },
    });
  });
  vi.stubGlobal("fetch", fetchMock);
  await expect(
    uploadBrokeredEvidenceFile(
      validCapability,
      expectedCapability,
      "redirect.tar.zst",
      bytes.length,
      async () => undefined,
    ),
  ).rejects.toThrow();
  expect(fetchMock).toHaveBeenCalledTimes(1);
  expect(
    fetchMock.mock.calls.every(([url]) => String(url) === validCapability),
  ).toBe(true);
});

function fileClosed(source: ReadStream) {
  // Node's type declarations omit the runtime fd property of fs.ReadStream.
  return source.closed && Reflect.get(source, "fd") === null;
}

async function unconsumedRequest(init: RequestInit, bodies: ReadStream[], partial: boolean) {
  const source = init.body as unknown as ReadStream;
  bodies.push(source);
  if (source.pending) await once(source, "open");
  if (partial) {
    if (source.readableLength === 0) await once(source, "readable");
    source.read(1); // Leave the transport deliberately short of EOF.
  }
  return source;
}

async function closeCapturedBodies(bodies: ReadStream[]) {
  await Promise.all(bodies.map(async (source) => {
    if (source.closed) return;
    const closed = new Promise<void>((resolve) => source.once("close", resolve));
    const ignore = () => undefined;
    source.on("error", ignore);
    source.destroy();
    await closed;
    source.off("error", ignore);
  }));
}

it.each(["completed", "resume"] as const)(
  "closes a live file before querying upload status after an early HTTP response (%s)", async (recovery) => {
  // Only substitute the destination. Use the actual Node HTTP writer with
  // an 8 MiB request and a peer that replies without draining its socket.
  const nativeFetch = globalThis.fetch;
  const bytes = 8 * 1024 * 1024;
  writeFileSync(join(mediaDir, "early-http.tar.zst"), Buffer.alloc(bytes, 0x5a));
  const ranges: Array<string | undefined> = [];
  const sources: ReadStream[] = [];
  const uploadSignals: Array<AbortSignal | null | undefined> = [];
  const committedBytes = 256 * 1024;
  const resumedRange = `bytes ${committedBytes}-${bytes - 1}/${bytes}`;
  const resumedChunks: Buffer[] = [];
  // Retain only bounded protocol metadata. Never capture the request URL,
  // arbitrary headers, error messages, or a token-bearing error cause.
  const safeRange = (value: string | null | undefined) =>
    value && /^bytes (?:\*|[0-9]+-[0-9]+)\/[0-9]+$/.test(value) && value.length <= 100
      ? value : null;
  const safeLength = (value: string | null | undefined) =>
    value && /^[0-9]{1,20}$/.test(value) ? value : null;
  const sentRequests: Array<{
    method: string | null; range: string | null; length: string | null;
    body: boolean; signalAborted: boolean | undefined; status?: number;
    failure?: string;
  }> = [];
  const receivedRequests: Array<{
    method: string | null; range: string | null; length: string | null;
    authorization: boolean; chunked: boolean; status?: number;
  }> = [];
  let closedAtQuery = false;
  let stoppedAtQuery = false;
  let queryStartedActive = false;
  let receivedBeforeReply: number | undefined;
  const server = createServer((request, response) => {
    const range = request.headers["content-range"];
    ranges.push(range);
    if (receivedRequests.length < 16) {
      const received = {
        method: request.method === "PUT" ? "PUT" : null,
        range: safeRange(range),
        length: safeLength(request.headers["content-length"]),
        authorization: request.headers.authorization !== undefined,
        chunked: request.headers["transfer-encoding"] === "chunked",
        status: undefined as number | undefined,
      };
      receivedRequests.push(received);
      response.once("finish", () => { received.status = response.statusCode; });
    }
    if (range === "bytes */" + bytes) {
      closedAtQuery = sources.length === 1 && fileClosed(sources[0]!);
      stoppedAtQuery = uploadSignals.length === 1 && uploadSignals[0]?.aborted === true;
      if (recovery === "resume") {
        response.writeHead(308, {
          "content-length": 0, range: `bytes=0-${committedBytes - 1}`,
        }).end();
        return;
      }
      response.writeHead(200, {
        "content-length": 0, "x-goog-generation": "9007199254740993123",
      }).end();
    } else if (recovery === "resume" && range === resumedRange) {
      request.on("data", (chunk: Buffer) => resumedChunks.push(chunk));
      request.once("end", () => {
        response.writeHead(200, {
          "content-length": 0, "x-goog-generation": "9007199254740993123",
        }).end();
      });
    } else {
      request.pause();
      receivedBeforeReply = request.socket.bytesRead;
      response.writeHead(503, { "content-length": 0 }).end();
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Missing test listener");
    const url = "http://127.0.0.1:" + address.port + "/upload";
    vi.stubGlobal("fetch", (_input: string, init: RequestInit) => {
      const headers = new Headers(init.headers);
      const sent: (typeof sentRequests)[number] = {
        method: init.method === "PUT" ? "PUT" : null,
        range: safeRange(headers.get("content-range")),
        length: safeLength(headers.get("content-length")),
        body: init.body != null,
        signalAborted: init.signal?.aborted,
      };
      if (sentRequests.length < 16) sentRequests.push(sent);
      if (init.body) {
        sources.push(init.body as unknown as ReadStream);
        uploadSignals.push(init.signal);
      } else {
        queryStartedActive = init.signal?.aborted === false;
      }
      return nativeFetch(url, init).then((response) => {
        sent.status = response.status;
        return response;
      }, (error: unknown) => {
        const cause = error && typeof error === "object"
          ? (error as { cause?: { code?: unknown } }).cause : undefined;
        const code = cause?.code;
        sent.failure = typeof code === "string" && [
          "UND_ERR_SOCKET", "UND_ERR_REQ_CONTENT_LENGTH_MISMATCH",
          "UND_ERR_INVALID_ARG", "UND_ERR_HEADERS_TIMEOUT", "UND_ERR_BODY_TIMEOUT",
          "ECONNRESET", "ECONNREFUSED", "EPIPE", "ABORT_ERR",
        ].includes(code) ? code : "transport-error";
        throw error;
      });
    });
    await expect(uploadBrokeredEvidenceFile(
      validCapability, expectedCapability, "early-http.tar.zst", bytes,
      async () => undefined, AbortSignal.timeout(15_000),
    )).resolves.toBe("9007199254740993123");
    expect(ranges).toEqual([
      "bytes 0-" + (bytes - 1) + "/" + bytes,
      "bytes */" + bytes,
      ...(recovery === "resume" ? [resumedRange] : []),
    ]);
    expect(receivedRequests.map(({ method, range, length, authorization, chunked }) => ({
      method, range, length, authorization, chunked,
    }))).toEqual([
      { method: "PUT", range: `bytes 0-${bytes - 1}/${bytes}`, length: String(bytes), authorization: false, chunked: false },
      { method: "PUT", range: `bytes */${bytes}`, length: "0", authorization: false, chunked: false },
      ...(recovery === "resume" ? [{
        method: "PUT", range: resumedRange, length: String(bytes - committedBytes), authorization: false, chunked: false,
      }] : []),
    ]);
    expect(receivedBeforeReply).toBeLessThan(bytes);
    expect(closedAtQuery).toBe(true);
    expect(stoppedAtQuery).toBe(true);
    expect(queryStartedActive).toBe(true);
    expect(sources).toHaveLength(recovery === "resume" ? 2 : 1);
    expect(sources.every(fileClosed)).toBe(true);
    expect(uploadSignals.every((signal) => signal?.aborted)).toBe(true);
    if (recovery === "resume") {
      const resumedBody = Buffer.concat(resumedChunks);
      expect(resumedBody.length).toBe(bytes - committedBytes);
      expect(resumedBody.every((byte) => byte === 0x5a)).toBe(true);
    }
  } catch (error) {
    console.error("Live resumable upload diagnostics", JSON.stringify({
      recovery, totalBytes: bytes, committedBytes, sentRequests, receivedRequests,
      closedAtQuery, stoppedAtQuery, queryStartedActive, receivedBeforeReply,
      sourceCount: sources.length,
      sources: sources.slice(0, 8).map((source) => ({
        closed: fileClosed(source), bytesRead: source.bytesRead,
      })),
      uploadSignalsAborted: uploadSignals.slice(0, 8).map((signal) => signal?.aborted),
    }));
    throw error;
  } finally {
    const closed = new Promise<void>((resolve) => server.close(() => resolve()));
    server.closeAllConnections();
    await Promise.all([closed, closeCapturedBodies(sources)]);
  }
}, 25_000);

it.each([false, true])(
  "closes an early completed request before returning (partial=%s)",
  async (partial) => {
    const bytes = Buffer.alloc(512 * 1024, 0x5a);
    writeFileSync(join(mediaDir, "early-completed.tar.zst"), bytes);
    const bodies: ReadStream[] = [];
    vi.stubGlobal("fetch", vi.fn(async (_url: string, init: RequestInit) => {
      await unconsumedRequest(init, bodies, partial);
      return new Response(null, { status: 200, headers: { "x-goog-generation": "9007199254740993123" } });
    }));
    try {
      await expect(uploadBrokeredEvidenceFile(validCapability, expectedCapability,
        "early-completed.tar.zst", bytes.length, async () => undefined,
      )).resolves.toBe("9007199254740993123");
      expect(bodies).toHaveLength(1);
      expect(bodies[0]!.closed).toBe(true);
      expect(bodies[0]!).toHaveProperty("fd", null);
    } finally {
      // Safe even against the old implementation: failed assertions do not
      // leave synthetic descriptors behind.
      await closeCapturedBodies(bodies);
    }
  },
);

it("closes every early 308 range before opening the next exact range", async () => {
  const chunkSize = 8 * 1024 * 1024;
  const bytes = Buffer.alloc(chunkSize + 17, 0x5a);
  writeFileSync(join(mediaDir, "early-resume.tar.zst"), bytes);
  const bodies: ReadStream[] = [];
  const ranges: string[] = [];
  const closedBeforeNextRequest: boolean[] = [];
  vi.stubGlobal("fetch", vi.fn(async (_url: string, init: RequestInit) => {
    closedBeforeNextRequest.push(bodies.every(fileClosed));
    ranges.push(new Headers(init.headers).get("content-range")!);
    await unconsumedRequest(init, bodies, false);
    return bodies.length === 1
      ? new Response(null, { status: 308, headers: { range: "bytes=0-" + (chunkSize - 1) } })
      : new Response(null, { status: 200, headers: { "x-goog-generation": "9007199254740993123" } });
  }));
  try {
    await expect(uploadBrokeredEvidenceFile(validCapability, expectedCapability,
      "early-resume.tar.zst", bytes.length, async () => undefined,
    )).resolves.toBe("9007199254740993123");
    expect(closedBeforeNextRequest).toEqual([true, true]);
    expect(ranges).toEqual([
      "bytes 0-" + (chunkSize - 1) + "/" + bytes.length,
      "bytes " + chunkSize + "-" + (bytes.length - 1) + "/" + bytes.length,
    ]);
    expect(bodies.every(fileClosed)).toBe(true);
  } finally { await closeCapturedBodies(bodies); }
});

it.each(["early-503", "throw-before-open"] as const)(
  "closes the failed range before a status query can certify completion: %s",
  async (failure) => {
    const bytes = Buffer.alloc(512 * 1024, 0x5a);
    writeFileSync(join(mediaDir, "early-retry.tar.zst"), bytes);
    const bodies: ReadStream[] = [];
    let calls = 0;
    let closedBeforeStatusQuery = false;
    let queryHeaders: Headers | undefined;
    vi.stubGlobal("fetch", vi.fn(async (_url: string, init: RequestInit) => {
      calls++;
      if (calls === 1) {
        if (failure === "throw-before-open") {
          bodies.push(init.body as unknown as ReadStream);
          throw new Error("synthetic transport failed before source open");
        }
        await unconsumedRequest(init, bodies, false);
        return new Response("unavailable", { status: 503 });
      }
      queryHeaders = new Headers(init.headers);
      closedBeforeStatusQuery = bodies.every(fileClosed);
      return new Response(null, { status: 200, headers: { "x-goog-generation": "9007199254740993123" } });
    }));
    try {
      await expect(uploadBrokeredEvidenceFile(validCapability, expectedCapability,
        "early-retry.tar.zst", bytes.length, async () => undefined,
      )).resolves.toBe("9007199254740993123");
      expect(calls).toBe(2);
      expect(queryHeaders!.get("content-range")).toBe("bytes */" + bytes.length);
      expect(queryHeaders!.get("content-length")).toBe("0");
      expect(closedBeforeStatusQuery).toBe(true);
      expect(bodies.every(fileClosed)).toBe(true);
    } finally { await closeCapturedBodies(bodies); }
  },
);

it.each(["redirect", "lease-abort"] as const)(
  "closes an unconsumed terminal request without relaxing authority: %s",
  async (failure) => {
    const bytes = Buffer.alloc(512 * 1024, 0x5a);
    writeFileSync(join(mediaDir, "early-terminal.tar.zst"), bytes);
    const bodies: ReadStream[] = [];
    const controller = new AbortController();
    const reason = new Error("synthetic transfer lease ended");
    const fetcher = vi.fn(async (_url: string, init: RequestInit) => {
      await unconsumedRequest(init, bodies, false);
      if (failure === "lease-abort") {
        controller.abort(reason);
        throw reason;
      }
      return new Response(null, { status: 302, headers: { location: "https://foreign.invalid/" } });
    });
    vi.stubGlobal("fetch", fetcher);
    try {
      const upload = uploadBrokeredEvidenceFile(validCapability, expectedCapability,
        "early-terminal.tar.zst", bytes.length, async () => undefined, controller.signal,
      );
      if (failure === "lease-abort") await expect(upload).rejects.toBe(reason);
      else await expect(upload).rejects.toThrow(/redirect/);
      expect(fetcher).toHaveBeenCalledTimes(1);
      expect(bodies.every(fileClosed)).toBe(true);
    } finally { await closeCapturedBodies(bodies); }
  },
);
