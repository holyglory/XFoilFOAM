import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import type { FileHandle } from "node:fs/promises";
import { mkdtemp, open, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { addAbortSignal, Readable } from "node:stream";
import type { ReadableStreamDefaultReader } from "node:stream/web";
import type { FastifyReply, FastifyRequest } from "fastify";

import { env } from "./env";
import { PROCESSOR_SOURCE_DEADLINE_MS } from "./processor-working-file-source";

const PREFLIGHT = "x-processor-working-file-preflight";
const PROOF = "x-processor-working-file-proof";
const SHA = /^[0-9a-f]{64}$/;
const MAX_CHALLENGE_MS = 180_000;
// Match processor_file_restore.MAX_CASE_BYTES; a member cannot exceed its case.
const MAX_MEMBER_BYTES = 12 * 1024 ** 3;
const UINT64_MAX = (1n << 64n) - 1n;
const FIELDS = new Set([
  "rho", "p", "alphat", "omega", "T", "U", "k", "phi", "nut",
  "uniform/time", "uniform/cumulativeContErr",
  "uniform/functionObjects/functionObjectProperties",
]);
const RESPONSE_FACTS = new Set([
  PROOF, "x-content-sha256", "x-gcs-generation", "x-working-file-plan",
]);
// Challenges are consumed even on a failed transfer. Retries need a fresh nonce.
const consumed = new Map<string, number>();

class ProcessorReadError extends Error {
  constructor(readonly statusCode: number) {
    super("Authenticated processor working-file read refused");
  }
}
function refuse(statusCode = 400): never { throw new ProcessorReadError(statusCode); }
const digest = (value: string) => createHash("sha256").update(value, "utf8").digest();
const mac = (token: string, lines: string[]) =>
  createHmac("sha256", Buffer.from(token, "utf8")).update(lines.join("\n"), "utf8").digest();

function proofHeader(name: string): boolean {
  return /proof|preflight/.test(name) || name.startsWith("x-processor-working-file-") ||
    name.startsWith("x-xfoilfoam-processor-") || name.startsWith("x-historical-raw-") ||
    RESPONSE_FACTS.has(name);
}

function fresh(expiresMs: string): void {
  const remaining = Number(expiresMs) - Date.now();
  if (remaining <= 0 || remaining > MAX_CHALLENGE_MS) refuse(409);
}

function challenge(req: FastifyRequest, token: string) {
  const names = new Set<string>();
  for (let i = 0; i < req.raw.rawHeaders.length; i += 2) {
    const name = req.raw.rawHeaders[i].toLowerCase();
    if (names.has(name)) refuse();
    names.add(name);
  }
  if (req.method !== "GET" || req.headers["transfer-encoding"] !== undefined ||
      (req.headers["content-length"] !== undefined && req.headers["content-length"] !== "0")) refuse();
  for (const name of names) {
    if ((proofHeader(name) && name !== PREFLIGHT) ||
        ["range", "content-range", "if-range", "if-match", "if-none-match", "if-modified-since",
          "if-unmodified-since", "cookie", "proxy-authorization", "x-xfoilfoam-sync-secret",
          "x-xfoilfoam-solver-token"].includes(name)) refuse();
  }
  const path = /^\/api\/media\/jobs\/([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})\/(.+)$/.exec(req.raw.url ?? "");
  if (!path) refuse();
  const job = path[1], relative = path[2], parts = relative.split("/");
  const casePath = parts.slice(0, 3).join("/");
  const time = parts[4] ?? "";
  if (relative.length > 4096 || casePath.length > 512 ||
      !/^cases\/[A-Za-z0-9._-]{1,255}\/transient_a(?:0|[1-9][0-9]*)$/.test(casePath) ||
      parts[1] === "." || parts[1] === ".." || !/^processor(?:[0-9]|1[0-5])$/.test(parts[3] ?? "") ||
      time.length > 64 || !/^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/.test(time) ||
      !/[1-9]/.test(time.split(/[eE]/, 1)[0]) || !FIELDS.has(parts.slice(5).join("/"))) refuse();
  // Every permitted character is literal ASCII. Queries, escapes, dot aliases,
  // fragments and alternate request targets cannot survive the path checks.
  const encoded = req.headers[PREFLIGHT];
  const parsed = typeof encoded === "string" &&
    /^v1\.([0-9a-f]{64})\.([1-9][0-9]{12})\.([0-9a-f]{64})\.([0-9a-f]{64})\.([0-9a-f]{64})$/.exec(encoded);
  if (!parsed || !names.has(PREFLIGHT)) refuse();
  const [, nonce, expiresMs, requestSha256, authoritySha256, signature] = parsed;
  fresh(expiresMs);
  const binding = [job, relative, nonce, expiresMs, requestSha256, authoritySha256];
  if (!timingSafeEqual(mac(token, ["closed-hz-processor-read-v1", ...binding]), Buffer.from(signature, "hex"))) refuse(401);
  const now = Date.now();
  for (const [used, expiry] of consumed) if (expiry <= now) consumed.delete(used);
  if (consumed.has(nonce)) refuse(409);
  consumed.set(nonce, Number(expiresMs));
  return { job, relative, expiresMs, binding, encoded: encoded as string };
}

/** Opt-in control-plane reads never visit the local, legacy or remote-asset stores.
 * Registered ownership and full cloud authentication remain the engine's job,
 * under the existing security-assumptions.md server-side credential boundary. */
export async function proxyProcessorWorkingFile(req: FastifyRequest, reply: FastifyReply) {
  reply.header("cache-control", "private, no-store");
  const token = env.engineControlPlaneToken;
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver" || !token)
    return reply.code(403).send({ error: "Processor working-file reader is unavailable" });
  const authorization = req.headers.authorization;
  if (typeof authorization !== "string" ||
      !timingSafeEqual(digest(authorization), digest("Bearer " + token)))
    return reply.code(401).header("www-authenticate", "Bearer")
      .send({ error: "Valid control-plane bearer token required" });

  const abort = new AbortController();
  let response: Response | undefined;
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  let stagedDirectory: string | undefined;
  let stagedFile: FileHandle | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let cleanup: Promise<void> | undefined;
  const disconnected = () => abort.abort();
  const close = () => { if (!reply.raw.writableFinished) disconnected(); };
  const finish = (failed: boolean): Promise<void> => {
    if (failed) abort.abort();
    return cleanup ??= (async () => {
      clearTimeout(timer);
      req.raw.removeListener("aborted", disconnected);
      reply.raw.removeListener("close", close);
      const file = stagedFile;
      stagedFile = undefined;
      await file?.close().catch(() => undefined);
      if (reader) {
        await reader.cancel().catch(() => undefined);
        try { reader.releaseLock(); } catch { /* already released */ }
      } else {
        await response?.body?.cancel().catch(() => undefined);
      }
      const directory = stagedDirectory;
      stagedDirectory = undefined;
      if (directory) await rm(directory, { recursive: true, force: true }).catch(() => undefined);
    })();
  };
  try {
    const request = challenge(req, token);
    const engine = env.engineUrl;
    const configured = new URL(engine);
    if (!["http:", "https:"].includes(configured.protocol) || configured.username || configured.password ||
        configured.search || configured.hash) refuse(503);
    // Only the operator-configured engine receives this bearer. No incoming
    // host, remote reference, upstream URL or redirect can choose its authority.
    const target = new URL(engine.replace(/\/$/, "") + `/jobs/${request.job}/files/${request.relative}`);
    if (target.origin !== configured.origin || target.search || target.hash) refuse(503);
    const check = () => {
      abort.signal.throwIfAborted();
      fresh(request.expiresMs);
      if (env.engineUrl !== engine || env.engineControlPlaneToken !== token ||
          process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver") refuse(409);
    };
    timer = setTimeout(disconnected, Math.min(PROCESSOR_SOURCE_DEADLINE_MS, Number(request.expiresMs) - Date.now()));
    timer.unref();
    req.raw.once("aborted", disconnected);
    reply.raw.once("close", close);
    if (req.raw.aborted || reply.raw.destroyed) disconnected();
    check();
    // The engine retains shared cold-read admission, including its callbacks
    // into the existing bounded registration/source routes on this API.
    response = await fetch(target.href, {
      method: "GET", redirect: "error", signal: abort.signal,
      headers: { authorization: "Bearer " + token, [PREFLIGHT]: request.encoded,
        accept: "application/octet-stream", "accept-encoding": "identity" },
    });
    check();
    if (response.status !== 200 || !response.body)
      refuse(response.status === 503 ? 503 : response.status === 409 ? 409 : 502);
    const headers = response.headers;
    const size = headers.get("content-length") ?? "";
    const contentSha256 = headers.get("x-content-sha256") ?? "";
    const generation = headers.get("x-gcs-generation") ?? "";
    const plan = headers.get("x-working-file-plan") ?? "";
    const signature = headers.get(PROOF) ?? "";
    headers.forEach((_value, name) => {
      if (proofHeader(name) && !RESPONSE_FACTS.has(name)) refuse(502);
    });
    if (response.redirected || response.url !== target.href ||
        headers.get("content-type") !== "application/octet-stream" ||
        headers.get("cache-control")?.replace(/\s/g, "") !== "private,no-store" ||
        ["content-encoding", "content-range", "transfer-encoding", "location"].some(name => headers.has(name)) ||
        !/^(?:0|[1-9][0-9]{0,10})$/.test(size) || Number(size) > MAX_MEMBER_BYTES ||
        !SHA.test(contentSha256) || !SHA.test(plan) || !SHA.test(signature) ||
        (size === "0" && contentSha256 !== createHash("sha256").digest("hex")) ||
        !/^[1-9][0-9]{0,19}$/.test(generation) || BigInt(generation) > UINT64_MAX ||
        !timingSafeEqual(mac(token, ["closed-hz-processor-bytes-v1", ...request.binding,
          contentSha256, size, generation, plan]), Buffer.from(signature, "hex"))) refuse(502);

    reader = response.body.getReader();
    const source = reader;
    // A zero-length response has no last byte to withhold; establish EOF before
    // sending its headers, too.
    if (size === "0") {
      for (;;) {
        check();
        const next = await source.read().catch(() => refuse(502));
        check();
        if (next.done) break;
        if (!(next.value instanceof Uint8Array) || next.value.byteLength !== 0) refuse(502);
      }
    }
    // Validate the complete body before sending downstream headers. A stream
    // error after reply.send() would otherwise turn a rejected transfer into
    // an HTTP 500 after an unverifiable prefix had already escaped. The
    // private 0700 directory and 0600 file keep the bounded staging bytes
    // inaccessible, and finish() removes them on every exit path.
    stagedDirectory = await mkdtemp(join(tmpdir(), "processor-working-file-"));
    const stagedPath = join(stagedDirectory, "member");
    const file = await open(stagedPath, "wx+", 0o600);
    stagedFile = file;
    const hash = createHash("sha256");
    let seen = 0;
    for (;;) {
      check();
      const next = await source.read().catch(() => refuse(502));
      check();
      if (next.done) break;
      if (!(next.value instanceof Uint8Array)) refuse(502);
      const block = Buffer.from(next.value);
      if (block.length === 0) continue;
      seen += block.length;
      if (seen > Number(size)) refuse(502);
      hash.update(block);
      let offset = 0;
      while (offset < block.length) {
        check();
        const written = await file.write(block, offset, block.length - offset);
        if (written.bytesWritten <= 0) throw Error("Processor staging write made no progress");
        offset += written.bytesWritten;
      }
    }
    if (seen !== Number(size) || hash.digest("hex") !== contentSha256) refuse(502);
    check();
    // Keep the verified descriptor and all freshness/cancellation checks alive
    // for the downstream transfer, without reopening the temporary pathname.
    const bytes = Readable.from((async function* () {
      let completed = false;
      try {
        let position = 0;
        while (position < seen) {
          check();
          const block = Buffer.allocUnsafe(Math.min(64 * 1024, seen - position));
          const { bytesRead } = await file.read(block, 0, block.length, position);
          check();
          if (bytesRead <= 0) refuse(502);
          position += bytesRead;
          yield block.subarray(0, bytesRead);
        }
        check();
        completed = true;
      } catch {
        // Never expose filesystem/provider exceptions to HTTP error handlers.
        throw new ProcessorReadError(502);
      } finally {
        await finish(!completed);
      }
    })(), { objectMode: false });
    bytes.once("close", () => { void finish(!bytes.readableEnded); });
    addAbortSignal(abort.signal, bytes);
    return reply.type("application/octet-stream")
      .header("content-length", size).header("x-content-sha256", contentSha256)
      .header("x-gcs-generation", generation).header("x-working-file-plan", plan)
      .header(PROOF, signature).send(bytes);
  } catch (error) {
    await finish(true);
    if (req.raw.aborted || reply.raw.destroyed) return reply;
    const status = error instanceof ProcessorReadError ? error.statusCode : 503;
    if (status === 503) reply.header("retry-after", "1");
    return reply.code(status).send({ error: "Authenticated processor working-file read is unavailable or changed" });
  }
}
