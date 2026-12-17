import { createHash, createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import { request as httpRequest } from "node:http";
import type { IncomingMessage } from "node:http";
import { request as httpsRequest } from "node:https";

import {
  canonicalProcessorRegistrationPins,
  validateProcessorRegistrationProof,
  type ProcessorRegistrationEntry,
} from "@aerodb/db/processor-working-file-registration";
import type { ProcessorProbePins } from "./processor-working-file-probe";
import {
  validateProcessorReleasePaths,
  type ProcessorDeployedReaderReceipt,
} from "./processor-working-file-release";

const PREFLIGHT = "x-processor-working-file-preflight";
const PROOF = "x-processor-working-file-proof";
const SHA = /^[0-9a-f]{64}$/;
const MAX_CHALLENGE_MS = 180_000;
const CHALLENGE_TTL_MS = MAX_CHALLENGE_MS - 1_000;
const DOWNLOAD_DEADLINE_MS = 20 * 60_000;
const MAX_MEMBER_BYTES = 12 * 1024 ** 3;
const UINT64_MAX = (1n << 64n) - 1n;
const RESPONSE_FACTS = new Set([
  PROOF, "x-content-sha256", "x-gcs-generation", "x-working-file-plan",
]);

const refused = () => new Error("Processor deployed download refused or did not complete");

function exact(value: unknown, keys: readonly string[]): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}

function proofHeader(name: string): boolean {
  return /proof|preflight/.test(name) || name.startsWith("x-processor-working-file-") ||
    name.startsWith("x-xfoilfoam-processor-") || name.startsWith("x-historical-raw-");
}

function mac(token: string, fields: readonly string[]): Buffer {
  return createHmac("sha256", Buffer.from(token, "utf8")).update(fields.join("\n"), "utf8").digest();
}

function equalHex(left: string, right: string): boolean {
  if (!SHA.test(left) || !SHA.test(right)) return false;
  const leftBytes = Buffer.from(left, "hex");
  const rightBytes = Buffer.from(right, "hex");
  return leftBytes.length === rightBytes.length && timingSafeEqual(leftBytes, rightBytes);
}

function assertFresh(expiresMs: string): void {
  if (!/^[1-9][0-9]{12}$/.test(expiresMs)) throw refused();
  const expires = Number(expiresMs);
  const remaining = expires - Date.now();
  if (!Number.isSafeInteger(expires) || remaining <= 0 || remaining > MAX_CHALLENGE_MS) throw refused();
}

function origin(value: string): URL {
  if (!value || Buffer.byteLength(value, "utf8") > 2048) throw refused();
  let parsed: URL;
  try { parsed = new URL(value); } catch { throw refused(); }
  if (!["http:", "https:"].includes(parsed.protocol) || !parsed.hostname || parsed.username ||
      parsed.password || parsed.search || parsed.hash || parsed.pathname !== "/") throw refused();
  return parsed;
}

function validateInput(input: {
  baseUrl: string;
  controlToken: string;
  pins: ProcessorProbePins;
  registration: ProcessorRegistrationEntry;
  relativePath: string;
  byteSize: number;
  sha256: string;
  signal: AbortSignal;
}): void {
  origin(input.baseUrl);
  if (typeof input.controlToken !== "string" || input.controlToken.length === 0 ||
      input.controlToken.length > 4096 || Buffer.byteLength(input.controlToken, "utf8") > 4096 ||
      /[\u0000-\u001f\u007f]/.test(input.controlToken)) throw refused();
  if (!input.signal || typeof input.signal.aborted !== "boolean") throw refused();
  const pins = canonicalProcessorRegistrationPins(input.pins);
  if (!exact(input.registration, ["version", "pins", "authoritySha256", "proof"]) ||
      input.registration.version !== 1 || typeof input.registration.authoritySha256 !== "string" ||
      !SHA.test(input.registration.authoritySha256)) throw refused();
  const registeredPins = canonicalProcessorRegistrationPins(input.registration.pins);
  if (JSON.stringify(pins) !== JSON.stringify(registeredPins)) throw refused();
  validateProcessorRegistrationProof(input.registration.proof, pins);
  if (typeof input.relativePath !== "string") throw refused();
  validateProcessorReleasePaths([input.relativePath], pins, 1);
  if (typeof input.byteSize !== "number" || !Number.isSafeInteger(input.byteSize) ||
      Object.is(input.byteSize, -0) || input.byteSize < 0 || input.byteSize > MAX_MEMBER_BYTES ||
      typeof input.sha256 !== "string" || !SHA.test(input.sha256)) throw refused();
}

function responseHeaders(response: IncomingMessage): Map<string, string> {
  if (response.rawHeaders.length % 2 !== 0) throw refused();
  const headers = new Map<string, string>();
  for (let index = 0; index < response.rawHeaders.length; index += 2) {
    const name = response.rawHeaders[index]!.toLowerCase();
    const value = response.rawHeaders[index + 1]!;
    if (!name || headers.has(name)) throw refused();
    headers.set(name, value);
  }
  return headers;
}

function getHeader(headers: Map<string, string>, name: string): string {
  const value = headers.get(name);
  if (value === undefined) throw refused();
  return value;
}

async function consumeComplete(
  response: IncomingMessage,
  expectedBytes: number,
  expectedSha256: string,
  expiresMs: string,
  signal: AbortSignal,
): Promise<{ byteSize: number; sha256: string }> {
  return await new Promise((resolve, reject) => {
    let settled = false;
    let ended = false;
    let seen = 0;
    let digest = "";
    const hash = createHash("sha256");

    const cleanup = () => {
      signal.removeEventListener("abort", onAbort);
      response.removeListener("data", onData);
      response.removeListener("end", onEnd);
      response.removeListener("aborted", onAborted);
      response.removeListener("error", onError);
      response.removeListener("close", onClose);
    };
    const fail = () => {
      if (settled) return;
      settled = true;
      response.destroy();
      reject(refused());
    };
    const check = () => {
      if (signal.aborted) throw refused();
      assertFresh(expiresMs);
    };
    const onAbort = () => fail();
    const onData = (chunk: Buffer | Uint8Array) => {
      if (settled) return;
      try {
        check();
        if (!(Buffer.isBuffer(chunk) || chunk instanceof Uint8Array)) throw refused();
        const bytes = Buffer.from(chunk);
        seen += bytes.byteLength;
        if (seen > expectedBytes) throw refused();
        hash.update(bytes);
      } catch { fail(); }
    };
    const onEnd = () => {
      if (settled) return;
      try {
        check();
        if (!response.complete || seen !== expectedBytes) throw refused();
        digest = hash.digest("hex");
        if (!equalHex(digest, expectedSha256)) throw refused();
        ended = true;
      } catch { fail(); }
    };
    const onAborted = () => fail();
    const onError = () => fail();
    const onClose = () => {
      if (settled) return;
      if (!ended || !response.complete) { fail(); return; }
      settled = true;
      cleanup();
      resolve({ byteSize: seen, sha256: digest });
    };

    signal.addEventListener("abort", onAbort, { once: true });
    response.on("data", onData);
    response.once("end", onEnd);
    response.once("aborted", onAborted);
    response.once("error", onError);
    response.once("close", onClose);
    if (signal.aborted) onAbort();
  });
}

async function download(
  input: {
    baseUrl: string;
    controlToken: string;
    pins: ProcessorProbePins;
    registration: ProcessorRegistrationEntry;
    relativePath: string;
    byteSize: number;
    sha256: string;
    signal: AbortSignal;
  },
  parsedOrigin: URL,
  challenge: { nonce: string; expiresMs: string; header: string },
  signal: AbortSignal,
): Promise<{ byteSize: number; sha256: string; contentSha256: string; gcsGeneration: string; workingFilePlan: string }> {
  const path = `/api/media/jobs/${input.pins.source.engineJobId}/${input.relativePath}`;
  const requester = parsedOrigin.protocol === "https:" ? httpsRequest : httpRequest;
  const response = await new Promise<IncomingMessage>((resolve, reject) => {
    let settled = false;
    const fail = () => {
      if (settled) return;
      settled = true;
      reject(refused());
    };
    const request = requester({
      protocol: parsedOrigin.protocol,
      hostname: parsedOrigin.hostname,
      port: parsedOrigin.port || undefined,
      method: "GET",
      path,
      setHost: false,
      agent: false,
      signal,
      // Supplying a literal header array and setHost=false keeps the request
      // target and header multiplicity under this verifier's control.
      headers: [
        "host", parsedOrigin.host,
        "authorization", `Bearer ${input.controlToken}`,
        PREFLIGHT, challenge.header,
        "accept", "application/octet-stream",
        "accept-encoding", "identity",
        "connection", "close",
      ],
    }, (incoming: IncomingMessage) => {
      if (settled) { incoming.destroy(); return; }
      settled = true;
      resolve(incoming);
    });
    request.once("error", fail);
    request.setTimeout(DOWNLOAD_DEADLINE_MS, () => request.destroy());
    request.end();
  });

  let headers: Map<string, string>;
  try { headers = responseHeaders(response); }
  catch { response.destroy(); throw refused(); }
  try {
    if (response.statusCode !== 200 || headers.has("content-encoding") || headers.has("content-range") ||
        headers.has("transfer-encoding") || headers.has("location") || headers.has("trailer")) throw refused();
    for (const name of headers.keys()) {
      if (proofHeader(name) && !RESPONSE_FACTS.has(name)) throw refused();
      if (["authorization", "proxy-authorization", "proxy-authenticate", "set-cookie", "www-authenticate",
        "x-xfoilfoam-solver-token"].includes(name)) throw refused();
      if ((name.startsWith("x-gcs-") && name !== "x-gcs-generation") ||
          (name.startsWith("x-working-file-") && name !== "x-working-file-plan")) throw refused();
    }
    if (getHeader(headers, "content-type") !== "application/octet-stream" ||
        getHeader(headers, "cache-control").replace(/\s/g, "") !== "private,no-store") throw refused();

    const contentLength = getHeader(headers, "content-length");
    if (!/^(?:0|[1-9][0-9]{0,10})$/.test(contentLength) ||
        contentLength !== String(input.byteSize)) throw refused();
    const contentSha256 = getHeader(headers, "x-content-sha256");
    const gcsGeneration = getHeader(headers, "x-gcs-generation");
    const workingFilePlan = getHeader(headers, "x-working-file-plan");
    const proof = getHeader(headers, PROOF);
    if (!SHA.test(contentSha256) || !equalHex(contentSha256, input.sha256) ||
        !/^[1-9][0-9]{0,19}$/.test(gcsGeneration) || BigInt(gcsGeneration) > UINT64_MAX ||
        gcsGeneration !== input.pins.generation || !SHA.test(workingFilePlan) ||
        workingFilePlan !== input.pins.source.planSha256 || !SHA.test(proof)) throw refused();
    const expectedProof = mac(input.controlToken, [
      "closed-hz-processor-bytes-v1", input.pins.source.engineJobId, input.relativePath,
      challenge.nonce, challenge.expiresMs, input.registration.proof.requestSha256,
      input.registration.authoritySha256, contentSha256, contentLength, gcsGeneration, workingFilePlan,
    ]);
    const suppliedProof = Buffer.from(proof, "hex");
    if (suppliedProof.length !== expectedProof.length || !timingSafeEqual(suppliedProof, expectedProof)) throw refused();

    const body = await consumeComplete(response, input.byteSize, input.sha256, challenge.expiresMs, signal);
    if (body.sha256 !== contentSha256 || body.byteSize !== input.byteSize) throw refused();
    return { ...body, contentSha256, gcsGeneration, workingFilePlan };
  } catch {
    response.destroy();
    throw refused();
  }
}

export async function verifyProcessorDeployedDownload(input: {
  baseUrl: string;
  controlToken: string;
  pins: ProcessorProbePins;
  registration: ProcessorRegistrationEntry;
  relativePath: string;
  byteSize: number;
  sha256: string;
  signal: AbortSignal;
}): Promise<ProcessorDeployedReaderReceipt["DOWNLOAD"]> {
  try {
    validateInput(input);
    input.signal.throwIfAborted();
    const parsedOrigin = origin(input.baseUrl);
    const now = Date.now();
    const expiresMs = String(now + CHALLENGE_TTL_MS);
    assertFresh(expiresMs);
    const nonce = randomBytes(32).toString("hex");
    const requestSha256 = input.registration.proof.requestSha256;
    const authoritySha256 = input.registration.authoritySha256;
    const signature = mac(input.controlToken, [
      "closed-hz-processor-read-v1", input.pins.source.engineJobId, input.relativePath,
      nonce, expiresMs, requestSha256, authoritySha256,
    ]).toString("hex");
    const challenge = { nonce, expiresMs, header: ["v1", nonce, expiresMs, requestSha256, authoritySha256, signature].join(".") };
    const remaining = Number(expiresMs) - Date.now();
    const deadline = AbortSignal.any([
      input.signal,
      AbortSignal.timeout(Math.min(DOWNLOAD_DEADLINE_MS, Math.max(1, remaining))),
    ]);
    deadline.throwIfAborted();
    assertFresh(expiresMs);
    const body = await download(input, parsedOrigin, challenge, deadline);
    deadline.throwIfAborted();
    assertFresh(expiresMs);
    return {
      route: "/jobs/{job_id}/files/{path:path}",
      path: input.relativePath,
      byteSize: body.byteSize,
      sha256: body.sha256,
      status: 200,
      contentSha256: body.contentSha256,
      gcsGeneration: body.gcsGeneration,
      workingFilePlan: body.workingFilePlan,
    };
  } catch { throw refused(); }
}
