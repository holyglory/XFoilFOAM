import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { accessSync, constants, existsSync } from "node:fs";
import { isAbsolute, resolve } from "node:path";
import { Readable, type Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";
import { validateProcessorRegistrationProof } from "@aerodb/db/processor-working-file-registration";
import { processorProbeContentLength, PROCESSOR_PROBE_DEADLINE_MS, type ProcessorProbePins } from "./processor-working-file-probe";
import {
  processorReleaseCanonical, validateProcessorReleasePaths,
  type ProcessorReleaseDispatch, type ProcessorReleaseNative, type ProcessorReleaseResult,
} from "./processor-working-file-release";

const root = fileURLToPath(new URL("../../../src/", import.meta.url));
const installed = "/opt/airfoilfoam-retention/bin/python";
const main = "import sys; from pathlib import Path; sys.path.insert(0,sys.argv.pop(1)); volume=Path(sys.argv.pop(1)); from airfoilfoam.processor_file_release_dispatch import main; main(data_root=volume)";
const SHA = /^[a-f0-9]{64}$/;
const refused = () => Error("Native processor release refused or did not complete");
function exact(value: unknown, keys: string[]): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}
function count(value: unknown): value is number { return typeof value === "number" && Number.isSafeInteger(value) && value >= 0; }

export function validateProcessorReleaseResult(value: unknown, pins: ProcessorProbePins,
  dispatch: ProcessorReleaseDispatch, intent: string): asserts value is ProcessorReleaseResult {
  const counts = ["fileCount", "byteSize", "eligibleAllocatedBytes", "missingCount", "missingBytes", "missingAllocatedBytes",
    "removedCount", "removedBytes", "removedAllocatedBytes", "rankCount"];
  if (!exact(value, ["version", "verified", "applied", "mode", "intentSha256", "readerSha256", "casePath", "scopeSha256", "receiptSha256",
      ...counts, "latestTime", "complete", "replayed", "metadata", "authorizesCleanup"]) ||
      value.version !== 1 || value.verified !== true || value.applied !== (dispatch.mode === "apply") ||
      value.mode !== dispatch.mode || value.intentSha256 !== intent || !SHA.test(intent) ||
      value.readerSha256 !== createHash("sha256").update(processorReleaseCanonical(dispatch.reader)).digest("hex") ||
      value.casePath !== pins.source.casePath || value.scopeSha256 !== pins.scopeSha256 || value.receiptSha256 !== pins.receiptSha256 ||
      value.authorizesCleanup !== false || typeof value.complete !== "boolean" || typeof value.replayed !== "boolean" ||
      !counts.every(key => count(value[key])) || !exact(value.metadata, ["logicalBytes", "allocatedBytes", "intentBytes", "grantBytes", "maximumJournalBytes"]) ||
      !Object.values(value.metadata).every(count)) throw refused();
  const r = value as unknown as ProcessorReleaseResult;
  if (r.fileCount < 1 || r.fileCount > 50_000 || r.byteSize > 12 * 1024 ** 3 || r.rankCount < 2 || r.rankCount > 16 ||
      r.missingCount + r.removedCount > r.fileCount || r.missingBytes + r.removedBytes > r.byteSize ||
      r.missingAllocatedBytes + r.removedAllocatedBytes > r.eligibleAllocatedBytes ||
      (dispatch.mode !== "apply" && (r.removedCount !== 0 || r.removedBytes !== 0 || r.removedAllocatedBytes !== 0)) ||
      (dispatch.mode === "apply" && (!r.complete || r.missingCount + r.removedCount !== r.fileCount)) ||
      (dispatch.mode === "preview" && (r.complete || r.replayed || r.missingCount !== 0 || r.missingBytes !== 0 ||
        r.missingAllocatedBytes !== 0 || r.metadata.logicalBytes !== 0 || r.metadata.allocatedBytes !== 0)) ||
      r.metadata.intentBytes < 1 || r.metadata.intentBytes > 256 * 1024 ** 2 || r.metadata.grantBytes < 1 || r.metadata.grantBytes > 64 * 1024 ||
      r.metadata.maximumJournalBytes !== 68 + (2 * r.fileCount + 1) * 37 ||
      (dispatch.mode !== "preview" && r.metadata.logicalBytes < r.metadata.intentBytes + r.metadata.grantBytes + 68) ||
      (r.complete && (r.missingCount + r.removedCount !== r.fileCount || r.missingBytes + r.removedBytes !== r.byteSize ||
        r.missingAllocatedBytes + r.removedAllocatedBytes !== r.eligibleAllocatedBytes)) || typeof r.latestTime !== "string" ||
      r.latestTime.length > 64 || !/^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/.test(r.latestTime)) throw refused();
}

/** One peer owns the original two native locks, the authenticated fresh frame,
 * immutable durable plan and bounded append-only journal for the entire call.
 * Only pre/post DB fences cross this pipe; no per-leaf PG calls or messages. */
export class NativeProcessorRelease implements ProcessorReleaseNative {
  private readonly python: string;
  constructor(private readonly volume: string) {
    if (!isAbsolute(volume)) throw refused();
    this.python = process.env.AIRFOILFOAM_RETENTION_PYTHON || (existsSync(installed) ? installed : resolve(root, "../.venv/bin/python"));
  }
  available() {
    try {
      accessSync(this.python, constants.X_OK);
      for (const name of ["processor_file_release_dispatch", "processor_file_release", "processor_file_recovery", "processor_file_probe"])
        accessSync(resolve(root, `airfoilfoam/${name}.py`), constants.R_OK);
      return true;
    } catch { return false; }
  }
  async release(pins: ProcessorProbePins, response: Response, signal: AbortSignal,
    dispatch: ProcessorReleaseDispatch): Promise<ProcessorReleaseResult> {
    const expected = processorProbeContentLength(response);
    const abort = new AbortController();
    const deadline = AbortSignal.any([signal, abort.signal, AbortSignal.timeout(PROCESSOR_PROBE_DEADLINE_MS)]);
    deadline.throwIfAborted();
    if (response.body!.locked) throw refused();
    const child = spawn(this.python, ["-IB", "-c", main, root, this.volume, "--" + dispatch.mode, JSON.stringify(pins)], {
      stdio: ["pipe", "pipe", "ignore", "pipe"],
      env: { PATH: process.env.PATH, AIRFOILFOAM_DEPLOYMENT_ROLE: "remote-solver" },
    });
    const control = child.stdio[3] as Writable;
    let closed = false, failed = false, sent = false, stopping = false;
    let kill: ReturnType<typeof setTimeout> | undefined;
    const exited = new Promise<number | null>(done => {
      child.once("error", () => { failed = true; abort.abort(); });
      child.once("close", code => { closed = true; if (kill) clearTimeout(kill); done(code); });
    });
    const stop = () => {
      if (closed || stopping) return;
      stopping = true;
      child.kill("SIGTERM");
      kill = setTimeout(() => { if (!closed) child.kill("SIGKILL"); }, 1000);
      kill.unref();
    };
    const reader = response.body!.getReader();
    const cancel = () => { stop(); void reader.cancel().catch(() => {}); };
    deadline.addEventListener("abort", cancel, { once: true });
    const controlError = () => abort.abort();
    control.on("error", controlError);
    const send = async (value: unknown) => {
      deadline.throwIfAborted();
      await new Promise<void>((done, fail) => control.write(processorReleaseCanonical(value), error => error ? fail(error) : done()));
    };
    async function* input() {
      let size = 0n;
      try {
        for (;;) {
          deadline.throwIfAborted();
          const part = await reader.read();
          if (part.done) break;
          size += BigInt(part.value.byteLength);
          if (size > expected) throw refused();
          yield part.value;
        }
        if (size !== expected) throw refused();
      } finally { await reader.cancel().catch(() => {}); reader.releaseLock(); }
    }
    const receive = async () => {
      let parts: Buffer[] = [], size = 0, stage = 0, intent = "";
      let paths: readonly string[] | undefined;
      let result: ProcessorReleaseResult | undefined;
      let checked: ProcessorReleaseResult | undefined;
      for await (const chunk of child.stdout!) {
        size += chunk.length;
        if (size > 64 * 1024 ** 2 + 32 * 1024) throw refused();
        let pending = Buffer.from(chunk);
        for (let end; (end = pending.indexOf(10)) >= 0;) {
          parts.push(pending.subarray(0, end));
          const packet: unknown = JSON.parse(Buffer.concat(parts).toString("utf8"));
          parts = [];
          pending = pending.subarray(end + 1);
          deadline.throwIfAborted();
          if (stage === 0 && exact(packet, ["ready"]) && exact(packet.ready, ["proof", "intentSha256", "paths"])) {
            if (!sent || typeof packet.ready.intentSha256 !== "string" || !SHA.test(packet.ready.intentSha256)) throw refused();
            intent = packet.ready.intentSha256;
            if (dispatch.expectedIntentSha256 !== null && dispatch.expectedIntentSha256 !== intent) throw refused();
            validateProcessorRegistrationProof(packet.ready.proof, pins);
            validateProcessorReleasePaths(packet.ready.paths, pins, dispatch.reader.MAINTENANCE.result.fileCount);
            paths = Object.freeze(packet.ready.paths);
            await dispatch.fence(packet.ready.proof, "before", paths);
            await send({ authorize: "before", intentSha256: intent });
            stage = 1;
          } else if (stage === 1 && exact(packet, ["checked", "proof"])) {
            validateProcessorReleaseResult(packet.checked, pins, dispatch, intent);
            validateProcessorRegistrationProof(packet.proof, pins);
            if (!paths) throw refused();
            await dispatch.fence(packet.proof, "after", paths);
            checked = packet.checked;
            await send({ authorize: "after", intentSha256: intent });
            stage = 2;
          } else if (stage === 2 && exact(packet, ["result"])) {
            validateProcessorReleaseResult(packet.result, pins, dispatch, intent);
            if (!checked || processorReleaseCanonical({ ...checked, metadata: null }) !==
                processorReleaseCanonical({ ...packet.result, metadata: null }) ||
                checked.metadata.intentBytes !== packet.result.metadata.intentBytes ||
                checked.metadata.grantBytes !== packet.result.metadata.grantBytes) throw refused();
            result = packet.result;
            stage = 3;
          } else throw refused();
        }
        if (pending.length) parts.push(pending);
      }
      if (stage !== 3 || parts.length || !result) throw refused();
      return result;
    };
    const guard = async <T>(work: Promise<T>) => { try { return await work; } catch (error) { abort.abort(); stop(); throw error; } };
    try {
      await send({ version: 1, authoritySha256: dispatch.authoritySha256, stateSha256: dispatch.stateSha256,
        expectedIntentSha256: dispatch.expectedIntentSha256, reader: dispatch.reader });
      const results = await Promise.allSettled([
        guard(pipeline(Readable.from(input()), child.stdin!, { signal: deadline }).then(() => { sent = true; })),
        guard(receive()),
        exited.then(code => { if (code !== 0 || failed || !sent) abort.abort(); return code; }),
      ]);
      deadline.throwIfAborted();
      const [written, received, exit] = results;
      if (written.status !== "fulfilled" || received.status !== "fulfilled" || exit.status !== "fulfilled" || exit.value !== 0 || failed) throw refused();
      return received.value;
    } finally {
      abort.abort(); stop(); await exited;
      await reader.cancel().catch(() => {});
      try { reader.releaseLock(); } catch { /* input() may already have released it. */ }
      control.destroy(); control.removeListener("error", controlError);
      deadline.removeEventListener("abort", cancel);
    }
  }
}
