import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { accessSync, constants, existsSync } from "node:fs";
import { isAbsolute, resolve } from "node:path";
import { Readable, type Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";
import type { DB } from "@aerodb/db";
import { sql } from "drizzle-orm";
import { registerClosedWorkingFileRead, type ClosedProgressiveBackend } from "./closed-progressive-retention";
import { configuredControlPlaneToken } from "./config";

const SHA = /^[a-f0-9]{64}$/;
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const UINT64 = (1n << 64n) - 1n;
export const PROCESSOR_PROBE_DEADLINE_MS = 20 * 60_000;
export const PROCESSOR_PROBE_URL = "http://node-api:4000/internal/processor-working-files/source";
// Keep these in step with processor_file_restore.py. The native peer also
// checks each frame component against that module's authoritative limits.
const MAX_MANIFEST_BYTES = 64 * 1024 ** 2;
const MAX_TAR_BYTES = 12 * 1024 ** 3 + MAX_MANIFEST_BYTES + 50_000 * 16_384 + 1024 ** 2;
export const MAX_PROCESSOR_FRAME_BYTES = BigInt(24 + 64 * 1024 + 128 * 1024 + MAX_MANIFEST_BYTES +
  MAX_TAR_BYTES + Math.floor(MAX_TAR_BYTES / 128) + 1024 ** 2);
const sourceRoot = fileURLToPath(new URL("../../../src/", import.meta.url));
const installedPython = "/opt/airfoilfoam-retention/bin/python";
const nativeMain = "import sys; from pathlib import Path; sys.path.insert(0,sys.argv.pop(1)); volume=Path(sys.argv.pop(1)); from airfoilfoam.processor_file_probe import main; main(data_root=volume)";
const recoveryMain = "import sys; from pathlib import Path; sys.path.insert(0,sys.argv.pop(1)); volume=Path(sys.argv.pop(1)); from airfoilfoam.processor_file_recovery import main; main(data_root=volume)";

export type ProcessorProbePins = {
  source: {
    instanceId: string; solverId: string; engineJobId: string;
    planSha256: string; readbackSha256: string; scientificSha256: string; casePath: string;
  };
  scopeSha256: string; receiptSha256: string; generation: string; proofGeneration: string;
};
export type ProcessorProbeResult = {
  version: 1; preview: true; verified: true;
  requestSha256: string; sourceSha256: string; scopeSha256: string; receiptSha256: string;
  manifestSha256: string; archiveSha256: string; memberSetSha256: string;
  authorizesRegistration: false; authorizesCleanup: false;
};
export type ProcessorRecoveryResult = {
  version: 1; verified: true; applied: boolean; casePath: string; scopeSha256: string; receiptSha256: string;
  fileCount: number; byteSize: number; missingCount: number; missingBytes: number;
  restoredCount: number; restoredBytes: number; latestTime: string; rankCount: number; authorizesCleanup: false;
};
type RecoveryDispatch = {
  apply: boolean; authorize: (proof: ProcessorProbeResult) => Promise<void>;
};

function verifiedProbeReply(result: unknown, pins: ProcessorProbePins): ProcessorProbeResult {
  const digests = ["requestSha256", "sourceSha256", "scopeSha256", "receiptSha256", "manifestSha256", "archiveSha256", "memberSetSha256"];
  if (!exactKeys(result, ["version", "preview", "verified", ...digests, "authorizesRegistration", "authorizesCleanup"]) ||
      result.version !== 1 || result.preview !== true || result.verified !== true ||
      result.authorizesRegistration !== false || result.authorizesCleanup !== false ||
      !digests.every(key => typeof result[key] === "string" && SHA.test(result[key] as string)) ||
      result.scopeSha256 !== pins.scopeSha256 || result.receiptSha256 !== pins.receiptSha256 ||
      result.requestSha256 !== createHash("sha256").update(JSON.stringify(pins)).digest("hex"))
    throw Error("Native processor probe returned mismatched metadata");
  return result as unknown as ProcessorProbeResult;
}

function verifiedRecoveryReply(result: unknown, pins: ProcessorProbePins, apply: boolean): ProcessorRecoveryResult {
  const counts = ["fileCount", "byteSize", "missingCount", "missingBytes", "restoredCount", "restoredBytes", "rankCount"];
  if (!exactKeys(result, ["version", "verified", "applied", "casePath", "scopeSha256", "receiptSha256", ...counts,
      "latestTime", "authorizesCleanup"]) || result.version !== 1 || result.verified !== true || result.applied !== apply ||
      result.authorizesCleanup !== false || result.casePath !== pins.source.casePath ||
      result.scopeSha256 !== pins.scopeSha256 || result.receiptSha256 !== pins.receiptSha256 ||
      !counts.every(key => typeof result[key] === "number" && Number.isSafeInteger(result[key]) && (result[key] as number) >= 0))
    throw Error("Native processor recovery returned mismatched metadata");
  const value = result as unknown as ProcessorRecoveryResult;
  if (value.fileCount < 1 || value.fileCount > 50_000 || value.byteSize > 12 * 1024 ** 3 ||
      value.rankCount < 1 || value.rankCount > value.fileCount || value.missingCount > value.fileCount ||
      value.missingBytes > value.byteSize || value.restoredCount !== (apply ? value.missingCount : 0) ||
      value.restoredBytes !== (apply ? value.missingBytes : 0) || typeof value.latestTime !== "string" ||
      value.latestTime.length > 64 || !/^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/.test(value.latestTime))
    throw Error("Native processor recovery returned invalid inventory counts");
  return value;
}

function exactKeys(value: unknown, keys: string[]): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}
function generation(value: unknown): value is string {
  return typeof value === "string" && /^[1-9][0-9]{0,19}$/.test(value) && BigInt(value) <= UINT64;
}
export function validateProcessorProbePins(value: unknown): ProcessorProbePins {
  if (!exactKeys(value, ["source", "scopeSha256", "receiptSha256", "generation", "proofGeneration"]) ||
      !exactKeys(value.source, ["instanceId", "solverId", "engineJobId", "planSha256", "readbackSha256", "scientificSha256", "casePath"]))
    throw Error("Processor probe requires exact request pins");
  const source = value.source;
  if (!["instanceId", "solverId", "engineJobId"].every(key => typeof source[key] === "string" && UUID.test(source[key] as string)) ||
      ![source.planSha256, source.readbackSha256, source.scientificSha256, value.scopeSha256, value.receiptSha256]
        .every(pin => typeof pin === "string" && SHA.test(pin)) ||
      !generation(value.generation) || !generation(value.proofGeneration) || typeof source.casePath !== "string")
    throw Error("Processor probe pins are not canonical");
  const match = /^cases\/([A-Za-z0-9._-]{1,255})\/transient_a(0|[1-9][0-9]*)$/.exec(source.casePath);
  if (!match || match[1] === "." || match[1] === ".." || source.casePath.length > 512)
    throw Error("Processor probe requires one exact case");
  return value as unknown as ProcessorProbePins;
}
export function parseProcessorProbeArguments(args: string[]): ProcessorProbePins {
  if (args.length !== 2 || args[0] !== "--preview" || Buffer.byteLength(args[1]!, "utf8") > 4096)
    throw Error("Expected --preview and one compact JSON pins argument");
  let value: unknown;
  try { value = JSON.parse(args[1]!); } catch { throw Error("Invalid processor probe pins JSON"); }
  // Also rejects duplicate keys, whitespace and alternate encodings of pins.
  if (JSON.stringify(value) !== args[1]) throw Error("Processor probe pins JSON must be compact and unambiguous");
  return validateProcessorProbePins(value);
}

export function processorProbeContentLength(response: Response): bigint {
  const length = response.headers.get("content-length");
  const cache = response.headers.get("cache-control")?.split(",").map(item => item.trim()).join(",");
  if (response.status !== 200 || !response.body || response.headers.get("content-type") !== "application/octet-stream" ||
      response.headers.has("content-encoding") || response.headers.has("transfer-encoding") || cache !== "private,no-store" ||
      !length || !/^[1-9][0-9]{0,19}$/.test(length))
    throw Error("Processor probe source did not return an exact private binary response");
  const size = BigInt(length);
  if (size <= 24n || size > MAX_PROCESSOR_FRAME_BYTES) throw Error("Processor probe response exceeds its byte bound");
  return size;
}

/** This selects pins and hashes in PostgreSQL, never by reserializing JSONB in JS. */
async function authority(db: DB, pins: ProcessorProbePins, proof?: unknown): Promise<string> {
  const source = pins.source;
  const rows = await db.execute(sql`SELECT encode(sha256(convert_to(jsonb_build_object(
      'files',j.strip_report->'closedProgressiveFiles','read',j.strip_report->'closedWorkingFileRead',
      'request',j.request_payload,'status',j.status,'engine',j.engine_job_id,
      'instance',s.instance_id,'solver',s.remote_solver_registered_id,'upstream',s.upstream_base_url
    )::text,'UTF8')),'hex') AS state_sha256
    FROM sim_jobs j JOIN sync_api_settings s ON s.id=1
    WHERE current_setting('transaction_read_only')='on'
      AND j.id=${source.engineJobId}::uuid AND j.engine_job_id=j.id::text
      AND j.status IN ('done','failed','cancelled') AND j.stripped_at IS NULL
      AND s.instance_id=${source.instanceId}::uuid AND s.remote_solver_registered_id=${source.solverId}::uuid
      AND j.request_payload#>>'{remoteProgressiveExecution,solverId}'=${source.solverId}
      AND j.strip_report#>>'{closedProgressiveFiles,outcome}'='duplicate-files'
      AND j.strip_report#>>'{closedProgressiveFiles,complete}'='true'
      AND j.strip_report#>>'{closedProgressiveFiles,planSha256}'=${source.planSha256}
      AND j.strip_report#>>'{closedProgressiveFiles,scientificSha256}'=${source.scientificSha256}
      AND j.strip_report#>>'{closedWorkingFileRead,plan}'=${source.planSha256}
      AND j.strip_report#>>'{closedWorkingFileRead,workerInstance}'=${source.instanceId}
      AND encode(sha256(convert_to((j.strip_report->'closedWorkingFileRead')::text,'UTF8')),'hex')=${source.readbackSha256}
      ${proof === undefined ? sql`` : sql`AND j.strip_report->'closedWorkingFileRead'=${JSON.stringify(proof)}::jsonb`}`);
  const state = rows[0]?.state_sha256;
  if (rows.length !== 1 || typeof state !== "string" || !SHA.test(state))
    throw Error("Processor probe has no exact read-only database authority");
  return state;
}

export class NativeProcessorProbe {
  private readonly python: string;
  constructor(private readonly volume: string) {
    if (!isAbsolute(volume)) throw Error("Processor probe requires an absolute results volume");
    this.python = process.env.AIRFOILFOAM_RETENTION_PYTHON ||
      (existsSync(installedPython) ? installedPython : resolve(sourceRoot, "../.venv/bin/python"));
  }
  available() {
    try {
      accessSync(this.python, constants.X_OK);
      accessSync(resolve(sourceRoot, "airfoilfoam/processor_file_probe.py"), constants.R_OK);
      return true;
    } catch { return false; }
  }

  /** The frame is opaque here: Python alone parses JSON, integers and archive bytes. */
  async verify(pins: ProcessorProbePins, response: Response, signal: AbortSignal): Promise<ProcessorProbeResult> {
    return await this.consume(pins, response, signal) as ProcessorProbeResult;
  }

  /** The native peer retains both locks and its authenticated scratch lease
   * while the caller performs a short database-only authorization recheck. */
  async restore(pins: ProcessorProbePins, response: Response, signal: AbortSignal,
    apply: boolean, authorize: RecoveryDispatch["authorize"]): Promise<ProcessorRecoveryResult> {
    if (typeof apply !== "boolean") throw Error("Processor recovery requires an explicit mode");
    return await this.consume(pins, response, signal, { apply, authorize }) as ProcessorRecoveryResult;
  }

  private async consume(pins: ProcessorProbePins, response: Response, signal: AbortSignal,
    recovery?: RecoveryDispatch): Promise<ProcessorProbeResult | ProcessorRecoveryResult> {
    const expected = processorProbeContentLength(response);
    const deadline = AbortSignal.any([signal, AbortSignal.timeout(PROCESSOR_PROBE_DEADLINE_MS)]);
    deadline.throwIfAborted();
    if (response.body!.locked) throw Error("Processor probe response is already being consumed");
    const abort = new AbortController();
    const combined = AbortSignal.any([deadline, abort.signal]);
    const mode = recovery ? (recovery.apply ? "--restore-apply" : "--restore-dry-run") : "--preview";
    const child = spawn(this.python, ["-IB", "-c", recovery ? recoveryMain : nativeMain, sourceRoot, this.volume, mode, JSON.stringify(pins)], {
      stdio: recovery ? ["pipe", "pipe", "ignore", "pipe"] : ["pipe", "pipe", "ignore"],
      env: { PATH: process.env.PATH, AIRFOILFOAM_DEPLOYMENT_ROLE: "remote-solver" },
    });
    let closed = false, spawnFailed = false, sentComplete = false, stopping = false, authorized = false;
    let killTimer: ReturnType<typeof setTimeout> | undefined;
    const exited = new Promise<number | null>(done => {
      child.once("error", () => { spawnFailed = true; abort.abort(); });
      child.once("close", code => { closed = true; if (killTimer) clearTimeout(killTimer); done(code); });
    });
    const stop = () => {
      if (closed || stopping) return;
      stopping = true;
      child.kill("SIGTERM");
      killTimer ??= setTimeout(() => { if (!closed) child.kill("SIGKILL"); }, 1000);
      killTimer.unref();
    };
    combined.addEventListener("abort", stop, { once: true });
    const control = recovery ? child.stdio[3] as Writable | null : null;
    const controlError = () => { abort.abort(); stop(); };
    control?.on("error", controlError);
    const reader = response.body!.getReader();
    const cancelBody = () => { void reader.cancel().catch(() => {}); };
    combined.addEventListener("abort", cancelBody, { once: true });
    if (combined.aborted) { stop(); cancelBody(); }
    async function* input() {
      let size = 0n;
      try {
        for (;;) {
          combined.throwIfAborted();
          const part = await reader.read();
          if (part.done) break;
          size += BigInt(part.value.byteLength);
          if (size > expected) throw Error("Processor probe received extra bytes");
          yield part.value;
        }
        combined.throwIfAborted();
        if (size !== expected) throw Error("Processor probe received a truncated frame");
      } finally {
        await reader.cancel().catch(() => {});
        reader.releaseLock();
      }
    }
    const receive = async () => {
      const chunks: Buffer[] = [];
      let size = 0;
      let pending: Buffer = Buffer.alloc(0);
      for await (const chunk of child.stdout!) {
        size += chunk.length;
        if (size > 4096) throw Error("Processor probe metadata exceeded its byte bound");
        if (!recovery) { chunks.push(Buffer.from(chunk)); continue; }
        pending = Buffer.concat([pending, Buffer.from(chunk)]);
        if (!authorized) {
          const end = pending.indexOf(10);
          if (end < 0) continue;
          const ready: unknown = JSON.parse(pending.subarray(0, end).toString("utf8"));
          if (!sentComplete || !control || !exactKeys(ready, ["ready"]))
            throw Error("Native processor recovery did not retain a complete frame");
          const proof = verifiedProbeReply(ready.ready, pins);
          combined.throwIfAborted();
          await recovery.authorize(proof);
          combined.throwIfAborted();
          authorized = true;
          // A separate pipe is essential: the authenticated frame parser must
          // consume EOF on stdin before the database can authorize any write.
          await new Promise<void>((done, fail) => control.end(mode + "\n", (error?: Error | null) => error ? fail(error) : done()));
          pending = pending.subarray(end + 1);
        }
      }
      if (recovery) {
        if (!authorized) throw Error("Native processor recovery was not authorized");
        return pending.toString("utf8");
      }
      return Buffer.concat(chunks).toString("utf8");
    };
    const guarded = async <T>(operation: Promise<T>) => {
      try { return await operation; } catch (error) { abort.abort(); stop(); throw error; }
    };
    try {
      const [sent, received, exit] = await Promise.allSettled([
        guarded(pipeline(Readable.from(input()), child.stdin!, { signal: combined }).then(() => { sentComplete = true; })),
        guarded(receive()),
        exited.then(code => { if (code !== 0 || spawnFailed || !sentComplete) { abort.abort(); stop(); } return code; }),
      ]);
      deadline.throwIfAborted();
      if (sent.status !== "fulfilled" || received.status !== "fulfilled" || exit.status !== "fulfilled" || exit.value !== 0 || spawnFailed)
        throw Error("Native processor probe did not verify the transferred frame");
      let reply: unknown;
      try { reply = JSON.parse(received.value); } catch { throw Error("Native processor probe returned invalid metadata"); }
      if (!exactKeys(reply, ["result"])) throw Error("Native processor probe refused verification");
      deadline.throwIfAborted();
      return recovery ? verifiedRecoveryReply(reply.result, pins, recovery.apply) : verifiedProbeReply(reply.result, pins);
    } finally {
      abort.abort();
      stop();
      await exited; // A cancelled or failed one-shot peer must be reaped.
      control?.destroy();
      control?.removeListener("error", controlError);
      combined.removeEventListener("abort", stop);
      combined.removeEventListener("abort", cancelBody);
    }
  }
}

let inFlight = false;
/** Read-only proof consumer. A successful probe grants no registration or removal. */
export async function probeProcessorWorkingFiles(
  db: DB, files: ClosedProgressiveBackend, request: ProcessorProbePins,
  native: Pick<NativeProcessorProbe, "available" | "verify">, signal: AbortSignal,
  fetcher: typeof fetch = fetch,
): Promise<ProcessorProbeResult> {
  const pins = parseProcessorProbeArguments(["--preview", JSON.stringify(request)]);
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver") throw Error("Registered remote solver required");
  if (inFlight) throw Error("A processor probe is already in flight");
  if (!native.available()) throw Error("Native processor probe is unavailable");
  const token = configuredControlPlaneToken();
  if (!token || token.length < 32) throw Error("Local engine authorization is unavailable");
  inFlight = true;
  const abort = new AbortController();
  const deadline = AbortSignal.any([signal, abort.signal, AbortSignal.timeout(PROCESSOR_PROBE_DEADLINE_MS)]);
  let response: Response | undefined;
  try {
    deadline.throwIfAborted();
    const initial = await authority(db, pins);
    const before = await registerClosedWorkingFileRead(db, files, pins.source.engineJobId, pins.source.planSha256, deadline, true);
    if (await authority(db, pins, before) !== initial) throw Error("Processor probe authority changed before transfer");
    response = await fetcher(PROCESSOR_PROBE_URL, {
      method: "POST", redirect: "error", signal: deadline,
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json", accept: "application/octet-stream", "accept-encoding": "identity", "cache-control": "no-store" },
      body: JSON.stringify(pins),
    });
    processorProbeContentLength(response);
    const result = await native.verify(pins, response, deadline);
    const after = await registerClosedWorkingFileRead(db, files, pins.source.engineJobId, pins.source.planSha256, deadline, true);
    if (await authority(db, pins, after) !== initial) throw Error("Processor probe authority changed during transfer");
    deadline.throwIfAborted();
    return result;
  } catch {
    // Provider errors, response bodies and credentials must never reach stdout.
    throw Error("Processor working-file probe refused or did not complete");
  } finally {
    abort.abort();
    if (response?.body && !response.body.locked) await response.body.cancel().catch(() => {});
    inFlight = false;
  }
}
