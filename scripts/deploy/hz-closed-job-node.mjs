// Private stdin peer. The SSH supervisor forwards signed native calls while the job transaction is open.
import { spawn } from "node:child_process";
import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createInterface } from "node:readline";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { setTimeout as delay } from "node:timers/promises";
import { compileFunction } from "node:vm";

const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");
const emit = (obj) => process.stdout.write(JSON.stringify(obj) + "\n");
function mac(key, kind, nonce, body) {
  return createHmac("sha256", key)
    .update(
      "XFoilFOAM closed-job exec v1\0" + kind + "\0" + nonce + "\0" + body,
    )
    .digest("hex");
}

const brokerDownload =
  /^\/api\/sync\/v1\/evidence-uploads\/[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\/download$/i;

async function admissionDelay(response) {
  if (
    response.status !== 503 ||
    response.headers.get("content-type")?.split(";")[0] !== "application/json"
  )
    return 0;
  const bytes = Number(response.headers.get("content-length"));
  const seconds = Number(response.headers.get("retry-after"));
  if (
    !Number.isSafeInteger(bytes) ||
    bytes <= 0 ||
    bytes > 1024 ||
    !Number.isSafeInteger(seconds) ||
    seconds <= 0 ||
    seconds * 1000 > 2 ** 31 - 1
  )
    return 0;
  const busy = await response
    .clone()
    .json()
    .catch(() => null);
  return busy?.code === "sync_capacity_busy" &&
    busy.retryAfterMs === seconds * 1000
    ? busy.retryAfterMs
    : 0;
}

/** The dispatcher and Fetch override live only in the one-shot operator peer. */
export async function withReadbackTransport(undici, verify, onBusy = () => {}) {
  const previous = undici.getGlobalDispatcher();
  const previousFetch = globalThis.fetch;
  const agent = new undici.Agent({ headersTimeout: 0, bodyTimeout: 0 });
  undici.setGlobalDispatcher(agent);
  globalThis.fetch = async (input, init) => {
    const url =
      typeof input === "string" || input instanceof URL
        ? URL.parse(input)
        : null;
    if (
      !url ||
      !brokerDownload.test(url.pathname) ||
      url.search ||
      (init?.method ?? "GET") !== "GET" ||
      init?.redirect !== "error" ||
      !init.signal ||
      !new Headers(init.headers).has("x-xfoilfoam-solver-token")
    ) {
      return previousFetch(input, init);
    }
    let backoff = 1000;
    for (;;) {
      const response = await previousFetch(input, init);
      const wait = await admissionDelay(response);
      if (!wait) return response;
      await response.body?.cancel();
      onBusy();
      try {
        await delay(Math.max(wait, backoff), undefined, {
          signal: init.signal,
        });
      } catch (error) {
        if (init.signal.aborted)
          throw new Error("fetch failed: archive admission deadline expired", {
            cause: error,
          });
        throw error;
      }
      backoff = Math.min(backoff * 2, 30_000);
    }
  };
  try {
    return await verify();
  } finally {
    globalThis.fetch = previousFetch;
    undici.setGlobalDispatcher(previous);
    await agent.destroy();
  }
}

// Reuse the normal native verifier, including its whole-archive/member/sample
// checks. Only the small control packet and reply are JSON; bytes use stdin.
const restoreMain = `import hashlib,json,stat,sys
from pathlib import Path
pins=json.loads(sys.argv.pop(1))
source=Path(sys.argv.pop(1))
root=source/"airfoilfoam"
if root.resolve(strict=True)!=root or not pins:raise SystemExit("native restore source root differs")
for name,sha in pins.items():
 p=root/(name+".py")
 if p.resolve(strict=True)!=p or not stat.S_ISREG(p.lstat().st_mode) or hashlib.sha256(p.read_bytes()).hexdigest()!=sha:raise SystemExit("native restore source differs")
sys.path.insert(0,str(source))
from airfoilfoam.automatic_retention import main
main()
`;

async function restoreClosedJobArchive(scope, owner, job, manifest, archive, body, signal,
  { python = "/opt/airfoilfoam-retention/bin/python", sourceRoot = "/app/src", volume = "/data/airfoilfoam" } = {}) {
  signal.throwIfAborted();
  const pins = scope.standaloneRuntime?.sources;
  if (!pins || pins.python !== "/opt/airfoilfoam-retention/bin/python" ||
      !pins.moduleHashes?.automatic_retention || !pins.moduleHashes?.evidence_store ||
      !Number.isSafeInteger(archive.storedByteSize) || archive.storedByteSize <= 0)
    throw Error("Archive restore requires the pinned standalone verifier");
  const packet = Buffer.from(JSON.stringify({ action: "restore", job, manifest, archive, owner }) + "\n");
  const bound = 2 * 1024 ** 2;
  if (packet.length > bound) throw Error("Native archive control packet exceeded its bound");
  const child = spawn(python, ["-IB", "-c", restoreMain, JSON.stringify(pins.moduleHashes), sourceRoot, volume], {
    stdio: ["pipe", "pipe", "ignore"], env: { PATH: process.env.PATH }, signal,
  });
  const exit = new Promise((done, fail) => {
    child.once("error", fail);
    child.once("close", code => code === 0 ? done() : fail(Error("Native archive verifier did not complete")));
  });
  async function* input() {
    yield packet;
    let size = 0;
    for await (const chunk of body) {
      size += chunk.byteLength;
      if (size > archive.storedByteSize) throw Error("Registered archive stream exceeds signed size");
      yield chunk;
    }
    if (size !== archive.storedByteSize) throw Error("Registered archive stream ended before signed size");
  }
  const receive = async () => {
    const chunks = [];
    let size = 0;
    for await (const chunk of child.stdout) {
      size += chunk.length;
      if (size > bound) {
        child.kill();
        throw Error("Native archive reply exceeded its bound");
      }
      chunks.push(chunk);
    }
    return Buffer.concat(chunks, size);
  };
  const [finished, output, sent] = await Promise.allSettled([
    exit, receive(), pipeline(Readable.from(input()), child.stdin, { signal }),
  ]);
  if (finished.status === "rejected") throw finished.reason;
  if (output.status === "rejected") throw output.reason;
  const reply = JSON.parse(output.value.toString("utf8"));
  if (reply.refused) throw Error("Native archive restore refused: " + String(reply.refused).slice(0, 350));
  if (sent.status === "rejected") throw sent.reason;
  const result = reply.result;
  if (!result || result.manifestSha256 !== manifest.manifestSha256 ||
      result.memberCount !== archive.bundledFileCount + 1 ||
      !/^[0-9a-f]{64}$/.test(result.memberSetSha256) ||
      !result.sample || typeof result.sample.path !== "string" ||
      !Number.isSafeInteger(result.sample.byteSize) || result.sample.byteSize < 0 ||
      !/^[0-9a-f]{64}$/.test(result.sample.sha256))
    throw Error("Native restored member inventory differs from signed custody");
  return result;
}

/** The same signed backend is used by the operator and isolated protocol coverage. */
export function createNativeBackend(scope, token, next, send = emit, runtime) {
  const terminalRanks = scope.terminalRanks === true;
  const postCloseRanks = scope.postCloseRanks === true;
  const startupOnly = scope.startupOnly === true;
  const inspect = scope.mode === "proof" || scope.mode === "verify";
  let step = 0, owner, replayManifests = [];
  async function nativeCall(
    id,
    manifests,
    expectedPlan,
    readbacks = [],
    ranks = false,
  ) {
    ++step;
    if (
      id !== scope.id ||
      !((terminalRanks || postCloseRanks) ? (
        (step === 1 && !ranks && expectedPlan === undefined && readbacks.length === 0) ||
        (step === 2 && ranks && expectedPlan === undefined && readbacks.length === 0) ||
        (step === 3 && ranks && !inspect && expectedPlan === scope.plan &&
          readbacks.length === manifests.length && readbacks.length > 0)
      ) : !ranks && (
        (step === 1 && expectedPlan === undefined) ||
        (step === 2 && !inspect && expectedPlan === scope.plan)
      ))
    )
      throw Error("Unexpected maintenance step");
    const body = JSON.stringify({
      id,
      step,
      helper: scope.helper,
      ...(scope.keepMedia ? { keepMedia: true } : {}),
      ...(startupOnly ? {startupOnly:true}:{}),
      mode: scope.mode,
      ...(scope.historicalRaw ? {historicalRaw:true} : {}),
      ...(scope.preserveSolver ? {preserveSolver:scope.preserveSolver}:{}),
      ...(scope.linkedContinuation ? {linkedContinuation:scope.linkedContinuation}:{}),
      ...(terminalRanks && ranks ? {terminalRanks:true}:{}),
      ...(postCloseRanks && ranks ? {postCloseRanks:true, ordinaryPlan:scope.ordinaryPlan}:{}),
      manifests,
      expectedPlan,
      ...((terminalRanks || postCloseRanks) && step === 1 ? {} : {readbacks}),
    });
    send({
      type: "engine",
      step,
      packet: { body, mac: mac(token, "request", scope.nonce, body) },
    });
    const reply = await next();
    if (reply.refused)
      throw Error("Engine refused: " + String(reply.refused).slice(0, 400));
    const signed = mac(token, "response", scope.nonce, reply.body);
    if (
      !/^[0-9a-f]{64}$/.test(reply.mac) ||
      !timingSafeEqual(
        Buffer.from(signed, "hex"),
        Buffer.from(reply.mac, "hex"),
      )
    )
      throw Error("Maintenance response authentication failed");
    const response = JSON.parse(reply.body);
    if (response.id !== id || response.step !== step)
      throw Error("Maintenance response belongs to another request");
    if (startupOnly ? response.result.startupOnly !== true : "startupOnly" in response.result)
      throw Error("Maintenance response belongs to another startup-only scope");
    if (scope.plan && !postCloseRanks && (!response.result.files || !response.result.bytes))
      throw Error("Pinned plan has no positive exact duplicates");
    if (step === 1 && postCloseRanks) {
      const witnessed = response.result.nativeOwner;
      if (!witnessed || Object.keys(witnessed).sort().join() !== "job,jobs,lock" ||
          !Object.values(witnessed).every(pair => Array.isArray(pair) && pair.length === 2 &&
            pair.every(n => typeof n === "string" && /^(0|[1-9][0-9]*)$/.test(n))))
        throw Error("Native replay omitted its witnessed filesystem owner");
      owner = structuredClone(witnessed);
      replayManifests = manifests.map(manifest => JSON.stringify(manifest));
    }
    return response.result;
  }
  const backend = {
    reclaimClosedProgressiveFiles(id, manifests, expectedPlan, readbacks = [], _signal, nativeScope) {
      if (startupOnly ? nativeScope?.startupOnly !== true || Object.keys(nativeScope).join(",") !== "startupOnly" : nativeScope !== undefined)
        throw Error("Unexpected maintenance startup-only transport scope");
      return nativeCall(id, manifests, expectedPlan, readbacks);
    },
    ...(terminalRanks ? {
      reclaimClosedTerminalRankScratch(id, manifests, expectedPlan, readbacks = []) {
        return nativeCall(id, manifests, expectedPlan, readbacks, true);
      },
    } : {}),
    ...(postCloseRanks ? {
      async restoreArchive(id, manifest, archive, body, signal) {
        if (id !== scope.id || step !== 1 || !owner || !replayManifests.includes(JSON.stringify(manifest)))
          throw Error("Archive restore has no matching witnessed ordinary replay");
        return restoreClosedJobArchive(scope, owner, id, manifest, archive, body, signal, runtime);
      },
      reclaimClosedPostCloseRankScratch(id, manifests, expectedPlan, readbacks = []) {
        return nativeCall(id, manifests, expectedPlan, readbacks, true);
      },
    } : {}),
  };
  return backend;
}

async function run(next) {
  const boot = await next(),
    scope = boot.scope;
  const terminalRanks = scope.terminalRanks === true;
  const postCloseRanks = scope.postCloseRanks === true;
  const has = (key) => Object.prototype.hasOwnProperty.call(scope, key);
  const startupOnly = scope.startupOnly === true;
  if (
    Object.prototype.hasOwnProperty.call(scope, "startupOnly") &&
    (!startupOnly || scope.standaloneSibling !== true || scope.keepMedia !== true ||
      "terminalRanks" in scope || "postCloseRanks" in scope || "ordinaryPlan" in scope ||
      scope.historicalRaw || scope.linkedContinuation !== undefined || scope.automatic ||
      !["proof", "reclaim", "verify"].includes(scope.mode) ||
      (scope.mode === "proof" ? scope.plan != null : !/^[0-9a-f]{64}$/.test(scope.plan)) ||
      typeof scope.id !== "string" || !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(scope.id) ||
      typeof scope.preserveSolver !== "string" ||
      !/^cases\/[A-Za-z0-9_.-]+\/transient_a[0-9]+$/.test(scope.preserveSolver) ||
      scope.preserveSolver.split("/").some(p => p === "." || p === ".."))
  )
    throw Error("Invalid explicit standalone startup-only maintenance scope");
  if (
    (has("terminalRanks") && !terminalRanks) ||
    (has("postCloseRanks") && !postCloseRanks) ||
    (!postCloseRanks && has("ordinaryPlan")) ||
    (!(terminalRanks || postCloseRanks) && has("terminalRanksNativeSha256")) ||
    (terminalRanks &&
      (scope.standaloneSibling !== true || scope.keepMedia !== true ||
        scope.historicalRaw || scope.linkedContinuation !== undefined ||
        !["proof", "reclaim", "verify"].includes(scope.mode) ||
        (scope.mode === "proof" ? scope.plan != null : !/^[0-9a-f]{64}$/.test(scope.plan)) ||
        typeof scope.terminalRanksNativeSha256 !== "string" ||
        !/^[0-9a-f]{64}$/.test(scope.terminalRanksNativeSha256) ||
        typeof scope.id !== "string" ||
        !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(scope.id) ||
        typeof scope.preserveSolver !== "string" ||
        !/^cases\/[A-Za-z0-9_.-]+\/transient_a[0-9]+$/.test(scope.preserveSolver) ||
        scope.preserveSolver.split("/").some(p => p === "." || p === "..")))
  )
    throw Error("Invalid explicit terminal-rank maintenance scope");
  if (
    postCloseRanks &&
    (terminalRanks || has("standaloneSibling") || has("preserveSolver") || has("linkedContinuation") ||
      has("historicalRaw") || has("automatic") || has("registerCompletedRead") || has("expectedTerminalStop") ||
      has("autoselection") || has("autoSelection") || has("autoSelect") ||
      scope.keepMedia !== true ||
      !["proof", "reclaim", "verify"].includes(scope.mode) ||
      (scope.mode === "proof" ? scope.plan != null : !/^[0-9a-f]{64}$/.test(scope.plan)) ||
      typeof scope.ordinaryPlan !== "string" ||
      !/^[0-9a-f]{64}$/.test(scope.ordinaryPlan) ||
      typeof scope.terminalRanksNativeSha256 !== "string" ||
      !/^[0-9a-f]{64}$/.test(scope.terminalRanksNativeSha256) ||
      typeof scope.id !== "string" ||
      !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(scope.id)))
    throw Error("Invalid explicit post-close-rank maintenance scope");
  if (
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver" ||
    process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim()
  )
    throw Error(
      "Maintenance requires the credentialless remote-solver profile",
    );
  const actualSources = {};
  for (const [path, reviewed] of Object.entries(boot.nodeHashes)) {
    const actual = digest(readFileSync(path));
    actualSources[path] = actual;
    if (!reviewed.includes(actual))
      throw Error("Installed Node source differs: " + path);
  }
  if (digest(boot.sql) !== boot.sqlSha)
    throw Error("SQL helper digest differs");
  const filename = resolve("apps/sweeper/src/closed-progressive-retention.ts");
  const require = createRequire(filename),
    ts = require("typescript");
  const dbRequire = createRequire(resolve("packages/db/src/client.ts"));
  const rootRequire = createRequire(resolve("package.json"));
  const engineRequire = createRequire(
    resolve("packages/engine-client/package.json"),
  );
  const entries = [
    ["typescript", require],
    ["tsx", rootRequire],
    ["drizzle-orm", require],
    ["drizzle-orm/postgres-js", dbRequire],
    ["postgres", dbRequire],
    ["undici", engineRequire],
    ["@aerodb/db", require],
    ["@aerodb/core", require],
    ["@aerodb/engine-client", require],
  ];
  const runtimeDependencies = {
    node: process.version,
    modules: process.versions.modules,
    openssl: process.versions.openssl,
    sources: actualSources,
    entries: Object.fromEntries(
      entries.map(([name, resolver]) => [
        name,
        digest(readFileSync(resolver.resolve(name))),
      ]),
    ),
  };
  const dependenciesSha256 = digest(JSON.stringify(runtimeDependencies));
  const nodePackagesSha256 = digest(
    JSON.stringify({
      version: process.version,
      abi: process.versions.modules,
      openssl: process.versions.openssl,
      lock: actualSources["pnpm-lock.yaml"],
      entries: Object.fromEntries(
        Object.entries(runtimeDependencies.entries).filter(
          ([name]) => !name.startsWith("@aerodb/"),
        ),
      ),
    }),
  );
  if (scope.nodePackages && scope.nodePackages !== nodePackagesSha256)
    throw Error("Installed Node package fingerprint changed");

  if (scope.dependencies && dependenciesSha256 !== scope.dependencies)
    throw Error("Installed Node dependency fingerprint changed");
  const { outputText } = ts.transpileModule(boot.sql, {
    compilerOptions: {
      target: ts.ScriptTarget.ES2022,
      module: ts.ModuleKind.CommonJS,
    },
  });
  const exports = {};
  compileFunction(outputText, ["require", "exports"], { filename })(
    require,
    exports,
  );
  const { createClient } = require("@aerodb/db/client");
  const { configuredControlPlaneToken } = require("./config.ts");
  const {
    retentionConfigFromEnv,
    DEFAULT_RETENTION_QUERY_TIMEOUT_MS,
  } = require("./retention.ts");
  const token = configuredControlPlaneToken();
  if (!token)
    throw Error("Engine control-plane authentication is not configured");
  const inspect = scope.mode === "proof" || scope.mode === "verify";
  if (
    !inspect &&
    !(scope.mode === "reclaim" && /^[0-9a-f]{64}$/.test(scope.plan))
  )
    throw Error("An exact plan is required");
  const client = createClient({
    max: 1,
    connection: {
      default_transaction_read_only: inspect ? "on" : "off",
      statement_timeout: "30s",
      lock_timeout: "500ms",
      application_name: "closed-progressive-operator",
    },
  });
  // Keep the cross-process job lease on a separate pool. The operational
  // client intentionally remains one-slot and must retain its only connection
  // for the short custody transactions while native I/O is in flight.
  const leaseClient = createClient({
    max: 1,
    connection: {
      default_transaction_read_only: inspect ? "on" : "off",
      statement_timeout: "30s",
      lock_timeout: "500ms",
      application_name: "closed-progressive-retention-lease",
    },
  });
  try {
    const [mode] = await client.sql.unsafe("SHOW transaction_read_only");
    if ((mode.transaction_read_only === "on") !== inspect)
      throw Error("Unexpected database transaction mode");
    if (!inspect && !terminalRanks && !postCloseRanks) {
      // A lost operator response after commit is an observation of the recorded outcome.
      // It neither authorizes a second unlink nor fabricates a new cloud readback.
      const [prior] = await client.sql.unsafe(
        "SELECT strip_report->$2::text AS receipt FROM sim_jobs WHERE id=$1::uuid",
        [scope.id,scope.preserveSolver?"closedProgressiveSiblingFiles":scope.historicalRaw?"historicalRawFiles":"closedProgressiveFiles"],
      );
      if (prior?.receipt?.complete === true) {
        const oldWitness = prior.receipt.registeredTerminalPromise;
        const oldStop = oldWitness ? digest(require("@aerodb/db").canonicalAnalysisJson(oldWitness)) : null;
        const links = prior.receipt.preservedSolver?.linkedContinuation;
        const linkedOwner = links ? links.jobId + "/" + links.caseSlug : undefined;
        if (
          prior.receipt.planSha256 !== scope.plan ||
          (startupOnly ? prior.receipt.startupOnly !== true : "startupOnly" in prior.receipt) ||
          (startupOnly ? !prior.receipt.preservedSolver?.startupWitness || "sample" in prior.receipt.preservedSolver :
            prior.receipt.preservedSolver && ("startupWitness" in prior.receipt.preservedSolver || "startupCase" in prior.receipt.preservedSolver)) ||
          typeof prior.receipt.scientificSha256 !== "string" ||
          !/^[0-9a-f]{64}$/.test(prior.receipt.scientificSha256) ||
          (scope.expectedScience !== undefined &&
            scope.expectedScience !== prior.receipt.scientificSha256) ||
          (scope.preserveSolver && (!scope.expectedScience || !scope.expectedMedia)) ||
          (scope.preserveSolver && prior.receipt.preservedSolver?.directory !== scope.preserveSolver) ||
          linkedOwner !== scope.linkedContinuation ||
          (prior.receipt.registeredTerminalPromiseSha256 != null && oldStop !== prior.receipt.registeredTerminalPromiseSha256) ||
          (scope.expectedTerminalStop !== undefined && oldStop !== scope.expectedTerminalStop) ||
          Boolean(prior.receipt.mediaSha256) !== Boolean(scope.keepMedia) ||
          (scope.expectedMedia &&
            scope.expectedMedia !== prior.receipt.mediaSha256)
        )
          throw Error("A different plan is already complete");
        return {
          status: "already-settled",
          ...(startupOnly ? {startupOnly:true}:{}),
          ...(scope.historicalRaw ? {historicalRaw:true}:{}),
          ...(scope.preserveSolver ? {preserveSolver:scope.preserveSolver}:{}),
          ...(scope.linkedContinuation ? {linkedContinuation:scope.linkedContinuation}:{}),
          record: prior.receipt,
          dependenciesSha256,
          nodePackagesSha256,
          databaseReadOnly: false,
          bytesFreedThisRun: 0,
        };
      }
    }
    const backend = createNativeBackend(scope, token, next);
    let admissionRetries = 0;
    const operationSignal = AbortSignal.timeout(20 * 60_000);
    const result = await exports.withClosedWorkerRetentionLease(
      leaseClient.sql,
      scope.id,
      operationSignal,
      () => withReadbackTransport(
        engineRequire("undici"),
        () =>
          exports.closedProgressiveJob(client.db, backend, scope.id, {
            now: new Date(),
            ageMs: retentionConfigFromEnv().stripMinAgeMs,
            timeoutMs: DEFAULT_RETENTION_QUERY_TIMEOUT_MS,
            inspect,
            expectedPlan: scope.plan ?? undefined,
            verifyCompleted: scope.mode === "verify",
            expectedScientificSha256: scope.expectedScience ?? undefined,
            keepMedia: scope.keepMedia === true,
            ...(postCloseRanks ? {} : {
              historicalRaw: scope.historicalRaw === true,
              preserveSolver: scope.preserveSolver,
              ...(startupOnly ? {startupOnly:true, standaloneSibling:true}:{}),
              expectedRegisteredStopSha256: scope.expectedTerminalStop,
              linkedContinuation: scope.linkedContinuation,
            }),
            ...(terminalRanks ? {terminalRanks:true, standaloneSibling:true}:{}),
            ...(postCloseRanks ? {postCloseRanks:true, ordinaryPlan:scope.ordinaryPlan}:{}),
            expectedMediaSha256: scope.expectedMedia ?? undefined,
            signal: operationSignal,
          }),
        () => {
          admissionRetries++;
        },
      ),
    );
    if (!inspect && !result.settled)
      throw Error("Final locked ownership or eligibility check refused");
    return {
      status:
        scope.mode === "verify" ? "verified" : inspect ? "proved" : "settled",
      databaseReadOnly: inspect,
      dependenciesSha256,
      nodePackagesSha256,
      admissionRetries,
      ...result,
      ...(startupOnly ? {startupOnly:true}:{}),
      ...(scope.historicalRaw?{historicalRaw:true}:{}),
      ...(scope.preserveSolver ? {preserveSolver:scope.preserveSolver}:{}),
          ...(scope.linkedContinuation ? {linkedContinuation:scope.linkedContinuation}:{}),
      ...(postCloseRanks ? {postCloseRanks:true, ordinaryPlanSha256:result.ordinaryPlanSha256}:{}),
    };
  } finally {
    await leaseClient.sql.end({ timeout: 2 });
    await client.sql.end({ timeout: 2 });
  }
}
// Node 22.18+ reports import.meta.main for both a file and the SSH peer's -e entry.
const main =
  import.meta.main ??
  fileURLToPath(import.meta.url) === resolve(process.argv[1] ?? "[eval1]");
if (main) {
  const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
  const frames = lines[Symbol.asyncIterator]();
  const next = async () => {
    const frame = await frames.next();
    if (frame.done || Buffer.byteLength(frame.value) > 2 * 1024 ** 2)
      throw Error("Maintenance transport ended or exceeded its bound");
    return JSON.parse(frame.value);
  };
  try {
    emit({ type: "result", value: await run(next) });
  } catch (error) {
    // SQL errors may include query parameters. Only safe, bounded diagnostics leave this process.
    const message = String(error?.message ?? "Maintenance failed");
    emit({
      type: /^(Installed Node|SQL helper|Maintenance transport|Unexpected maintenance|Unexpected database|Engine control-plane authentication|Maintenance response|Failed query:|fetch failed|.*ENOTFOUND|.*ECONNRESET)/.test(
        message,
      )
        ? "fault"
        : "refusal",
      reason: message.startsWith("Failed query:")
        ? "Database custody query refused"
        : message.replace(/[\r\n].*/s, "").slice(0, 400),
    });
    process.exitCode = 1;
  } finally {
    lines.close();
    process.stdin.destroy();
  }
}
