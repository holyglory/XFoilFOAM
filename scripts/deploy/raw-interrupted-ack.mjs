// Private in-memory Hub adapter. No IO starts on import; no raw histories are
// accepted by this catalogue. SQL and signed readers are installed, pinned deps.
import { createHash, randomBytes } from "node:crypto";
import { compileFunction } from "node:vm";
import { posix } from "node:path";
import { readFileSync } from "node:fs";

export const PURPOSE = "raw-interrupted-hub-custody-ack-v1";
export const PIN_FIELDS = ("scopeSha256 bindingSha256 inventorySha256 reviewSha256 captureSha256 cloudSha256 " +
  "manualRestoreSha256 rawReceiptSha256 historicalCloudRuntimeSha256 terminalSha256 resultSha256 statusSha256 stopSha256 authorizationSha256 envelopeSha256 " +
  "reportsSha256 pointsSha256 semanticOwnerSha256 hzSemanticSha256 hubSemanticSha256 historicalPackageSha256 historicalServersSha256").split(" ");
const SHA = /^[a-f0-9]{64}$/, REV = /^[a-f0-9]{40}$/;
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const PREFIX = "solver-evidence-forensic-held-hz/v1/raw-interrupted/v2/";
// Two independently pinned encodings of the bounded 512-unit scope plus hashes.
// No file inventories, engine requests or result/history payloads are stored.
const LIMIT = 262144;
const need = value => { if (!value) throw Error("Raw interrupted acknowledgement refused"); };
const exact = (value, fields) => value && typeof value === "object" && !Array.isArray(value)
  && [Object.prototype, null].includes(Object.getPrototypeOf(value))
  && Object.keys(value).sort().join(" ") === [...fields].sort().join(" ");
const hash = body => createHash("sha256").update(body).digest("hex");
const integer = (value, min, max) => Number.isSafeInteger(value) && value >= min && value <= max;
const ordered = value => Array.isArray(value) ? Array.from(value, ordered)
  : value && typeof value === "object" ? Object.fromEntries(Object.keys(value).sort().map(key => [key, ordered(value[key])])) : value;
export const canonical = value => JSON.stringify(ordered(value)) + "\n";
export class HistoricalReaderRefusal extends Error {
  constructor(reason) {
    super("Historical raw custody reader refused");
    this.reason = reason;
  }
}

export class AcknowledgementRefusal extends Error {
  constructor(reason) {
    super("Raw interrupted acknowledgement refused");
    this.reason = reason;
  }
}

/** One private peer, one bounded in-memory terminal, one use. The opaque handle
 * travels only on the existing authenticated private channel, never in anchors,
 * receipts or diagnostics. Bind the independent review pin before HZ locking. */
export function terminalStage(deadlineAt) {
  let pending;
  const live = () => {
    if (!Number.isSafeInteger(deadlineAt) || Date.now() >= deadlineAt)
      throw new AcknowledgementRefusal("deadline");
  };
  const clear = () => { pending?.bytes.fill(0); pending = undefined; };
  return {
    clear,
    put(bytes, expectedSha, groups, bridge, runtime, historicalRuntime) {
      live();
      if (pending || !Buffer.isBuffer(bytes) || bytes.length > 536870912
        || typeof expectedSha !== "string" || !SHA.test(expectedSha))
        throw new AcknowledgementRefusal("ack-stage-refused");
      const current = groups.current[1];
      need(current.nodeRuntimeSha256 === runtime && groups.historical[1].nodeRuntimeSha256 === historicalRuntime);
      const owners = Object.fromEntries(Object.entries(groups).map(([label, pair]) => [label,
        Object.fromEntries(pair.map(value => [value.role, { ownerSha256: value.ownerSha256,
          nodeRuntimeSha256: value.nodeRuntimeSha256 }]))]));
      const handle = randomBytes(32).toString("hex");
      pending = { bytes, expectedSha, handle, owners, bridge, runtime, historicalRuntime,
        scopeSha256: current.scopeSha256, hubInstanceId: current.hubInstanceId,
        sourceInstanceId: current.workerInstanceId, assignment: current.assignmentOwner, terminalSha256: hash(bytes) };
      return handle;
    },
    take(handle, doc, expectedSha, runtime, historicalRuntime) {
      const saved = pending;
      pending = undefined; // Consume before any validation or database operation.
      try {
        live();
        if (!saved || typeof handle !== "string" || !SHA.test(handle) || handle !== saved.handle)
          throw new AcknowledgementRefusal("ack-stage-refused");
        const { binding } = validateDocument(doc, expectedSha);
        need(expectedSha === saved.expectedSha && runtime === saved.runtime && historicalRuntime === saved.historicalRuntime
          && doc.pins.scopeSha256 === saved.scopeSha256 && doc.hubInstanceId === saved.hubInstanceId
          && binding.sourceInstanceId === saved.sourceInstanceId && canonical(doc.owners) === canonical(saved.owners)
          && canonical(saved.assignment) === canonical({ executionId: binding.engineJobId, solverId: binding.registeredSolverId,
            promiseId: binding.promiseId, generationId: binding.generationId, epochId: binding.epochId })
          && Object.entries(saved.bridge).every(([key, value]) => doc.pins[key] === value)
          && hash(saved.bytes) === saved.terminalSha256 && saved.terminalSha256 === doc.pins.terminalSha256);
        const terminal = JSON.parse(saved.bytes.toString("utf8"));
        need(hash(canonical(terminal.result)) === doc.pins.resultSha256
          && hash(canonical(terminal.status)) === doc.pins.statusSha256
          && hash(canonical(terminal.stopProof)) === doc.pins.stopSha256);
        return terminal;
      } catch (error) {
        if (error instanceof AcknowledgementRefusal) throw error;
        throw new AcknowledgementRefusal("ack-stage-refused");
      } finally { saved?.bytes.fill(0); }
    }
  };
}

/** Execute only the pinned historical dependency graph in memory. SQL remains
 * the installed adapter; no env-loading DB barrel, network client or arbitrary
 * module filename is exposed. Source bodies must match the captured manifest. */
export function historicalDependencies(encoded, expected, compiler, nativeRequire, current) {
  let gate = "reader-integrity";
  const need = value => { if (!value) throw new HistoricalReaderRefusal(gate); };
  need(exact(encoded, Object.keys(expected)));
  const sources = {}, cache = new Map(), namespaces = new Map(), externals = {};
  for (const [path, body] of Object.entries(encoded)) {
    need(typeof body === "string" && Buffer.from(body, "base64").toString("base64") === body);
    const raw = Buffer.from(body, "base64");
    need(hash(raw) === expected[path]);
    sources[path] = raw.toString("utf8");
  }
  const roots = ["packages/db/src/", "packages/core/src/", "packages/engine-client/src/"];
  const workspacePath = name => {
    const packageName = ["@aerodb/core", "@aerodb/engine-client"].find(value => name === value || name.startsWith(value + "/"));
    if (!packageName) return null;
    const directory = "packages/" + packageName.split("/")[1];
    const manifest = JSON.parse(sources[directory + "/package.json"]);
    const subpath = name === packageName ? "." : "./" + name.slice(packageName.length + 1);
    need(manifest.name === packageName && /^\.(?:\/[A-Za-z0-9_-]+(?:\/[A-Za-z0-9_-]+)*)?$/.test(subpath));
    const selected = manifest.exports[subpath] ?? (subpath !== "." && typeof manifest.exports["./*"] === "string"
      ? manifest.exports["./*"].replace("*", subpath.slice(2)) : null);
    need(typeof selected === "string" && /^\.\/src\/[A-Za-z0-9_/-]+\.ts$/.test(selected));
    return directory + selected.slice(1);
  };
  const load = path => {
    gate = "reader-import-refused";
    need(roots.some(root => path.startsWith(root)) && !path.split("/").includes("..")
      && path.endsWith(".ts") && Object.hasOwn(sources, path)
      && !["packages/db/src/index.ts", "packages/db/src/client.ts"].includes(path));
    if (cache.has(path)) return cache.get(path).exports;
    const module = { exports: {} }; cache.set(path, module);
    const require = name => {
      if (name.startsWith(".")) {
        const base = posix.normalize(posix.join(posix.dirname(path), name));
        const selected = [base, base + ".ts", base + "/index.ts"].find(candidate => Object.hasOwn(sources, candidate));
        need(selected); return namespace(selected);
      }
      const workspace = workspacePath(name);
      if (workspace) return namespace(workspace);
      if (["crypto", "path", "url", "util", "buffer", "assert", "os", "perf_hooks", "timers/promises", "zlib", "stream", "events"]
        .some(builtin => name === builtin || name === "node:" + builtin))
        return nativeRequire(name);
      need(!["postgres", "dotenv", "@aerodb/db"].includes(name)
        && /^(?:@[a-z0-9_.-]+\/)?[a-z0-9_.-]+(?:\/[a-zA-Z0-9_./-]+)?$/.test(name) && !name.split("/").includes(".."));
      const packageName = name.startsWith("@") ? name.split("/").slice(0, 2).join("/") : name.split("/")[0];
      gate = "reader-dependency-mismatch";
      // Package exports can intentionally hide package.json (drizzle-orm does).
      // Resolve the installed entry, then authenticate its enclosing manifest
      // by name/version against the pinned historical lockfile.
      const entry = nativeRequire.resolve(name);
      let directory = posix.dirname(entry), manifest;
      for (let depth = 0; depth < 8 && !manifest; depth++) {
        try {
          const candidate = JSON.parse(readFileSync(directory + "/package.json", "utf8"));
          if (candidate.name === packageName) manifest = candidate;
        } catch (error) { if (error.code !== "ENOENT") throw error; }
        directory = posix.dirname(directory);
      }
      need(manifest && typeof manifest.version === "string");
      const token = packageName + "@" + manifest.version;
      need(sources["pnpm-lock.yaml"].includes("\n  " + token + ":\n")
        || sources["pnpm-lock.yaml"].includes("\n  '" + token + "':\n"));
      const loaded = nativeRequire(name);
      externals[name] = { version: manifest.version, entrySha256: hash(readFileSync(entry)) };
      return loaded;
    };
    gate = "reader-compile-failed";
    const compiled = compiler.transpileModule(sources[path], {
      compilerOptions: { target: compiler.ScriptTarget.ES2022, module: compiler.ModuleKind.CommonJS },
      fileName: path,
    });
    compileFunction(compiled.outputText, ["require", "exports", "module"], { filename: "<pinned-history>/" + path })(require, module.exports, module);
    return module.exports;
  };
  // Preserve actual historical exports and function bodies. Unused imports
  // are lazy so a pure validator does not initialize an unrelated DB client
  // or dotenv module. Accessing a forbidden export still fails; no stub is
  // supplied. Every source byte was authenticated above before any execution.
  const namespace = path => {
    if (namespaces.has(path)) return namespaces.get(path);
    const value = new Proxy(Object.create(null), {
      get: (_, key) => key === "__esModule" ? true : load(path)[key],
      ownKeys: () => Reflect.ownKeys(load(path)),
      getOwnPropertyDescriptor: (_, key) => {
        const descriptor = Object.getOwnPropertyDescriptor(load(path), key);
        return descriptor ? { configurable: true, enumerable: descriptor.enumerable, get: () => load(path)[key] } : undefined;
      },
      has: (_, key) => key in load(path),
    });
    namespaces.set(path, value); return value;
  };
  const execution = load("packages/db/src/progressive-remote-execution.ts");
  const reports = load("packages/db/src/progressive-remote-report.ts");
  const archive = load("packages/db/src/registered-worker-archive-owner.ts");
  return { deps: { sql: current.sql, verifyProgressiveRemoteExecution: execution.verifyProgressiveRemoteExecution,
    validateProgressiveRemoteReport: reports.validateProgressiveRemoteReport,
    isFinalProgressiveRemoteReport: reports.isFinalProgressiveRemoteReport,
    progressiveReportedPointSources: reports.progressiveReportedPointSources,
    registeredWorkerArchiveOwner: archive.registeredWorkerArchiveOwner },
    sources: expected, externals };
}

export function semanticOwner(value) {
  need(exact(value, ("role scopeSha256 workerInstanceId hubInstanceId nodeRuntimeSha256 authorizationSha256 " +
    "localCampaignId campaignOwner assignmentOwner engineRequest stopProof envelopeSha256 reportsSha256 points ownerSha256").split(" ")));
  const { ownerSha256, nodeRuntimeSha256, ...semantic } = value;
  need(SHA.test(ownerSha256) && SHA.test(nodeRuntimeSha256));
  return semantic;
}

export function ownerBridge(captured, historical, current) {
  need([captured, historical, current].every(pair => Array.isArray(pair) && pair.length === 2
    && pair[0].role === "hz" && pair[1].role === "hub"));
  const originals = captured.map(semanticOwner);
  for (const pair of [historical, current])
    need(pair.every((value, index) => canonical(semanticOwner(value)) === canonical(originals[index])));
  return hash(canonical(originals));
}

/** Reconstruct the original whole-job digest using its recorded hash context.
 * This is a comparison value, not a claim about today's executing runtime.
 * Fresh historical/current runtime fingerprints remain separate proofs. */
export async function verifyCapturedOwner(db, input, captured, reader, deps) {
  const original = semanticOwner(captured);
  need(input.role === captured.role && input.scopeSha256 === captured.scopeSha256);
  const reconstructed = await reader.inspectOwner(db,
    { ...input, nodeRuntimeSha256: captured.nodeRuntimeSha256 }, deps);
  need(reconstructed.ownerSha256 === captured.ownerSha256
    && canonical(semanticOwner(reconstructed)) === canonical(original));
}

export function validateDocument(doc, expectedSha) {
  need(exact(doc, ("schemaVersion purpose hubInstanceId scope binding pins objects verification readers owners operator " +
    "authorizesCleanup authorizesPublication authorizesReplay").split(" ")));
  need(doc.schemaVersion === 1 && doc.purpose === PURPOSE && doc.authorizesCleanup === false
    && doc.authorizesPublication === false && doc.authorizesReplay === false);
  need(typeof doc.hubInstanceId === "string" && /^[A-Za-z0-9._:-]{1,200}$/.test(doc.hubInstanceId));
  need(exact(doc.pins, PIN_FIELDS) && Object.values(doc.pins).every(pin => typeof pin === "string" && SHA.test(pin)));
  need(typeof doc.scope === "string" && Buffer.from(doc.scope, "base64").toString("base64") === doc.scope);
  const scopeBytes = Buffer.from(doc.scope, "base64");
  need(scopeBytes.length <= LIMIT && hash(scopeBytes) === doc.pins.scopeSha256);
  const scope = JSON.parse(scopeBytes.toString("utf8")), b = scope.binding, s = scope.selection;
  need(typeof doc.binding === "string" && Buffer.from(doc.binding, "base64").toString("base64") === doc.binding);
  const bindingBytes = Buffer.from(doc.binding, "base64");
  need(hash(bindingBytes) === doc.pins.bindingSha256 && canonical(JSON.parse(bindingBytes.toString("utf8"))) === canonical(b));
  need(exact(scope, ["schemaVersion", "purpose", "binding", "selection"])
    && scope.schemaVersion === 1 && scope.purpose === "raw-interrupted-forensic-copy-v1");
  need(exact(b, ("sourceInstanceId registeredSolverId engineJobId engineSourceSha256 assignmentSignature epochId " +
    "generationId promiseId units completedCases stop").split(" ")));
  need(["registeredSolverId", "engineJobId", "epochId", "generationId", "promiseId"].every(key => UUID.test(b[key]))
    && typeof b.sourceInstanceId === "string" && /^[A-Za-z0-9._:-]{1,200}$/.test(b.sourceInstanceId)
    && doc.hubInstanceId !== b.sourceInstanceId && SHA.test(b.engineSourceSha256) && SHA.test(b.assignmentSignature));
  need(Array.isArray(b.units) && b.units.length > 0 && b.units.length <= 512
    && b.units.every(unit => exact(unit, ["unitId", "token", "alpha"]) && UUID.test(unit.unitId) && UUID.test(unit.token)
      && typeof unit.alpha === "number" && Number.isFinite(unit.alpha) && Math.abs(unit.alpha) <= 180)
    && new Set(b.units.map(unit => unit.unitId)).size === b.units.length
    && new Set(b.units.map(unit => unit.token)).size === b.units.length
    && integer(b.completedCases, 0, b.units.length - 1));
  need(exact(b.stop, ["simJobId", "assignmentSignature", "sequence", "contentSignature", "stoppedEngineJobId"])
    && b.stop.simJobId === b.engineJobId && b.stop.stoppedEngineJobId === b.engineJobId
    && b.stop.assignmentSignature === b.assignmentSignature && integer(b.stop.sequence, 1, 100000)
    && SHA.test(b.stop.contentSignature));
  need(exact(s, ["kind", "roots", "unitId"]) && Array.isArray(s.roots) && s.roots.length > 0 && s.roots.length <= 64
    && s.roots.every(path => typeof path === "string" && path.length <= 240 && /^[A-Za-z0-9_./-]+$/.test(path)
      && path.split("/").every(part => part && part !== "." && part !== ".."))
    && new Set(s.roots).size === s.roots.length
    && s.roots.every(path => s.roots.every(other => path === other || !other.startsWith(path + "/"))));
  need(s.kind === "whole-unreported-job"
    ? b.completedCases === 0 && s.unitId === null && canonical(s.roots) === canonical(["cases", "meshes"])
    : s.kind === "next-unreported-angle" && s.unitId === b.units[b.completedCases].unitId
      && new RegExp("^cases/[A-Za-z0-9_.-]+/transient_a" + b.completedCases + "$", "u").test(s.roots[0])
      && s.roots.slice(1).every(path => /^meshes\/[A-Za-z0-9_.-]+(?:\/recipe-[a-f0-9]{64}\/constant\/polyMesh)?$/.test(path)));
  need(exact(doc.verification, ["envelopeFormat", "envelopeSha256", "envelopeBytes", "streamSha256", "streamBytes", "restoredFiles", "verifiedLinks", "dualReaderSha256"]));
  const v = doc.verification;
  need(v.envelopeFormat === "raw-interrupted-ustar-gzip-v2" && SHA.test(v.envelopeSha256) && SHA.test(v.streamSha256)
    && SHA.test(v.dualReaderSha256) && integer(v.streamBytes, 10240, 16 * 1024 ** 3 + 32 * 1024 ** 2 + 100000 * 1024)
    && integer(v.envelopeBytes, 18, v.streamBytes + Math.ceil(v.streamBytes / 1000) + 65536)
    && integer(v.restoredFiles, 1, 100000) && integer(v.verifiedLinks, 0, 100000));
  need(exact(doc.objects, ["archive", "proof", "capture"]));
  for (const [kind, object] of Object.entries(doc.objects)) {
    need(exact(object, ["bucket", "key", "generation", "sha256", "byteSize", "crc32c"])
      && /^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$/.test(object.bucket) && object.bucket === doc.objects.archive.bucket
      && SHA.test(object.sha256) && typeof object.generation === "string" && /^[1-9][0-9]{0,19}$/.test(object.generation)
      && BigInt(object.generation) <= 18446744073709551615n && /^[A-Za-z0-9+/]{6}==$/.test(object.crc32c)
      && Buffer.from(object.crc32c, "base64").toString("base64") === object.crc32c
      && integer(object.byteSize, 1, kind === "archive" ? v.envelopeBytes : 16777216)
      && object.key === PREFIX + doc.pins.scopeSha256 + "/" + object.sha256
        + (kind === "archive" ? ".tar.gz" : kind === "proof" ? ".json" : ".capture.json"));
  }
  need(doc.objects.archive.sha256 === v.envelopeSha256 && doc.objects.archive.byteSize === v.envelopeBytes
    && doc.objects.capture.sha256 === doc.pins.captureSha256);
  need(exact(doc.readers, ["historical", "current"]));
  for (const reader of Object.values(doc.readers))
    need(exact(reader, ["revision", "packageSha256", "ownerSha256", "rawSha256", "baseSha256",
      "hzNodeRevision", "hubNodeRevision", "hzEngineRevision", "hubEngineRevision"])
      && ["revision", "hzNodeRevision", "hubNodeRevision", "hzEngineRevision", "hubEngineRevision"].every(key => REV.test(reader[key]))
      && ["packageSha256", "ownerSha256", "rawSha256", "baseSha256"].every(key => SHA.test(reader[key])));
  need(doc.readers.historical.packageSha256 === doc.pins.historicalPackageSha256);
  need(exact(doc.owners, ["captured", "historical", "current"]));
  for (const pair of Object.values(doc.owners))
    need(exact(pair, ["hz", "hub"]) && Object.values(pair).every(value => exact(value, ["ownerSha256", "nodeRuntimeSha256"])
      && SHA.test(value.ownerSha256) && SHA.test(value.nodeRuntimeSha256)));
  need(exact(doc.operator, ["operationId", "actor", "reason"]) && UUID.test(doc.operator.operationId)
    && ["actor", "reason"].every(key => typeof doc.operator[key] === "string" && /^[\x20-\x7e]+$/.test(doc.operator[key])
      && doc.operator[key].trim() && doc.operator[key].length <= 500));
  const body = canonical(doc);
  need(Buffer.byteLength(body) <= LIMIT && SHA.test(expectedSha) && hash(body) === expectedSha);
  return { scope, body, binding: b };
}

export async function readAcknowledgement(db, id, expectedSha, deps) {
  need(UUID.test(id) && SHA.test(expectedSha));
  const [row] = await db.execute(deps.sql`SELECT id::text,anchors,acknowledgement_sha256
    FROM raw_interrupted_custody_acknowledgements WHERE id=${id}::uuid`);
  need(row && row.acknowledgement_sha256 === expectedSha && hash(row.anchors) === expectedSha);
  const doc = JSON.parse(row.anchors);
  need(validateDocument(doc, expectedSha).body === row.anchors);
  return { id: row.id, acknowledgementSha256: expectedSha, anchors: doc };
}

export async function insertAcknowledgement(db, doc, expectedSha, deps) {
  const validated = validateDocument(doc, expectedSha);
  return db.transaction(tx => insertInTransaction(tx, doc, expectedSha, deps, validated),
    { isolationLevel: "repeatable read" });
}

// 55P03 also covers lock_timeout. Only the two actual NOWAIT sites can
// certify a row conflict. Unrecognized or localized diagnostics fail closed.
class OwnerNowait extends Error {}
async function lockOwnerRows(tx, statement, PostgresError, target) {
  try { return await tx.execute(statement); }
  catch (error) {
    if (PostgresError) {
      const pg = error instanceof PostgresError ? error : error?.cause;
      if (pg instanceof PostgresError && pg.code === "55P03" && target.test(pg.message))
        throw new OwnerNowait();
    }
    throw error;
  }
}

async function insertInTransaction(tx, doc, expectedSha, deps, { binding: b, body }) {
    await tx.execute(deps.sql`SET LOCAL statement_timeout='5s'`);
    await tx.execute(deps.sql`SET LOCAL lock_timeout='50ms'`);
    await tx.execute(deps.sql`SET LOCAL idle_in_transaction_session_timeout='5s'`);
    const [existing] = await tx.execute(deps.sql`SELECT id::text,anchors,acknowledgement_sha256
      FROM raw_interrupted_custody_acknowledgements WHERE sim_job_id=${b.engineJobId}::uuid AND scope_sha256=${doc.pins.scopeSha256}`);
    if (existing) {
      need(existing.anchors === body && existing.acknowledgement_sha256 === expectedSha);
      return readAcknowledgement(tx, existing.id, expectedSha, deps);
    }
    const locked = await lockOwnerRows(tx, deps.sql`SELECT id FROM sim_jobs WHERE id=${b.engineJobId}::uuid FOR UPDATE NOWAIT`,
      deps.PostgresError, /^could not obtain lock on row in relation "sim_jobs"$/);
    need(locked.length === 1);
    // Both live verifiers are supplied only by the pinned private bootstrap.
    // No JSON authenticated flag or caller implementation is accepted.
    await deps.verifyCurrentOwner(tx, doc);
    await lockOwnerRows(tx, deps.sql`INSERT INTO raw_interrupted_custody_acknowledgements
      (sim_job_id,dispatch_epoch_id,dispatch_generation_id,promise_id,registered_solver_id,source_instance_id,
       engine_job_id,scope_sha256,acknowledgement_sha256,anchors)
      VALUES (${b.engineJobId}::uuid,${b.epochId}::uuid,${b.generationId}::uuid,${b.promiseId}::uuid,
        ${b.registeredSolverId}::uuid,${b.sourceInstanceId},${b.engineJobId},${doc.pins.scopeSha256},${expectedSha},${body})
      ON CONFLICT (sim_job_id,scope_sha256) DO NOTHING`, deps.PostgresError,
      /^could not obtain lock on row in relation "(progressive_remote_dispatches|sync_sweep_promises|registered_remote_solvers|progressive_generations|calculation_epochs|sim_campaigns|sync_api_settings)"$/);
    const [stored] = await tx.execute(deps.sql`SELECT id::text FROM raw_interrupted_custody_acknowledgements
      WHERE sim_job_id=${b.engineJobId}::uuid AND scope_sha256=${doc.pins.scopeSha256}`);
    need(stored);
    return readAcknowledgement(tx, stored.id, expectedSha, deps);
}

/** Use one reserved session even with a one-slot pool. Only a server-originated
 * 55P03 raised by the unchanged pre-commit body can earn a retry certificate.
 * Drizzle's implicit rollback must not hide a lost rollback acknowledgement. */
export async function certifiedAcknowledgement(client, drizzle, doc, expectedSha, deps, deadlineAt) {
  const live = () => {
    if (!Number.isSafeInteger(deadlineAt) || Date.now() >= deadlineAt)
      throw new AcknowledgementRefusal("deadline");
  };
  live();
  const validated = validateDocument(doc, expectedSha);
  const reserved = await client.reserve();
  let begun = false, backend, commitAttempted = false, rolledBack = false, result, failure;
  try {
    live();
    const begin = await reserved.unsafe("BEGIN ISOLATION LEVEL REPEATABLE READ");
    need(begin.command === "BEGIN");
    begun = true;
    backend = begin.state?.pid;
    need(Number.isSafeInteger(backend) && backend > 0);
    // postgres-js reserved handles omit options. Keep the same installed
    // codecs while binding every Drizzle query to this one session.
    const tx = drizzle(Object.assign(reserved, { options: client.options }));
    result = await insertInTransaction(tx, doc, expectedSha, deps, validated);
    live();
    commitAttempted = true; // Set BEFORE sending; transport loss is ambiguous.
    const commit = await reserved.unsafe("COMMIT");
    need(commit.command === "COMMIT" && commit.state?.pid === backend);
    begun = false;
  } catch (error) {
    failure = error;
    if (begun) {
      try {
        const rollback = await reserved.unsafe("ROLLBACK");
        need(rollback.command === "ROLLBACK" && rollback.state?.pid === backend);
        rolledBack = true;
      } catch {
        failure = new AcknowledgementRefusal("ack-rollback-unconfirmed");
      }
    }
  }
  try { await reserved.release(); }
  catch { throw new AcknowledgementRefusal("ack-release-unconfirmed"); }
  if (!failure && result && !begun) return result;
  if (failure instanceof AcknowledgementRefusal && failure.reason === "ack-rollback-unconfirmed") throw failure;
  if (commitAttempted) throw new AcknowledgementRefusal("ack-commit-unconfirmed");
  if (rolledBack && failure instanceof OwnerNowait)
    return { kind: "raw-ack-nowait-rolled-back-v1" };
  throw failure;
}
