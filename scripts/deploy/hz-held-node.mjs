// One-shot private STDIO adapter for runHeldUnpackedPeer. Importing starts no IO.
// Only the installed sweeper and native worker know the control-plane key.
import { createHash } from "node:crypto";
import { readFileSync, lstatSync, realpathSync } from "node:fs";
import { createRequire } from "node:module";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { compileFunction } from "node:vm";

export const FRAME_BYTES = 128 * 1024;
export const BOOT_BYTES = 2 * 1024 * 1024;
export const TOTAL_MS = 30 * 60 * 1000;
const REFUSAL = "Held operator peer refused; source custody remains required";
const SHA = /^[a-f0-9]{64}$/;
const HELPERS = ["apps/sweeper/src/held-unpacked-peer.ts", "apps/sweeper/src/held-unpacked-custody.ts"];
const OWNER = "apps/sweeper/src/registered-retention-owner.ts";
const RESTORE_FIELDS = "scopeSha256 archiveSha256 archiveBytes manifestSha256 manifestBytes generation proofGeneration receiptSha256 restoredAt";
const digest = value => createHash("sha256").update(value).digest("hex");
const requireProof = condition => { if (!condition) throw Error(REFUSAL); };
const exact = (value, fields) => value !== null && typeof value === "object" && !Array.isArray(value)
  && [Object.prototype, null].includes(Object.getPrototypeOf(value))
  && Reflect.ownKeys(value).length === fields.split(" ").length
  && fields.split(" ").every(key => {
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    return descriptor?.enumerable === true && Object.hasOwn(descriptor, "value");
  });

// The same ordinal, ASCII, Python-compatible encoding used by both peers.
export function canonical(value, limit = FRAME_BYTES) {
  const ancestors = new Set();
  let nodes = 0, bytes = 0;
  const take = text => { bytes += text.length; requireProof(bytes <= limit); return text; };
  const string = text => { requireProof(/^[\x20-\x7e]*$/.test(text)); return take(JSON.stringify(text)); };
  const visit = (item, depth) => {
    requireProof(++nodes <= 65536 && depth <= 32);
    if (typeof item === "string") return string(item);
    if (item === null || typeof item === "boolean") return take(JSON.stringify(item));
    if (typeof item === "number") {
      requireProof(Number.isFinite(item) && !Object.is(item, -0) && Math.abs(item) <= Number.MAX_SAFE_INTEGER);
      if (Number.isInteger(item)) return take(String(item));
      const text = Math.abs(item) < 1e-4 ? item.toExponential() : JSON.stringify(item);
      return take(text.replace(/e([+-]?)([0-9]+)$/, (_, sign, digits) => `e${sign || "+"}${digits.padStart(2, "0")}`));
    }
    requireProof(item !== null && typeof item === "object" && !ancestors.has(item));
    ancestors.add(item);
    let result;
    if (Array.isArray(item)) {
      requireProof(Object.getPrototypeOf(item) === Array.prototype && item.length <= 65536
        && Reflect.ownKeys(item).length === item.length + 1);
      const parts = [];
      for (let index = 0; index < item.length; index++) {
        const descriptor = Object.getOwnPropertyDescriptor(item, String(index));
        requireProof(descriptor?.enumerable === true && Object.hasOwn(descriptor, "value"));
        parts.push(visit(descriptor.value, depth + 1));
      }
      take("[]" + ",".repeat(Math.max(0, parts.length - 1)));
      result = `[${parts.join(",")}]`;
    } else {
      requireProof([Object.prototype, null].includes(Object.getPrototypeOf(item)));
      const keys = Reflect.ownKeys(item);
      requireProof(keys.every(key => typeof key === "string"));
      const parts = keys.sort().map(key => {
        const descriptor = Object.getOwnPropertyDescriptor(item, key);
        requireProof(descriptor.enumerable && Object.hasOwn(descriptor, "value"));
        return string(key) + take(":") + visit(descriptor.value, depth + 1);
      });
      take("{}" + ",".repeat(Math.max(0, parts.length - 1)));
      result = `{${parts.join(",")}}`;
    }
    ancestors.delete(item);
    return result;
  };
  return visit(value, 0);
}

export function parseFrame(bytes, limit = FRAME_BYTES) {
  requireProof(Buffer.isBuffer(bytes) && bytes.length > 1 && bytes.length <= limit + 1
    && bytes[bytes.length - 1] === 10 && bytes.subarray(0, -1).every(byte => byte >= 32 && byte <= 126));
  const text = bytes.subarray(0, -1).toString("ascii"), value = JSON.parse(text);
  // Re-encoding rejects duplicate keys, alternate escapes, negative zero and whitespace.
  requireProof(canonical(value, limit) === text);
  return value;
}

/** No readline allocation, unsolicited frame queue, or unbounded EOF wait. */
export class PrivateFrames {
  constructor(input, output, deadlineAt) {
    this.input = input; this.output = output; this.deadlineAt = deadlineAt;
    this.pending = null; this.failed = false; this.closed = false;
    this.onData = chunk => {
      try {
        requireProof(this.pending && !this.failed);
        const pending = this.pending;
        requireProof(pending.length + chunk.length <= pending.limit + 1);
        pending.parts.push(chunk); pending.length += chunk.length;
        const lf = chunk.indexOf(10);
        if (lf < 0) return;
        requireProof(lf === chunk.length - 1);
        const value = parseFrame(Buffer.concat(pending.parts, pending.length), pending.limit);
        clearTimeout(pending.timer); this.pending = null; pending.resolve(value);
      } catch { this.fail(); }
    };
    this.onEnd = () => { this.closed = true; this.fail(); };
    this.onError = () => this.fail();
    input.on("data", this.onData); input.on("end", this.onEnd); input.on("error", this.onError);
    output.on("error", this.onError);
  }
  fail() {
    this.failed = true;
    if (this.pending) { clearTimeout(this.pending.timer); this.pending.reject(Error(REFUSAL)); this.pending = null; }
    this.input.pause();
  }
  next(limit = FRAME_BYTES) {
    requireProof(!this.pending && !this.failed && !this.closed);
    const remaining = Math.min(TOTAL_MS, this.deadlineAt - Date.now());
    requireProof(remaining > 0);
    return new Promise((resolveFrame, reject) => {
      this.pending = { parts: [], length: 0, limit, resolve: resolveFrame, reject,
        timer: setTimeout(() => this.fail(), remaining) };
    });
  }
  async send(value, limit = FRAME_BYTES) {
    requireProof(!this.failed && Date.now() < this.deadlineAt);
    const bytes = Buffer.from(canonical(value, limit) + "\n", "ascii");
    await new Promise((resolveWrite, reject) => {
      const timer = setTimeout(() => reject(Error(REFUSAL)), Math.max(1, this.deadlineAt - Date.now()));
      this.output.write(bytes, error => { clearTimeout(timer); error ? reject(Error(REFUSAL)) : resolveWrite(); });
    });
  }
  close() {
    if (this.pending) this.fail();
    this.input.removeListener("data", this.onData); this.input.removeListener("end", this.onEnd);
    this.input.removeListener("error", this.onError); this.output.removeListener("error", this.onError); this.input.pause();
  }
}

function safeFile(path) {
  const absolute = resolve("/app", path);
  requireProof(absolute.startsWith("/app/") && realpathSync(absolute) === absolute && lstatSync(absolute).isFile());
  return readFileSync(absolute);
}

function checkRestoration(boot) {
  const original = boot.input.receipt, fresh = boot.freshReceipt, scope = boot.input.scope;
  requireProof(exact(original, RESTORE_FIELDS) && exact(fresh, RESTORE_FIELDS));
  for (const name of RESTORE_FIELDS.split(" ").filter(name => name !== "restoredAt"))
    requireProof(original[name] === fresh[name]);
  requireProof(fresh.scopeSha256 === boot.input.scopeSha256 && fresh.archiveSha256 === scope.archive.sha256
    && fresh.archiveBytes === scope.archive.byteSize && fresh.manifestSha256 === scope.manifest.sha256
    && fresh.manifestBytes === scope.manifest.byteSize);
  const age = Date.now() - Date.parse(fresh.restoredAt);
  requireProof(Number.isFinite(age) && age >= 0 && age <= 600000 && Date.parse(fresh.restoredAt) >= Date.parse(original.restoredAt));
}

/** Uses the installed app's modules and a fixed, pinned pair of private helpers.
 * It deliberately avoids @aerodb/db's env-file-loading barrel/client. */
function installedRuntime(boot) {
  requireProof(exact(boot.helpers, HELPERS.join(" ")) && exact(boot.helperHashes, HELPERS.join(" ")));
  const actual = {};
  for (const [path, expected] of Object.entries(boot.nodeHashes)) {
    requireProof(SHA.test(expected) && /^(?:packages\/(?:db|core|engine-client)\/src\/[A-Za-z0-9_./-]+\.ts|apps\/sweeper\/src\/registered-retention-owner\.ts|(?:packages\/(?:db|core|engine-client)|apps\/sweeper)\/package\.json|pnpm-lock\.yaml|package\.json)$/.test(path)
      && !path.split("/").some(part => part === ".."));
    actual[path] = digest(safeFile(path)); requireProof(actual[path] === expected);
  }
  requireProof(Object.hasOwn(actual, OWNER) && Object.hasOwn(actual, "pnpm-lock.yaml"));
  const appRequire = createRequire("/app/apps/sweeper/package.json");
  const dbRequire = createRequire("/app/packages/db/package.json");
  const rootRequire = createRequire("/app/package.json");
  const ts = appRequire("typescript");
  const entries = {};
  for (const [name, resolver] of [["typescript", appRequire], ["tsx", rootRequire], ["postgres", dbRequire],
    ["drizzle-orm", appRequire], ["drizzle-orm/postgres-js", dbRequire]])
    entries[name] = digest(readFileSync(resolver.resolve(name)));
  const nodeRuntimeSha256 = digest(canonical({ binary: digest(readFileSync(process.execPath)),
    versions: process.versions, sources: actual, entries }, BOOT_BYTES));
  requireProof(boot.expectedNodeRuntimeSha256 === null || boot.expectedNodeRuntimeSha256 === nodeRuntimeSha256);
  // Narrow exports are the real installed functions; no replacement ownership logic.
  const dbExports = Object.freeze({
    registeredWorkerArchiveOwner: appRequire("@aerodb/db/registered-worker-archive-owner").registeredWorkerArchiveOwner,
    verifyProgressiveEvidenceCustodyReceipt: appRequire("@aerodb/db/progressive-evidence-custody").verifyProgressiveEvidenceCustodyReceipt,
  });
  const cache = new Map();
  const load = path => {
    if (cache.has(path)) return cache.get(path);
    requireProof(HELPERS.includes(path) || path === OWNER);
    const encoded = path === OWNER ? null : boot.helpers[path];
    requireProof(encoded === null || (typeof encoded === "string" && Buffer.from(encoded, "base64").toString("base64") === encoded));
    const source = path === OWNER ? safeFile(path).toString("utf8") : Buffer.from(encoded, "base64").toString("utf8");
    requireProof(typeof source === "string" && digest(source) === (path === OWNER ? boot.nodeHashes[path] : boot.helperHashes[path]));
    const filename = resolve("/app", path), nativeRequire = createRequire(filename);
    const exports = {}; cache.set(path, exports);
    const require = name => name === "@aerodb/db" ? dbExports
      : name === "./held-unpacked-custody" ? load(HELPERS[1])
      : name === "./registered-retention-owner" ? load(OWNER) : nativeRequire(name);
    const compiled = ts.transpileModule(source, { compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS } });
    compileFunction(compiled.outputText, ["require", "exports"], { filename })(require, exports);
    return exports;
  };
  return { runHeldUnpackedPeer: load(HELPERS[0]).runHeldUnpackedPeer, nodeRuntimeSha256,
    postgres: dbRequire("postgres"), drizzle: dbRequire("drizzle-orm/postgres-js").drizzle,
    schema: dbRequire("./src/schema.ts") };
}

function checkVolume(expected, scope) {
  requireProof(exact(expected, "data jobs job execute publication"));
  const root = `/data/airfoilfoam/jobs/${scope.source.engineJobId}`;
  const paths = { data: "/data/airfoilfoam", jobs: "/data/airfoilfoam/jobs", job: root,
    execute: root + "/.execute.lock", publication: root + "/.publication.lock" };
  for (const [name, pin] of Object.entries(expected)) {
    requireProof(exact(pin, "path device inode") && typeof pin.path === "string"
      && pin.path === paths[name] && realpathSync(pin.path) === pin.path);
    const actual = lstatSync(pin.path);
    requireProof(actual.dev === pin.device && actual.ino === pin.inode
      && ((name === "execute" || name === "publication") ? actual.isFile() && actual.nlink === 1 : actual.isDirectory()));
  }
}

export async function runHeldOperator(boot, exchange) {
  boot = JSON.parse(canonical(boot, BOOT_BYTES));
  requireProof(exact(boot, "input freshReceipt helpers helperHashes nodeHashes expectedNodeRuntimeSha256 volume deadlineAt")
    && Number.isSafeInteger(boot.deadlineAt) && boot.deadlineAt > Date.now() && boot.deadlineAt - Date.now() <= TOTAL_MS);
  checkRestoration(boot); checkVolume(boot.volume, boot.input.scope);
  const runtime = installedRuntime(boot);
  const readOnly = ["proof", "verify"].includes(boot.input.mode);
  requireProof(["proof", "intent", "apply", "verify"].includes(boot.input.mode)
    && typeof process.env.DATABASE_URL === "string" && process.env.DATABASE_URL.length > 0);
  const token = process.env.ENGINE_CONTROL_PLANE_TOKEN;
  requireProof(typeof token === "string" && [...token].length >= 32 && !/[\r\n]/.test(token));
  const connection = runtime.postgres(process.env.DATABASE_URL, { max: 1, connect_timeout: 10,
    connection: { default_transaction_read_only: readOnly ? "on" : "off", statement_timeout: "30s",
      lock_timeout: "500ms", application_name: "held-hz-operator" } });
  let requests = 0;
  try {
    const [mode] = await connection.unsafe("SHOW transaction_read_only");
    requireProof((mode.transaction_read_only === "on") === readOnly);
    const result = await runtime.runHeldUnpackedPeer(runtime.drizzle(connection, { schema: runtime.schema }),
      boot.input, async frame => { requireProof(++requests <= 2); return exchange(frame); }, token);
    checkVolume(boot.volume, boot.input.scope); requireProof(Date.now() < boot.deadlineAt);
    requireProof(exact(result, "plan witness ownerSha256 complete") && SHA.test(result.ownerSha256)
      && result.complete === ["apply", "verify"].includes(boot.input.mode));
    return { plan: result.plan, ownerSha256: result.ownerSha256, complete: result.complete,
      witnessSha256: digest(canonical(result.witness)), readerWitnesses: result.witness.length,
      nodeRuntimeSha256: runtime.nodeRuntimeSha256, databaseReadOnly: readOnly, peerRequests: requests };
  } finally { await connection.end({ timeout: 2 }); }
}

export async function main(input = process.stdin, output = process.stdout) {
  const frames = new PrivateFrames(input, output, Date.now() + TOTAL_MS);
  let timer = setTimeout(() => { frames.fail(); process.exit(1); }, TOTAL_MS);
  try {
    const boot = await frames.next(BOOT_BYTES);
    requireProof(Number.isSafeInteger(boot.deadlineAt) && boot.deadlineAt <= frames.deadlineAt);
    frames.deadlineAt = boot.deadlineAt;
    clearTimeout(timer);
    timer = setTimeout(() => { frames.fail(); process.exit(1); }, Math.max(1, boot.deadlineAt - Date.now()));
    const result = await runHeldOperator(boot, async frame => {
      const response = frames.next();
      // Avoid an unhandled rejection if a write fails before its matching read.
      response.catch(() => {});
      await frames.send(frame); return response;
    });
    requireProof(!frames.failed && !frames.pending);
    await frames.send({ type: "held-result-v1", result });
  } catch { process.exitCode = 1; /* No provider, SQL, input, path or key leaves stderr. */ }
  finally { clearTimeout(timer); frames.close(); input.destroy(); }
}

// The SSH supervisor uses a fixed -e entry; tests may import without launching.
if (import.meta.main ?? (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href))
  await main();
