import { createHash, createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import type { DB } from "@aerodb/db";
import {
  heldUnpackedCustody,
  type HeldUnpackedAcknowledgement,
  type HeldUnpackedCustodyInput,
  type HeldUnpackedPlan,
  type HeldUnpackedRemoved,
  type HeldUnpackedScope,
} from "./held-unpacked-custody";

const SHA = /^[a-f0-9]{64}$/;
const PLAN_FIELDS = "state scopeSha256 planSha256 duplicateBytes duplicateCount removedBytes";
const FRAME_BYTES = 128 * 1024; // The enclosing private-pipe reader also caps bytes before parsing, plus one LF.
const RESTORE_AGE_MS = 10 * 60 * 1000;
const EXCHANGE_TIMEOUT_MS = 30 * 60 * 1000;

type PeerInput = Omit<HeldUnpackedCustodyInput, "plan"> & { plan?: HeldUnpackedPlan };
type Witness = { path: string; byteSize: number; sha256: string };
// The pipe wrapper writes Python-compatible canonical JSON plus one LF and
// rejects duplicate keys, oversized/raw non-ASCII lines and extra responses
// before parsing. This object boundary cannot verify the original wire bytes.
type Exchange = (signedFrame: object) => Promise<unknown>;

function requireProof(ok: unknown): asserts ok {
  if (!ok) throw Error("Held unpacked peer refused; source custody remains required");
}

function exact(value: unknown, fields: string): value is Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)
    || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) return false;
  const keys = fields.split(" ");
  return Reflect.ownKeys(value).length === keys.length && keys.every(key => {
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    return descriptor?.enumerable === true && Object.hasOwn(descriptor, "value");
  });
}

/** Ordinal sorted, compact ASCII JSON. Number spelling follows the approved
 * Python scope JSON, including integer angles and two-digit small exponents.
 * Reject getters, custom prototypes, sparse arrays, cycles and non-JSON values
 * before detaching anything supplied by the relay. There is no toJSON hook. */
function canonical(value: unknown): string {
  const ancestors = new Set<object>();
  let nodes = 0, bytes = 0;
  const take = (text: string) => {
    bytes += text.length;
    requireProof(bytes <= FRAME_BYTES);
    return text;
  };
  const string = (text: string) => {
    requireProof(text.length <= FRAME_BYTES && /^[\x20-\x7e]*$/.test(text));
    return take(JSON.stringify(text));
  };
  const visit = (item: unknown, depth: number): string => {
    requireProof(++nodes <= 8192 && depth <= 32);
    if (typeof item === "string") return string(item);
    if (item === null || typeof item === "boolean") return take(JSON.stringify(item));
    if (typeof item === "number") {
      requireProof(Number.isFinite(item) && !Object.is(item, -0) && Math.abs(item) <= Number.MAX_SAFE_INTEGER);
      if (Number.isInteger(item)) return take(String(item));
      const text = Math.abs(item) < 1e-4 ? item.toExponential() : JSON.stringify(item);
      return take(text.replace(/e([+-]?)([0-9]+)$/, (_, sign: string, digits: string) =>
        `e${sign || "+"}${digits.padStart(2, "0")}`));
    }
    requireProof(item !== null && typeof item === "object" && !ancestors.has(item));
    ancestors.add(item);
    let result: string;
    if (Array.isArray(item)) {
      requireProof(Object.getPrototypeOf(item) === Array.prototype && item.length <= 8192
        && Reflect.ownKeys(item).length === item.length + 1);
      const values: string[] = [];
      for (let index = 0; index < item.length; index++) {
        const descriptor = Object.getOwnPropertyDescriptor(item, String(index));
        requireProof(descriptor?.enumerable === true && Object.hasOwn(descriptor, "value"));
        values.push(visit(descriptor.value, depth + 1));
      }
      take("[]" + ",".repeat(Math.max(0, values.length - 1)));
      result = `[${values.join(",")}]`;
    } else {
      requireProof([Object.prototype, null].includes(Object.getPrototypeOf(item)));
      const keys = Reflect.ownKeys(item);
      requireProof(keys.length <= 8192 && keys.every(key => typeof key === "string"));
      const values = (keys as string[]).sort().map(key => {
        const descriptor = Object.getOwnPropertyDescriptor(item, key)!;
        requireProof(descriptor.enumerable && Object.hasOwn(descriptor, "value"));
        return string(key) + take(":") + visit(descriptor.value, depth + 1);
      });
      take("{}" + ",".repeat(Math.max(0, values.length - 1)));
      result = `{${values.join(",")}}`;
    }
    ancestors.delete(item);
    return result;
  };
  return visit(value, 0);
}

function freeze<T>(value: T): T {
  if (value && typeof value === "object") {
    for (const child of Object.values(value)) freeze(child);
    Object.freeze(value);
  }
  return value;
}

function snapshot<T>(value: T): T { return freeze(JSON.parse(canonical(value)) as T); }
function sha(value: unknown): value is string { return typeof value === "string" && SHA.test(value); }
function positive(value: unknown): value is number { return Number.isSafeInteger(value) && Number(value) > 0; }
function same(left: unknown, right: unknown) { return canonical(left) === canonical(right); }

function fresh(input: PeerInput) {
  const receipt = input.receipt;
  requireProof(exact(receipt, "scopeSha256 archiveSha256 archiveBytes manifestSha256 manifestBytes generation proofGeneration receiptSha256 restoredAt"));
  for (const generation of [receipt.generation, receipt.proofGeneration])
    requireProof(typeof generation === "string" && /^[1-9][0-9]{0,19}$/.test(generation)
      && BigInt(generation) <= 18446744073709551615n);
  requireProof(typeof receipt.restoredAt === "string"
    && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])$/.test(receipt.restoredAt));
  const age = Date.now() - Date.parse(receipt.restoredAt);
  requireProof(Number.isFinite(age) && age >= 0 && age <= RESTORE_AGE_MS);
}

function plan(value: unknown, input: PeerInput): HeldUnpackedPlan {
  requireProof(exact(value, PLAN_FIELDS) && value.state === "planned" && value.scopeSha256 === input.scopeSha256
    && sha(value.planSha256) && positive(value.duplicateBytes) && positive(value.duplicateCount)
    && value.duplicateCount === input.scope.manifest.closedMemberCount - 1
    && value.duplicateBytes <= Math.min(input.scope.archive.tarByteSize, 256 * 1024 ** 3) && value.removedBytes === 0);
  return value as unknown as HeldUnpackedPlan;
}

function witnesses(value: unknown, scope: HeldUnpackedScope): Witness[] {
  requireProof(Array.isArray(value) && value.length >= 1 && value.length <= 2);
  const roots = new Set<string>(), prefix = scope.source.evidencePath + "/";
  for (const row of value) {
    requireProof(exact(row, "path byteSize sha256") && typeof row.path === "string" && row.path.startsWith(prefix)
      && !row.path.includes("\\") && row.path.split("/").every(part => part !== "" && part !== "." && part !== "..")
      && positive(row.byteSize) && row.byteSize <= scope.archive.tarByteSize && sha(row.sha256));
    const parts = row.path.slice(prefix.length).split("/"), root = parts[0]!;
    requireProof(parts.length >= 2 && ["openfoam", "time_directories"].includes(root) && !roots.has(root));
    roots.add(root);
  }
  return value as Witness[];
}

function summary(value: unknown, input: HeldUnpackedCustodyInput, verify: boolean): Witness[] {
  requireProof(exact(value, PLAN_FIELDS + " witness" + (verify ? " originalPlanSha256" : "")));
  if (verify) {
    requireProof(value.state === "verified" && value.scopeSha256 === input.scopeSha256 && sha(value.planSha256)
      && value.originalPlanSha256 === input.plan.planSha256
      && value.duplicateBytes === 0 && value.duplicateCount === 0 && value.removedBytes === 0);
  } else {
    const { witness: _witness, ...native } = value;
    requireProof(same(plan(native, input), input.plan));
  }
  return witnesses(value.witness, input.scope);
}

/** Operator-only export; importing this module starts no IO. No launch
 * interface, environment lookup or public acknowledgement. The parent owns pinned private pipes and read-only cloud
 * restoration. Only the worker and this process receive the UTF8 shared key.
 * An exchange failure is terminal; the durable applying fence is never reset. */
export async function runHeldUnpackedPeer(
  db: DB, input: PeerInput, exchange: Exchange, secret: string,
): Promise<{ plan: HeldUnpackedPlan; witness: Witness[]; ownerSha256: string; complete: boolean }> {
  let key: Buffer | undefined;
  try {
    input = snapshot(input);
    const hasPlan = Object.hasOwn(input, "plan"), hasOwner = Object.hasOwn(input, "expectedOwnerSha256");
    requireProof(exact(input, "mode scope scopeSha256 receipt" + (hasPlan ? " plan" : "") + (hasOwner ? " expectedOwnerSha256" : ""))
      && ["proof", "intent", "apply", "verify"].includes(input.mode)
      && (input.mode === "proof" || (hasPlan && sha(input.expectedOwnerSha256)))
      && (!hasOwner || sha(input.expectedOwnerSha256)) && typeof exchange === "function"
      && typeof secret === "string" && [...secret].length >= 32 && !/[\r\n]/.test(secret));
    requireProof(sha(input.scopeSha256) && Buffer.byteLength(canonical(input.scope) + "\n") <= 64 * 1024
      && createHash("sha256").update(canonical(input.scope) + "\n", "utf8").digest("hex") === input.scopeSha256);
    if (hasPlan) plan(input.plan, input);
    if (input.mode !== "verify") fresh(input);
    key = Buffer.from(secret, "utf8");
    const nonce = randomBytes(32).toString("hex"), used = new Set<string>();
    const mac = (method: string, body: object) => createHmac("sha256", key!)
      .update("held-peer-v1\n" + canonical({ nonce, method, body }), "utf8").digest("hex");
    const send = async (method: string, body: object, expected: string): Promise<Record<string, unknown>> => {
      requireProof(!used.has(method));
      used.add(method);
      const frame = snapshot({ nonce, method, body, mac: mac(method, body) });
      let timer: ReturnType<typeof setTimeout> | undefined;
      let response: unknown;
      try {
        response = await Promise.race([
          Promise.resolve().then(() => exchange(frame)),
          new Promise<never>((_, reject) => { timer = setTimeout(() => reject(Error("peer deadline")), EXCHANGE_TIMEOUT_MS); }),
        ]);
      } finally { if (timer !== undefined) clearTimeout(timer); }
      response = snapshot(response);
      requireProof(exact(response, "nonce method body mac") && response.nonce === nonce && response.method === expected
        && !used.has(expected) && sha(response.mac) && response.body !== null && typeof response.body === "object"
        && !Array.isArray(response.body));
      requireProof(timingSafeEqual(Buffer.from(response.mac, "hex"), Buffer.from(mac(expected, response.body), "hex")));
      used.add(expected);
      return response.body as Record<string, unknown>;
    };
    const operate = async (ack: Readonly<HeldUnpackedAcknowledgement>, guarded: HeldUnpackedCustodyInput, verify: boolean) => {
      const requested = await send(verify ? "verify" : "apply", { acknowledgement: ack }, "authorize");
      requireProof(exact(requested, "acknowledgement summary challenge") && same(requested.acknowledgement, ack)
        && sha(requested.challenge) && requested.challenge !== nonce);
      const witness = summary(requested.summary, guarded, verify);
      if (!verify) fresh(input);
      // Sign only the exact, authenticated locked callback and the acknowledgement
      // supplied by the custody guard; a relay echo has no independent authority.
      const response = await send("authorized", requested, verify ? "verified" : "applied");
      requireProof(exact(response, "result"));
      if (verify) {
        summary(response.result, guarded, true);
        requireProof(same(response.result, requested.summary));
      } else {
        requireProof(exact(response.result, PLAN_FIELDS + " witness"));
        const { witness: returned, ...removed } = response.result;
        requireProof(same(removed, { ...guarded.plan, state: "removed", removedBytes: guarded.plan.duplicateBytes })
          && same(witnesses(returned, guarded.scope), witness));
      }
      return { result: verify ? null : response.result as unknown as HeldUnpackedRemoved & { witness: Witness[] }, witness };
    };

    if (input.mode === "proof" || input.mode === "intent") {
      // Inspect a saved fence before a fresh native proof at intent. An
      // interrupted/partial apply can never be converted into a new intent.
      if (input.mode === "intent") {
        const before = await heldUnpackedCustody(db, { ...input, plan: input.plan!, mode: "proof" });
        requireProof(before.acknowledgement === null || before.acknowledgement.state === "intent");
      }
      const response = await send("plan", { scope: input.scope, scopeSha256: input.scopeSha256 }, "planned");
      requireProof(exact(response, "plan witness"));
      const pinned = plan(response.plan, input), witness = witnesses(response.witness, input.scope);
      requireProof(!hasPlan || same(pinned, input.plan));
      fresh(input); // Proof receipts, including proofGeneration, must still be fresh after native work.
      const guarded = { ...input, plan: pinned };
      const result = await heldUnpackedCustody(db, guarded);
      fresh(input);
      requireProof(result.acknowledgement === null || result.acknowledgement.state === "intent");
      return { plan: pinned, witness, ownerSha256: result.ownerSha256, complete: result.complete };
    }
    const guarded: HeldUnpackedCustodyInput = { ...input, plan: input.plan! };
    if (input.mode === "verify") {
      const checked = await heldUnpackedCustody(db, { ...guarded, mode: "verify" });
      requireProof(checked.complete && checked.acknowledgement?.state === "complete");
      const { witness } = await operate(checked.acknowledgement, guarded, true);
      const after = await heldUnpackedCustody(db, { ...guarded, mode: "verify" });
      requireProof(same(after.acknowledgement, checked.acknowledgement));
      return { plan: guarded.plan, witness, ownerSha256: after.ownerSha256, complete: after.complete };
    }
    let performed = false, witness: Witness[] | undefined;
    const checked = await heldUnpackedCustody(db, guarded, async ack => {
      requireProof(!performed);
      performed = true;
      const response = await operate(ack, guarded, false);
      requireProof(response.result);
      witness = response.witness;
      // Witnesses are required session proof, but never additional fields in
      // the exact native removal acknowledgement persisted by custody.
      const { witness: _witness, ...removed } = response.result;
      return removed;
    });
    requireProof(performed && witness && checked.complete); // Already complete requires explicit verify, never apply replay.
    return { plan: guarded.plan, witness, ownerSha256: checked.ownerSha256, complete: checked.complete };
  } catch {
    // Neither provider failures nor malformed relay values may expose secrets,
    // acknowledgements, file contents or untrusted exception messages.
    throw Error("Held unpacked peer refused; source custody remains required");
  } finally { key?.fill(0); }
}
