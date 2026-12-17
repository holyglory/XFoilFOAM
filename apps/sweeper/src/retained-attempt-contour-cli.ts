/** Offline, hub-only operator command. Does not launch a sweeper, contact the
 * source solver, discover candidates, repair media, or publish a result.
 *
 * Inventory JSON: RetainedContourImportInventory (input evidence only).
 * stdout: typed dry-run/apply/readback receipt (output evidence only).
 * Apply --signature is the dry-run receipt.signature. Readback --receipt is a
 * saved apply receipt; its exact registration pins every immutable object.
 * No source PNG bytes, credentials, URLs or local paths enter stdout receipts.
 */
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs, TextDecoder } from "node:util";
import {
  applyRetainedAttemptContourImport, dryRunRetainedAttemptContourImport, readbackRetainedAttemptContourImport,
  type RetainedContourApplyReceipt, type RetainedContourImportInventory,
} from "./retained-attempt-contour-import";
import { RetainedAttemptContourGcsStore } from "./retained-attempt-contour-gcs";
import { RetainedContourOperatorError, parseRetainedContourOperatorJson } from "./retained-attempt-contour-error";
import { RetainedAttemptContourConflict } from "@aerodb/db/retained-attempt-contours";

const HELP = `retained-attempt-contour-cli.ts dry-run --inventory FILE --source-root DIR --bucket PRIVATE_BUCKET --hub-account ACCOUNT
retained-attempt-contour-cli.ts apply --inventory FILE --source-root DIR --bucket PRIVATE_BUCKET --hub-account ACCOUNT --signature DRY_RUN_SHA256
retained-attempt-contour-cli.ts readback --receipt APPLIED_RECEIPT_FILE --bucket PRIVATE_BUCKET --hub-account ACCOUNT

One eight-PNG original HZ inventory for one existing private storageOnly receipt
in the current hub campaign. source-root contains the exact original jobs/...
tree and source manifest. Legacy inventory: {version:1,input,mediaProofs}; those
proofs select original media identity records in the retained signed documents.
Registered worker inventory: {version:1,input,sourceProof:{kind:"registered-worker-source",sourceSha256}}.
Use the unchanged input exported by the authenticated worker and the sourceSha256
issued by the hub's metadata-only retained-contour-source POST. The hub must
already hold that exact immutable source; a CLI assertion cannot create it.
Readback revalidates the current owner, receipt, bound generation and source SHA.
ACCOUNT is the confirmed hub workload account name, never a credential file.
Requires the existing hub runtime/database configuration and private bucket.
Receipts go to stdout. This command never modifies scheduling or solver results.`;

async function operatorJson(path: string) {
  const file = await open(resolve(path), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const before = await file.stat();
    if (!before.isFile() || before.size <= 0 || before.size > 160 * 1024) throw new Error("Operator JSON must be one bounded regular file");
    const bytes = Buffer.alloc(before.size + 1);
    let size = 0;
    while (size < bytes.length) {
      const read = await file.read(bytes, size, bytes.length - size, size);
      if (read.bytesRead === 0) break;
      size += read.bytesRead;
    }
    const after = await file.stat();
    if (size !== before.size || before.ino !== after.ino || before.dev !== after.dev ||
      before.size !== after.size || before.mtimeMs !== after.mtimeMs || before.ctimeMs !== after.ctimeMs)
      throw new Error("Operator JSON changed while reading");
    return parseRetainedContourOperatorJson(new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, size)));
  } finally {
    await file.close();
  }
}

export async function retainedAttemptContourCli(args = process.argv.slice(2), report: (receipt: unknown) => void = (receipt) => console.log(JSON.stringify(receipt))) {
  if (args.length === 1 && args[0] === "--help") {
    console.log(HELP);
    return;
  }
  const { values, positionals } = parseArgs({ args, allowPositionals: true, strict: true,
    options: { inventory: { type: "string" }, "source-root": { type: "string" }, bucket: { type: "string" },
      "hub-account": { type: "string" }, signature: { type: "string" }, receipt: { type: "string" } } });
  const [mode] = positionals;
  if (positionals.length !== 1 || !["dry-run", "apply", "readback"].includes(mode!) ||
    !values.bucket || !values["hub-account"] ||
    (mode === "readback" ? (!values.receipt || values.inventory !== undefined || values["source-root"] !== undefined || values.signature !== undefined) :
      (!values.inventory || !values["source-root"] || values.receipt !== undefined ||
        (mode === "apply" ? !values.signature || !/^[a-f0-9]{64}$/.test(values.signature) : values.signature !== undefined))))
    throw new RetainedContourOperatorError("inventory-conflict", "Invalid retained contour command; use --help");

  // Configuration is only loaded after parsing. There is no daemon, watch,
  // automatic retry, deployment, key-file option or source-solver transport.
  const { assertProgressiveStorageEvidenceRecoveryRole } = await import("@aerodb/db/progressive-storage-recovery-scope");
  assertProgressiveStorageEvidenceRecoveryRole();
  const { createClient } = await import("@aerodb/db/client");
  const { installProgressiveReportArchiveReader } = await import("@aerodb/db/progressive-report-reader");
  const { ProgressiveReportArchiveStore } = await import("./progressive-report-archive-store");
  const { sweeperAttemptArchiveReader } = await import("./attempt-evidence-consumer-reader");
  const evidenceBucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
  if (!evidenceBucket) throw new Error("Existing hub evidence archive reader is not configured");
  if (values.bucket !== evidenceBucket)
    throw new RetainedContourOperatorError("private-storage-conflict", "Destination must match the existing hub evidence bucket used by the exact-attempt admin reader");
  installProgressiveReportArchiveReader(new ProgressiveReportArchiveStore(evidenceBucket));
  const client = createClient({ max: 1, connection: { application_name: "retained-contour-operator",
    statement_timeout: "20s", lock_timeout: "2s" } });
  const store = new RetainedAttemptContourGcsStore(values.bucket, values["hub-account"]);
  const readers = { attemptReader: sweeperAttemptArchiveReader() };
  const abort = new AbortController();
  const stop = () => abort.abort();
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
  try {
    if (mode === "readback") {
      const receipt = await operatorJson(values.receipt!) as RetainedContourApplyReceipt;
      if (!receipt || typeof receipt !== "object" || Array.isArray(receipt) || receipt.version !== 1 ||
        receipt.kind !== "retained-attempt-contour-applied" || typeof receipt.inserted !== "boolean" ||
        typeof receipt.dryRunSignature !== "string" || !/^[a-f0-9]{64}$/.test(receipt.dryRunSignature) ||
        Object.keys(receipt).length !== 6 || !["version", "kind", "dryRunSignature", "inserted", "registration", "readback"].every((key) => Object.hasOwn(receipt, key)))
        throw new RetainedContourOperatorError("inventory-conflict", "Readback requires the typed apply output receipt");
      report(await readbackRetainedAttemptContourImport(client.db, receipt.registration, store, readers, abort.signal));
    } else {
      const inventory = await operatorJson(values.inventory!) as RetainedContourImportInventory;
      const options = { sourceRoot: values["source-root"]!, store, readers, signal: abort.signal };
      report(mode === "dry-run" ? await dryRunRetainedAttemptContourImport(client.db, inventory, options) :
        await applyRetainedAttemptContourImport(client.db, inventory, values.signature!, options));
    }
  } finally {
    process.removeListener("SIGINT", stop);
    process.removeListener("SIGTERM", stop);
    installProgressiveReportArchiveReader(null);
    await client.sql.end({ timeout: 2 });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  retainedAttemptContourCli().catch((error: unknown) => {
    // Transport/database exceptions may contain private URLs or connection
    // details. No raw error, stack, upstream payload or credential is printed.
    const known = error instanceof RetainedContourOperatorError || error instanceof RetainedAttemptContourConflict;
    console.error(JSON.stringify({ version: 1, kind: "retained-attempt-contour-error", result: "incomplete",
      code: error instanceof RetainedContourOperatorError ? error.code : error instanceof RetainedAttemptContourConflict ? "ownership-conflict" : "operation-failed",
      message: known ? error.message : "Contour import/readback failed; no complete success receipt was issued.",
      custody: "Private objects or an immutable registration may already exist; solver history is preserved." }));
    process.exitCode = 1;
  });
}
