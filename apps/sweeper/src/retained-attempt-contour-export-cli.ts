/** Operator entry point, never a daemon, scanner, renderer or file transport.
 * Run on the registered source worker with its existing runtime configuration.
 * Preview writes the exact metadata-only inventory to a NEW private file.
 * Apply must use that file and the exact printed preview signature. Source
 * files are transported separately by the operator's controlled channel.
 */
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import type { RetainedAttemptContourScopeInput } from "@aerodb/db/retained-attempt-contours";
import {
  applyRetainedAttemptContourExport, dryRunRetainedAttemptContourExport,
  type RetainedAttemptContourExportInventory, type RetainedAttemptContourExportRequest,
} from "./retained-attempt-contour-export";
import {
  MAX_RETAINED_CONTOUR_EXPORT_JSON_BYTES, parseRetainedContourExportJson, readRetainedContourExportFile,
  requireRetainedContourExport, writeRetainedContourExportInventory,
} from "./retained-attempt-contour-export-io";
import { RetainedContourOperatorError } from "./retained-attempt-contour-error";

const HELP = `retained-attempt-contour-export-cli.ts dry-run --execution-id UUID --remote-attempt-id UUID --hub-scope FILE --source-root DIR --inventory NEW_FILE --operation-id UUID --actor TEXT --reason TEXT [--worker-report FILE]
retained-attempt-contour-export-cli.ts apply --execution-id UUID --remote-attempt-id UUID --hub-scope FILE --source-root DIR --inventory PREVIEW_FILE --operation-id UUID --actor TEXT --reason TEXT --signature PREVIEW_SHA256 [--worker-report FILE]

Run only on the existing registered remote-solver deployment. No credentials,
URL, worker identity, image path, checksum or metadata override is accepted.
The configured upstream and existing solver token come from the worker DB.

Required arguments:
  execution-id       Exact existing HZ job/execution UUID; no discovery mode.
  remote-attempt-id  Exact existing selected HZ result-attempt UUID.
  hub-scope          Private JSON file containing RetainedAttemptContourScopeInput:
                     campaign/result/attempt/source instance/execution token,
                     original delivery, storageOnly receipt, signed archive
                     custody contents, canonical source-manifest identity.
                     These selectors are checked against HZ's stored receipts;
                     the hub independently verifies its canonical membership.
  source-root        Absolute existing mounted data root containing jobs/...
  inventory          Absolute private output path (dry-run creates exclusively),
                     or that unchanged private file (apply). Contains exactly
                     {version:1,input:RetainedAttemptContourImportInput}, eight
                     original media identities and metadata, never image bytes.
  operation-id       Stable operator operation UUID, reused on apply.
  actor, reason      Explicit provenance, reused unchanged on apply.
  signature         Apply only: exact dry-run receipt.signature.
  worker-report     Only when the original worker report row is archived:
                     absolute offline full report, verified against its stored
                     signature; never fetched automatically.

Files use exact absolute paths without symlinks. Scope and inventory files and
their parent directories must be operator-owned and private (0600/0700).
Dry-run makes no upstream HTTP request and never writes solver data. Apply
posts metadata only to the configured upstream's exact retained-contour-source
route; it never uploads PNG bytes. stdout contains only a typed receipt, never
credentials, private paths, upstream URLs or raw transport errors.`;

export async function retainedAttemptContourExportCli(args = process.argv.slice(2),
  report: (receipt: unknown) => void = receipt => console.log(JSON.stringify(receipt))) {
  if (args.length === 1 && args[0] === "--help") { console.log(HELP); return; }
  const { values, positionals } = parseArgs({ args, allowPositionals: true, strict: true, options: {
    "execution-id": { type: "string" }, "remote-attempt-id": { type: "string" }, "hub-scope": { type: "string" },
    "source-root": { type: "string" }, inventory: { type: "string" }, "operation-id": { type: "string" },
    actor: { type: "string" }, reason: { type: "string" }, signature: { type: "string" }, "worker-report": { type: "string" },
  } });
  const [mode] = positionals;
  requireRetainedContourExport(positionals.length === 1 && ["dry-run", "apply"].includes(mode!) &&
    values["execution-id"] && values["remote-attempt-id"] && values["hub-scope"] && values["source-root"] &&
    values.inventory && values["operation-id"] && values.actor && values.reason &&
    (mode === "apply" ? typeof values.signature === "string" && /^[a-f0-9]{64}$/.test(values.signature) : values.signature === undefined),
  "invalid command arguments; use --help");
  requireRetainedContourExport(process.env.AIRFOILFOAM_DEPLOYMENT_ROLE === "remote-solver", "requires the existing remote-solver deployment role");
  const abort = new AbortController();
  const signal = AbortSignal.any([abort.signal, AbortSignal.timeout(90_000)]);
  const stop = () => abort.abort();
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
  try {
    // Load only the configured worker database, after parsing. There is no
    // alternate connection, auth file, bootstrap key, cloud client or reader.
    const scope = parseRetainedContourExportJson(await readRetainedContourExportFile(values["hub-scope"]!,
      MAX_RETAINED_CONTOUR_EXPORT_JSON_BYTES, undefined, signal, true)) as RetainedAttemptContourScopeInput;
    const request: RetainedAttemptContourExportRequest = { executionId: values["execution-id"]!,
      remoteResultAttemptId: values["remote-attempt-id"]!, hubScope: scope,
      provenance: { operationId: values["operation-id"]!, actor: values.actor!, reason: values.reason! } };
    const options = { sourceRoot: values["source-root"]!, workerReportFile: values["worker-report"], signal };
    const { createClient } = await import("@aerodb/db/client");
    const client = createClient({ max: 1, connection: { application_name: "retained-contour-source-export",
      statement_timeout: "20s", lock_timeout: "2s" } });
    try {
      if (mode === "dry-run") {
        const prepared = await dryRunRetainedAttemptContourExport(client.db, request, options);
        await writeRetainedContourExportInventory(values.inventory!, prepared.inventory, signal);
        report(prepared.receipt);
      } else {
        const inventory = parseRetainedContourExportJson(await readRetainedContourExportFile(values.inventory!,
          MAX_RETAINED_CONTOUR_EXPORT_JSON_BYTES, undefined, signal, true)) as RetainedAttemptContourExportInventory;
        report(await applyRetainedAttemptContourExport(client.db, request, inventory, values.signature!, options));
      }
    } finally { await client.sql.end({ timeout: 2 }); }
  } finally {
    process.removeListener("SIGINT", stop);
    process.removeListener("SIGTERM", stop);
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  retainedAttemptContourExportCli().catch((error: unknown) => {
    // Arbitrary errors can contain database credentials, URLs or response
    // bodies. Only our own static authored error messages are safe to print.
    console.error(JSON.stringify({ version: 1, kind: "retained-attempt-contour-export-error", result: "incomplete",
      code: error instanceof RetainedContourOperatorError ? error.code : "operation-failed",
      message: error instanceof RetainedContourOperatorError ? error.message :
        "Exact source export failed; no complete success receipt was issued.",
      custody: "An interrupted apply may already have registered its exact immutable source; retain the inventory for an identical retry." }));
    process.exitCode = 1;
  });
}
