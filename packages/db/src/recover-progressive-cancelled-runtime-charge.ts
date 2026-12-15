import { readFile } from "node:fs/promises";
import { createClient } from "./client";
import { recoverProgressiveCancelledRuntimeCharge, type CancelledRuntimeChargeManifest,
  type CancelledRuntimeChargeSelection } from "./progressive-cancelled-runtime-charge";

// One original case per invocation. Preview is read-only; apply consumes that
// exact manifest. No engine control, requeue, policy or evidence mutation.
const [mode,inputPath,...extra] = process.argv.slice(2);
if (!["--preview","--apply"].includes(mode) || !inputPath || extra.length)
  throw new Error("Usage: recover-progressive-cancelled-runtime-charge --preview SELECTION_JSON | --apply MANIFEST_JSON");
const bytes = await readFile(inputPath);
if (bytes.length > 65536) throw new Error("Recovery input exceeds 64 KiB");
const input = JSON.parse(bytes.toString("utf8"));
const apply = mode === "--apply";
if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "hub")
  throw new Error("Cancelled runtime accounting recovery requires the configured hub");
const { installProgressiveReportArchiveReader } = await import("./progressive-report-reader");
const bucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
if (bucket) {
  const { ProgressiveReportArchiveStore } = await import("../../../apps/sweeper/src/progressive-report-archive-store");
  const store = new ProgressiveReportArchiveStore(bucket);
  installProgressiveReportArchiveReader({ read:identity => {
    if (identity.bucket !== bucket) throw new Error("Report belongs to another archive bucket");
    return store.read(identity);
  } });
}
const { db,sql } = createClient({ max:1,
  ...(!apply ? { connection:{ default_transaction_read_only:"on" } } : {}) });
try {
  const manifest = apply ? input as CancelledRuntimeChargeManifest : undefined;
  const chosen = apply ? (input as CancelledRuntimeChargeManifest).selection : input as CancelledRuntimeChargeSelection;
  console.log(JSON.stringify(await recoverProgressiveCancelledRuntimeCharge(db,chosen,{ apply,manifest })));
} finally {
  installProgressiveReportArchiveReader(null);
  await sql.end();
}
