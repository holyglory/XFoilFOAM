import { readFile } from "node:fs/promises";
import { createClient } from "./client";
import { recoverUnusedProgressiveMaterialClaim, type UnusedMaterialClaimManifest, type UnusedMaterialClaimSelection } from "./progressive-unused-material-claim";

// One explicitly selected cell per invocation. Preview emits the complete
// reviewed manifest; apply accepts that exact manifest. Neither mode requeues
// work, changes budgets, controls engines or changes the admission settings.
const [mode, inputPath, ...extra] = process.argv.slice(2);
if (!["--preview", "--apply"].includes(mode) || !inputPath || extra.length)
  throw new Error("Usage: recover-progressive-unused-material-claim --preview SELECTION_JSON | --apply MANIFEST_JSON");
const bytes = await readFile(inputPath);
if (bytes.length > 65536) throw new Error("Recovery input exceeds 64 KiB");
const input = JSON.parse(bytes.toString("utf8"));
const apply = mode === "--apply";
if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "hub" || !process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim())
  throw new Error("Unused material recovery requires the configured hub and canonical report archive reader");
const { ProgressiveReportArchiveStore } = await import("../../../apps/sweeper/src/progressive-report-archive-store");
const { installProgressiveReportArchiveReader } = await import("./progressive-report-reader");
const bucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET.trim();
const store = new ProgressiveReportArchiveStore(bucket);
installProgressiveReportArchiveReader({ read: identity => {
  if (identity.bucket !== bucket) throw new Error("Report belongs to another archive bucket");
  return store.read(identity);
}, visitRemoteJsonl: (root, owner, visit, signal) => store.visitRemoteJsonl(root, owner, visit, signal) });
const { db, sql } = createClient({ max: 1,
  ...(!apply ? { connection: { default_transaction_read_only: "on" } } : {}) });
try {
  const manifest = apply ? input as UnusedMaterialClaimManifest : undefined;
  const selection = apply ? (input as UnusedMaterialClaimManifest).selection : input as UnusedMaterialClaimSelection;
  console.log(JSON.stringify(await recoverUnusedProgressiveMaterialClaim(db, selection, { apply, manifest })));
} finally {
  installProgressiveReportArchiveReader(null);
  await sql.end();
}
