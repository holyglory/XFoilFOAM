import { readFile } from "node:fs/promises";
import { createClient } from "./client";
import { LEGACY_CHECKPOINT_REARM, PRECISE_SAME_OWNER_CHECKPOINT_REARM } from "./progressive-legacy-checkpoint-rearm";
import {
  rearmUnusedProgressiveCheckpoint,
  type SavedCheckpointConfirmation,
  type UnusedCheckpointManifest,
  type UnusedCheckpointSelection,
} from "./progressive-unused-checkpoint-rearm";

// Preview: --preview selection.json (UnusedCheckpointSelection).
// Apply: --apply recovery.json ({ manifest: reviewedPreview.manifest,
// checkpoint: SavedCheckpointConfirmation }). Never constructs usability proof.
// Cross-host recovery authenticates archived signed reports through the configured
// hub reader before its recovery transaction; a compact header is not zero-work proof.
// Run only with an operator-selected DB. Closed-proof apply invokes the fixed
// deployed staging verifier; it never runs CFD, restores the original archive,
// claims a job or changes scheduling settings. Affordability is separately
// measured and retained by the operator before explicit application.
const [mode, inputPath, ...extra] = process.argv.slice(2);
if (!["--preview", "--apply"].includes(mode) || !inputPath || extra.length)
  throw new Error("Usage: recover-progressive-unused-checkpoint --preview SELECTION_JSON | --apply REVIEWED_RECOVERY_JSON");
const bytes = await readFile(inputPath);
if (bytes.length > 65536) throw new Error("Recovery input exceeds 64 KiB");
const input = JSON.parse(bytes.toString("utf8"));
const apply = mode === "--apply";
if (apply && (!input || Object.keys(input).sort().join(",") !== "checkpoint,manifest"))
  throw new Error("Apply requires exactly the reviewed manifest and separate operator checkpoint confirmation");
const selection = apply ? (input.manifest as UnusedCheckpointManifest)?.selection : input as UnusedCheckpointSelection;
let verifyLegacyCheckpoint: import("./progressive-legacy-checkpoint-rearm").LegacyCheckpointLiveVerifier | undefined;
if (selection?.recoveryKind === undefined || selection?.recoveryKind === LEGACY_CHECKPOINT_REARM ||
    selection?.recoveryKind === PRECISE_SAME_OWNER_CHECKPOINT_REARM) {
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "hub" || !process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim())
    throw new Error("Checkpoint recovery requires the configured hub and canonical report archive reader");
  const { ProgressiveReportArchiveStore } = await import("../../../apps/sweeper/src/progressive-report-archive-store");
  const { installProgressiveReportArchiveReader } = await import("./progressive-report-reader");
  const bucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET.trim();
  const store = new ProgressiveReportArchiveStore(bucket);
  installProgressiveReportArchiveReader({read:(identity)=>{
    if(identity.bucket!==bucket)throw new Error("Checkpoint report belongs to another archive bucket");
    return store.read(identity);
  }});
  if (apply && selection?.recoveryKind !== undefined)
    ({ verifyLegacyCheckpointLive: verifyLegacyCheckpoint } = await import("./progressive-legacy-checkpoint-live"));
}
const { db, sql } = createClient({ max: 1,
  ...(!apply ? { connection: { default_transaction_read_only: "on" } } : {}) });
try {
  const result = apply
    ? await rearmUnusedProgressiveCheckpoint(db, (input.manifest as UnusedCheckpointManifest)?.selection,
      { apply: true, manifest: input.manifest as UnusedCheckpointManifest, checkpoint: input.checkpoint as SavedCheckpointConfirmation, verifyLegacyCheckpoint })
    : await rearmUnusedProgressiveCheckpoint(db, input as UnusedCheckpointSelection);
  console.log(JSON.stringify(result));
} finally {
  await sql.end();
}
