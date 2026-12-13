import { readFile } from "node:fs/promises";
import { createClient } from "./client";
import {
  rearmUnusedProgressiveCheckpoint,
  type SavedCheckpointConfirmation,
  type UnusedCheckpointManifest,
  type UnusedCheckpointSelection,
} from "./progressive-unused-checkpoint-rearm";

// Preview: --preview selection.json (UnusedCheckpointSelection).
// Apply: --apply recovery.json ({ manifest: reviewedPreview.manifest,
// checkpoint: SavedCheckpointConfirmation }). Never constructs usability proof.
// Run only with an operator-selected DB; this command never contacts an engine,
// copies files, restores evidence, claims a job or changes scheduling settings.
const [mode, inputPath, ...extra] = process.argv.slice(2);
if (!["--preview", "--apply"].includes(mode) || !inputPath || extra.length)
  throw new Error("Usage: recover-progressive-unused-checkpoint --preview SELECTION_JSON | --apply REVIEWED_RECOVERY_JSON");
const bytes = await readFile(inputPath);
if (bytes.length > 65536) throw new Error("Recovery input exceeds 64 KiB");
const input = JSON.parse(bytes.toString("utf8"));
const apply = mode === "--apply";
if (apply && (!input || Object.keys(input).sort().join(",") !== "checkpoint,manifest"))
  throw new Error("Apply requires exactly the reviewed manifest and separate operator checkpoint confirmation");
const { db, sql } = createClient({ max: 1,
  ...(!apply ? { connection: { default_transaction_read_only: "on" } } : {}) });
try {
  const result = apply
    ? await rearmUnusedProgressiveCheckpoint(db, (input.manifest as UnusedCheckpointManifest)?.selection,
      { apply: true, manifest: input.manifest as UnusedCheckpointManifest, checkpoint: input.checkpoint as SavedCheckpointConfirmation })
    : await rearmUnusedProgressiveCheckpoint(db, input as UnusedCheckpointSelection);
  console.log(JSON.stringify(result));
} finally {
  await sql.end();
}
