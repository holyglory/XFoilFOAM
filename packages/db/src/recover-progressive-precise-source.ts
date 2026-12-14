import { readFile } from "node:fs/promises";
import { createClient } from "./client";
import { recoverProgressivePreciseSource, type PreciseSourceRecoveryManifest,
  type PreciseSourceRecoverySelection } from "./progressive-precise-source-recovery";
import type { SavedCheckpointConfirmation } from "./progressive-unused-checkpoint-rearm";

// Separate from the unchanged campaign-wide command and its 512-unit guard.
// Preview never writes. Apply requires that exact preview and separate source
// inspection; neither mode contacts an engine or changes scheduling settings.
const [mode, inputPath, ...extra] = process.argv.slice(2);
if (!["--preview", "--apply"].includes(mode) || !inputPath || extra.length)
  throw new Error("Usage: recover-progressive-precise-source --preview SELECTION_JSON | --apply REVIEWED_RECOVERY_JSON");
const bytes = await readFile(inputPath);
if (bytes.length > 65536) throw new Error("Recovery input exceeds 64 KiB");
const input = JSON.parse(bytes.toString("utf8"));
const apply = mode === "--apply";
if (apply && (!input || Object.keys(input).sort().join(",") !== "checkpoints,manifest"))
  throw new Error("Apply requires exactly the reviewed manifest and separate checkpoint confirmations");
const { db, sql } = createClient({ max: 1,
  ...(!apply ? { connection: { default_transaction_read_only: "on" } } : {}) });
try {
  const result = await recoverProgressivePreciseSource(db,
    apply ? (input.manifest as PreciseSourceRecoveryManifest)?.selection : input as PreciseSourceRecoverySelection,
    apply ? { apply: true, manifest: input.manifest,
      checkpoints: input.checkpoints as SavedCheckpointConfirmation[] } : {});
  console.log(JSON.stringify(result));
} finally {
  await sql.end();
}
