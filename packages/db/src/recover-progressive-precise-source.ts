import { open } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import type { AttemptEvidenceArchiveReader } from "./attempt-evidence-reader";
import { createClient } from "./client";
import { recoverProgressivePreciseSource, type PreciseSourceRecoveryManifest,
  type PreciseSourceRecoverySelection } from "./progressive-precise-source-recovery";
import type { SavedCheckpointConfirmation } from "./progressive-unused-checkpoint-rearm";

// Separate from the unchanged campaign-wide command and its 512-unit guard.
// Preview never writes. Apply requires that exact preview and separate source
// inspection; neither mode contacts an engine or changes scheduling settings.
// The DB-only entry remains usable for inline evidence. The canonical sweeper
// entry supplies archive access in code, never through an operator JSON file.
export async function runRecoverProgressivePreciseSourceCli(argv = process.argv.slice(2),
  options: { archiveReader?: AttemptEvidenceArchiveReader } = {}) {
  const [mode, inputPath, ...extra] = argv;
  if (!["--preview", "--apply"].includes(mode) || !inputPath || extra.length)
    throw new Error("Usage: recover-progressive-precise-source --preview SELECTION_JSON | --apply REVIEWED_RECOVERY_JSON");
  const file = await open(inputPath, "r");
  const bytes = Buffer.alloc(65537);
  let length = 0;
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.size > 65536) throw new Error("Recovery input must be a regular file of at most 64 KiB");
    while (length < bytes.length) {
      const { bytesRead } = await file.read(bytes, length, bytes.length - length, length);
      if (!bytesRead) break;
      length += bytesRead;
    }
    if (length > 65536) throw new Error("Recovery input exceeds 64 KiB");
  } finally {
    await file.close();
  }
  const input = JSON.parse(bytes.toString("utf8", 0, length));
  const apply = mode === "--apply";
  if (apply && (!input || Object.keys(input).sort().join(",") !== "checkpoints,manifest"))
    throw new Error("Apply requires exactly the reviewed manifest and separate checkpoint confirmations");
  const { db, sql } = createClient({ max: 1, connection: {
    statement_timeout: "15s", lock_timeout: "2s",
    ...(!apply ? { default_transaction_read_only: "on" } : {}),
  } });
  try {
    const result = await recoverProgressivePreciseSource(db,
      apply ? (input.manifest as PreciseSourceRecoveryManifest)?.selection : input as PreciseSourceRecoverySelection,
      { ...options, ...(apply ? { apply: true, manifest: input.manifest,
        checkpoints: input.checkpoints as SavedCheckpointConfirmation[] } : {}) });
    console.log(JSON.stringify(result));
  } finally {
    await sql.end();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  await runRecoverProgressivePreciseSourceCli();
