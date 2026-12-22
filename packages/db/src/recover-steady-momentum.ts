import { constants } from "node:fs";
import { open, readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { createClient } from "./client";
import { AmbiguousRansRetryRefused, prepareSteadyMomentumReopen } from "./progressive-ambiguous-rans-retry";
import { parseReportJson } from "./progressive-report-archive";
import { FieldClockRefused } from "./steady-field-endpoint";
import { AmbiguousRansForceGenerationRecoveryRefused, withdrawStaleRansFields, withdrawSteadyMomentum } from "./recover-ambiguous-rans-force-generations";

async function inputFile(path: string) {
  const bytes = await readFile(path);
  if (bytes.length > 4_194_304) throw new AmbiguousRansForceGenerationRecoveryRefused("Input exceeds 4 MiB");
  return JSON.parse(bytes.toString("utf8"));
}

async function fieldFile(path: string) {
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = await file.stat();
    if (!stat.isFile() || !stat.size || stat.size > 32 * 1024 * 1024)
      throw new FieldClockRefused("Supply a bounded field witness file (32 MiB maximum)");
    const bytes = Buffer.alloc(stat.size + 1);
    let offset = 0;
    while (offset < bytes.length) {
      const { bytesRead } = await file.read(bytes, offset, bytes.length - offset, offset);
      if (!bytesRead) break;
      offset += bytesRead;
    }
    if (offset !== stat.size) throw new FieldClockRefused("Field witness file changed");
    const text = bytes.toString("utf8", 0, offset);
    parseReportJson(text);
    return JSON.parse(text);
  } finally { await file.close(); }
}

async function main() {
  const [mode, inputPath, verificationPath, ...extra] = process.argv.slice(2);
  const fields = mode === "--preview-fields" || mode === "--apply-fields";
  const apply = mode === "--apply" || mode === "--apply-fields";
  const prepare = mode === "--prepare-reopen";
  if (!inputPath || extra.length || (prepare || fields ? !verificationPath : mode !== "--preview" && !apply || verificationPath !== undefined))
    throw new AmbiguousRansForceGenerationRecoveryRefused(
      "Use --preview SELECTION_JSON | --apply MANIFEST_JSON | --prepare-reopen SELECTION_JSON ENGINE_VERIFICATION_JSON | " +
      "--preview-fields SELECTION_JSON MEMBERS_JSON | --apply-fields MANIFEST_JSON MEMBERS_JSON");
  const input = await inputFile(inputPath);
  const proof = prepare ? await inputFile(verificationPath!) : undefined;
  const members = fields ? await fieldFile(verificationPath!) : undefined;
  const { db, sql: connection } = createClient({ max: 1,
    ...(!apply ? { connection: { default_transaction_read_only: "on" } } : {}) });
  try {
    const result = prepare ? await prepareSteadyMomentumReopen(db, input, proof)
      : fields ? await withdrawStaleRansFields(db, apply ? input.selection : input, members, apply ? { apply: true, manifest: input } : {})
      : await withdrawSteadyMomentum(db, apply ? input.selection : input, apply ? { apply: true, manifest: input } : {});
    console.log(JSON.stringify(result));
  } finally {
    await connection.end();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    console.error(error instanceof AmbiguousRansForceGenerationRecoveryRefused || error instanceof AmbiguousRansRetryRefused ||
      error instanceof FieldClockRefused ? error.message : "Momentum repair failed. Review the exact inputs privately and preview again.");
    process.exitCode = 1;
  });
}
