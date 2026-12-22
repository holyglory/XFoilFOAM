import { constants } from "node:fs";
import { open, readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { createClient } from "./client";
import { AmbiguousRansRetryRefused, prepareSteadyMomentumReopen } from "./progressive-ambiguous-rans-retry";
import { parseReportJson } from "./progressive-report-archive";
import { FieldClockRefused } from "./steady-field-endpoint";
import {
  AmbiguousRansForceGenerationRecoveryRefused, withdrawReusedSteadyMomentum,
  withdrawStaleRansFields, withdrawSteadyMomentum,
} from "./recover-ambiguous-rans-force-generations";

async function inputFile(path: string) {
  const bytes = await readFile(path);
  if (bytes.length > 4_194_304) throw new AmbiguousRansForceGenerationRecoveryRefused("Input exceeds 4 MiB");
  return JSON.parse(bytes.toString("utf8"));
}

async function witnessFile(path: string, maximum = 32 * 1024 * 1024) {
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = await file.stat();
    if (!stat.isFile() || !stat.size || stat.size > maximum)
      throw new FieldClockRefused("Supply a bounded regular witness file");
    const bytes = Buffer.alloc(stat.size + 1);
    let offset = 0;
    while (offset < bytes.length) {
      const { bytesRead } = await file.read(bytes, offset, bytes.length - offset, offset);
      if (!bytesRead) break;
      offset += bytesRead;
    }
    if (offset !== stat.size) throw new FieldClockRefused("Witness file changed");
    const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, offset));
    parseReportJson(text);
    return JSON.parse(text);
  } finally { await file.close(); }
}

async function main() {
  const [mode, inputPath, verificationPath, ...extra] = process.argv.slice(2);
  const fields = mode === "--preview-fields" || mode === "--apply-fields";
  const reuse = mode === "--preview-reuse" || mode === "--apply-reuse";
  const apply = mode === "--apply" || mode === "--apply-fields" || mode === "--apply-reuse";
  const prepare = mode === "--prepare-reopen";
  if (!inputPath || extra.length || (prepare || fields ? !verificationPath :
    verificationPath !== undefined || !reuse && mode !== "--preview" && mode !== "--apply"))
    throw new AmbiguousRansForceGenerationRecoveryRefused(
      "Use --preview SELECTION_JSON | --apply MANIFEST_JSON | --prepare-reopen SELECTION_JSON ENGINE_VERIFICATION_JSON | " +
      "--preview-fields SELECTION_JSON MEMBERS_JSON | --apply-fields MANIFEST_JSON MEMBERS_JSON | " +
      "--preview-reuse SELECTION_JSON | --apply-reuse MANIFEST_JSON");
  const input = reuse ? await witnessFile(inputPath, 4_194_304) : await inputFile(inputPath);
  const proof = prepare ? await inputFile(verificationPath!) : undefined;
  const members = fields ? await witnessFile(verificationPath!) : undefined;
  const { db, sql: connection } = createClient({ max: 1,
    ...(!apply ? { connection: { default_transaction_read_only: "on" } } : {}) });
  try {
    const result = prepare ? await prepareSteadyMomentumReopen(db, input, proof)
      : reuse ? await withdrawReusedSteadyMomentum(db, apply ? input.selection : input, apply ? { apply: true, manifest: input } : {})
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
