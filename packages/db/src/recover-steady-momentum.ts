import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { createClient } from "./client";
import { AmbiguousRansRetryRefused, prepareSteadyMomentumReopen } from "./progressive-ambiguous-rans-retry";
import { AmbiguousRansForceGenerationRecoveryRefused, withdrawSteadyMomentum } from "./recover-ambiguous-rans-force-generations";

async function inputFile(path: string) {
  const bytes = await readFile(path);
  if (bytes.length > 4_194_304) throw new AmbiguousRansForceGenerationRecoveryRefused("Input exceeds 4 MiB");
  return JSON.parse(bytes.toString("utf8"));
}

async function main() {
  const [mode, inputPath, verificationPath, ...extra] = process.argv.slice(2);
  const apply = mode === "--apply";
  const prepare = mode === "--prepare-reopen";
  if (!inputPath || extra.length || (prepare ? !verificationPath : mode !== "--preview" && !apply || verificationPath !== undefined))
    throw new AmbiguousRansForceGenerationRecoveryRefused(
      "Use --preview SELECTION_JSON | --apply MANIFEST_JSON | --prepare-reopen SELECTION_JSON ENGINE_VERIFICATION_JSON");
  const input = await inputFile(inputPath);
  const proof = prepare ? await inputFile(verificationPath!) : undefined;
  const { db, sql: connection } = createClient({ max: 1,
    ...(!apply ? { connection: { default_transaction_read_only: "on" } } : {}) });
  try {
    const result = prepare ? await prepareSteadyMomentumReopen(db, input, proof)
      : await withdrawSteadyMomentum(db, apply ? input.selection : input, apply ? { apply: true, manifest: input } : {});
    console.log(JSON.stringify(result));
  } finally {
    await connection.end();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    console.error(error instanceof AmbiguousRansForceGenerationRecoveryRefused || error instanceof AmbiguousRansRetryRefused
      ? error.message : "Momentum repair failed. Review the exact inputs privately and preview again.");
    process.exitCode = 1;
  });
}
