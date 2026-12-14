import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { createClient } from "./client";
import { AmbiguousRansRetryRefused, retryWithdrawnAmbiguousRans } from "./progressive-ambiguous-rans-retry";

/** From the repository root:
 * node --import tsx packages/db/src/retry-withdrawn-ambiguous-rans.ts --preview SELECTION_JSON
 * node --import tsx packages/db/src/retry-withdrawn-ambiguous-rans.ts --apply MANIFEST_JSON ENGINE_VERIFICATION_JSON
 *
 * Save/review result.manifest from preview. The selection includes the ORIGINAL
 * withdrawal manifest, exact unit/attempt/result-attempt IDs and both corrected
 * engine worker build/source identities. Apply also requires a fresh separate
 * operator readback attestation (see CorrectedRansEngineVerification). It does
 * not probe/deploy either host or infer engine readiness from a GHA release.
 */
async function inputFile(path: string) {
  const bytes = await readFile(path);
  if (bytes.length > 4194304) throw new AmbiguousRansRetryRefused("Retry input exceeds 4 MiB");
  return JSON.parse(bytes.toString("utf8"));
}

async function main() {
  const [mode, inputPath, verificationPath, ...extra] = process.argv.slice(2);
  const apply = mode === "--apply";
  if (!inputPath || extra.length || (apply ? !verificationPath : mode !== "--preview" || verificationPath))
    throw new AmbiguousRansRetryRefused("Usage: retry-withdrawn-ambiguous-rans --preview SELECTION_JSON | --apply MANIFEST_JSON ENGINE_VERIFICATION_JSON");
  const input = await inputFile(inputPath);
  const engineVerification = apply ? await inputFile(verificationPath!) : undefined;
  const { db, sql: connection } = createClient({ max: 1,
    ...(!apply ? { connection: { default_transaction_read_only: "on" } } : {}) });
  try {
    console.log(JSON.stringify(await retryWithdrawnAmbiguousRans(db, apply ? input.selection : input,
      apply ? { apply: true, manifest: input, engineVerification } : {})));
  } finally {
    await connection.end();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    // Connection/SQL exceptions may contain credentials. Only our fixed,
    // deliberately bounded refusal messages may reach ordinary CLI output.
    console.error(error instanceof AmbiguousRansRetryRefused ? error.message
      : "Ambiguous RANS retry failed; inspect privately before previewing again");
    process.exitCode = 1;
  });
}
