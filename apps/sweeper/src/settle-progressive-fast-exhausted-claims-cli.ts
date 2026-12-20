import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { FastExhaustedClaimsBusy,validateFastExhaustedClaimsInput,type FastExhaustedClaimsInput } from "@aerodb/db/progressive-fast-exhausted-claims";
import { FastExhaustedClaimsRefused } from "@aerodb/db/progressive-fast-exhausted-claims-proof";
import { assertProgressiveStorageEvidenceRecoveryRole } from "@aerodb/db/progressive-storage-recovery-scope";
import { settleFastExhaustedClaimsFromHub } from "./fast-exhausted-claims-operator";

const HELP = "HUB only: settle:progressive-fast-exhausted-claims CAMPAIGN_UUID GENERATION_UUID COUNT --dry-run UNIT_UUID... | --apply REVIEWED_SHA256 UNIT_UUID...\nUses the existing HUB database, AIRFOILFOAM_EVIDENCE_BUCKET and workload identity. Exact reviewed IDs only; 1–128 units, five-minute deadline, no daemon or scheduling.";

export function parseFastExhaustedClaimsCli(args: string[]): FastExhaustedClaimsInput {
  const [campaignId,generationId,countText,mode,...rest] = args;
  const expectedCount = Number(countText);
  const expectedSignature = mode==="--apply" ? rest.shift() : undefined;
  if (!campaignId || !generationId || !["--dry-run","--apply"].includes(mode ?? ""))
    throw new FastExhaustedClaimsRefused(HELP);
  const input = { campaignId,generationId,expectedCount,unitIds:rest,apply:mode==="--apply",expectedSignature };
  validateFastExhaustedClaimsInput(input);
  return input;
}

export async function runFastExhaustedClaimsCli(args=process.argv.slice(2),
  report: (value: unknown) => void = value => console.log(JSON.stringify(value))) {
  if (args.length===1 && args[0]==="--help") { console.log(HELP);return; }
  const input = parseFastExhaustedClaimsCli(args);
  assertProgressiveStorageEvidenceRecoveryRole();
  const { createClient } = await import("@aerodb/db/client");
  const client = createClient({ max:1,connection:{ application_name:"fast-exhausted-claims-operator",statement_timeout:"20s",lock_timeout:"3s" } });
  const abort = new AbortController();
  const stop = () => abort.abort(new Error("HUB operator interrupted"));
  process.once("SIGINT",stop);
  process.once("SIGTERM",stop);
  try { report(await settleFastExhaustedClaimsFromHub(client.db,input,{ signal:abort.signal })); }
  finally {
    process.removeListener("SIGINT",stop);
    process.removeListener("SIGTERM",stop);
    await client.sql.end({ timeout:2 });
  }
}

export function fastExhaustedClaimsCliFailure(error: unknown) {
  return { version:1,kind:"fast-exhausted-claims-error",result:"incomplete",
    code:error instanceof FastExhaustedClaimsBusy ? "admission-busy" : error instanceof FastExhaustedClaimsRefused ? "proof-refused" : "operator-failed",
    message:error instanceof FastExhaustedClaimsBusy ? new FastExhaustedClaimsBusy().message :
      error instanceof FastExhaustedClaimsRefused ? error.message :
      "HUB operator failed without a success receipt. Check HUB configuration and retained evidence; inspect unit state before any new reviewed preview." };
}

if (process.argv[1] && import.meta.url===pathToFileURL(resolve(process.argv[1])).href)
  runFastExhaustedClaimsCli().catch((error: unknown) => {
    console.error(JSON.stringify(fastExhaustedClaimsCliFailure(error)));
    process.exitCode=1;
  });
