import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseFastWakePolicyCli } from "./fast-wake-policy-cli";

const HELP = `HUB only. Review up to eight unattempted FAST rhoSimpleFoam units on one current plan.
node --import tsx src/fast-rho-tail-policy-cli.ts preview|activate|disable
  --campaign-id UUID --epoch-id UUID --generation-id UUID --plan-revision-id UUID
  --solver-id UUID --expires-at YYYY-MM-DDTHH:mm:ss.sssZ --unit-id UUID [--unit-id UUID ...]
  [--review-sha256 SHA256]
Both mutations require the exact preview digest. This never resumes or dispatches work.`;

export async function runFastRhoTailPolicyCli(args: string[]) {
  // The wire scopes are identical. Reuse only the strict argument parser.
  const command = parseFastWakePolicyCli(args);
  const { assertProgressiveStorageEvidenceRecoveryRole, assertProgressiveStorageEvidenceRecoveryHost } =
    await import("@aerodb/db/progressive-storage-recovery-scope");
  assertProgressiveStorageEvidenceRecoveryRole();
  if (!process.env.DATABASE_URL?.trim()) throw new Error("HUB database required");
  const { createClient, previewFastRhoTailPolicy, activateFastRhoTailPolicy, disableFastRhoTailPolicy } =
    await import("@aerodb/db");
  const client = createClient({ max:1,connection: {
    application_name:"fast-rho-tail-policy",lock_timeout:"3s",statement_timeout:"20s",
  } });
  try {
    await assertProgressiveStorageEvidenceRecoveryHost(client.db);
    const {scope,action} = command;
    const result = action==="preview" ? await previewFastRhoTailPolicy(client.db,scope)
      : action==="activate" ? await activateFastRhoTailPolicy(client.db,scope,command.reviewSha256)
      : await disableFastRhoTailPolicy(client.db,scope,command.reviewSha256);
    return {version:1,action,result};
  } finally {
    await client.sql.end({timeout:5});
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const args = process.argv.slice(2);
  if (args.length===1 && args[0]==="--help") console.log(HELP);
  else runFastRhoTailPolicyCli(args).then(receipt => console.log(JSON.stringify(receipt))).catch(() => {
    console.error("FAST rho tail operation unconfirmed. Verify the exact HUB policy and grants before retrying.");
    process.exitCode = 1;
  });
}
