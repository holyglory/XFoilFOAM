import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseFastWakePolicyCli } from "./fast-wake-policy-cli";

const HELP = `HUB only. Review up to eight unattempted closed-edge FAST gas units on one paused current plan.
node --import tsx src/fast-gas-selector-policy-cli.ts preview|activate|disable|preview-v2|activate-v2|disable-v2
  --campaign-id UUID --epoch-id UUID --generation-id UUID --plan-revision-id UUID
  --solver-id UUID --expires-at YYYY-MM-DDTHH:mm:ss.sssZ --unit-id UUID [--unit-id UUID ...]
  [--review-sha256 SHA256]
Both mutations require the exact preview digest. A separate reviewed paused-only solver window is also required.`;

export async function runFastGasSelectorPolicyCli(args: string[]) {
  // The wire scopes are identical. Reuse only the strict argument parser.
  const v2 = ["preview-v2","activate-v2","disable-v2"].includes(args[0]);
  const command = parseFastWakePolicyCli(v2 ? [args[0].slice(0,-3), ...args.slice(1)] : args);
  const { assertProgressiveStorageEvidenceRecoveryRole, assertProgressiveStorageEvidenceRecoveryHost } =
    await import("@aerodb/db/progressive-storage-recovery-scope");
  assertProgressiveStorageEvidenceRecoveryRole();
  if (!process.env.DATABASE_URL?.trim()) throw new Error("HUB database required");
  const api = await import("@aerodb/db");
  const { createClient } = api;
  const [preview,activate,disable] = v2
    ? [api.previewFastGasSelectorPolicyV2,api.activateFastGasSelectorPolicyV2,api.disableFastGasSelectorPolicyV2] as const
    : [api.previewFastGasSelectorPolicy,api.activateFastGasSelectorPolicy,api.disableFastGasSelectorPolicy] as const;
  const client = createClient({ max:1,connection: {
    application_name:"fast-gas-selector-policy",lock_timeout:"3s",statement_timeout:"20s",
  } });
  try {
    await assertProgressiveStorageEvidenceRecoveryHost(client.db);
    const {scope,action} = command;
    const result = action==="preview" ? await preview(client.db,scope)
      : action==="activate" ? await activate(client.db,scope,command.reviewSha256)
      : await disable(client.db,scope,command.reviewSha256);
    return {version:v2 ? 2 : 1,action,result};
  } finally {
    await client.sql.end({timeout:5});
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const args = process.argv.slice(2);
  if (args.length===1 && args[0]==="--help") console.log(HELP);
  else runFastGasSelectorPolicyCli(args).then(receipt => console.log(JSON.stringify(receipt))).catch(() => {
    console.error("FAST gas selector operation unconfirmed. Verify the exact HUB policy and grants before retrying.");
    process.exitCode = 1;
  });
}
