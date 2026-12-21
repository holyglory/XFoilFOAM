import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { validateFastRhoRollout } from "@aerodb/db";

const HELP = `HUB only. Independently review an ordinary compact FAST rollout.
node --import tsx src/fast-rho-rollout-cli.ts preview|activate|inspect|disable
  --campaign-id UUID --epoch-id UUID --generation-id UUID --plan-revision-id UUID
  --scope-signature SHA256 --solver-id UUID --pilot-window-id CLOSED_V5_UUID
  --engine-build BUILD --application-sha256 SHA256 --expires-at YYYY-MM-DDTHH:mm:ss.sssZ
  --max-attempts N --max-successes N --max-in-flight N [--review-sha256 SHA256]
Preview omits the digest. All other actions require the exact digest and scope.`;

export function parseFastRhoRolloutCli([action,...args]:string[]) {
  const option = {type:"string",multiple:true} as const;
  const {values} = parseArgs({args,strict:true,allowPositionals:false,options:{
    "campaign-id":option,"epoch-id":option,"generation-id":option,"plan-revision-id":option,
    "scope-signature":option,"solver-id":option,"pilot-window-id":option,"engine-build":option,
    "application-sha256":option,"expires-at":option,"max-attempts":option,"max-successes":option,
    "max-in-flight":option,"review-sha256":option,
  }});
  function one(entries?: string[]) {
    if (entries?.length!==1) throw Error(HELP);
    return entries[0];
  }
  function limit(entries?: string[]) {
    const value = one(entries);
    if (!/^[1-9][0-9]?$/.test(value)) throw Error(HELP);
    return Number(value);
  }
  const scope = validateFastRhoRollout({
    campaignId:one(values["campaign-id"]),epochId:one(values["epoch-id"]),generationId:one(values["generation-id"]),
    planRevisionId:one(values["plan-revision-id"]),scopeSignature:one(values["scope-signature"]),
    solverId:one(values["solver-id"]),pilotWindowId:one(values["pilot-window-id"]),engineBuild:one(values["engine-build"]),
    applicationSha256:one(values["application-sha256"]),expiresAt:one(values["expires-at"]),
    maxAttempts:limit(values["max-attempts"]),maxSuccesses:limit(values["max-successes"]),maxInFlight:limit(values["max-in-flight"]),
  });
  if (action==="preview" && !values["review-sha256"]) return {action,scope} as const;
  const reviewSha256 = one(values["review-sha256"]);
  if ((action!=="activate" && action!=="disable" && action!=="inspect") || !/^[a-f0-9]{64}$/.test(reviewSha256)) throw Error(HELP);
  return {action,scope,reviewSha256} as const;
}

export async function runFastRhoRolloutCli(args:string[]) {
  const command = parseFastRhoRolloutCli(args);
  const {assertProgressiveStorageEvidenceRecoveryRole} = await import("@aerodb/db/progressive-storage-recovery-scope");
  assertProgressiveStorageEvidenceRecoveryRole();
  if (!process.env.DATABASE_URL?.trim()) throw Error("HUB database required");
  const {createClient,previewFastRhoRollout,activateFastRhoRollout,inspectFastRhoRollout,disableFastRhoRollout} = await import("@aerodb/db");
  const client = createClient({max:1,connection:{application_name:"fast-rho-rollout",lock_timeout:"3s",statement_timeout:"20s"}});
  try {
    const {scope,action} = command;
    const result = action==="preview" ? await previewFastRhoRollout(client.db,scope)
      : action==="activate" ? await activateFastRhoRollout(client.db,scope,command.reviewSha256)
      : action==="inspect" ? await inspectFastRhoRollout(client.db,scope,command.reviewSha256)
      : await disableFastRhoRollout(client.db,scope,command.reviewSha256);
    return {version:1,action,result};
  } finally { await client.sql.end({timeout:5}); }
}

if (process.argv[1] && import.meta.url===pathToFileURL(resolve(process.argv[1])).href) {
  const args = process.argv.slice(2);
  if (args.length===1 && args[0]==="--help") console.log(HELP);
  else runFastRhoRolloutCli(args).then(receipt=>console.log(JSON.stringify(receipt))).catch(()=>{
    console.error("Ordinary compact FAST authorization unconfirmed. Inspect the exact review and registration.");
    process.exitCode = 1;
  });
}
