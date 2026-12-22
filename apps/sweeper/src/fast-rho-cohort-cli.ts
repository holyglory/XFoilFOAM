import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { REGISTERED_FINITE_D, REGISTERED_RHO_COMPACT, validateFastRhoCohort } from "@aerodb/db";

const HELP = `HUB only. Sponsor one exact finite-edge rho-tail cohort on a paused plan.
node --import tsx src/fast-rho-cohort-cli.ts preview|activate|disable
  --campaign-id UUID --epoch-id UUID --generation-id UUID --plan-revision-id UUID
  --scope-signature SHA256 --solver-id UUID --pilot-window-id UUID
  --expires-at YYYY-MM-DDTHH:mm:ss.sssZ --unit-id UUID [--unit-id UUID ...]
  [--policy paused-fast-rho-compact-v5|paused-fast-finite-d-v6] [--application-sha256 SHA256] [--review-sha256 SHA256]
Use 1–96 distinct untried nominated targets in review order.
Default V4 requires the ended v3 rho window. Compact V5 requires the ended V4
window, all its retained outcomes and fresh 90 m/s y+40 nominations.
D V6 requires --application-sha256, settled V5 and fresh nominated 0° units at 166 m/s on the 96 CPU worker.
Both mutations require the exact preview digest. This never enables a window or dispatches work.`;

const option = {type:"string",multiple:true} as const;
export function parseFastRhoCohortCli([action,...args]: string[]) {
  if (!["preview","activate","disable"].includes(action) || args.includes("--")) throw Error(HELP);
  const {values} = parseArgs({args,strict:true,allowPositionals:false,options:{
    "campaign-id":option, "epoch-id":option, "generation-id":option, "plan-revision-id":option,
    "scope-signature":option, "solver-id":option, "pilot-window-id":option, "expires-at":option,
    "unit-id":option, "review-sha256":option, policy:option, "application-sha256":option,
  }});
  function one(entries?: string[]) {
    if (entries?.length!==1) throw Error(HELP);
    return entries[0];
  }
  const policy = values.policy ? one(values.policy) : undefined;
  if (policy!==undefined && policy!==REGISTERED_RHO_COMPACT && policy!==REGISTERED_FINITE_D) throw Error(HELP);
  const scope = validateFastRhoCohort({
    ...(policy ? {policy} : {}),
    ...(values["application-sha256"] ? {applicationSha256:one(values["application-sha256"])} : {}),
    campaignId:one(values["campaign-id"]), epochId:one(values["epoch-id"]),
    generationId:one(values["generation-id"]), planRevisionId:one(values["plan-revision-id"]),
    scopeSignature:one(values["scope-signature"]), solverId:one(values["solver-id"]),
    pilotWindowId:one(values["pilot-window-id"]), expiresAt:one(values["expires-at"]), unitIds:values["unit-id"] ?? [],
  });
  if (action==="preview" && !values["review-sha256"]) return {action,scope} as const;
  const reviewSha256 = one(values["review-sha256"]);
  if ((action!=="activate" && action!=="disable") || !/^[a-f0-9]{64}$/.test(reviewSha256)) throw Error(HELP);
  return {action,scope,reviewSha256} as const;
}

export async function runFastRhoCohortCli(args: string[]) {
  const command = parseFastRhoCohortCli(args);
  const {assertProgressiveStorageEvidenceRecoveryRole} = await import("@aerodb/db/progressive-storage-recovery-scope");
  assertProgressiveStorageEvidenceRecoveryRole();
  if (!process.env.DATABASE_URL?.trim()) throw Error("HUB database required");
  const {createClient,previewFastRhoCohort,activateFastRhoCohort,disableFastRhoCohort} = await import("@aerodb/db");
  const client = createClient({max:1,connection:{
    application_name:"fast-rho-cohort",lock_timeout:"3s",statement_timeout:"20s",
  }});
  try {
    const {scope,action} = command;
    const result = action==="preview" ? await previewFastRhoCohort(client.db,scope)
      : action==="activate" ? await activateFastRhoCohort(client.db,scope,command.reviewSha256)
      : await disableFastRhoCohort(client.db,scope,command.reviewSha256);
    return {version:scope.policy===REGISTERED_FINITE_D ? 6 : scope.policy===REGISTERED_RHO_COMPACT ? 5 : 4,action,result};
  } finally { await client.sql.end({timeout:5}); }
}

if (process.argv[1] && import.meta.url===pathToFileURL(resolve(process.argv[1])).href) {
  const args = process.argv.slice(2);
  if (args.length===1 && args[0]==="--help") console.log(HELP);
  else runFastRhoCohortCli(args).then(receipt=>console.log(JSON.stringify(receipt))).catch(()=>{
    console.error("FAST cohort unconfirmed. Verify the exact HUB approval and worker window before retrying.");
    process.exitCode = 1;
  });
}
