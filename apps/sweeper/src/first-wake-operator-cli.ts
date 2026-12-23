import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { requireFirstWake, validateFirstWakeScope, type FirstWakeScope } from "@aerodb/db/progressive-first-wake-policy";

const actions=["preview","activate","preview-open","open","disable","close"] as const;
type Action=typeof actions[number];
const sha=/^[a-f0-9]{64}$/;
const uuid=/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
export const FIRST_WAKE_HELP=`HUB only. Independent first-attempt compact-wake authority; never resumes a campaign.
node --import tsx src/first-wake-operator-cli.ts preview|activate|preview-open|open|disable|close
  --scope-file PATH [--review-sha256 SHA256] [--window-sha256 SHA256] [--window-id UUID]
  [--predecessor-review-sha256 SHA256] (preview/activate of an explicit follow-up only)
The exact JSON scope includes capacity (1..list size and registered capacity), all current scope IDs,
scopeSignature, ordered unitIds and an absolute UTC expiresAt within 24 hours.
preview writes no authority; activate requires its independently reviewed digest.
An existing generation requires a disjoint follow-up with the same explicit predecessor for preview and activation.
preview-open/open require the activation digest; open additionally requires the window preview digest.
disable requires the activation digest; close requires it and the exact drained window UUID.`;

export function parseFirstWakeOperator(args:string[]) {
  const [action,...rest]=args;
  if (!actions.includes(action as Action) || rest.includes("--")) throw Error(FIRST_WAKE_HELP);
  const multiple={type:"string",multiple:true} as const;
  const {values}=parseArgs({args:rest,strict:true,allowPositionals:false,options:{
    "scope-file":multiple,"review-sha256":multiple,"window-sha256":multiple,"window-id":multiple,
    "predecessor-review-sha256":multiple,
  }});
  for (const list of Object.values(values)) if (list?.length!==1) throw Error(FIRST_WAKE_HELP);
  const file=values["scope-file"]?.[0],digest=values["review-sha256"]?.[0];
  const windowDigest=values["window-sha256"]?.[0],windowId=values["window-id"]?.[0];
  const predecessor=values["predecessor-review-sha256"]?.[0];
  if (!file || (action==="preview" ? digest!==undefined : !digest || !sha.test(digest)) ||
      (action==="open" ? !windowDigest || !sha.test(windowDigest) : windowDigest!==undefined) ||
      (action==="close" ? !windowId || !uuid.test(windowId) : windowId!==undefined) ||
      (predecessor!==undefined && (!sha.test(predecessor) || !["preview","activate"].includes(action)))) throw Error(FIRST_WAKE_HELP);
  return {action:action as Action,file,digest,windowDigest,windowId,...(predecessor!==undefined ? {predecessor} : {})};
}

export async function executeFirstWakeOperator(db:import("@aerodb/db/client").DB,
  command:ReturnType<typeof parseFirstWakeOperator>,scope:FirstWakeScope) {
  validateFirstWakeScope(scope);
  const api=await import("@aerodb/db/progressive-first-wake-policy");
  if (command.action!=="preview" && command.action!=="activate") {
    const stored=await api.readFirstWakeReview(db,command.digest!,scope.solverId,undefined,true);
    const {sameDiagnosticValue}=await import("@aerodb/db/progressive-targeted-diagnostic-state");
    requireFirstWake(stored && sameDiagnosticValue(stored.review.scope,scope),"scope file differs from the reviewed list");
  }
  const {FIRST_WAKE_POLICY}=await import("@aerodb/db/progressive-first-wake");
  const window=await import("@aerodb/db/registered-short-work-only");
  switch(command.action) {
    case "preview": return api.previewFirstWake(db,scope,command.predecessor);
    case "activate": return api.activateFirstWake(db,scope,command.digest!,command.predecessor);
    case "disable": return api.disableFirstWake(db,command.digest!,scope.solverId);
    case "preview-open": return window.previewRegisteredShortWorkOnly(db,scope.solverId,new Date(scope.expiresAt),
      FIRST_WAKE_POLICY,{firstWakeReviewSha256:command.digest!});
    case "open": return window.enableRegisteredShortWorkOnly(db,scope.solverId,new Date(scope.expiresAt),command.windowDigest!,
      FIRST_WAKE_POLICY,{firstWakeReviewSha256:command.digest!});
    case "close": {
      const current=await window.registeredShortWorkOnlyStatus(db,scope.solverId);
      if (current?.id!==command.windowId || (current.plan as {firstWakeReviewSha256?:string}).firstWakeReviewSha256!==command.digest)
        throw Error("Exact first-attempt window and review required");
      return window.endRegisteredShortWorkOnly(db,scope.solverId,command.windowId!);
    }
  }
}

// Dedicated operator process only. The optional storage client lets local
// fixtures exercise the same bucket, generation, full-stream and deadline
// checks. The command accepts no storage or credential options.
export async function installFirstWakeOperatorReports(storage?:import("@google-cloud/storage").Storage) {
  const {installProgressiveReportArchiveReader}=await import("@aerodb/db/progressive-report-reader");
  const deadline=AbortSignal.timeout(90_000);
  let store:import("./progressive-report-archive-store").ProgressiveReportArchiveStore|undefined;
  installProgressiveReportArchiveReader({
    read:async()=>{throw Error("Complete signed remote report bundle required");},
    visitRemoteJsonl:async(root,owner,visit,signal)=>{
      const bucket=process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
      if(!bucket || root.bucket!==bucket || root.sourceKind!=="remote") throw Error("Configured HUB report archive required");
      const combined=AbortSignal.any([deadline,signal]);
      combined.throwIfAborted();
      const {ProgressiveReportArchiveStore}=await import("./progressive-report-archive-store");
      store??=new ProgressiveReportArchiveStore(bucket,undefined,storage);
      await store.visitRemoteJsonl(root,owner,visit,combined);
      combined.throwIfAborted();
    },
  });
  return ()=>installProgressiveReportArchiveReader(null);
}

export async function runFirstWakeOperator(args:string[]) {
  const command=parseFirstWakeOperator(args);
  const raw=await readFile(command.file,"utf8");
  if (Buffer.byteLength(raw)>65536) throw Error("Scope file exceeds 64 KiB");
  const scope=validateFirstWakeScope(JSON.parse(raw));
  const {assertProgressiveStorageEvidenceRecoveryRole,assertProgressiveStorageEvidenceRecoveryHost}=
    await import("@aerodb/db/progressive-storage-recovery-scope");
  assertProgressiveStorageEvidenceRecoveryRole();
  if (!process.env.DATABASE_URL?.trim()) throw Error("Configured HUB database required");
  const {createClient}=await import("@aerodb/db/client");
  const client=createClient({max:1,connection:{application_name:"first-wake-operator",lock_timeout:"3s",statement_timeout:"20s"}});
  let uninstall:(()=>void)|undefined;
  try {
    await assertProgressiveStorageEvidenceRecoveryHost(client.db);
    if(command.predecessor || command.action==="preview-open" || command.action==="open")
      uninstall=await installFirstWakeOperatorReports();
    const readOnly=command.action==="preview" || command.action==="preview-open";
    const result=readOnly ? await client.db.transaction(tx=>executeFirstWakeOperator(tx as unknown as typeof client.db,command,scope),
      {isolationLevel:"repeatable read",accessMode:"read only"}) : await executeFirstWakeOperator(client.db,command,scope);
    return {version:1,action:command.action,result};
  } finally { uninstall?.(); await client.sql.end({timeout:5}); }
}

if (process.argv[1] && import.meta.url===pathToFileURL(resolve(process.argv[1])).href) {
  const args=process.argv.slice(2);
  if (args.length===1 && args[0]==="--help") console.log(FIRST_WAKE_HELP);
  else runFirstWakeOperator(args).then(result=>console.log(JSON.stringify(result))).catch(()=>{
    console.error("First-attempt wake operation unconfirmed. Reconcile the exact private review/window before retrying.");
    process.exitCode=1;
  });
}
