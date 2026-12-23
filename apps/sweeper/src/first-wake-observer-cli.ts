import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";

export function parseFirstWakeObserver(args:string[]) {
  const option={type:"string",multiple:true} as const;
  const {values}=parseArgs({args,strict:true,allowPositionals:false,options:{"review-sha256":option,"solver-id":option}});
  if (values["review-sha256"]?.length!==1 || values["solver-id"]?.length!==1 ||
      !/^[a-f0-9]{64}$/.test(values["review-sha256"][0]) ||
      !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(values["solver-id"][0]))
    throw Error("Read-only observer requires exactly --solver-id UUID --review-sha256 SHA256");
  return {solverId:values["solver-id"][0],digest:values["review-sha256"][0]};
}
export async function runFirstWakeObserver(args:string[]) {
  const {solverId,digest}=parseFirstWakeObserver(args);
  const {assertProgressiveStorageEvidenceRecoveryRole,assertProgressiveStorageEvidenceRecoveryHost}=
    await import("@aerodb/db/progressive-storage-recovery-scope");
  assertProgressiveStorageEvidenceRecoveryRole();
  if (!process.env.DATABASE_URL?.trim()) throw Error("Configured HUB database required");
  const {createClient}=await import("@aerodb/db/client");
  const {observeFirstWake}=await import("@aerodb/db/progressive-first-wake-observer");
  const client=createClient({max:1,connection:{application_name:"first-wake-observer",statement_timeout:"20s",default_transaction_read_only:"on"}});
  try {
    await assertProgressiveStorageEvidenceRecoveryHost(client.db);
    return await client.db.transaction(tx=>observeFirstWake(tx as unknown as typeof client.db,digest,solverId),
      {isolationLevel:"repeatable read",accessMode:"read only"});
  } finally { await client.sql.end({timeout:5}); }
}
if (process.argv[1] && import.meta.url===pathToFileURL(resolve(process.argv[1])).href)
  runFirstWakeObserver(process.argv.slice(2)).then(result=>console.log(JSON.stringify(result))).catch(()=>{
    console.error("First-attempt wake observation unavailable. No action was authorized or retried.");process.exitCode=1;
  });
