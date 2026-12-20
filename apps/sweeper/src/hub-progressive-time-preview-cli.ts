import { parseArgs } from "node:util";
import { readFile } from "node:fs/promises";
import { createClient } from "@aerodb/db/client";
import { HUB_TIME_PREVIEW_JOB,HUB_TIME_PREVIEW_TIMEOUT_MS,HubTimePreviewRefused,
  hubTimePreviewCommand,previewHubProgressiveTimeDuplicates } from "./hub-progressive-time-preview";

const {values,positionals}=parseArgs({options:{job:{type:"string"},"worker-container":{type:"string"}}});
if (positionals.length || values.job!==HUB_TIME_PREVIEW_JOB
    || !/^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$/.test(values["worker-container"]??""))
  throw Error("Expected --job 5754e2ff-fcfd-4e93-95df-f3346d90ddcb --worker-container EXISTING_HUB_WORKER; read-only preview only");
const client=createClient({max:1,connection:{application_name:"hub_time_duplicate_preview",
  default_transaction_read_only:"on",statement_timeout:"5s",lock_timeout:"500ms"}});
const abort=new AbortController();
const signal=AbortSignal.any([abort.signal,AbortSignal.timeout(HUB_TIME_PREVIEW_TIMEOUT_MS)]);
const stop=()=>abort.abort();
process.once("SIGINT",stop);process.once("SIGTERM",stop);
try {
  const [source,retention]=await Promise.all([
    readFile(new URL("../../../scripts/deploy/preview-hub-progressive-time-duplicates.py",import.meta.url),"utf8"),
    readFile(new URL("../../../src/airfoilfoam/retention.py",import.meta.url),"utf8"),
  ]);
  const result=await previewHubProgressiveTimeDuplicates(client.db,{
    nativeCommand:hubTimePreviewCommand(values["worker-container"]!,source,retention),
    signal,
  });
  console.log(JSON.stringify(result));
} catch (error) {
  const known=error instanceof HubTimePreviewRefused;
  const sqlstate=error && typeof error==="object" && "code" in error
    && /^[0-9A-Z]{5}$/.test(String(error.code)) ? String(error.code) : undefined;
  console.log(JSON.stringify({mode:"read-only",jobId:HUB_TIME_PREVIEW_JOB,activationAuthorized:false,
    refused:true,operation:known?error.operation:"preview",reason:signal.aborted?"aborted":known?error.reason:"verification-failed",
    ...(known?error.diagnostic:{}),sqlstate}));
  process.exitCode=1;
} finally {
  process.removeListener("SIGINT",stop);process.removeListener("SIGTERM",stop);
  await client.sql.end({timeout:5});
}
