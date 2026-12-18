import { createClient } from "@aerodb/db";
import { RetentionFiles } from "./retention-files";
import { reverifyClosedWorkingFileRead } from "./closed-progressive-retention";

const [mode,job,plan,epochId,campaignId,...extra] = process.argv.slice(2);
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
if (!["--preview","--register"].includes(mode ?? "") || extra.length || !uuid.test(job ?? "") ||
    !/^[a-f0-9]{64}$/.test(plan ?? "") || !uuid.test(epochId ?? "") || !uuid.test(campaignId ?? ""))
  throw Error("Usage: closed-working-file-reverification-cli --preview|--register JOB PLAN EPOCH CAMPAIGN");
const preview = mode === "--preview", abort = new AbortController();
process.once("SIGINT",() => abort.abort()); process.once("SIGTERM",() => abort.abort());
const signal = AbortSignal.any([abort.signal,AbortSignal.timeout(20 * 60_000)]);
const client = createClient({max:1,connection:{application_name:"closed-working-file-reverification",
  ...(preview ? {default_transaction_read_only:"on"} : {})}});
try {
  const peer = new RetentionFiles(process.env.AIRFOILFOAM_DATA_DIR || "/data/airfoilfoam",signal);
  if (!peer.available()) throw Error("Verified working-file reader preparation is unavailable");
  const result = await reverifyClosedWorkingFileRead(client.db,peer,job!,{plan:plan!,epochId:epochId!,campaignId:campaignId!},signal,preview);
  console.log(JSON.stringify({registered:result.registered,job,plan:result.receipt.planSha256,
    ordinaryReceiptSha256:result.receipt.ordinaryReceiptSha256,restoreSha256:result.receipt.restoreSha256,
    workingReadSha256:result.receipt.workingReadSha256,files:result.receipt.files,sources:result.receipt.verifiedArchives}));
} catch {
  console.error(JSON.stringify({job,status:"held",reason:"Historical working-file re-verification did not complete"}));
  process.exitCode = 1;
} finally { await client.sql.end(); }
