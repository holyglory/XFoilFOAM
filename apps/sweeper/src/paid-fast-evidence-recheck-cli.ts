import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { createClient } from "@aerodb/db/client";
import { installProgressiveReportArchiveReader, withProgressiveReportReadSignal } from "@aerodb/db/progressive-report-reader";
import { assertProgressiveStorageEvidenceRecoveryHost } from "@aerodb/db/progressive-storage-recovery-scope";
import { sweeperAttemptArchiveReader } from "./attempt-evidence-consumer-reader";
import { ProgressiveReportArchiveStore } from "./progressive-report-archive-store";
import { recheckPaidFastEvidence, validatePaidFastEvidenceRecheck, type PaidFastEvidenceRecheckInput } from "./paid-fast-evidence-recheck";

const HELP = "HUB only: recheck:paid-fast-evidence EXECUTION_UUID UNIT_UUID CLAIM_TOKEN RAW_ATTEMPT_UUID [--dry-run | --apply REVIEWED_SHA256]. One existing failed paid claim; paused current campaign and closed pilot required. No solver, daemon or scheduling starts.";

export function parsePaidFastEvidenceRecheckCli(args: string[]): PaidFastEvidenceRecheckInput {
  const [executionId,unitId,attemptToken,resultAttemptId,flag='--dry-run',expectedSignature,...extra] = args;
  if (extra.length || !['--dry-run','--apply'].includes(flag)) throw new Error(HELP);
  const input={executionId,unitId,attemptToken,resultAttemptId,mode:flag==='--apply' ? 'apply' as const : 'dry-run' as const,
    ...(expectedSignature===undefined ? {} : {expectedSignature})};
  validatePaidFastEvidenceRecheck(input);
  return input;
}

export async function runPaidFastEvidenceRecheckCli(args=process.argv.slice(2)) {
  if (args.length===1 && args[0]==='--help') { console.log(HELP);return; }
  const input=parsePaidFastEvidenceRecheckCli(args);
  const bucket=process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
  if (!bucket) throw new Error("Existing HUB evidence bucket is required");
  const client=createClient({max:1,connection:{application_name:'paid-fast-evidence-recheck',statement_timeout:'20s',lock_timeout:'3s'}});
  const owner=new AbortController();
  const signal=AbortSignal.any([owner.signal,AbortSignal.timeout(120_000)]);
  const stop=()=>owner.abort(new Error('Paid FAST evidence recheck interrupted'));
  process.once('SIGINT',stop);process.once('SIGTERM',stop);
  try {
    await assertProgressiveStorageEvidenceRecoveryHost(client.db);
    const reports=new ProgressiveReportArchiveStore(bucket);
    installProgressiveReportArchiveReader({
      read:identity=>reports.read({...identity,signal:identity.signal ? AbortSignal.any([signal,identity.signal]) : signal}),
      visitRemoteJsonl:(identity,assignment,visit,inner)=>reports.visitRemoteJsonl(identity,assignment,visit,
        inner ? AbortSignal.any([signal,inner]) : signal),
    });
    const attempts=sweeperAttemptArchiveReader();
    console.log(JSON.stringify(await withProgressiveReportReadSignal(signal,()=>recheckPaidFastEvidence(client.db,input,{
      signal,attemptReader:{read:(identity,inner)=>attempts.read(identity,inner ? AbortSignal.any([signal,inner]) : signal)},
    }))));
  } finally {
    installProgressiveReportArchiveReader(null);
    process.removeListener('SIGINT',stop);process.removeListener('SIGTERM',stop);
    await client.sql.end({timeout:2});
  }
}

if (process.argv[1] && import.meta.url===pathToFileURL(resolve(process.argv[1])).href)
  runPaidFastEvidenceRecheckCli().catch(()=>{
    console.error(JSON.stringify({version:1,kind:'paid-fast-evidence-recheck',result:'refused',
      message:'No success receipt. Inspect the exact claim, current authority and complete retained proof; no additional solver work is authorized.'}));
    process.exitCode=1;
  });
