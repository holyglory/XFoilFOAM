/** Manual entry point. Production uses the same safety checks as the remote sweeper. */
import { createClient } from "@aerodb/db";
import { readFile, stat } from "node:fs/promises";
import { retireClosedWorkerJob, retireUnstartedWorkers } from "./worker-retirement";
import { retireLegacyClosedRansJob } from "./legacy-closed-rans-retirement";
import {
  applyLegacyClosedRansList,
  legacyRansScopeSha256,
  prepareLegacyClosedRansList,
  LegacyRansListOperationFailed,
  type LegacyRansExactListScope,
  type LegacyRansListTiming,
} from "./legacy-closed-rans-list-retirement";
import { retireCancelledPartialJob } from "./cancelled-partial-retirement";
import { ClosedWorkerRetentionBusy } from "./closed-progressive-retention";
import { FileRetentionHold } from "./retention-files";
import { channel } from "node:diagnostics_channel";
import { ArchiveAdmissionBusy } from "./registered-retention-owner";

function databaseSqlState(error: unknown): string | undefined {
  let current = error;
  for (let depth = 0; depth < 8 && current && typeof current === "object"; depth += 1) {
    const value = current as { code?: unknown; sqlState?: unknown; cause?: unknown };
    for (const candidate of [value.code, value.sqlState])
      if (typeof candidate === "string" && /^[0-9A-Z]{5}$/.test(candidate)) return candidate;
    current = value.cause;
  }
  return undefined;
}

const [mode, job, plan, ...other] = process.argv.slice(2);
const legacyListPrepare = mode === "--legacy-rans-list-prepare";
const legacyListApply = mode === "--legacy-rans-list-apply";
const legacyAction = /^--legacy-rans-(preview|prepare|prepare-preview|apply|recover)$/.exec(mode ?? "")?.[1] as
  "preview" | "prepare" | "prepare-preview" | "apply" | "recover" | undefined;
const partialAction = /^--cancelled-partial-(preview|prepare|apply|recover)$/.exec(mode ?? "")?.[1] as
  "preview" | "prepare" | "apply" | "recover" | undefined;
const empty = mode === "--unstarted-preview" || mode === "--unstarted-apply";
if (empty) {
  if (other.length || plan !== undefined || !job || (job !== "batch" && !/^[a-f0-9-]{36}$/.test(job)))
    throw Error("Usage: retire-worker-job --unstarted-preview|--unstarted-apply UUID|batch");
  const preview = mode === "--unstarted-preview";
  const client = createClient({ max: 1, connection: { application_name: "unstarted-worker-retirement",
    ...(preview ? { default_transaction_read_only: "on" } : {}) } });
  try {
    const receipts = await retireUnstartedWorkers(client.db, AbortSignal.timeout(45_000),
      { preview, limit: 32, ...(job === "batch" ? {} : { job }) });
    console.log(JSON.stringify({ job, receipts }));
  } catch (error) {
    const database = databaseSqlState(error);
    console.error(JSON.stringify({ job, status:"held", reason:"Cancellation verification failed",
      ...(database ? { database } : {}) }));
    process.exitCode = 1;
  } finally { await client.sql.end(); }
} else {
if (legacyListPrepare || legacyListApply) {
  if (!job || !plan || (legacyListPrepare ? other.length !== 0 : other.length !== 1))
    throw Error("Usage: retire-worker-job --legacy-rans-list-prepare SCOPE_FILE SCOPE_SHA256 | --legacy-rans-list-apply PREPARED_FILE SCOPE_SHA256 REVIEW_SHA256");
  const maxInputBytes = 256 * 1024 * 1024;
  const readJson = async (path: string) => {
    const before = await stat(path);
    if (!before.isFile() || before.size > maxInputBytes) throw Error("Legacy RANS list input is too large or is not a file");
    const text = await readFile(path,"utf8");
    const after = await stat(path);
    if (after.size !== before.size) throw Error("Legacy RANS list input changed during read");
    try { return JSON.parse(text) as unknown; }
    catch { throw Error("Legacy RANS list input is not valid JSON"); }
  };
  const input = await readJson(job);
  const scopeSha256 = plan;
  const reviewSha256 = legacyListApply ? other[0]! : undefined;
  const readOnly = legacyListPrepare;
  const client = createClient({max:2,connection:{application_name:"closed-worker-retirement-list",
    ...(readOnly ? {default_transaction_read_only:"on"} : {})}});
  const leaseClient = readOnly ? createClient({max:1,connection:{application_name:"closed-worker-retention-lease-list",
    default_transaction_read_only:"on"}}) : null;
  const routeCounts: LegacyRansListTiming["routes"] = {owner:0,"original-media":0,evidence:0,other:0};
  let requests=0, responses=0, busy=0;
  const classify = (path: string): keyof typeof routeCounts => path.includes("/retention-owner") ? "owner" :
    path.includes("/original-media/") ? "original-media" : path.includes("/evidence-uploads/") ? "evidence" : "other";
  const onRequest = (value: unknown) => {
    const request = (value as {request:{path:string}}).request;
    ++requests; ++routeCounts[classify(request.path)];
  };
  const onResponse = (value: unknown) => {
    ++responses;
    if ((value as {response:{statusCode:number}}).response.statusCode === 503) ++busy;
  };
  const requestChannel = channel("undici:request:create"), headerChannel = channel("undici:request:headers");
  requestChannel.subscribe(onRequest); headerChannel.subscribe(onResponse);
  const run = async (target: string, action: "prepare-preview" | "apply", requestedPlan?: string) => {
    const before = {requests,responses,busy,routes:{...routeCounts}};
    const started = performance.now();
    try {
      const receipt = await retireLegacyClosedRansJob(client.db,target,{action,plan:requestedPlan,
        volume:process.env.MEDIA_DIR ?? "/data/airfoilfoam",timeoutMs:60_000,
        signal:AbortSignal.timeout(30 * 60_000),retentionSql:leaseClient?.sql});
      return {receipt,timing:{elapsedMs:Math.round(performance.now()-started),requests:requests-before.requests,
      responses:responses-before.responses,busy:busy-before.busy,routes:{owner:routeCounts.owner-before.routes.owner,
        "original-media":routeCounts["original-media"]-before.routes["original-media"],
        evidence:routeCounts.evidence-before.routes.evidence,other:routeCounts.other-before.routes.other}}} satisfies {
            receipt:unknown;timing:LegacyRansListTiming};
    } catch (error) {
      const timing = {elapsedMs:Math.round(performance.now()-started),requests:requests-before.requests,
        responses:responses-before.responses,busy:busy-before.busy,routes:{owner:routeCounts.owner-before.routes.owner,
          "original-media":routeCounts["original-media"]-before.routes["original-media"],
          evidence:routeCounts.evidence-before.routes.evidence,other:routeCounts.other-before.routes.other}} satisfies LegacyRansListTiming;
      throw new LegacyRansListOperationFailed("Legacy RANS list operation failed",timing,{cause:error});
    }
  };
  try {
    if (legacyListPrepare) {
      const scope = input as LegacyRansExactListScope;
      if (legacyRansScopeSha256(scope) !== scopeSha256) throw Error("Legacy RANS scope hash does not match the reviewed file");
      const prepared = await prepareLegacyClosedRansList(scope, target => run(target,"prepare-preview"));
      console.log(JSON.stringify(prepared));
    } else {
      const applied = await applyLegacyClosedRansList(input,scopeSha256,reviewSha256!,
        (target,requestedPlan) => run(target,"apply",requestedPlan));
      console.log(JSON.stringify(applied));
    }
  } catch (error) {
    const { workerRetirementFailureFields } = await import("./worker-retirement-diagnostics");
    const stopped = error as {failedJob?:unknown;completedJobs?:unknown;failedTiming?:unknown};
    console.error(JSON.stringify({job,status:"held",...(typeof stopped.failedJob === "string" ? {failedJob:stopped.failedJob} : {}),
      ...(Array.isArray(stopped.completedJobs) ? {completedJobs:stopped.completedJobs} : {}),
      ...(stopped.failedTiming && typeof stopped.failedTiming === "object" ? {failedTiming:stopped.failedTiming} : {}),
      ...workerRetirementFailureFields(error)}));
    process.exitCode = 1;
  } finally {
    requestChannel.unsubscribe(onRequest); headerChannel.unsubscribe(onResponse);
    await leaseClient?.sql.end(); await client.sql.end();
  }
} else {
if (!job || (!legacyAction && !partialAction && !["--preview", "--apply", "--recover", "--release"].includes(mode ?? "")) ||
    other.length || (mode === "--preview" || legacyAction === "preview" || legacyAction === "prepare"
      || legacyAction === "prepare-preview"
      || partialAction === "preview" || partialAction === "prepare" ? plan !== undefined : !/^[0-9a-f]{64}$/.test(plan ?? ""))) {
  throw Error("Usage: retire-worker-job --preview UUID | --apply/--recover UUID PLAN | --release UUID ORDINARY_PLAN | --legacy-rans-preview/--legacy-rans-prepare/--legacy-rans-prepare-preview UUID | --legacy-rans-apply/--legacy-rans-recover UUID PLAN | --cancelled-partial-preview/--cancelled-partial-prepare UUID | --cancelled-partial-apply/--cancelled-partial-recover UUID PLAN");
}
const ordinaryAction = mode === "--preview" ? "preview" : mode === "--recover" ? "recover" : "apply";
const action = partialAction ?? legacyAction ?? ordinaryAction;
const readOnly = action === "preview" || action === "prepare-preview";
const client = createClient({ max: 2, connection: { application_name: partialAction ? "cancelled-partial-retirement" : "closed-worker-retirement",
  ...(readOnly ? { default_transaction_read_only: "on" } : {}) } });
const leaseClient = (!partialAction && !legacyAction) || legacyAction === "prepare-preview"
  ? createClient({ max: 1, connection: { application_name: "closed-worker-retention-lease",
      ...(readOnly ? { default_transaction_read_only: "on" } : {}) } })
  : null;
// Only retain fixed categories. Never retain signed URLs, stack traces or request objects.
const started = performance.now();
let route = "local", requests = 0, responses = 0, lastStatus: number | undefined, busy = 0;
const begin = ({ request }: { request: { path: string } }) => {
  ++requests;
  route = request.path.includes("/retention-owner") ? "owner" :
    request.path.includes("/original-media/") ? "original-media" :
    request.path.includes("/evidence-uploads/") ? "evidence" : "other";
};
const headers = ({ response }: { response: { statusCode: number } }) => {
  ++responses;
  lastStatus = response.statusCode;
  if (lastStatus === 503) ++busy;
};
const onRequest = (value: unknown) => begin(value as Parameters<typeof begin>[0]);
const onResponse = (value: unknown) => headers(value as Parameters<typeof headers>[0]);
const requestChannel = channel("undici:request:create"), headerChannel = channel("undici:request:headers");
requestChannel.subscribe(onRequest);
headerChannel.subscribe(onResponse);
try {
  const receipt = partialAction ? await retireCancelledPartialJob(client.db,job,{
    action: partialAction,plan,volume:process.env.MEDIA_DIR ?? "/data/airfoilfoam",
    timeoutMs:60_000,signal:AbortSignal.timeout(30 * 60_000),
  }) : legacyAction ? await retireLegacyClosedRansJob(client.db,job,{
    action:legacyAction,plan,volume:process.env.MEDIA_DIR ?? "/data/airfoilfoam",
    timeoutMs:60_000,signal:AbortSignal.timeout(30 * 60_000),
    retentionSql:leaseClient?.sql,
  }) : await retireClosedWorkerJob(client.db, job, {
    action:ordinaryAction, ...(mode === "--release" ? { ordinaryPlan: plan } : { plan }),
    volume: process.env.MEDIA_DIR ?? "/data/airfoilfoam",
    timeoutMs: 60_000, signal: AbortSignal.timeout(30 * 60_000),
    retentionSql: leaseClient?.sql,
  });
  console.log(JSON.stringify(receipt));
} catch (error) {
  // Do not log request errors or SQL with payloads, bindings, signed links or credentials.
  const { workerRetirementFailureFields } = await import("./worker-retirement-diagnostics");
  console.error(JSON.stringify({ job, status: "held",
    elapsedMs: Math.round(performance.now() - started), route, requests, responses, busy, lastStatus,
    ...workerRetirementFailureFields(error, { native: error instanceof FileRetentionHold,
      busy: error instanceof ClosedWorkerRetentionBusy ? "worker" : error instanceof ArchiveAdmissionBusy ? "archive" : undefined }) }));
  process.exitCode = 1;
} finally {
  requestChannel.unsubscribe(onRequest);
  headerChannel.unsubscribe(onResponse);
  await leaseClient?.sql.end();
  await client.sql.end();
}
}
}
