/** Manual entry point. Production uses the same safety checks as the remote sweeper. */
import { createClient } from "@aerodb/db";
import { retireClosedWorkerJob, retireUnstartedWorkers } from "./worker-retirement";
import { retireLegacyClosedRansJob } from "./legacy-closed-rans-retirement";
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
  const reason = error instanceof ClosedWorkerRetentionBusy ? "Closed worker retention busy" :
    error instanceof ArchiveAdmissionBusy ? "Archive admission busy" :
    error instanceof FileRetentionHold ? error.message :
    error instanceof Error && /^[a-zA-Z0-9 ,.-]{1,140}$/.test(error.message) ? error.message : "custody check failed";
  const database = databaseSqlState(error);
  console.error(JSON.stringify({ job, status: "held", reason,
    elapsedMs: Math.round(performance.now() - started), route, requests, responses, busy, lastStatus,
    failure: error instanceof ClosedWorkerRetentionBusy || error instanceof ArchiveAdmissionBusy ? "busy" : error instanceof FileRetentionHold ? "native" :
      error instanceof Error && ["TimeoutError","AbortError","TypeError"].includes(error.name) ? error.name : "verification",
    ...(database ? { database } : {}) }));
  process.exitCode = 1;
} finally {
  requestChannel.unsubscribe(onRequest);
  headerChannel.unsubscribe(onResponse);
  await leaseClient?.sql.end();
  await client.sql.end();
}
}
