/** Manual entry point. Production uses the same safety checks as the remote sweeper. */
import { createClient } from "@aerodb/db";
import { retireClosedWorkerJob } from "./worker-retirement";
import { FileRetentionHold } from "./retention-files";

const [mode, job, plan, ...other] = process.argv.slice(2);
if (!job || !["--preview", "--apply", "--recover", "--release"].includes(mode ?? "") ||
    other.length || (mode === "--preview" ? plan !== undefined : !/^[0-9a-f]{64}$/.test(plan ?? ""))) {
  throw Error("Usage: retire-worker-job --preview UUID | --apply/--recover UUID PLAN | --release UUID ORDINARY_PLAN");
}
const action = mode === "--preview" ? "preview" : mode === "--recover" ? "recover" : "apply";
const client = createClient({ max: 2, connection: { application_name: "closed-worker-retirement",
  ...(action === "preview" ? { default_transaction_read_only: "on" } : {}) } });
try {
  const receipt = await retireClosedWorkerJob(client.db, job, {
    action, ...(mode === "--release" ? { ordinaryPlan: plan } : { plan }),
    volume: process.env.MEDIA_DIR ?? "/data/airfoilfoam",
    timeoutMs: 60_000, signal: AbortSignal.timeout(30 * 60_000),
  });
  console.log(JSON.stringify(receipt));
} catch (error) {
  // Do not log request errors or SQL with payloads, bindings, signed links or credentials.
  const reason = error instanceof FileRetentionHold ? error.message :
    error instanceof Error && /^[a-zA-Z0-9 ,.-]{1,140}$/.test(error.message) ? error.message : "custody check failed";
  const cause = error instanceof Error ? error.cause as { code?: string } | undefined : undefined;
  console.error(JSON.stringify({ job, status: "held", reason,
    ...(cause?.code && /^[0-9A-Z]{5}$/.test(cause.code) ? { database: cause.code } : {}) }));
  process.exitCode = 1;
} finally {
  await client.sql.end();
}
