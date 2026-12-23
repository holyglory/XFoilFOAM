import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { sql } from "drizzle-orm";

const failures = {
  role: "Requires the configured HUB deployment role. Run only in an approved HUB environment.",
  configuration: "Configure an approved HUB DATABASE_URL and verify its HUB setting before observing.",
  scope: "Use exactly --solver-id UUID --review-sha256 SHA256 for the reviewed list.",
  database: "Database read failed. Verify connectivity, SELECT access, schema version and read-only snapshot support.",
  absent: "No stored review matches these identifiers. Confirm the solver and signed review; no observation was produced.",
  evidence: "Stored review failed immutable verification. Check its retained receipts; no observation was produced.",
} as const;
type FailureKind = keyof typeof failures;
class FirstWakeObserverFailure extends Error {
  constructor(readonly kind: FailureKind) { super(failures[kind]); }
}

/** Never print an exception, driver detail, SQL, argument or connection URL. */
export function firstWakeObserverFailure(error: unknown) {
  const kind = error instanceof FirstWakeObserverFailure ? error.kind : "database";
  return { exitCode: kind === "scope" ? 2 : 1,
    message: `First-attempt wake observer [${kind}]: ${failures[kind]}` };
}

export function parseFirstWakeObserver(args:string[]) {
  const option={type:"string",multiple:true} as const;
  let values: Record<string, string[] | undefined>;
  try {
    ({values}=parseArgs({args,strict:true,allowPositionals:false,options:{"review-sha256":option,"solver-id":option}}));
  } catch { throw new FirstWakeObserverFailure("scope"); }
  if (values["review-sha256"]?.length!==1 || values["solver-id"]?.length!==1 ||
      !/^[a-f0-9]{64}$/.test(values["review-sha256"][0]) ||
      !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(values["solver-id"][0]))
    throw new FirstWakeObserverFailure("scope");
  return {solverId:values["solver-id"][0],digest:values["review-sha256"][0]};
}
export async function runFirstWakeObserver(args:string[]) {
  const {solverId,digest}=parseFirstWakeObserver(args);
  const {assertProgressiveStorageEvidenceRecoveryRole}=
    await import("@aerodb/db/progressive-storage-recovery-scope");
  const requireRole = () => {
    try { assertProgressiveStorageEvidenceRecoveryRole(); }
    catch { throw new FirstWakeObserverFailure("role"); }
  };
  requireRole();
  try {
    if (!process.env.DATABASE_URL?.trim() ||
        !["postgres:", "postgresql:"].includes(new URL(process.env.DATABASE_URL).protocol))
      throw new FirstWakeObserverFailure("configuration");
  } catch { throw new FirstWakeObserverFailure("configuration"); }
  const {createClient}=await import("@aerodb/db/client");
  const {observeFirstWake}=await import("@aerodb/db/progressive-first-wake-observer");
  const {FirstWakeRefused}=await import("@aerodb/db/progressive-first-wake-policy");
  const client=createClient({max:1,connection:{application_name:"first-wake-observer",statement_timeout:"20s",default_transaction_read_only:"on"}});
  try {
    return await client.db.transaction(async transaction => {
      const tx=transaction as unknown as typeof client.db;
      requireRole();
      // Observation has no row-lock authority. Read the HUB setting and the
      // immutable list in this one snapshot; writers retain their locked guard.
      const [settings]=await tx.execute(sql`SELECT remote_solver_enabled,
        current_setting('default_transaction_read_only') AS default_read_only,
        current_setting('transaction_read_only') AS read_only,
        current_setting('transaction_isolation') AS isolation
        FROM sync_api_settings WHERE id=1`);
      if (!settings || settings.remote_solver_enabled!==false)
        throw new FirstWakeObserverFailure("configuration");
      if (settings.default_read_only!=="on" || settings.read_only!=="on" || settings.isolation!=="repeatable read")
        throw new FirstWakeObserverFailure("database");
      const [present]=await tx.execute(sql`SELECT FROM progressive_first_wake_policies
        WHERE review_sha256=${digest} AND solver_id=${solverId}::uuid`);
      if (!present) throw new FirstWakeObserverFailure("absent");
      try { return await observeFirstWake(tx,digest,solverId); }
      catch (error) {
        if (error instanceof FirstWakeRefused) throw new FirstWakeObserverFailure("evidence");
        throw error;
      }
    }, {isolationLevel:"repeatable read",accessMode:"read only"});
  } catch (error) {
    if (error instanceof FirstWakeObserverFailure) throw error;
    throw new FirstWakeObserverFailure("database");
  } finally { await client.sql.end({timeout:5}); }
}
if (process.argv[1] && import.meta.url===pathToFileURL(resolve(process.argv[1])).href)
  runFirstWakeObserver(process.argv.slice(2)).then(result=>console.log(JSON.stringify(result))).catch(error=>{
    const failure=firstWakeObserverFailure(error);
    console.error(failure.message);process.exitCode=failure.exitCode;
  });
