import { createHash, randomUUID } from "node:crypto";
import { spawn, type ChildProcess } from "node:child_process";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import { createClient, type DB } from "../src/client";
import { activateFastPassPolicy, previewFastPassPolicy } from "../src/progressive-fast-pass-policy";
import { refreshFastPassTargets } from "../src/progressive-fast-pass-planner";
import { pauseCampaign } from "../src/campaigns";
import { activateFirstWake, previewFirstWake, type FirstWakeScope } from "../src/progressive-first-wake-policy";
import { assertProgressiveStorageEvidenceRecoveryHost } from "../src/progressive-storage-recovery-scope";
import { pilotFixture } from "./progressive-targeted-diagnostic-recovery-fixture";
import { withProgressiveSyncApi } from "../../../apps/api/test/progressive-polar-import-fixture";

type Result = { code: number | null; stdout: string; stderr: string; signal: string | null };
const messages = {
  role: "Requires the configured HUB deployment role. Run only in an approved HUB environment.",
  configuration: "Configure an approved HUB DATABASE_URL and verify its HUB setting before observing.",
  scope: "Use exactly --solver-id UUID --review-sha256 SHA256 for the reviewed list.",
  database: "Database read failed. Verify connectivity, SELECT access, schema version and read-only snapshot support.",
  absent: "No stored review matches these identifiers. Confirm the solver and signed review; no observation was produced.",
  evidence: "Stored review failed immutable verification. Check its retained receipts; no observation was produced.",
} as const;

/** Use the actual entry point and committed campaign/activation fixture. No
 * mocks, role-guard replacement, read-write observer connection or live host. */
export async function verifyFirstWakeObserverCli(db: DB, campaignId: string, databaseUrl: string,
  cleanupCampaign: () => Promise<void>) {
  const prior = process.env;
  process.env = { ...prior, AIRFOILFOAM_DEPLOYMENT_ROLE: "hub", AIRFOILFOAM_BUILD_ID: "fixture-r105" };
  const solverId = randomUUID(), token = `isolated-targeted-diagnostic-recovery-${solverId}`;
  const [settings] = await db.execute(sql`SELECT enabled,remote_solver_enabled FROM sync_api_settings WHERE id=1`);
  const [scheduler] = await db.execute(sql`SELECT enabled FROM sweeper_state WHERE id=1`);
  const [permissions] = await db.execute(sql`SELECT can_fetch,can_push FROM sync_api_permissions WHERE data_type='sweeps'`);
  const [polarPermission] = await db.execute(sql`SELECT can_push FROM sync_api_permissions WHERE data_type='polars'`);
  const clients: ReturnType<typeof createClient>[] = [];
  const children = new Set<ChildProcess>();
  const pending = new Set<Promise<Result>>();
  const client = (name: string, readOnly = false) => {
    const value = createClient({ url: databaseUrl, max: 1, connection: {
      application_name: name, statement_timeout: "20s", ...(readOnly ? { default_transaction_read_only: "on" } : {}),
    } });
    clients.push(value);
    return value;
  };
  try {
    await db.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_enabled=false WHERE id=1`);
    await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type='sweeps'`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type='polars'`);
    await db.execute(sql`INSERT INTO registered_remote_solvers
      (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash,credential_version,build_version,last_heartbeat_at)
      VALUES (${solverId}::uuid,${randomUUID()},'observer CLI fixture',3,3,3,
        ${createHash('sha256').update(token).digest('hex')},1,'fixture-r105',clock_timestamp())`);
    const [generation] = await db.execute(sql`SELECT id,epoch_id,plan_revision_id,scope_signature
      FROM progressive_generations WHERE campaign_id=${campaignId}::uuid AND status='active'`);
    const adoption = { campaignId, epochId: String(generation.epoch_id), planRevisionId: String(generation.plan_revision_id) };
    const policy = await previewFastPassPolicy(db, adoption);
    await activateFastPassPolicy(db, adoption, policy.reviewSha256);
    for (let i=0;i<5;i++) if (!await refreshFastPassTargets(db, String(generation.epoch_id))) break;
    await pauseCampaign(db, campaignId);
    const samples = await pilotFixture.pilotWorkerObservation(db, solverId, token, "wake");
    await withProgressiveSyncApi(db, async app => {
      const response = await app.inject({ method: "POST", url: `/api/sync/v1/solvers/${solverId}/heartbeat`,
        headers: { "x-xfoilfoam-solver-token": token, "x-xfoilfoam-fast-pilot-fence": "3" }, payload: samples[1] });
      expect(response.statusCode, "Fixture HUB heartbeat must be eligible").toBe(200);
    });
    const units = await db.execute(sql`SELECT u.id FROM progressive_cfd_units u JOIN progressive_work w ON w.id=u.work_id
      WHERE w.generation_id=${generation.id}::uuid AND w.stage=2 AND u.aoa_deg=0 ORDER BY w.target_id`);
    const scope: FirstWakeScope = { ...adoption, generationId: String(generation.id), solverId,
      scopeSignature: String(generation.scope_signature), unitIds: units.map(u=>String(u.id)), capacity: 1,
      expiresAt: new Date(Date.now()+3600_000).toISOString() };
    const preview = await previewFirstWake(db, scope);
    await activateFirstWake(db, scope, preview.reviewSha256);
    const args = ["--solver-id", solverId, "--review-sha256", preview.reviewSha256];
    const start = (argv = args, overrides: NodeJS.ProcessEnv = {}) => {
      const child = spawn(process.execPath, ["--import", "tsx", fileURLToPath(new URL(
        "../../../apps/sweeper/src/first-wake-observer-cli.ts", import.meta.url)), ...argv], {
        cwd: fileURLToPath(new URL("../../../", import.meta.url)),
        env: { ...process.env, DATABASE_URL: databaseUrl, AIRFOILFOAM_DEPLOYMENT_ROLE: "hub", ...overrides },
        stdio: ["ignore", "pipe", "pipe"],
      });
      children.add(child);
      let stdout = "", stderr = "";
      const timeout = setTimeout(()=>child.kill("SIGKILL"), 40_000);
      child.stdout.on("data", value=>{ stdout+=value; if (stdout.length>100_000) child.kill("SIGKILL"); });
      child.stderr.on("data", value=>{ stderr+=value; if (stderr.length>100_000) child.kill("SIGKILL"); });
      const result = new Promise<Result>(resolve=>{
        child.on("error", ()=>resolve({code:-1,stdout:"",stderr:"",signal:"spawn-error"}));
        child.on("close", (code,signal)=>{ clearTimeout(timeout); children.delete(child); resolve({code,stdout,stderr,signal}); });
      });
      pending.add(result);
      void result.finally(()=>pending.delete(result));
      return result;
    };
    const refusal = (result: Result, kind: keyof typeof messages) => {
      expect(result.signal, "Observer CLI must exit normally under the real fixture role").toBeNull();
      expect(result.code).toBe(kind==="scope" ? 2 : 1);
      expect(result.stdout==="", "Refused CLI must not emit observation or driver data").toBe(true);
      expect(result.stderr===`First-attempt wake observer [${kind}]: ${messages[kind]}\n`,
        "CLI stderr must be the fixed actionable category, without exception/SQL/credentials").toBe(true);
    };
    const observation = (result: Result) => {
      expect(result.signal, "Actual observer subprocess must not time out").toBeNull();
      expect(result.code, "Actual observer must execute under the unmodified HUB test role").toBe(0);
      expect(result.stderr==="", "Successful observation must have no stderr").toBe(true);
      let value: Record<string, any>;
      try { value=JSON.parse(result.stdout); } catch { throw Error("Observer did not emit valid JSON"); }
      expect(value).toMatchObject({kind:"first-wake-observation",reviewSha256:preview.reviewSha256,
        counts:{reviewed:3,claimed:0,running:0,credited:0,activeSeconds:0}});
      expect(value.observationSha256).toMatch(/^[a-f0-9]{64}$/);
      return value;
    };
    const inventory = async () => {
      const rows = await db.execute(sql`SELECT jsonb_build_object(
        'settings',(SELECT to_jsonb(s) FROM sync_api_settings s WHERE id=1),
        'scheduler',(SELECT to_jsonb(s) FROM sweeper_state s WHERE id=1),
        'solver',(SELECT to_jsonb(s) FROM registered_remote_solvers s WHERE id=${solverId}::uuid),
        'units',(SELECT jsonb_agg(to_jsonb(u) ORDER BY u.id) FROM progressive_cfd_units u JOIN progressive_work w ON w.id=u.work_id WHERE w.generation_id=${generation.id}::uuid),
        'policy',(SELECT to_jsonb(p) FROM progressive_first_wake_policies p WHERE review_sha256=${preview.reviewSha256}),
        'grants',(SELECT jsonb_agg(to_jsonb(g) ORDER BY g.position) FROM progressive_first_wake_grants g WHERE review_sha256=${preview.reviewSha256}),
        'claims',(SELECT count(*) FROM progressive_first_wake_claims),
        'dispatches',(SELECT count(*) FROM progressive_remote_dispatches),
        'jobs',(SELECT count(*) FROM sim_jobs)) AS value`);
      return createHash('sha256').update(JSON.stringify(rows)).digest('hex');
    };
    const original = await inventory();
    observation(await start());
    expect(await inventory()).toBe(original);
    for (const role of [undefined, "remote-solver", "test"]) refusal(await start(args, {AIRFOILFOAM_DEPLOYMENT_ROLE:role}), "role");
    for (const url of [undefined, "not-a-url-with-private-marker"]) refusal(await start(args, {DATABASE_URL:url}), "configuration");
    refusal(await start([...args,"--unknown-private-token","private-argument"]), "scope");
    refusal(await start(["--solver-id","invalid-private-token","--review-sha256",preview.reviewSha256]), "scope");
    refusal(await start(["--solver-id",solverId,"--review-sha256","f".repeat(64)]), "absent");
    const unavailable = new URL(databaseUrl); unavailable.hostname="127.0.0.1"; unavailable.port="1";
    refusal(await start(args,{DATABASE_URL:unavailable.toString()}), "database");

    // The test database really enforces PostgreSQL's reported 25006 boundary.
    const reader=client("observer-readonly-regression",true);
    const sqlstate = (error: unknown) => (error as {code?:string;cause?:{code?:string}})?.code ??
      (error as {cause?:{code?:string}})?.cause?.code;
    const lockedReader = await reader.db.transaction(async tx=>{
      await assertProgressiveStorageEvidenceRecoveryHost(tx as unknown as DB);
    }, {isolationLevel:"repeatable read",accessMode:"read only"}).then(()=>null,sqlstate);
    expect(lockedReader).toBe("25006");

    const locker=client("observer-lock-fixture"), writer=client("observer-writer-guard-fixture");
    await locker.db.transaction(async tx=>{
      await tx.execute(sql`SELECT id FROM sync_api_settings WHERE id=1 FOR UPDATE`);
      observation(await start());
      const blockedWriter=await writer.db.transaction(async connection=>{
        await connection.execute(sql`SET LOCAL lock_timeout='150ms'`);
        await assertProgressiveStorageEvidenceRecoveryHost(connection as unknown as DB);
      }).then(()=>null,sqlstate);
      expect(blockedWriter, "All writer guards must retain FOR SHARE locking").toBe("55P03");
    });

    let release!: () => void, acquired!: () => void;
    const released=new Promise<void>(resolve=>{release=resolve;});
    const ready=new Promise<void>(resolve=>{acquired=resolve;});
    const lock=locker.db.transaction(async tx=>{
      await tx.execute(sql`LOCK TABLE progressive_first_wake_grants IN ACCESS EXCLUSIVE MODE`);
      acquired(); await released;
    });
    await ready;
    const concurrent=start();
    try {
      let waiting=false;
      for (let i=0;i<250;i++) {
        const [row]=await db.execute(sql`SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database()
          AND application_name='first-wake-observer' AND wait_event_type='Lock'
          AND query LIKE '%progressive_first_wake_grants%') AS waiting`);
        if (row.waiting) {waiting=true;break;}
        await delay(20);
      }
      expect(waiting, "Actual CLI must reach evidence read within its guarded snapshot").toBe(true);
      await writer.db.transaction(async tx=>{
        await tx.execute(sql`SET LOCAL lock_timeout='500ms'`);
        await tx.execute(sql`UPDATE sync_api_settings SET remote_solver_enabled=true WHERE id=1`);
      });
    } finally {release();await lock;}
    observation(await concurrent);
    refusal(await start(), "configuration");
    await db.execute(sql`UPDATE sync_api_settings SET remote_solver_enabled=false WHERE id=1`);

    // A real database/schema read failure must never masquerade as absent evidence.
    await db.execute(sql`ALTER TABLE progressive_first_wake_policies RENAME TO observer_fixture_policies`);
    try {refusal(await start(), "database");}
    finally {await db.execute(sql`ALTER TABLE observer_fixture_policies RENAME TO progressive_first_wake_policies`);}

    // Hide members through a fixture-only view without modifying their immutable
    // bytes. A present but unverifiable review differs from an absent review.
    await db.execute(sql`ALTER TABLE progressive_first_wake_grants RENAME TO observer_fixture_grants`);
    try {
      await db.execute(sql`CREATE VIEW progressive_first_wake_grants AS SELECT * FROM observer_fixture_grants WHERE false`);
      try {refusal(await start(), "evidence");}
      finally {await db.execute(sql`DROP VIEW progressive_first_wake_grants`);}
    } finally {await db.execute(sql`ALTER TABLE observer_fixture_grants RENAME TO progressive_first_wake_grants`);}
    expect(await inventory()).toBe(original);
    console.log(JSON.stringify({component:"first-wake-observer-real-cli",signedMembers:3,
      readOnlyDefault:true,isolation:"repeatable read",originalFailureSqlstate:lockedReader,
      writerLockSqlstate:"55P03",sameSnapshotConcurrentHubChange:true,mutations:0}));
  } finally {
    process.env=prior;
    for (const child of children) child.kill("SIGKILL");
    await Promise.allSettled([...pending]);
    await Promise.allSettled(clients.map(value=>value.sql.end({timeout:5})));
    await cleanupCampaign();
    await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
    await db.execute(sql`UPDATE sync_api_settings SET enabled=${settings.enabled},remote_solver_enabled=${settings.remote_solver_enabled} WHERE id=1`);
    await db.execute(sql`UPDATE sweeper_state SET enabled=${scheduler.enabled} WHERE id=1`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=${permissions.can_fetch},can_push=${permissions.can_push} WHERE data_type='sweeps'`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_push=${polarPermission.can_push} WHERE data_type='polars'`);
  }
}
