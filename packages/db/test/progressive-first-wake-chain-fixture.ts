import { execFile } from "node:child_process";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { createHash, randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import { createClient, type DB } from "../src/client";
import { analysisContentHash } from "../src/analysis-target";
import { pauseCampaign } from "../src/campaigns";
import { authorizeProgressiveRemoteStart } from "../src/progressive-remote-start";
import { claimProgressiveCfdBatch } from "../src/progressive-cfd";
import { activateFastPassPolicy, previewFastPassPolicy } from "../src/progressive-fast-pass-policy";
import { refreshFastPassTargets } from "../src/progressive-fast-pass-planner";
import {
  activateFirstWake,
  disableFirstWake,
  previewFirstWake,
  FirstWakeRefused,
  type FirstWakeScope,
} from "../src/progressive-first-wake-policy";
import { FIRST_WAKE_POLICY } from "../src/progressive-first-wake";
import { observeFirstWake } from "../src/progressive-first-wake-observer";
import {
  enableRegisteredShortWorkOnly,
  endRegisteredShortWorkOnly,
  previewRegisteredShortWorkOnly,
} from "../src/registered-short-work-only";
import { withProgressiveSyncApi } from "../../../apps/api/test/progressive-polar-import-fixture";
import { archiveReportFixture } from "../test-support/progressive-report-archive-fixture";
import { pilotFixture } from "./progressive-targeted-diagnostic-recovery-fixture";
import { verifyFirstWakeDiagnosticClosure } from "./progressive-first-wake-diagnostic-fixture";

type Archive = Parameters<typeof pilotFixture.exerciseFastPilotReport>[2];

// Exercise the real entry points against this disposable PostgreSQL copy.
// No credential, fixture URL or child exception is printed on refusal.
async function cli(
  url: string,
  script: "operator" | "observer",
  args: string[],
  scope?: FirstWakeScope,
  refused = false,
) {
  const cwd = fileURLToPath(new URL("../../../", import.meta.url));
  const parent = join(cwd, ".codex-artifacts");
  await mkdir(parent, { recursive: true, mode: 0o700 });
  const dir = await mkdtemp(join(parent, "first-wake-"));
  try {
    if (scope) {
      const file = join(dir, "scope.json");
      await writeFile(file, JSON.stringify(scope), { mode: 0o600 });
      args = [...args, "--scope-file", file];
    }
    const result = await new Promise<{ code: unknown; stdout: string; stderr: string }>((resolve) => {
      execFile(
        process.execPath,
        ["--import", "tsx", `apps/sweeper/src/first-wake-${script}-cli.ts`, ...args],
        { cwd, env: { ...process.env, DATABASE_URL: url }, timeout: 40_000, maxBuffer: 150_000, encoding: "utf8" },
        (error, stdout, stderr) => resolve({ code: error?.code ?? 0, stdout, stderr }),
      );
    });
    expect(result.code, `First-wake ${script} must exit normally under the isolated test role`).toBe(refused ? 1 : 0);
    if (refused) {
      expect(result.stdout === "").toBe(true);
      expect(result.stderr.startsWith("First-attempt wake operation unconfirmed.")).toBe(true);
      return;
    }
    expect(result.stderr === "").toBe(true);
    return JSON.parse(result.stdout);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

/** Committed, isolated Coordinator case DB: two real connections contend for
 * the same predecessor. Campaign cleanup owns all scientific fixture rows. */
export async function verifyFirstWakeChain(db: DB, campaignId: string, archive: Archive, url: string) {
  const priorEnv = process.env;
  const solverId = randomUUID(),
    token = `isolated-targeted-diagnostic-recovery-${solverId}`;
  const clients = [createClient({ url, max: 1 }), createClient({ url, max: 1 })];
  try {
    process.env = { ...priorEnv, AIRFOILFOAM_DEPLOYMENT_ROLE: "hub", AIRFOILFOAM_BUILD_ID: "fixture-r105" };
    await db.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_enabled=false WHERE id=1`);
    await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type='sweeps'`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type='polars'`);
    await db.execute(sql`INSERT INTO registered_remote_solvers
      (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash,credential_version,build_version,last_heartbeat_at)
      VALUES (${solverId}::uuid,${randomUUID()},'first-wake follow-up fixture',3,3,3,
        ${createHash("sha256").update(token).digest("hex")},1,'fixture-r105',clock_timestamp())`);
    const [generation] = await db.execute(sql`SELECT id,epoch_id,plan_revision_id,scope_signature
      FROM progressive_generations WHERE campaign_id=${campaignId}::uuid AND status='active'`);
    const adoption = {
      campaignId,
      planRevisionId: String(generation.plan_revision_id),
      epochId: String(generation.epoch_id),
    };
    await activateFastPassPolicy(db, adoption, (await previewFastPassPolicy(db, adoption)).reviewSha256);
    for (let i = 0; i < 5; i++) if (!(await refreshFastPassTargets(db, String(generation.epoch_id)))) break;
    await pauseCampaign(db, campaignId);
    const units =
      await db.execute(sql`SELECT u.id FROM progressive_cfd_units u JOIN progressive_work w ON w.id=u.work_id
      WHERE w.generation_id=${generation.id}::uuid AND w.stage=2 AND u.aoa_deg=0 ORDER BY w.target_id`);
    expect(units).toHaveLength(3);
    const scope = (id: string): FirstWakeScope => ({
      ...adoption,
      generationId: String(generation.id),
      scopeSignature: String(generation.scope_signature),
      solverId,
      unitIds: [id],
      capacity: 1,
      expiresAt: new Date(Date.now() + 3600_000).toISOString(),
    });
    const beat = async (gatewayOnly = false, connection: DB = db) => {
      const samples = await pilotFixture.pilotWorkerObservation(connection, solverId, token, "wake");
      await withProgressiveSyncApi(connection, async (app) => {
        const response = await app.inject({
          method: "POST",
          url: `/api/sync/v1/solvers/${solverId}/heartbeat`,
          headers: { "x-xfoilfoam-solver-token": token, "x-xfoilfoam-fast-pilot-fence": "3" },
          payload: samples[gatewayOnly ? 2 : 1],
        });
        expect(response.statusCode, response.body).toBe(200);
      });
    };
    const claim = () =>
      claimProgressiveCfdBatch(db, {
        owner: `remote-progressive-${solverId}`,
        leaseSeconds: 120,
        maximumUnits: 48,
        remoteSolverId: solverId,
        requireSweeperEnabled: true,
        solverBudgetVersion: 2,
        fastWakeVersion: 1,
        allowedSolverFamilies: ["simpleFoam"],
      });
    const start = async (envelope: Awaited<ReturnType<typeof pilotFixture.bindNext>>, windowId: string) => {
      expect(
        await authorizeProgressiveRemoteStart(db, {
          solverId,
          executionId: envelope.scope.executionId,
          contentSignature: envelope.contentSignature,
          pilotWindowId: windowId,
        }),
      ).toMatchObject({ kind: "authorized" });
    };
    const open = async (s: FirstWakeScope, digest: string) => {
      await beat();
      const reviewed = await previewRegisteredShortWorkOnly(db, solverId, new Date(s.expiresAt), FIRST_WAKE_POLICY, {
        firstWakeReviewSha256: digest,
      });
      return (await enableRegisteredShortWorkOnly(
        db,
        solverId,
        new Date(s.expiresAt),
        reviewed.planSha256,
        FIRST_WAKE_POLICY,
        { firstWakeReviewSha256: digest },
      ))!;
    };
    const close = async (digest: string, windowId: string) => {
      await disableFirstWake(db, digest, solverId);
      await beat();
      await endRegisteredShortWorkOnly(db, solverId, windowId);
    };
    const protectedProof = async (digest: string, connection: DB = db) =>
      analysisContentHash(
        await connection.execute(sql`SELECT
      (SELECT to_jsonb(p) FROM progressive_first_wake_policies p WHERE review_sha256=${digest}) AS policy,
      (SELECT jsonb_agg(to_jsonb(g) ORDER BY position) FROM progressive_first_wake_grants g WHERE review_sha256=${digest}) AS grants,
      (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.unit_id) FROM progressive_first_wake_claims c JOIN progressive_first_wake_grants g USING(unit_id) WHERE g.review_sha256=${digest}) AS claims,
      (SELECT to_jsonb(d) FROM progressive_first_wake_disables d WHERE review_sha256=${digest}) AS disabled`),
      );
    const refuse = async (work: Promise<unknown>) => expect(work).rejects.toBeInstanceOf(FirstWakeRefused);
    await beat();
    const rootScope = scope(String(units[0].id));
    const root = await previewFirstWake(db, rootScope);
    expect(root.review).not.toHaveProperty("predecessor");
    expect(Object.keys(root.review).sort()).toEqual(["mesher", "policy", "scope", "units", "version", "worker"]);
    expect((await cli(url, "operator", ["preview"], rootScope)).result).toEqual(root);
    await activateFirstWake(db, rootScope, root.reviewSha256);
    const otherScope = scope(String(units[1].id));
    await refuse(previewFirstWake(db, otherScope));
    await expect(
      db.execute(sql`INSERT INTO progressive_first_wake_policies
      (review_sha256,generation_id,solver_id,review,expires_at)
      SELECT ${"1".repeat(64)},generation_id,solver_id,review,expires_at FROM progressive_first_wake_policies
      WHERE review_sha256=${root.reviewSha256}`),
    ).rejects.toMatchObject({ code: "23505", constraint_name: "first_wake_chain_one_root_uq" });
    await refuse(previewFirstWake(db, otherScope, "a".repeat(64)));
    await refuse(previewFirstWake(db, otherScope, root.reviewSha256));
    const rootWindow = await open(rootScope, root.reviewSha256);
    const rootBatch = await claim();
    expect(rootBatch).toHaveLength(1);
    const rootEnvelope = await pilotFixture.bindNext(db, { solverId }, rootBatch, 1);
    await pilotFixture.rollback(db, "settled no-start still consumes the original grant", async (tx) => {
      await disableFirstWake(tx, root.reviewSha256, solverId);
      await pilotFixture.cancelNeverStarted(tx, rootEnvelope, tx, true);
      await beat(false, tx);
      await endRegisteredShortWorkOnly(tx, solverId, String(rootWindow.id));
      expect((await observeFirstWake(tx, root.reviewSha256, solverId)).counts).toMatchObject({
        credited: 0,
        claimed: 1,
        activeSeconds: 0,
      });
      expect((await previewFirstWake(tx, otherScope, root.reviewSha256)).review.predecessor?.claimed).toBe(1);
      await refuse(previewFirstWake(tx, rootScope, root.reviewSha256));
    });
    await start(rootEnvelope, String(rootWindow.id));
    await db.execute(sql`UPDATE progressive_report_storage_policy SET normalization_enabled=true WHERE id=1`);
    await pilotFixture.exerciseFastPilotReport(db, rootEnvelope, archive, "accepted");
    await disableFirstWake(db, root.reviewSha256, solverId);
    await beat();
    await refuse(previewFirstWake(db, otherScope, root.reviewSha256));
    await pilotFixture.rollback(db, "expired alone is not a closed predecessor", async (tx) => {
      await tx.execute(sql`UPDATE registered_short_work_only_windows SET expires_at=clock_timestamp()-interval '1 millisecond'
        WHERE id=${rootWindow.id}::uuid`);
      await refuse(previewFirstWake(tx, otherScope, root.reviewSha256));
    });
    await endRegisteredShortWorkOnly(db, solverId, String(rootWindow.id));
    // A closed grant stops asking for the dedicated pool probe.
    await beat(true);
    expect(
      await db.execute(sql`SELECT
      (metadata->>'fastPilotDrainedAt')::timestamptz >= d.disabled_at AS after_disable,
      (metadata->>'fastPilotDrainedAt')::timestamptz < (metadata#>>'{health,sampledAt}')::timestamptz AS retained,
      metadata#>'{progressiveExecution,fastWakeVersion}' IS NULL AS gateway_only
      FROM registered_remote_solvers CROSS JOIN progressive_first_wake_disables d
      WHERE id=${solverId}::uuid AND d.review_sha256=${root.reviewSha256}`),
    ).toEqual([{ after_disable: true, retained: true, gateway_only: true }]);
    const rootProof = await protectedProof(root.reviewSha256);
    expect((await observeFirstWake(db, root.reviewSha256, solverId)).counts).toMatchObject({
      claimed: 1,
      credited: 1,
      running: 0,
    });
    const firstScope = scope(String(units[1].id)),
      secondScope = scope(String(units[2].id));
    await cli(url, "operator", ["preview"], firstScope, true);
    const first = await previewFirstWake(db, firstScope, root.reviewSha256);
    expect(
      await db.execute(sql`SELECT result_payload_hash IS NOT NULL AS normalized FROM progressive_remote_reports
      WHERE sim_job_id=${rootEnvelope.scope.executionId}::uuid`),
    ).toEqual([{ normalized: true }]);
    for (const omitMember of [false, true])
      await pilotFixture.rollback(db, "compacted predecessor report custody", async (tx) => {
        await tx.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
        SELECT * FROM public.progressive_remote_reports WHERE sim_job_id=${rootEnvelope.scope.executionId}::uuid`);
        await archiveReportFixture(tx, "remote", rootEnvelope.scope.executionId, 1, { omitMember });
        const preview = previewFirstWake(tx, firstScope, root.reviewSha256);
        if (omitMember) await refuse(preview);
        else expect((await preview).reviewSha256).toBe(first.reviewSha256);
      });
    // Replay the actual migration bytes over populated 0286 tables. Shadow
    // only the two index owners so the original migration can run verbatim.
    await pilotFixture.rollback(db, "upgrade a closed 0286 pilot", async (tx) => {
      const schema = sql.identifier("pilot_" + randomUUID().replaceAll("-", ""));
      await tx.execute(sql`CREATE SCHEMA ${schema}`);
      await tx.execute(sql`SET LOCAL search_path TO ${schema},public`);
      await tx.execute(sql`CREATE TABLE progressive_work (LIKE public.progressive_work);
        ALTER TABLE progressive_work ADD PRIMARY KEY(id);
        INSERT INTO progressive_work SELECT * FROM public.progressive_work;
        CREATE TABLE progressive_generation_targets (LIKE public.progressive_generation_targets);
        INSERT INTO progressive_generation_targets SELECT * FROM public.progressive_generation_targets`);
      const migrate = async (name: string) => {
        const source = await readFile(new URL(`../migrations/${name}.sql`, import.meta.url), "utf8");
        for (const statement of source.split("--> statement-breakpoint")) await tx.execute(sql.raw(statement));
      };
      await migrate("0286_first_attempt_fast_wake");
      await tx.execute(sql`INSERT INTO progressive_first_wake_policies
        SELECT review_sha256,generation_id,solver_id,review,activated_at,expires_at FROM public.progressive_first_wake_policies;
        INSERT INTO progressive_first_wake_grants SELECT * FROM public.progressive_first_wake_grants;
        INSERT INTO progressive_first_wake_claims SELECT * FROM public.progressive_first_wake_claims;
        INSERT INTO progressive_first_wake_disables SELECT * FROM public.progressive_first_wake_disables`);
      await expect(
        tx.transaction((nested) =>
          nested.execute(sql`INSERT INTO progressive_first_wake_policies
        (review_sha256,generation_id,solver_id,review,expires_at)
        VALUES (${first.reviewSha256},${generation.id}::uuid,${solverId}::uuid,
          ${JSON.stringify(first.review)}::jsonb,${firstScope.expiresAt}::timestamptz)`),
        ),
      ).rejects.toMatchObject({ code: "23505", constraint_name: "progressive_first_wake_policies_generation_id_key" });
      await migrate("0287_first_wake_review_chain");
      expect(await protectedProof(root.reviewSha256, tx)).toBe(rootProof);
      expect(await activateFirstWake(tx, rootScope, root.reviewSha256)).toMatchObject({
        activated: false,
        enabled: false,
      });
      expect(await activateFirstWake(tx, firstScope, first.reviewSha256, root.reviewSha256)).toMatchObject({
        activated: true,
      });
      expect(await protectedProof(root.reviewSha256, tx)).toBe(rootProof);
    });
    const parentArgs = ["--predecessor-review-sha256", root.reviewSha256];
    expect((await cli(url, "operator", ["preview", ...parentArgs], firstScope)).result).toEqual(first);
    await cli(url, "operator", ["activate", "--review-sha256", first.reviewSha256], firstScope, true);
    await cli(url, "operator", ["preview", ...parentArgs, ...parentArgs], firstScope, true);
    await cli(url, "operator", ["disable", "--review-sha256", root.reviewSha256, ...parentArgs], rootScope, true);
    const second = await previewFirstWake(db, secondScope, root.reviewSha256);
    expect(first.review.predecessor).toMatchObject({
      reviewSha256: root.reviewSha256,
      windowId: rootWindow.id,
      claimed: 1,
    });
    for (const [label, statement] of [
      [
        "unfinished claim",
        sql`UPDATE progressive_cfd_attempts SET outcome='running',finished_at=NULL WHERE token=${rootBatch[0].token}::uuid`,
      ],
      [
        "unfinished ingestion",
        sql`UPDATE sim_jobs SET "ingestedAt"=NULL WHERE id=${rootEnvelope.scope.executionId}::uuid`,
      ],
      [
        "missing signed stop",
        sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${rootEnvelope.scope.executionId}::uuid`,
      ],
      [
        "unapplied report",
        sql`DELETE FROM progressive_remote_progress_receipts WHERE sim_job_id=${rootEnvelope.scope.executionId}::uuid`,
      ],
      [
        "missing source inventory",
        sql`DELETE FROM progressive_remote_report_sources WHERE sim_job_id=${rootEnvelope.scope.executionId}::uuid`,
      ],
      [
        "missing raw receipt",
        sql`DELETE FROM progressive_remote_evidence_receipts WHERE sim_job_id=${rootEnvelope.scope.executionId}::uuid`,
      ],
      [
        "missing archive member",
        sql`DELETE FROM solver_evidence_artifact_members m USING solver_evidence_archives ar,
        result_attempts raw WHERE m.archive_id=ar.id AND ar.result_attempt_id=raw.id AND raw.sim_job_id=${rootEnvelope.scope.executionId}::uuid
          AND m.member_path='evidence_manifest.json'`,
      ],
      [
        "stale worker",
        sql`UPDATE registered_remote_solvers SET last_heartbeat_at=clock_timestamp()-interval '10 minutes' WHERE id=${solverId}::uuid`,
      ],
      [
        "failed measured drain",
        sql`UPDATE registered_remote_solvers SET metadata=jsonb_set(metadata,'{fastPilotDrainedAt}','null')
        WHERE id=${solverId}::uuid`,
      ],
      [
        "missing drain history",
        sql`UPDATE registered_remote_solvers SET metadata=metadata-'fastPilotDrainedAt' WHERE id=${solverId}::uuid`,
      ],
      [
        "drain before disable",
        sql`UPDATE registered_remote_solvers SET metadata=jsonb_set(metadata,'{fastPilotDrainedAt}',
          to_jsonb(d.disabled_at-interval '1 second')) FROM progressive_first_wake_disables d
          WHERE id=${solverId}::uuid AND d.review_sha256=${root.reviewSha256}`,
      ],
      [
        "active probe with a stale drain",
        sql`UPDATE registered_remote_solvers SET metadata=jsonb_set(metadata,'{progressiveExecution,fastWakeVersion}','1')
        WHERE id=${solverId}::uuid`,
      ],
      ["busy worker", sql`UPDATE registered_remote_solvers SET active_aoa_count=1 WHERE id=${solverId}::uuid`],
      [
        "changed worker",
        sql`UPDATE registered_remote_solvers SET build_version='different-build' WHERE id=${solverId}::uuid`,
      ],
      [
        "unsigned closed plan",
        sql`UPDATE registered_short_work_only_windows SET plan=jsonb_set(plan,'{capacity}','2') WHERE id=${rootWindow.id}::uuid`,
      ],
      [
        "changed closed receipt",
        sql`UPDATE registered_short_work_only_windows SET ended_at=ended_at+interval '1 millisecond' WHERE id=${rootWindow.id}::uuid`,
      ],
    ] as const)
      await pilotFixture.rollback(db, label, async (tx) => {
        await tx.execute(statement);
        await refuse(activateFirstWake(tx, firstScope, first.reviewSha256, root.reviewSha256));
      });
    await pilotFixture.rollback(db, "another FAST policy still owns the worker", async (tx) => {
      const competing = { mesher: root.review.mesher, scope: rootScope, units: root.review.units };
      await tx.execute(sql`INSERT INTO progressive_fast_wake_policies
        (review_sha256,generation_id,solver_id,review,expires_at)
        VALUES (${analysisContentHash(competing)},${generation.id}::uuid,${solverId}::uuid,
          ${JSON.stringify(competing)}::jsonb,${rootScope.expiresAt}::timestamptz)`);
      await refuse(previewFirstWake(tx, firstScope, root.reviewSha256));
    });
    await pilotFixture.rollback(db, "pending report obligation", async (tx) => {
      await tx.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report)
        VALUES (${rootEnvelope.scope.executionId}::uuid,99,${"a".repeat(64)},
          ${JSON.stringify({ version: 1, executionId: rootEnvelope.scope.executionId, sequence: 99 })}::jsonb)`);
      await refuse(previewFirstWake(tx, firstScope, root.reviewSha256));
    });
    await refuse(previewFirstWake(db, { ...firstScope, unitIds: rootScope.unitIds }, root.reviewSha256));
    await refuse(previewFirstWake(db, { ...firstScope, capacity: 2 }, root.reviewSha256));
    await refuse(previewFirstWake(db, { ...firstScope, scopeSignature: "e".repeat(64) }, root.reviewSha256));
    await refuse(previewFirstWake(db, { ...firstScope, epochId: randomUUID() }, root.reviewSha256));
    await refuse(activateFirstWake(db, secondScope, first.reviewSha256, root.reviewSha256));
    await beat(true);
    // Hold the first real transaction before commit, while the second session
    // reaches the product's admission mutex. Never emulate concurrency with
    // interleaved savepoints on a single connection.
    let prepared!: () => void, release!: () => void;
    const ready = new Promise<void>((r) => {
        prepared = r;
      }),
      gate = new Promise<void>((r) => {
        release = r;
      });
    const held = new Proxy(clients[0].db, {
      get(target, key) {
        if (key === "transaction")
          return (run: (tx: DB) => Promise<unknown>) =>
            target.transaction(async (raw) => {
              const result = await run(raw as unknown as DB);
              prepared();
              await gate;
              return result;
            });
        const value = Reflect.get(target, key, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const winning = activateFirstWake(held, firstScope, first.reviewSha256, root.reviewSha256);
    try {
      await Promise.race([
        ready,
        winning.then(() => {
          throw Error("Expected held activation transaction");
        }),
      ]);
      await refuse(activateFirstWake(clients[1].db, secondScope, second.reviewSha256, root.reviewSha256));
    } finally {
      release();
      await winning;
    }
    expect(await winning).toMatchObject({ activated: true, enabled: true });
    expect(await activateFirstWake(db, firstScope, first.reviewSha256, root.reviewSha256)).toMatchObject({
      activated: false,
      enabled: true,
    });
    await refuse(activateFirstWake(db, firstScope, first.reviewSha256));
    await refuse(activateFirstWake(db, secondScope, second.reviewSha256, root.reviewSha256));
    await expect(
      db.execute(sql`INSERT INTO progressive_first_wake_policies
      (review_sha256,generation_id,solver_id,review,expires_at,predecessor_review_sha256)
      VALUES (${second.reviewSha256},${generation.id}::uuid,${solverId}::uuid,${JSON.stringify(second.review)}::jsonb,
        ${secondScope.expiresAt}::timestamptz,${root.reviewSha256})`),
    ).rejects.toMatchObject({ code: "23505", constraint_name: "first_wake_chain_one_successor_uq" });
    const spare = second.review.units[0];
    await expect(
      db.execute(sql`INSERT INTO progressive_first_wake_grants
      (unit_id,target_id,work_id,review_sha256,position,recipe_id,receipt,receipt_sha256)
      VALUES (${spare.unitId}::uuid,${spare.targetId},${root.review.units[0].workId}::uuid,${first.reviewSha256},1,
        ${spare.recipeId},${JSON.stringify(spare)}::jsonb,${analysisContentHash(spare)})`),
    ).rejects.toMatchObject({ code: "23505", constraint_name: "first_wake_chain_disjoint_work_uq" });
    expect(await protectedProof(root.reviewSha256)).toBe(rootProof);
    await beat();
    await pilotFixture.rollback(db, "changed predecessor after activation", async (tx) => {
      await tx.execute(sql`UPDATE registered_short_work_only_windows SET ended_at=ended_at+interval '1 millisecond'
        WHERE id=${rootWindow.id}::uuid`);
      await refuse(activateFirstWake(tx, firstScope, first.reviewSha256, root.reviewSha256));
      await refuse(
        previewRegisteredShortWorkOnly(tx, solverId, new Date(firstScope.expiresAt), FIRST_WAKE_POLICY, {
          firstWakeReviewSha256: first.reviewSha256,
        }),
      );
    });
    const nextWindow = await open(firstScope, first.reviewSha256);
    expect(await activateFirstWake(db, firstScope, first.reviewSha256, root.reviewSha256)).toMatchObject({
      activated: false,
      enabled: true,
    });
    const failedBatch = await claim();
    expect(failedBatch).toHaveLength(1);
    const failedEnvelope = await pilotFixture.bindNext(db, { solverId }, failedBatch, 1);
    await start(failedEnvelope, String(nextWindow.id));
    await pilotFixture.rollback(db, "zero-point hard solver diagnostic retains its failed charge", async tx => {
      await verifyFirstWakeDiagnosticClosure(tx, failedEnvelope, first.reviewSha256, String(nextWindow.id),
        firstScope, secondScope, () => beat(false, tx));
    });
    await pilotFixture.exerciseFastPilotReport(db, failedEnvelope, archive, "rejected");
    expect((await observeFirstWake(db, first.reviewSha256, solverId)).counts).toMatchObject({
      claimed: 1,
      running: 0,
      credited: 0,
    });
    await refuse(previewFirstWake(db, secondScope, first.reviewSha256));
    await close(first.reviewSha256, String(nextWindow.id));
    const failedProof = await db.execute(sql`SELECT to_jsonb(a) AS attempt,to_jsonb(raw) AS raw
      FROM progressive_cfd_attempts a JOIN progressive_cfd_evidence e ON e.attempt_token=a.token
      JOIN result_attempts raw ON raw.id=e.result_attempt_id WHERE a.token=${failedBatch[0].token}::uuid`);
    expect(failedProof).toHaveLength(1);
    await pilotFixture.rollback(db, "a missing solved source cannot become a diagnostic", async tx => {
      await pilotFixture.shadow(tx, "progressive_cfd_evidence");
      await tx.execute(sql`DELETE FROM progressive_cfd_evidence WHERE attempt_token=${failedBatch[0].token}::uuid`);
      await refuse(previewFirstWake(tx, secondScope, first.reviewSha256));
    });
    await pilotFixture.rollback(db, "uncredited failures still require complete archives", async (tx) => {
      await tx.execute(sql`UPDATE solver_evidence_archives SET state='superseded',"supersededAt"=clock_timestamp()
        WHERE result_attempt_id IN (SELECT id FROM result_attempts WHERE sim_job_id=${failedEnvelope.scope.executionId}::uuid)`);
      await refuse(previewFirstWake(tx, secondScope, first.reviewSha256));
    });
    await pilotFixture.rollback(db, "no borrowing an earlier grant after failure", async (tx) => {
      await refuse(previewFirstWake(tx, rootScope, first.reviewSha256));
      await refuse(previewFirstWake(tx, firstScope, first.reviewSha256));
    });
    const tail = await previewFirstWake(db, secondScope, first.reviewSha256);
    const tailArgs = [
      "activate",
      "--review-sha256",
      tail.reviewSha256,
      "--predecessor-review-sha256",
      first.reviewSha256,
    ];
    expect((await cli(url, "operator", tailArgs, secondScope)).result).toMatchObject({
      activated: true,
      enabled: true,
    });
    expect((await cli(url, "operator", tailArgs, secondScope)).result).toMatchObject({
      activated: false,
      enabled: true,
    });
    const tailWindow = await open(secondScope, tail.reviewSha256);
    const tailBatch = await claim();
    expect(tailBatch).toHaveLength(1);
    const tailEnvelope = await pilotFixture.bindNext(db, { solverId }, tailBatch, 1);
    await start(tailEnvelope, String(tailWindow.id));
    await pilotFixture.exerciseFastPilotReport(db, tailEnvelope, archive, "accepted");
    await close(tail.reviewSha256, String(tailWindow.id));
    for (const [digest, credit] of [
      [root.reviewSha256, 1],
      [first.reviewSha256, 0],
      [tail.reviewSha256, 1],
    ] as const) {
      const observation = await observeFirstWake(db, digest, solverId);
      expect(observation.enabled).toBe(false);
      expect(observation.counts).toMatchObject({ reviewed: 1, claimed: 1, running: 0, credited: credit });
    }
    const observed = await cli(url, "observer", ["--solver-id", solverId, "--review-sha256", first.reviewSha256]);
    expect(observed).toMatchObject({
      enabled: false,
      predecessor: first.review.predecessor,
      counts: { claimed: 1, credited: 0, running: 0 },
    });
    const { observationSha256, ...proof } = observed;
    expect(analysisContentHash(proof)).toBe(observationSha256);
    expect(
      await db.execute(sql`SELECT to_jsonb(a) AS attempt,to_jsonb(raw) AS raw
      FROM progressive_cfd_attempts a JOIN progressive_cfd_evidence e ON e.attempt_token=a.token
      JOIN result_attempts raw ON raw.id=e.result_attempt_id WHERE a.token=${failedBatch[0].token}::uuid`),
    ).toEqual(failedProof);
    expect(await protectedProof(root.reviewSha256)).toBe(rootProof);
    expect(await activateFirstWake(db, rootScope, root.reviewSha256)).toMatchObject({
      activated: false,
      enabled: false,
    });
    expect(await activateFirstWake(db, firstScope, first.reviewSha256, root.reviewSha256)).toMatchObject({
      activated: false,
      enabled: false,
    });
    expect(await claim()).toEqual([]);
    expect(
      await db.execute(sql`SELECT count(*)::int AS n,count(DISTINCT target_id)::int AS targets,count(DISTINCT work_id)::int AS works
      FROM progressive_first_wake_grants WHERE review_sha256 IN (${root.reviewSha256},${first.reviewSha256},${tail.reviewSha256})`),
    ).toEqual([{ n: 3, targets: 3, works: 3 }]);
    expect(await db.execute(sql`SELECT status FROM sim_campaigns WHERE id=${campaignId}::uuid`)).toEqual([
      { status: "paused" },
    ]);
  } finally {
    process.env = priorEnv;
    await Promise.all(clients.map((c) => c.sql.end({ timeout: 5 })));
  }
}
