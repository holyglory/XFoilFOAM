import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import type { DB } from "../src/client";
import type { PolarRequest } from "../../engine-client/src/types";
import { claimProgressiveCfdBatch, initializeProgressiveCfdWork, progressiveCfdUnitRecipeSql } from "../src/progressive-cfd";
import { progressiveCfdEffectiveBudgetSql } from "../src/progressive-cfd-budget-extension";
import { bindProgressiveRemoteDispatch } from "../src/progressive-remote-dispatch";
import { storeProgressiveRemoteReport } from "../src/progressive-remote-reports";
import {
  enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly,
  previewRegisteredShortWorkOnly, registeredShortWorkOnlyCandidateSql, registeredShortWorkOnlyStatus,
} from "../src/registered-short-work-only";
import { prepareProgressiveRemoteDispatch } from "../../../apps/sweeper/src/progressive-remote-admission";
import { composeProgressiveCfdJob } from "../../../apps/sweeper/src/progressive-cfd-jobs";
import { enableShortWork, previewShortWork } from "../../../apps/sweeper/src/short-work-window";
import { analysisContentHash, createAnalysisTarget, type AnalysisPhysical } from "../src/analysis-target";
import {
  methodCompatibilityHashForSnapshot, physicsHashForSnapshot, simulationSetupSignature,
  type SimulationSetupSnapshot,
} from "../src/simulation-setup";
import { METHOD_COMPATIBILITY_HASH_VERSION } from "../src/solver-implementations";

async function rollback<T>(db: DB, run: (tx: DB) => Promise<T>): Promise<T> {
  const restore = new Error("restore short-work-only fixture");
  let result!: T;
  try {
    await db.transaction(async tx => { result = await run(tx as unknown as DB); throw restore; });
  } catch (error) { if (error !== restore) throw error; }
  return result;
}

const storedUnits = (db: DB, workId: string) => db.execute(sql`
  SELECT to_jsonb(unit) AS value FROM progressive_cfd_units unit
  WHERE work_id=${workId}::uuid ORDER BY ordinal
`);

// Exercise the SQL guard itself as well as dispatch: a separate campaign-stage
// barrier must not mask a missing Mach, whole-recipe or aggregate-budget guard.
// This probe is restricted to the fixture's fresh, unowned initial units. The
// dispatch assertions below retain every ordinary production eligibility gate.
async function freshGroupEligible(db: DB, workId: string) {
  const [row] = await db.execute(sql`
    SELECT ${registeredShortWorkOnlyCandidateSql({
      recipe: progressiveCfdUnitRecipeSql(), budget: progressiveCfdEffectiveBudgetSql(sql`unit`),
      recoveryParent: sql`(SELECT parent_job_id FROM progressive_cfd_recovery_plans
        WHERE unit_id=unit.id ORDER BY ordinal DESC LIMIT 1)`,
      eligibleUnit: sql`unit.purpose='initial' AND unit.attempts=0 AND unit.retry_after IS NULL
        AND unit.lease_owner IS NULL AND unit.lease_token IS NULL AND unit.lease_until IS NULL
        AND NOT EXISTS(SELECT FROM progressive_cfd_attempts WHERE unit_id=unit.id)`,
      allowClaimed: sql`false`, maximumCases: 4,
    })} AS eligible
    FROM progressive_work work JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN progressive_cfd_units unit ON unit.work_id=work.id
    WHERE work.id=${workId}::uuid ORDER BY unit.ordinal LIMIT 1
  `);
  if (!row) throw new Error("Missing FAST group probe");
  return row.eligible;
}

/** Prepare immutable variants before their first INSERT. The real source
 * geometry, setup and recipes remain intact; every caller rolls this scope back.
 * Unsupported Mach fixtures deliberately describe unavailable physical states,
 * with matching snapshot values and content identities, never solver evidence.
 * These negative setup variants must not be claimed to construct retry history. */
async function isolatedGroup(db: DB, sourceWorkId: string, variant: {
  budgetSeconds?: number; differentRecipe?: boolean; mach?: number | null; oversized?: boolean; caseCount?: number;
}) {
  const [source] = await db.execute(sql`
    SELECT work.generation_id,work.target_id,scope.revision_id,scope.angles,scope.recipes,
      target.physical,revision.snapshot
    FROM progressive_work work
    JOIN progressive_generation_targets scope ON scope.generation_id=work.generation_id AND scope.target_id=work.target_id
    JOIN polar_analysis_targets target ON target.id=work.target_id
    JOIN simulation_preset_revisions revision ON revision.id=scope.revision_id
    WHERE work.id=${sourceWorkId}::uuid AND work.stage=2
  `);
  if (!source) throw new Error("Missing real FAST fixture source");
  const physical = structuredClone(source.physical as AnalysisPhysical);
  expect(analysisContentHash(physical)).toBe(source.target_id);
  const units = (await db.execute(sql`
    SELECT aoa_deg,ordinal,purpose,recipe,reason,policy_version,active_budget_seconds,active_seconds
    FROM progressive_cfd_units WHERE work_id=${sourceWorkId}::uuid ORDER BY ordinal
  `)) as unknown as Array<{
    aoa_deg: number; ordinal: number; purpose: string; recipe: Record<string, unknown>;
    reason: string; policy_version: string; active_budget_seconds: number; active_seconds: number;
  }>;
  expect(units.length).toBeGreaterThan(1);
  let revisionId = String(source.revision_id);
  const snapshot = structuredClone(source.snapshot as SimulationSetupSnapshot);
  if (variant.mach !== undefined) {
    physical.derived.mach = variant.mach;
    snapshot.derived.mach = variant.mach;
    snapshot.flowState.mach = variant.mach;
    revisionId = randomUUID();
  }
  if (variant.budgetSeconds !== undefined)
    for (const unit of units) unit.active_budget_seconds = variant.budgetSeconds;
  if (variant.differentRecipe) {
    const solver = units[0]!.recipe.solver as Record<string, unknown>;
    expect(Number(solver.convergenceTolerance)).toBeGreaterThan(0);
    units[0]!.recipe = { ...units[0]!.recipe, solver: {
      ...solver, convergenceTolerance: Number(solver.convergenceTolerance) / 2,
    } };
  }
  const angles = [...source.angles as number[]];
  if (variant.caseCount !== undefined) {
    expect(Number.isInteger(variant.caseCount) && variant.caseCount > 0 && variant.caseCount <= 5).toBe(true);
    units.splice(variant.caseCount);
    angles.splice(0, angles.length, ...units.map(unit => unit.aoa_deg));
  }
  if (variant.oversized || variant.caseCount !== undefined) {
    expect(units.length).toBeLessThanOrEqual(4);
    while (units.length < (variant.caseCount ?? 5)) {
      const alpha = Math.max(...angles, ...units.map(unit => unit.aoa_deg)) + 1;
      expect(alpha).toBeLessThanOrEqual(180);
      angles.push(alpha);
      units.push({ ...structuredClone(units[0]!), aoa_deg: alpha,
        ordinal: Math.max(...units.map(unit => unit.ordinal)) + 1, active_seconds: 0 });
    }
  }
  const targetId = analysisContentHash(physical);
  if (!snapshot.material) throw new Error("Missing real fixture material");
  const resolvedTarget = () => createAnalysisTarget({
    airfoilId: physical.airfoilId, points: physical.geometry.map(([x, y]) => ({ x, y })),
    material: { ...snapshot.material!, speedOfSound: snapshot.material!.speedOfSound ?? null },
    snapshot, transition: physical.transition, branch: physical.branch,
  });
  if (physical.derived.mach === null || physical.derived.mach < 0)
    expect(resolvedTarget).toThrow("no supported Reynolds/Mach state");
  else expect(resolvedTarget()).toEqual({ signature: targetId, physical });
  const generationId = randomUUID();
  const workId = randomUUID();
  const signature = analysisContentHash({ targetId, revisionId, angles, recipes: source.recipes, units });
  // All immutable values and dependent identities above are final before any
  // fixture insert. No trigger is disabled and no existing sealed row is edited.
  if (variant.mach !== undefined) await db.execute(sql`
    INSERT INTO simulation_preset_revisions(id,preset_id,revision_number,signature_hash,snapshot,reynolds,mach,
      reference_length_m,solver_implementation_id,physics_hash,method_compatibility_hash_version,method_compatibility_hash)
    SELECT ${revisionId}::uuid,revision.preset_id,
      (SELECT max(revision_number)+1 FROM simulation_preset_revisions WHERE preset_id=revision.preset_id),
      ${simulationSetupSignature(snapshot)},${JSON.stringify(snapshot)}::jsonb,${snapshot.derived.reynolds},${variant.mach},
      ${snapshot.referenceGeometry.referenceLengthM},revision.solver_implementation_id,${physicsHashForSnapshot(snapshot)},
      ${METHOD_COMPATIBILITY_HASH_VERSION},${methodCompatibilityHashForSnapshot(snapshot)}
    FROM simulation_preset_revisions revision WHERE revision.id=${source.revision_id}::uuid
  `);
  await db.execute(sql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical)
    VALUES(${targetId},${physical.airfoilId}::uuid,${JSON.stringify(physical)}::jsonb) ON CONFLICT(id) DO NOTHING`);
  const [storedTarget] = await db.execute(sql`SELECT physical,mach FROM polar_analysis_targets WHERE id=${targetId}`);
  expect(storedTarget.physical).toEqual(physical);
  expect(storedTarget.mach).toBe(physical.derived.mach);
  await db.execute(sql`
    INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,stage,status,created_at)
    SELECT ${generationId}::uuid,epoch_id,campaign_id,plan_revision_id,${`short-work-only-fixture:${generationId}`},
      ${signature},2,'active',created_at-interval '1 second' FROM progressive_generations WHERE id=${source.generation_id}::uuid
  `);
  await db.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
    VALUES(${generationId}::uuid,${targetId},${revisionId}::uuid,
      ARRAY[${sql.join(angles.map(angle => sql`${angle}`), sql`, `)}]::double precision[],${JSON.stringify(source.recipes)}::jsonb)`);
  const cohort = physical.derived.mach !== null && physical.derived.mach >= 0 && physical.derived.mach < 1 ? "low" : "high";
  await db.execute(sql`INSERT INTO progressive_generation_cohorts(generation_id,cohort,stage,status)
    VALUES(${generationId}::uuid,${cohort},2,'active')`);
  await db.execute(sql`INSERT INTO progressive_generation_cohort_targets(generation_id,target_id,cohort)
    VALUES(${generationId}::uuid,${targetId},${cohort})`);
  await db.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage)
    VALUES(${workId}::uuid,${generationId}::uuid,${targetId},2)`);
  await db.execute(sql`
    INSERT INTO progressive_cfd_units(work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,active_budget_seconds,active_seconds)
    SELECT ${workId}::uuid,unit.* FROM jsonb_to_recordset(${JSON.stringify(units)}::jsonb)
      AS unit(aoa_deg double precision,ordinal integer,purpose text,recipe jsonb,reason text,policy_version text,
        active_budget_seconds double precision,active_seconds double precision)
  `);
  expect(await storedUnits(db, workId)).toHaveLength(units.length);
  return { workId, generationId, targetId };
}

/** Extends the existing isolated, bounded registered-admission journey. All
 * scheduling mutations roll back; only operator window history persists until
 * the caller removes its own registered fixture solver. */
export async function verifyRegisteredShortWorkOnly(db: DB, observer: DB, fixture: {
  solverId: string; generationId: string; workId: string; normalWorkId: string;
  pool: string; reference: PolarRequest; databaseUrl: string;
}) {
  const { solverId, generationId, workId } = fixture;
  expect(await db.execute(sql`SELECT tgname FROM pg_trigger WHERE NOT tgisinternal AND tgenabled='O'
    AND tgname IN ('polar_analysis_targets_immutable','progressive_cfd_scope_immutable',
      'progressive_generation_targets_immutable','registered_short_work_modes_guard','registered_short_work_only_modes_guard')
    ORDER BY tgname`)).toEqual([
    { tgname: "polar_analysis_targets_immutable" }, { tgname: "progressive_cfd_scope_immutable" },
    { tgname: "progressive_generation_targets_immutable" }, { tgname: "registered_short_work_modes_guard" },
    { tgname: "registered_short_work_only_modes_guard" },
  ]);
  const [clock] = await db.execute(sql`SELECT clock_timestamp() AS at`);
  const until = new Date(new Date(clock.at as Date | string).getTime() + 6 * 86400_000);
  const cli = async (args: string[]) => {
    const { stdout } = await promisify(execFile)(process.execPath, ["--import", "tsx",
      fileURLToPath(new URL("../src/registered-short-work-only-cli.ts", import.meta.url)), ...args], {
      cwd: fileURLToPath(new URL("../../../", import.meta.url)), timeout: 20_000,
      env: { ...process.env, DATABASE_URL: fixture.databaseUrl, AIRFOILFOAM_DEPLOYMENT_ROLE: "hub" },
    });
    return JSON.parse(stdout);
  };
  const originalSolver = await db.execute(sql`SELECT to_jsonb(s) AS value FROM registered_remote_solvers s WHERE id=${solverId}::uuid`);
  const inventory = (tx: DB) => tx.execute(sql`
    SELECT (SELECT count(*)::int FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
      JOIN progressive_work w ON w.id=u.work_id JOIN progressive_generations g ON g.id=w.generation_id
      WHERE g.campaign_id=(SELECT campaign_id FROM progressive_generations WHERE id=${generationId}::uuid)) AS attempts,
      (SELECT count(*)::int FROM progressive_remote_dispatches WHERE solver_id=${solverId}::uuid) AS dispatches,
      (SELECT count(*)::int FROM sync_sweep_promises WHERE registered_solver_id=${solverId}::uuid) AS promises
  `);
  const initial = await inventory(db);
  expect(await freshGroupEligible(db, workId)).toBe(true);
  const onlyTarget = (tx: DB, selectedWorkId = workId) => tx.execute(sql`UPDATE progressive_cfd_units u SET retry_after=clock_timestamp()+interval '1 hour'
    FROM progressive_work w WHERE w.id=u.work_id AND w.generation_id=${generationId}::uuid AND w.id<>${selectedWorkId}::uuid AND u.state='pending'`);
  const preview = await previewRegisteredShortWorkOnly(db, solverId, until);
  expect(preview.plan).toMatchObject({ solverId, maxActiveSeconds: 3600, maxCases: 4, expiresAt: until.toISOString() });
  const role = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  try {
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
    await expect(enableRegisteredShortWorkOnly(db, solverId, until, preview.planSha256)).rejects.toThrow("hub role");
  } finally {
    if (role === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = role;
  }
  expect((await previewRegisteredShortWorkOnly(db, solverId,
    new Date(new Date(clock.at as Date | string).getTime()+7*86400_000-1000))).plan.maxCases).toBe(4);
  expect(await cli(["preview", "--solver", solverId, "--until", until.toISOString()])).toEqual(preview);
  await expect(previewRegisteredShortWorkOnly(db, solverId, new Date(until.getTime() + 2 * 86400_000))).rejects.toThrow("seven days");
  await expect(previewRegisteredShortWorkOnly(db, solverId, new Date(0))).rejects.toThrow("seven days");
  await expect(enableRegisteredShortWorkOnly(db, solverId, until, "0".repeat(64))).rejects.toThrow("preview changed");
  await rollback(db, async tx => {
    await tx.execute(sql`UPDATE registered_remote_solvers SET cpu_budget=cpu_budget-1 WHERE id=${solverId}::uuid`);
    await expect(enableRegisteredShortWorkOnly(tx, solverId, until, preview.planSha256)).rejects.toThrow("preview changed");
  });
  const preference = { solverId, workId, pool: fixture.pool, maxActiveSeconds: 3600 };
  const oldPreview = await previewShortWork(db, preference);
  expect(oldPreview).not.toBeNull();
  await rollback(db, async tx => {
    await enableShortWork(tx, preference, analysisContentHash(oldPreview), new Date(Date.now() + 1800_000));
    await expect(enableRegisteredShortWorkOnly(tx, solverId, until, preview.planSha256)).rejects.toThrow("other short-work preference");
  });
  const [opened, duplicated] = await Promise.allSettled([
    cli(["enable", "--solver", solverId, "--until", until.toISOString(), "--expect-sha256", preview.planSha256]),
    enableRegisteredShortWorkOnly(observer, solverId, until, preview.planSha256),
  ]);
  if (opened.status === "rejected") throw opened.reason;
  if (duplicated.status === "rejected") throw duplicated.reason;
  const window = opened.value;
  const replay = duplicated.value;
  expect(replay?.id).toBe(window.id);
  expect(await cli(["status", "--solver", solverId])).toMatchObject({ id: window.id, current: true });
  await expect(enableShortWork(db, preference, analysisContentHash(oldPreview), new Date(Date.now() + 1800_000))).rejects.toThrow("short-work-only mode");
  await expect(enableRegisteredShortWorkOnly(db, solverId, new Date(until.getTime()+1), preview.planSha256)).rejects.toThrow("already has");
  await expect(endRegisteredShortWorkOnly(db, randomUUID(), window.id)).rejects.toThrow("No matching");
  await rollback(db, async tx => {
    await onlyTarget(tx);
    await expect(claimProgressiveCfdBatch(tx, { owner: "short-only-preference", leaseSeconds: 120,
      remoteSolverId: solverId, preferredWorkId: workId, solverBudgetVersion: 2 })).rejects.toThrow("another work preference");
    const prepared = await prepareProgressiveRemoteDispatch(tx, solverId);
    if (prepared.kind !== "prepared") throw new Error(prepared.reason);
    expect(prepared.envelope.scope.stage).toBe(2);
    expect(prepared.envelope.scope.units).toHaveLength((await storedUnits(tx, workId)).length);
    expect(prepared.envelope.scope.units.length).toBeLessThanOrEqual(4);
    expect(prepared.envelope.scope.units.reduce((sum, unit) => sum + unit.activeBudgetSeconds, 0)).toBeLessThanOrEqual(3600);
    expect({ ...prepared.envelope.request, execution_id: fixture.reference.execution_id }).toEqual(fixture.reference);
    const before = await inventory(tx);
    expect(await prepareProgressiveRemoteDispatch(tx, solverId)).toEqual({ kind: "waiting",
      reason: (prepared.envelope.request.resources?.solver_processes ?? 1) >= 96
        ? "The worker has no unreserved CPU slots" : "No eligible campaign cases are ready" });
    expect(await inventory(tx)).toEqual(before);
    expect((await bindProgressiveRemoteDispatch(tx, { solverId, simJobId: prepared.envelope.scope.executionId,
      promiseId: prepared.envelope.promiseId })).envelope).toEqual(prepared.envelope);
  });
  const [first] = await db.execute(sql`SELECT id FROM progressive_cfd_units WHERE work_id=${workId}::uuid ORDER BY ordinal LIMIT 1`);
  // One unavailable sibling rejects the WHOLE group; unrelated long work is
  // never used as a fallback and failed preparation leaks no attempts/promises.
  const unavailable = [
    sql`UPDATE progressive_cfd_units SET state='blocked',error='isolated blocked sibling' WHERE id=${first.id}::uuid`,
    sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour' WHERE id=${first.id}::uuid`,
    sql`UPDATE progressive_cfd_units SET attempts=5 WHERE id=${first.id}::uuid`,
    sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id=${first.id}::uuid`,
    sql`UPDATE progressive_cfd_units SET state='leased',lease_owner='foreign',lease_token=${randomUUID()}::uuid,
      lease_until=clock_timestamp()+interval '1 hour' WHERE id=${first.id}::uuid`,
    sql`UPDATE registered_remote_solvers SET credential_version=credential_version+1 WHERE id=${solverId}::uuid`,
  ];
  for (const [index, change] of unavailable.entries()) await rollback(db, async tx => {
    await onlyTarget(tx);
    await tx.execute(change);
    const before = await inventory(tx);
    const units = await storedUnits(tx, workId);
    expect(await prepareProgressiveRemoteDispatch(tx, solverId)).toEqual({ kind: "waiting",
      reason: index === unavailable.length - 1
        ? "Short-work-only mode requires the unchanged whole eligible FAST group and registered owner"
        : "No eligible campaign cases are ready" });
    expect(await inventory(tx)).toEqual(before);
    expect(await storedUnits(tx, workId)).toEqual(units);
  });
  for (const variant of [
    { budgetSeconds: 3600 }, { differentRecipe: true },
    ...[null, -0.01, 1, 1.01, 2].map(mach => ({ mach })),
  ]) await rollback(db, async tx => {
    const isolated = await isolatedGroup(tx, workId, variant);
    await onlyTarget(tx, isolated.workId);
    const before = await inventory(tx);
    const units = await storedUnits(tx, isolated.workId);
    expect(await freshGroupEligible(tx, isolated.workId), JSON.stringify(variant)).toBe(false);
    expect(await prepareProgressiveRemoteDispatch(tx, solverId), JSON.stringify(variant))
      .toEqual({ kind: "waiting", reason: "No eligible campaign cases are ready" });
    expect(await inventory(tx)).toEqual(before);
    expect(await storedUnits(tx, isolated.workId)).toEqual(units);
  });
  await rollback(db, async tx => {
    await tx.execute(sql`UPDATE progressive_cfd_units u SET state='gap',error='isolated FAST gap',
      lease_owner=NULL,lease_token=NULL,lease_until=NULL FROM progressive_work w
      WHERE w.id=u.work_id AND w.generation_id=${generationId}::uuid AND w.stage=2`);
    await tx.execute(sql`UPDATE progressive_work SET state='complete' WHERE generation_id=${generationId}::uuid AND stage=2`);
    await tx.execute(sql`UPDATE progressive_generations SET stage=3 WHERE id=${generationId}::uuid`);
    await tx.execute(sql`UPDATE progressive_generation_cohorts SET stage=3,status='active' WHERE generation_id=${generationId}::uuid`);
    await initializeProgressiveCfdWork(tx);
    const before = await inventory(tx);
    expect(await prepareProgressiveRemoteDispatch(tx, solverId))
      .toEqual({ kind: "waiting", reason: "No eligible campaign cases are ready" });
    expect(await inventory(tx)).toEqual(before);
    const ordinary = await claimProgressiveCfdBatch(tx, { owner: "ordinary-precise-short-only-fixture", leaseSeconds: 120,
      solverBudgetVersion: 2, localTimeStepVersion: 1 });
    expect(ordinary.length).toBeGreaterThan(0);
    expect(ordinary.every(unit => unit.stage===3)).toBe(true);
    expect(ordinary.reduce((sum, unit) => sum+unit.remainingActiveSeconds, 0)).toBeGreaterThan(3600);
  });
  // Bypass the registered claimant deliberately: the final binder must reject
  // both a pending remainder and a blocked sibling omitted by ordinary claims.
  for (const blocked of [false, true]) await rollback(db, async tx => {
    await onlyTarget(tx);
    if (blocked) await tx.execute(sql`UPDATE progressive_cfd_units
      SET state='blocked',error='isolated blocked binding sibling' WHERE id=${first.id}::uuid`);
    const leases = await claimProgressiveCfdBatch(tx, { owner: "partial-short-only-fixture", leaseSeconds: 120,
      maximumUnits: blocked ? 4 : 1, preferredWorkId: workId, solverBudgetVersion: 2, localTimeStepVersion: 1 });
    expect(leases).toHaveLength(blocked ? (await storedUnits(tx, workId)).length - 1 : 1);
    expect(leases.length).toBeGreaterThan(0);
    if (blocked) expect(leases.some(unit => unit.id === first.id)).toBe(false);
    const composed = await composeProgressiveCfdJob(tx, leases, { cpuSlots: 96, remoteSolverId: solverId,
      solverBudgetVersion: 2, localTimeStepVersion: 1, meshRecoveryVersion: 1, uransRecoveryVersion: 14 });
    const promiseId = randomUUID();
    await tx.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
      SELECT ${promiseId}::uuid,${solverId}::uuid,airfoil_id,simulation_preset_revision_id,${leases.length},clock_timestamp()+interval '1 hour'
      FROM sim_jobs WHERE id=${composed.jobId}::uuid`);
    for (const lease of leases) await tx.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
      SELECT ${promiseId}::uuid,airfoil_id,simulation_preset_revision_id,${lease.alpha}
      FROM sim_jobs WHERE id=${composed.jobId}::uuid`);
    const before = await inventory(tx);
    const units = await storedUnits(tx, workId);
    await expect(bindProgressiveRemoteDispatch(tx, { simJobId: composed.jobId, promiseId, solverId })).rejects.toThrow("unchanged whole eligible FAST group");
    expect(await inventory(tx)).toEqual(before);
    expect(await storedUnits(tx, workId)).toEqual(units);
  });
  await verifyLongWorkAndActivation(db, observer, { ...fixture, windowId: window.id, until }, inventory);
  expect(await inventory(db)).toEqual(initial);
  expect(await db.execute(sql`SELECT to_jsonb(s) AS value FROM registered_remote_solvers s WHERE id=${solverId}::uuid`)).toEqual(originalSolver);
}

async function verifyLongWorkAndActivation(db: DB, observer: DB, fixture: {
  solverId: string; generationId: string; workId: string; normalWorkId: string; windowId: string; until: Date;
}, inventory: (db: DB) => Promise<unknown>) {
  const { solverId, generationId, workId, normalWorkId, windowId, until } = fixture;
  const inflate = async (tx: DB) => {
    const isolated = await isolatedGroup(tx, normalWorkId, { oversized: true });
    await tx.execute(sql`UPDATE progressive_cfd_units u SET retry_after=clock_timestamp()+interval '1 hour'
      FROM progressive_work w WHERE w.id=u.work_id AND w.generation_id=${generationId}::uuid
        AND w.id<>${workId}::uuid AND u.state='pending'`);
    return isolated;
  };
  // A larger ordinary head and an ineligible ordinary head cannot starve the
  // complete eligible group behind them. Another worker keeps ordinary work.
  await rollback(db, async tx => {
    const oversized = await inflate(tx);
    const otherId = randomUUID();
    await tx.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget,
      max_active_polar_promises,auth_token_hash,credential_version,last_heartbeat_at,metadata)
      SELECT ${otherId}::uuid,${otherId},'ordinary short-work-only fixture peer',cpu_capacity,cpu_budget,
        max_active_polar_promises,${"d".repeat(64)},credential_version,clock_timestamp(),metadata
      FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
    const ordinary = await prepareProgressiveRemoteDispatch(tx, otherId);
    if (ordinary.kind !== "prepared") throw new Error(ordinary.reason);
    expect(ordinary.envelope.scope.generationId).toBe(oversized.generationId);
    expect(ordinary.envelope.scope.units).toHaveLength(5);
    expect(ordinary.envelope.scope.units.reduce((sum, unit) => sum+unit.activeBudgetSeconds, 0)).toBeGreaterThan(3600);
    const short = await prepareProgressiveRemoteDispatch(tx, solverId);
    if (short.kind !== "prepared") throw new Error(short.reason);
    const [work] = await tx.execute(sql`SELECT work_id FROM progressive_cfd_units WHERE id=${short.envelope.scope.units[0]!.unitId}::uuid`);
    expect(work.work_id).toBe(workId);
  });
  await rollback(db, async tx => {
    const oversized = await inflate(tx);
    await tx.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour' WHERE work_id=${workId}::uuid`);
    const before = await inventory(tx);
    const units = await storedUnits(tx, oversized.workId);
    expect(await freshGroupEligible(tx, oversized.workId)).toBe(false);
    expect(await prepareProgressiveRemoteDispatch(tx, solverId))
      .toEqual({ kind: "waiting", reason: "No eligible campaign cases are ready" });
    expect(await inventory(tx)).toEqual(before);
    expect(await storedUnits(tx, oversized.workId)).toEqual(units);
    // Five individually small allowances still cannot bypass the case cap.
    await tx.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds-50 WHERE work_id=${oversized.workId}::uuid`);
    const [remaining] = await tx.execute(sql`SELECT sum(active_budget_seconds-active_seconds) AS seconds
      FROM progressive_cfd_units WHERE work_id=${oversized.workId}::uuid`);
    expect(Number(remaining.seconds)).toBe(250);
    const smallAllowances = await storedUnits(tx, oversized.workId);
    expect(await freshGroupEligible(tx, oversized.workId)).toBe(false);
    expect(await prepareProgressiveRemoteDispatch(tx, solverId))
      .toEqual({ kind: "waiting", reason: "No eligible campaign cases are ready" });
    expect(await inventory(tx)).toEqual(before);
    expect(await storedUnits(tx, oversized.workId)).toEqual(smallAllowances);
  });
  await rollback(db, async tx => {
    const [head] = await tx.execute(sql`SELECT id FROM progressive_cfd_units WHERE work_id=${normalWorkId}::uuid ORDER BY ordinal LIMIT 1`);
    await tx.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour' WHERE id=${head.id}::uuid`);
    const short = await prepareProgressiveRemoteDispatch(tx, solverId);
    if (short.kind !== "prepared") throw new Error(short.reason);
    const [work] = await tx.execute(sql`SELECT work_id FROM progressive_cfd_units WHERE id=${short.envelope.scope.units[0]!.unitId}::uuid`);
    expect(work.work_id).toBe(workId);
  });
  // A job already assigned before activation retains its exact identity,
  // promise, running state and leases. End is also harmless to that assignment.
  await rollback(db, async tx => {
    await endRegisteredShortWorkOnly(tx, solverId, windowId);
    const oversized = await inflate(tx);
    const prior = await prepareProgressiveRemoteDispatch(tx, solverId);
    if (prior.kind !== "prepared") throw new Error(prior.reason);
    expect(prior.envelope.scope.generationId).toBe(oversized.generationId);
    expect(prior.envelope.scope.units).toHaveLength(5);
    await tx.execute(sql`UPDATE sim_jobs SET status='running',engine_job_id=id::text,engine_state='running'
      WHERE id=${prior.envelope.scope.executionId}::uuid`);
    const nextUntil = new Date(until.getTime()+10);
    const preview = await previewRegisteredShortWorkOnly(tx, solverId, nextUntil);
    const current = await enableRegisteredShortWorkOnly(tx, solverId, nextUntil, preview.planSha256);
    const report = { version: 1, solverId, promiseId: prior.envelope.promiseId,
      executionId: prior.envelope.scope.executionId, assignmentSignature: prior.envelope.contentSignature, sequence: 1,
      status: { job_id: prior.envelope.scope.executionId, state: "running", total_cases: 5, completed_cases: 0 },
      result: null, stopProof: null };
    const transfer = { solverId, promiseId: prior.envelope.promiseId, executionId: prior.envelope.scope.executionId, report };
    await storeProgressiveRemoteReport(tx, transfer);
    const transferred = await tx.execute(sql`SELECT sequence,content_signature,report FROM progressive_remote_reports
      WHERE sim_job_id=${prior.envelope.scope.executionId}::uuid ORDER BY sequence`);
    expect(transferred).toHaveLength(1);
    expect(transferred[0]!.report).toEqual(report);
    const preserved = () => tx.execute(sql`SELECT to_jsonb(d) AS dispatch,to_jsonb(p) AS promise,to_jsonb(j) AS job,
        (SELECT jsonb_agg(to_jsonb(u) ORDER BY u.id) FROM progressive_cfd_units u
          JOIN progressive_cfd_attempts a ON a.unit_id=u.id AND a.token=u.lease_token WHERE a.sim_job_id=j.id) AS units
      FROM progressive_remote_dispatches d JOIN sync_sweep_promises p ON p.id=d.promise_id
      JOIN sim_jobs j ON j.id=d.sim_job_id WHERE d.sim_job_id=${prior.envelope.scope.executionId}::uuid`);
    const before = await preserved();
    expect((await bindProgressiveRemoteDispatch(tx, { solverId, simJobId: prior.envelope.scope.executionId,
      promiseId: prior.envelope.promiseId })).envelope).toEqual(prior.envelope);
    await endRegisteredShortWorkOnly(tx, solverId, String(current!.id));
    expect(await preserved()).toEqual(before);
    expect(await tx.execute(sql`SELECT sequence,content_signature,report FROM progressive_remote_reports
      WHERE sim_job_id=${prior.envelope.scope.executionId}::uuid ORDER BY sequence`)).toEqual(transferred);
  });
  // Expiry restores ordinary admission automatically, with no scheduler sweep.
  await rollback(db, async tx => {
    const oversized = await inflate(tx);
    await tx.execute(sql`UPDATE registered_short_work_only_windows SET opened_at=clock_timestamp()-interval '2 minutes',
      expires_at=clock_timestamp()-interval '1 second' WHERE id=${windowId}::uuid`);
    expect((await registeredShortWorkOnlyStatus(tx, solverId))?.current).toBe(false);
    const ordinary = await prepareProgressiveRemoteDispatch(tx, solverId);
    if (ordinary.kind !== "prepared") throw new Error(ordinary.reason);
    expect(ordinary.envelope.scope.generationId).toBe(oversized.generationId);
    expect(ordinary.envelope.scope.units).toHaveLength(5);
  });
  const ended = await endRegisteredShortWorkOnly(db, solverId, windowId);
  expect(await endRegisteredShortWorkOnly(db, solverId, windowId)).toEqual(ended);
  const original = await previewRegisteredShortWorkOnly(db, solverId, until);
  expect(await enableRegisteredShortWorkOnly(db, solverId, until, original.planSha256)).toMatchObject({ id: windowId, current: false });

  // Activation is held uncommitted on one backend. The other backend sees
  // ordinary work, claims/composes a long group, then waits on final binding.
  // After activation commits, that exact guard must roll the entire offer back.
  const nextUntil = new Date(until.getTime()+20);
  const preview = await previewRegisteredShortWorkOnly(db, solverId, nextUntil);
  const [actor] = await observer.execute(sql`SELECT pg_backend_pid() AS pid`);
  let dispatch: ReturnType<typeof prepareProgressiveRemoteDispatch> | undefined;
  let currentId: string | undefined;
  const beforeActivationRace = await inventory(db);
  try {
    await db.transaction(async raw => {
      const tx = raw as unknown as DB;
      const current = await enableRegisteredShortWorkOnly(tx, solverId, nextUntil, preview.planSha256);
      currentId = String(current!.id);
      const [holder] = await tx.execute(sql`SELECT pg_backend_pid() AS pid`);
      dispatch = rollback(observer, async connection => {
        await inflate(connection);
        return prepareProgressiveRemoteDispatch(connection, solverId);
      });
      void dispatch.catch(() => {});
      await vi.waitFor(async () => {
        const [row] = await db.execute(sql`SELECT ${Number(holder.pid)}::int=ANY(pg_blocking_pids(${Number(actor.pid)}::int)) AS held`);
        expect(row.held).toBe(true);
      }, { timeout: 8000, interval: 25 });
    });
    expect(await dispatch).toEqual({ kind: "waiting",
      reason: "Short-work-only mode admits only complete subsonic FAST groups with at most 3600 remaining active seconds" });
    expect(await inventory(db)).toEqual(beforeActivationRace);
  } finally {
    try { if (dispatch) await dispatch; }
    finally { if (currentId) await endRegisteredShortWorkOnly(db, solverId, currentId); }
  }
  expect((await registeredShortWorkOnlyStatus(db, solverId))?.current).toBe(false);
  // An old repeatable-read binder must fail serialization after activation,
  // even though activation preserves every visible registration value.
  const snapshotUntil = new Date(until.getTime()+30);
  const snapshotPreview = await previewRegisteredShortWorkOnly(db, solverId, snapshotUntil);
  let snapshotWindow: string | undefined;
  try {
    await expect(observer.transaction(async raw => {
      const tx = raw as unknown as DB;
      await tx.execute(sql`SELECT id FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
      const active = await enableRegisteredShortWorkOnly(db, solverId, snapshotUntil, snapshotPreview.planSha256);
      snapshotWindow = String(active!.id);
      await tx.execute(sql`SELECT id FROM registered_remote_solvers WHERE id=${solverId}::uuid FOR UPDATE`);
    }, { isolationLevel: "repeatable read" })).rejects.toMatchObject({ code: "40001" });
  } finally {
    if (snapshotWindow) await endRegisteredShortWorkOnly(db, solverId, snapshotWindow);
  }
  const oldPreview = await previewRegisteredShortWorkOnly(db, solverId, until);
  expect(await enableRegisteredShortWorkOnly(db, solverId, until, oldPreview.planSha256)).toMatchObject({ id: windowId, current: false });
}

// Shared only by the registered-window integration journeys; all variants are
// finalized before INSERT and the caller owns their transaction rollback.
export { rollback as rollbackRegisteredShortWork, isolatedGroup as isolatedRegisteredShortWorkGroup };
