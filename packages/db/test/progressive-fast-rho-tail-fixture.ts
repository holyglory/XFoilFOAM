import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { airfoils } from "../src/schema";
import { buildPolarRequest } from "../../../apps/sweeper/src/build-request";
import { expect } from "vitest";
import type { DB } from "../src/client";
import { claimProgressiveCfdBatch,initializeProgressiveCfdWork } from "../src/progressive-cfd";
import { materializeProgressiveCfdExecution } from "../src/progressive-cfd-execution";
import { activateFastPassPolicy,previewFastPassPolicy } from "../src/progressive-fast-pass-policy";
import { refreshFastPassTargets } from "../src/progressive-fast-pass-planner";
import { fastRansCreditSql } from "../src/progressive-fast-rans-credit";
import { pilotFixture } from "./progressive-targeted-diagnostic-recovery-fixture";

const { rollback, compose, bindNext, exerciseFastPilotReport } = pilotFixture;
type RetainPilotArchive = Parameters<typeof exerciseFastPilotReport>[2];

export async function verifyRhoTailPilot(root: DB,campaignId: string,archive: RetainPilotArchive, selector?: 1 | 2,
  cohort: boolean | "mixed" | "finite" = false) {
  const {previewFastRhoTailPolicy,activateFastRhoTailPolicy,disableFastRhoTailPolicy} =
    await import("../src/progressive-fast-rho-tail-policy");
  const { OPENCFD_2606_NUMERICS2_ENGINE } = await import("../../engine-client/src/engine-identity");
  const { authorizeProgressiveRemoteStart } = await import("../src/progressive-remote-start");
  const { wantsFastRhoTailProbe } = await import("../src/progressive-fast-wake-probe");
  await rollback(root,"per-plan FAST rho tail",async db => {
    const [parent] = await db.execute(sql`SELECT id,plan_revision_id,epoch_id,scope_signature FROM progressive_generations
      WHERE campaign_id=${campaignId}::uuid AND status='active'`);
    const campaign = {campaignId,planRevisionId:String(parent.plan_revision_id),epochId:String(parent.epoch_id)};
    const solverId = randomUUID();
    await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    await db.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
    await db.execute(sql`INSERT INTO registered_remote_solvers
      (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash,credential_version,last_heartbeat_at)
      VALUES (${solverId}::uuid,${randomUUID()},'isolated rho tail worker',96,96,96,${"e".repeat(64)},1,clock_timestamp())`);
    if (cohort==="mixed") {
      const {verifyMixedRhoCohort} = await import("./progressive-fast-rho-cohort-fixture");
      await verifyMixedRhoCohort(db,{...campaign,generationId:String(parent.id),solverId,
        scopeSignature:String(parent.scope_signature),expiresAt:new Date(Date.now()+3600_000).toISOString()},archive);
      return;
    }
    const adoption = await previewFastPassPolicy(db,campaign);
    await activateFastPassPolicy(db,campaign,adoption.reviewSha256);
    if (cohort==="finite") await initializeProgressiveCfdWork(db,campaignId);
    await refreshFastPassTargets(db,campaign.epochId);
    if (cohort) for (let page=0;page<4;page++)
      if (!await refreshFastPassTargets(db,campaign.epochId)) break;
    const units = await db.execute(sql`SELECT unit.id,unit.work_id,unit.recipe,target.mach FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id=unit.work_id JOIN polar_analysis_targets target ON target.id=work.target_id
      WHERE work.generation_id=${parent.id}::uuid AND work.stage=2
        ${cohort==="finite" ? sql`AND unit.aoa_deg=-2` : sql``}
      ORDER BY target.mach DESC,(target.physical#>>'{reference,referenceLengthM}')::float8,work.target_id,unit.ordinal`);
    expect(units).toHaveLength(cohort==="finite" ? 8 : cohort ? 98 : 2);
    const scope = {...campaign,generationId:String(parent.id),solverId,unitIds:units.map(u=>String(u.id)),
      expiresAt:new Date(Date.now()+3600_000).toISOString()};
    const gateway = {version:1,solverBudgetVersion:2,meshRecoveryVersion:3,uransRecoveryVersion:14,
      engine:OPENCFD_2606_NUMERICS2_ENGINE,executionPools:["openfoam-opencfd-2606-numerics-2"],fastRhoTailGatewayVersion:1};
    const attest = async (tx:DB,version:unknown,projection:unknown=1) => {
      const metadata = {progressiveExecution:{...gateway,fastRhoTailVersion:version,fastGasProjectionVersion:projection},
        progressiveExecutionObservedAt:new Date().toISOString()};
      await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=${JSON.stringify(metadata)}::jsonb
        WHERE id=${solverId}::uuid`);
    };
    const claimTail = (tx:DB,version?:number,solver:string|undefined=solverId) =>
      claimProgressiveCfdBatch(tx,{owner:"rho-tail-pilot",leaseSeconds:120,maximumUnits:8,
        solverBudgetVersion:2,fastRhoTailVersion:version,remoteSolverId:solver,preferredWorkId:String(units[0].work_id)});
    expect(await wantsFastRhoTailProbe(db,solverId,gateway)).toBe(false);
    if (cohort) {
      const {verifyFiniteDCohort,verifyRhoCohort} = await import("./progressive-fast-rho-cohort-fixture");
      const one = {...scope,unitIds:[scope.unitIds[0]]};
      const {reviewSha256} = await previewFastRhoTailPolicy(db,one);
      await activateFastRhoTailPolicy(db,one,reviewSha256);
      await pilotFixture.verifyDedicatedFastWindow(db,one,reviewSha256,"rho",async (preceding,pilotWindowId)=>{
        await exerciseFastPilotReport(db,preceding,archive,"accepted");
        await refreshFastPassTargets(db,campaign.epochId);
        if (cohort==="finite") return verifyFiniteDCohort(db,{...scope,pilotWindowId,
          scopeSignature:String(parent.scope_signature)},archive);
        await verifyRhoCohort(db,{...scope,pilotWindowId,scopeSignature:String(parent.scope_signature),
          unitIds:scope.unitIds.slice(1,97)},scope.unitIds[97],preceding,archive);
      });
      return;
    }
    if (selector) {
      const api = await import("../src/progressive-fast-rho-tail-policy");
      const v2 = selector===2;
      const previewFastGasSelectorPolicy = v2 ? api.previewFastGasSelectorPolicyV2 : api.previewFastGasSelectorPolicy;
      const activateFastGasSelectorPolicy = v2 ? api.activateFastGasSelectorPolicyV2 : api.activateFastGasSelectorPolicy;
      const {wantsFastGasSelectorProbe,wantsFastGasSelectorV2Probe} = await import("../src/progressive-fast-wake-probe");
      const {pauseCampaign} = await import("../src/campaigns");
      await expect(previewFastGasSelectorPolicy(db,scope)).rejects.toThrow("fresh exact");
      await pauseCampaign(db,campaignId);
      await expect(previewFastRhoTailPolicy(db,scope)).rejects.toThrow("fresh exact");
      const both = await previewFastGasSelectorPolicy(db,scope);
      expect(both.review.units.map(u=>u.speedMps)).toEqual([166,90]);
      await expect(activateFastGasSelectorPolicy(db,{...scope,unitIds:[...scope.unitIds].reverse()},both.reviewSha256))
        .rejects.toThrow("review changed");
      const one = {...scope,unitIds:[scope.unitIds[0]]};
      const {reviewSha256:digest,review} = await previewFastGasSelectorPolicy(db,one);
      expect(review.recipe).toBe(`openfoam-fast-gas-selector-v${selector}`);
      const other = v2 ? api.activateFastGasSelectorPolicy : api.activateFastGasSelectorPolicyV2;
      await expect(other(db,one,digest)).rejects.toThrow("review changed");
      // Both reviews are genuine and the units disjoint. Only the plan is
      // shared, so the unit and digest keys cannot mask a lost plan fence.
      const sibling = {...scope,unitIds:[scope.unitIds[1]]};
      const alternative = await (v2 ? api.previewFastGasSelectorPolicy : api.previewFastGasSelectorPolicyV2)(db,sibling);
      expect(alternative.reviewSha256).not.toBe(digest);
      expect(review.units[0].originalRecipeId).not.toBe(review.units[0].recipeId);
      expect(await activateFastGasSelectorPolicy(db,one,digest)).toMatchObject({activated:true,enabled:true});
      expect(await activateFastGasSelectorPolicy(db,one,digest)).toMatchObject({activated:false,enabled:true});
      await expect(activateFastGasSelectorPolicy(db,scope,both.reviewSha256)).rejects.toThrow("different review");
      await expect(other(db,sibling,alternative.reviewSha256)).rejects.toThrow("different review");
      await rollback(db,"disable cannot free a plan for the other selector",async tx=>{
        await (v2 ? api.disableFastGasSelectorPolicyV2 : api.disableFastGasSelectorPolicy)(tx,one,digest);
        await expect(other(tx,sibling,alternative.reviewSha256)).rejects.toThrow("different review");
        expect(await activateFastGasSelectorPolicy(tx,one,digest)).toMatchObject({activated:false,enabled:false});
        expect(await tx.execute(sql`INSERT INTO progressive_fast_gas_selector_policies
          (review_sha256,generation_id,plan_revision_id,solver_id,review,expires_at)
          VALUES (${alternative.reviewSha256},${scope.generationId}::uuid,${scope.planRevisionId}::uuid,
            ${solverId}::uuid,${JSON.stringify(alternative.review)}::jsonb,${scope.expiresAt}::timestamptz)
          ON CONFLICT (plan_revision_id) DO NOTHING RETURNING review_sha256`)).toEqual([]);
        await expect(tx.transaction(async nested=>nested.execute(sql`UPDATE progressive_fast_gas_selector_policies
          SET review=${JSON.stringify(alternative.review)}::jsonb WHERE review_sha256=${digest}`))).rejects.toThrow("immutable");
      });
      expect(await wantsFastGasSelectorProbe(db,solverId,gateway)).toBe(false);
      await expect(other(db,one,digest)).rejects.toThrow("different review");
      const bothGateways = {...gateway,fastGasSelectorGatewayVersion:1,fastGasSelectorV2GatewayVersion:2};
      expect(await wantsFastGasSelectorProbe(db,solverId,bothGateways)).toBe(!v2);
      expect(await wantsFastGasSelectorV2Probe(db,solverId,bothGateways)).toBe(v2);
      expect(await wantsFastGasSelectorV2Probe(db,solverId,{...gateway,fastGasSelectorGatewayVersion:1})).toBe(false);
      expect(await wantsFastRhoTailProbe(db,solverId,gateway)).toBe(false);
      await pilotFixture.verifyDedicatedFastWindow(db,one,digest,v2 ? "gas-v2" : "gas",async next=>{
        expect(next.scope.recipeId).toBe(review.units[0].recipeId);
        for (const scenario of ["rejected","pressure-stop","changed-selection","accepted-stock","accepted",
          ...(v2 ? ["changed-stock","changed-gate","accepted-sonic"] as const : [])] as const) {
          await rollback(db,`selector ${scenario}`,async tx=>{
            await exerciseFastPilotReport(tx,next,archive,scenario);
          });
        }
      });
      expect(await db.execute(sql`SELECT unit_id FROM progressive_fast_gas_selector_claims
        WHERE unit_id=ANY(${sql.param(scope.unitIds)}::uuid[])`)).toEqual([{unit_id:one.unitIds[0]}]);
      expect((await db.execute(sql`SELECT recipe FROM progressive_cfd_units WHERE id=${one.unitIds[0]}::uuid`))[0].recipe)
        .toEqual(units[0].recipe);
      return;
    }
    const {review,reviewSha256} = await previewFastRhoTailPolicy(db,scope);
    expect(review.units.map(u=>u.speedMps)).toEqual([166,90]);
    await rollback(db,"default",async tx=>{
      const [ordinary] = await claimTail(tx,1);
      expect(ordinary.recipe).toEqual(units[0].recipe);
      expect(ordinary.recipe.solver).toMatchObject({nIterations:1500});
    });
    await expect(activateFastRhoTailPolicy(db,{...scope,unitIds:[...scope.unitIds].reverse()},reviewSha256))
      .rejects.toThrow("review changed");
    await expect(activateFastRhoTailPolicy(db,{...scope,expiresAt:new Date(0).toISOString()},reviewSha256))
      .rejects.toThrow("fresh exact");
    await rollback(db,"review drift",async tx=>{
      await tx.execute(sql`UPDATE progressive_cfd_units SET attempts=1 WHERE id=${units[0].id}::uuid`);
      await expect(activateFastRhoTailPolicy(tx,scope,reviewSha256)).rejects.toThrow("fresh exact");
    });
    await rollback(db,"dedicated paused gas tail with an ordinary fresh sibling",async tx=>{
      const one = {...scope,unitIds:[scope.unitIds[0]]};
      const {reviewSha256:digest} = await previewFastRhoTailPolicy(tx,one);
      await activateFastRhoTailPolicy(tx,one,digest);
      await pilotFixture.verifyDedicatedFastWindow(tx,one,digest,"rho");
    });
    expect(await activateFastRhoTailPolicy(db,scope,reviewSha256)).toMatchObject({activated:true,enabled:true});
    expect(await activateFastRhoTailPolicy(db,scope,reviewSha256)).toMatchObject({activated:false,enabled:true});
    expect(await wantsFastRhoTailProbe(db,solverId,gateway)).toBe(true);
    for (const version of [undefined,0,2,true,"1"]) {
      await attest(db,version);
      expect(await claimTail(db,1)).toEqual([]);
      await attest(db,1,version ?? null);
      expect(await claimTail(db,1)).toEqual([]);
    }
    await attest(db,1);
    expect(await claimTail(db)).toEqual([]);
    expect(await claimTail(db,1,randomUUID())).toEqual([]);
    expect(await claimProgressiveCfdBatch(db,{owner:"local",leaseSeconds:120,solverBudgetVersion:2})).toEqual([]);
    await rollback(db,"dirty",async tx=>{
      await tx.execute(sql`UPDATE progressive_fast_pass_targets SET dirty=true,ready_ids='{}' WHERE work_id=${units[0].work_id}::uuid`);
      expect(await claimTail(tx,1)).toEqual([]);
    });
    expect(await db.execute(sql`SELECT token FROM progressive_cfd_attempts WHERE unit_id=ANY(${sql.param(scope.unitIds)}::uuid[])`))
      .toHaveLength(0);
    const batch = await claimTail(db,1);
    expect(batch).toHaveLength(1);
    const [lease] = batch;
    expect(lease.id).toBe(scope.unitIds[0]);
    expect(lease.recipe).toMatchObject({recipe_id:"openfoam-fast-rho-tail-v1",solver:{nIterations:2300}});
    expect(lease.remainingActiveSeconds).toBe(900);
    await expect(materializeProgressiveCfdExecution(db,{...lease,recipe:units[0].recipe as typeof lease.recipe}))
      .rejects.toThrow("sealed scope");
    await expect(compose(db,{solverId},batch)).rejects.toThrow("eligible registered v1");
    const execution = await materializeProgressiveCfdExecution(db,lease);
    const [airfoil] = await db.select().from(airfoils).where(eq(airfoils.id,lease.physical.airfoilId));
    expect(()=>buildPolarRequest({airfoil,setup:execution.snapshot,wave:1,aoaList:[lease.alpha]}))
      .toThrow("single-angle progressive assignment");
    await disableFastRhoTailPolicy(db,scope,reviewSha256);
    expect(await activateFastRhoTailPolicy(db,scope,reviewSha256)).toMatchObject({activated:false,enabled:false});
    const next = await bindNext(db,{solverId},batch,undefined,1);
    expect(next.scope.recipeId).toBe(review.units[0].recipeId);
    expect(next.request.solver).toMatchObject({flow_solver_family:"rhoSimpleFoam",n_iterations:2300,
      fast_rho_tail_version:1,transient_fallback:false,convergence_tolerance:1e-4});
    const start = () => authorizeProgressiveRemoteStart(db,{solverId,executionId:next.scope.executionId,contentSignature:next.contentSignature});
    await attest(db,undefined);
    await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=false WHERE data_type='sweeps'`);
    expect(await start()).toMatchObject({kind:"wait",reason:expect.stringContaining("transfer permission")});
    await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type='sweeps'`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type='polars'`);
    expect(await start()).toMatchObject({kind:"wait",reason:expect.stringContaining("rho tail")});
    await attest(db,1,null);
    expect(await start()).toMatchObject({kind:"wait",reason:expect.stringContaining("rho tail")});
    await attest(db,1);
    expect(await start()).toMatchObject({kind:"authorized"});
    await rollback(db,"rejected rho is retained without credit", async tx => {
      await exerciseFastPilotReport(tx,next,archive,"rejected");
    });
    await rollback(db,"clipped rho startup retains its archive without credit", async tx => {
      await exerciseFastPilotReport(tx,next,archive,"pressure-stop");
    });
    await rollback(db,"signed rho log and archived member disagree", async tx => {
      await exerciseFastPilotReport(tx,next,archive,"changed-log");
    });
    await exerciseFastPilotReport(db,next,archive,"accepted");
    const credit = async () => (await db.execute(sql`SELECT ${fastRansCreditSql()} AS credited FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id=unit.work_id JOIN progressive_generations generation ON generation.id=work.generation_id
      WHERE unit.id=${lease.id}::uuid`))[0].credited;
    expect(await credit()).toBe(true);
    await refreshFastPassTargets(db,scope.epochId);
    expect(await db.execute(sql`SELECT credited FROM progressive_fast_pass_targets WHERE work_id=${lease.workId}::uuid`))
      .toEqual([{credited:1}]);
    expect((await db.execute(sql`SELECT recipe FROM progressive_cfd_units WHERE id=${lease.id}::uuid`))[0].recipe).toEqual(units[0].recipe);
    const [ordinary] = await claimProgressiveCfdBatch(db,{owner:"after-disable",leaseSeconds:120,solverBudgetVersion:2});
    expect(ordinary.recipe).toEqual(units[1].recipe);
    await db.execute(sql`UPDATE solver_evidence_archives SET state='superseded',"supersededAt"=clock_timestamp()
      WHERE result_attempt_id IN (SELECT result_attempt_id FROM progressive_cfd_evidence WHERE attempt_token=${lease.token}::uuid)`);
    expect(await credit()).toBe(false);
  });
}
