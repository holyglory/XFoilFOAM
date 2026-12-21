import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import { withProgressiveSyncApi } from "../../../apps/api/test/progressive-polar-import-fixture";
import { parseFastRhoCohortCli } from "../../../apps/sweeper/src/fast-rho-cohort-cli";
import { prepareProgressiveRemoteDispatch } from "../../../apps/sweeper/src/progressive-remote-admission";
import { analysisContentHash } from "../src/analysis-target";
import { pauseCampaign } from "../src/campaigns";
import type { DB } from "../src/client";
import { claimProgressiveCfdBatch } from "../src/progressive-cfd";
import { materializeProgressiveCfdExecution } from "../src/progressive-cfd-execution";
import {
  activateFastRhoCohort, disableFastRhoCohort, previewFastRhoCohort,
  REGISTERED_RHO_COHORT, type FastRhoCohortScope,
} from "../src/progressive-fast-rho-cohort";
import { previewFastRhoTailPolicy } from "../src/progressive-fast-rho-tail-policy";
import { authorizeProgressiveRemoteStart } from "../src/progressive-remote-start";
import { REGISTERED_FAST_PILOT } from "../src/registered-fast-pilot";
import {
  enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly, previewRegisteredShortWorkOnly,
  registeredShortWorkOnlyStatus, verifyRegisteredFastPilot,
} from "../src/registered-short-work-only";
import { pilotFixture } from "./progressive-targeted-diagnostic-recovery-fixture";

const {rollback,pilotWorkerObservation,exerciseFastPilotReport,verifyPilotWithdrawal} = pilotFixture;
type Report = Parameters<typeof exerciseFastPilotReport>;

// The only seed for v4 is the real closed v3 approval + signed terminal
// report and current archive from this same fixture. No synthetic grants.
export async function verifyRhoCohort(db: DB, scope: FastRhoCohortScope, outside: string,
  previous: Report[1], archive: Report[2]) {
  const {campaignId,solverId,unitIds} = scope;
  const token = `isolated-targeted-diagnostic-recovery-${solverId}`;
  const sample = async (tx: DB, disabled: boolean, fence = "ordinary", demand = true) => {
    const samples = await pilotWorkerObservation(tx,solverId,token,"rho");
    await withProgressiveSyncApi(tx,async app=>{
      const response = await app.inject({method:"POST",url:`/api/sync/v1/solvers/${solverId}/heartbeat`,
        headers:{"x-xfoilfoam-solver-token":token,"x-xfoilfoam-fast-pilot-fence":"3"},payload:samples[disabled ? 1 : 0]});
      expect(response.statusCode,response.body).toBe(200);
      expect(response.headers["x-xfoilfoam-fast-pilot-fence"]).toBe(fence);
      expect(response.headers["x-xfoilfoam-fast-rho-tail-probe"]).toBe(demand ? "1" : undefined);
      expect(response.headers["x-xfoilfoam-fast-wake-probe"]).toBeUndefined();
      expect(response.headers["x-xfoilfoam-fast-gas-selector-probe"]).toBeUndefined();
    });
  };
  const args = ["--campaign-id",campaignId,"--solver-id",solverId,"--generation-id",scope.generationId,
    "--plan-revision-id",scope.planRevisionId,"--epoch-id",scope.epochId,"--expires-at",scope.expiresAt,
    "--scope-signature",scope.scopeSignature,"--pilot-window-id",scope.pilotWindowId,...unitIds.flatMap(id=>["--unit-id",id])];
  expect(parseFastRhoCohortCli(["preview",...args])).toEqual({action:"preview",scope});
  for (const extra of [["--unit-id",outside],["--solver-id",solverId],["--review-sha256","a".repeat(64)]])
    expect(()=>parseFastRhoCohortCli(["preview",...args,...extra])).toThrow();
  expect(()=>parseFastRhoCohortCli(["activate",...args])).toThrow();
  const {pilotWindowId,scopeSignature,...legacy} = scope;
  await expect(previewFastRhoTailPolicy(db,legacy)).rejects.toThrow("1–8");
  await expect(previewFastRhoCohort(db,scope)).rejects.toThrow("paused");
  await pauseCampaign(db,campaignId);
  await sample(db,true,"ordinary",false);
  await expect(previewFastRhoCohort(db,{...scope,pilotWindowId:randomUUID()})).rejects.toThrow("v3");
  await expect(previewFastRhoCohort(db,{...scope,scopeSignature:"0".repeat(64)})).rejects.toThrow("paused");
  await expect(previewFastRhoCohort(db,{...scope,unitIds:[previous.scope.units[0].unitId]})).rejects.toThrow("fresh exact");
  await rollback(db,"the predecessor still needs its exact current archive",async tx=>{
    await tx.execute(sql`UPDATE solver_evidence_archives SET state='superseded',"supersededAt"=clock_timestamp()
      WHERE result_attempt_id IN (SELECT result_attempt_id FROM progressive_cfd_evidence
        WHERE attempt_token=${previous.scope.units[0].token}::uuid)`);
    await expect(previewFastRhoCohort(tx,scope)).rejects.toThrow("current evidence");
  });
  const {review,reviewSha256} = await previewFastRhoCohort(db,scope);
  expect(review.header).toMatchObject({pilotWindowId,scopeSignature,memberCount:96,recipe:"openfoam-fast-rho-tail-v1"});
  expect(new Set(review.units.map(unit=>unit.targetId)).size).toBe(96);
  expect(review.units.map(unit=>unit.unitId)).toEqual(unitIds);
  expect(reviewSha256).toBe(analysisContentHash(review.header));
  expect(parseFastRhoCohortCli(["activate",...args,"--review-sha256",reviewSha256])).toEqual({action:"activate",scope,reviewSha256});
  await expect(activateFastRhoCohort(db,{...scope,unitIds:[...unitIds].reverse()},reviewSha256)).rejects.toThrow("review changed");
  await rollback(db,"the last of 96 controls activation",async tx=>{
    await tx.execute(sql`UPDATE progressive_cfd_units SET active_seconds=1 WHERE id=${unitIds[95]}::uuid`);
    await expect(activateFastRhoCohort(tx,scope,reviewSha256)).rejects.toThrow("fresh exact");
  });
  expect(await activateFastRhoCohort(db,scope,reviewSha256)).toMatchObject({activated:true,enabled:true});
  expect(await activateFastRhoCohort(db,scope,reviewSha256)).toMatchObject({activated:false,enabled:true});
  await expect(activateFastRhoCohort(db,{...scope,unitIds:[outside]},reviewSha256)).rejects.toThrow("different cohort");
  await expect(db.transaction(tx=>tx.execute(sql`UPDATE progressive_fast_rho_cohort_members SET position=95
    WHERE unit_id=${unitIds[0]}::uuid`))).rejects.toThrow("immutable");
  expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
  await sample(db,true);
  const until = new Date(Date.now()+600_000);
  const reviews = {cohortReviewSha256:reviewSha256};
  const preview = (tx:DB)=>previewRegisteredShortWorkOnly(tx,solverId,until,REGISTERED_RHO_COHORT,reviews);
  await expect(previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_FAST_PILOT,reviews)).rejects.toThrow();
  await expect(previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_RHO_COHORT,
    {...reviews,rhoReviewSha256:review.header.pilotReviewSha256})).rejects.toThrow();
  await rollback(db,"an incomplete page cannot open the window",async tx=>{
    await tx.execute(sql`UPDATE progressive_fast_pass_targets SET dirty=true,ready_ids='{}'
      WHERE work_id=${review.units[95].workId}::uuid`);
    await expect(preview(tx)).rejects.toThrow("fresh exact");
  });
  const plan = await preview(db);
  expect(plan.plan).toMatchObject({version:4,memberCount:96,maxCases:1,maxActiveSeconds:900,rhoUnitIds:[],wakeUnitIds:[]});
  const enable = (digest:string)=>enableRegisteredShortWorkOnly(db,solverId,until,digest,REGISTERED_RHO_COHORT,reviews);
  await expect(enable(reviewSha256)).rejects.toThrow("preview changed");
  const opened = (await enable(plan.planSha256))!;
  const windowId = String(opened.id);
  expect(await enable(plan.planSha256)).toMatchObject({id:windowId});
  const end = (tx:DB)=>endRegisteredShortWorkOnly(tx,solverId,windowId);
  const disable = (tx:DB)=>disableFastRhoCohort(tx,scope,reviewSha256);
  await expect(end(db)).rejects.toThrow("Disable");
  await sample(db,false,windowId);
  expect(await verifyRegisteredFastPilot(db,solverId,windowId,plan.planSha256)).toMatchObject({pilot_hold:true});
  const claim = (tx:DB)=>claimProgressiveCfdBatch(tx,{owner:`remote-progressive-${solverId}`,leaseSeconds:120,
    requireSweeperEnabled:true,remoteSolverId:solverId,maximumUnits:8,solverBudgetVersion:2,fastRhoTailVersion:1});
  await rollback(db,"a newly dirty head is skipped, never substituted",async tx=>{
    await tx.execute(sql`UPDATE progressive_fast_pass_targets SET dirty=true,ready_ids='{}'
      WHERE work_id=${review.units[0].workId}::uuid`);
    const [lease] = await claim(tx);
    expect(lease.id).toBe(unitIds[1]);
    await expect(materializeProgressiveCfdExecution(tx,{...lease,fastPilot:undefined})).rejects.toThrow();
  });
  await rollback(db,"spend all 96 pinned members exactly once",async tx=>{
    await tx.execute(sql`SET LOCAL jit=off`);
    for (const id of unitIds) {
      const leases = await claim(tx);
      expect(leases).toHaveLength(1);
      expect(leases[0]).toMatchObject({id,fastPilot:{solverId,windowId},remainingActiveSeconds:900});
    }
    expect(await claim(tx)).toEqual([]);
    expect(await tx.execute(sql`SELECT count(*)::int AS spent,count(DISTINCT attempt_token)::int AS tokens
      FROM progressive_fast_rho_cohort_members WHERE window_id=${windowId}::uuid`)).toEqual([{spent:96,tokens:96}]);
    expect(await registeredShortWorkOnlyStatus(tx,solverId)).toMatchObject({pilot_hold:true});
    await disable(tx);
    await expect(end(tx)).rejects.toThrow("Disable");
  });
  await sample(db,false,windowId);
  const dispatch = await prepareProgressiveRemoteDispatch(db,solverId);
  if (dispatch.kind!=="prepared") throw Error(`Dedicated v4 admission failed: ${dispatch.reason}`);
  const {envelope} = dispatch;
  expect(envelope.scope.units).toEqual([expect.objectContaining({unitId:unitIds[0],activeBudgetSeconds:900})]);
  expect(envelope.scope.recipeId).toBe(review.units[0].recipeId);
  expect(envelope.request.solver).toMatchObject({flow_solver_family:"rhoSimpleFoam",fast_rho_tail_version:1,
    n_iterations:2300,transient_fallback:false,convergence_tolerance:1e-4});
  expect(await db.execute(sql`SELECT admission_cpu_slots FROM sim_jobs WHERE id=${envelope.scope.executionId}::uuid`))
    .toEqual([{admission_cpu_slots:1}]);
  const start = (tx:DB)=>authorizeProgressiveRemoteStart(tx,{solverId,executionId:envelope.scope.executionId,
    contentSignature:envelope.contentSignature,pilotWindowId:windowId});
  await verifyPilotWithdrawal(db,envelope,campaignId,async tx=>{
    await disable(tx);
    await sample(tx,true,windowId);
    expect(await end(tx)).toMatchObject({id:windowId});
  });
  await rollback(db,"disable before native start",async tx=>{
    await disable(tx);
    expect(await start(tx)).toMatchObject({kind:"wait"});
    await sample(tx,true,windowId);
    await expect(end(tx)).rejects.toThrow("Disable");
  });
  await rollback(db,"expiry blocks work and keeps exclusivity and probe",async tx=>{
    // Keep v4 later than the closed v3 window on this same registration.
    // Only the deadline changes, to the first full ms after opening.
    const past = new Date(new Date(opened.opened_at as string | Date).getTime()+1).toISOString();
    const expired = {...plan.plan,expiresAt:past};
    await tx.execute(sql`UPDATE registered_short_work_only_windows SET
      expires_at=${past}::timestamptz,plan=${JSON.stringify(expired)}::jsonb,plan_sha256=${analysisContentHash(expired)}
      WHERE id=${windowId}::uuid`);
    expect(await registeredShortWorkOnlyStatus(tx,solverId)).toMatchObject({id:windowId,current:false,pilot_hold:true});
    await sample(tx,false,windowId);
    expect(await start(tx)).toMatchObject({kind:"wait"});
    expect(await prepareProgressiveRemoteDispatch(tx,solverId)).toMatchObject({kind:"waiting"});
    await expect(end(tx)).rejects.toThrow("Disable");
  });
  expect(await start(db)).toMatchObject({kind:"authorized",expiresAt:until.toISOString()});
  expect(await disable(db)).toMatchObject({disabled:true,enabled:false});
  expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
  await rollback(db,"rejected v4 archive is retained without credit",tx=>exerciseFastPilotReport(tx,envelope,archive,"pressure-stop"));
  await exerciseFastPilotReport(db,envelope,archive,"accepted");
  await expect(end(db)).rejects.toThrow("Disable");
  await sample(db,true,windowId);
  expect(await end(db)).toMatchObject({id:windowId});
  expect(await enable(plan.planSha256)).toMatchObject({id:windowId,current:false,pilot_hold:false});
  await sample(db,true,"ordinary",false);
  expect(await db.execute(sql`SELECT status FROM sim_campaigns WHERE id=${campaignId}::uuid`)).toEqual([{status:"paused"}]);
  expect(await db.execute(sql`SELECT token FROM progressive_cfd_attempts WHERE unit_id=${outside}::uuid`)).toEqual([]);
  expect(await db.execute(sql`SELECT unit_id FROM progressive_fast_rho_tail_claims
    WHERE unit_id=ANY(${sql.param(unitIds)}::uuid[])`)).toEqual([]);
}
