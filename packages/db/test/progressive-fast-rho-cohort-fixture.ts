import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import { withProgressiveSyncApi } from "../../../apps/api/test/progressive-polar-import-fixture";
import { parseFastRhoCohortCli } from "../../../apps/sweeper/src/fast-rho-cohort-cli";
import { parseFastRhoRolloutCli } from "../../../apps/sweeper/src/fast-rho-rollout-cli";
import { activateFastRhoRollout, disableFastRhoRollout, inspectFastRhoRollout, previewFastRhoRollout } from "../src/progressive-fast-rho-rollout";
import { verifyProgressiveRemoteExecution } from "../src/progressive-remote-execution";
import { prepareProgressiveRemoteDispatch } from "../../../apps/sweeper/src/progressive-remote-admission";
import { analysisContentHash } from "../src/analysis-target";
import { pauseCampaign, resumeCampaign } from "../src/campaigns";
import type { DB } from "../src/client";
import { claimProgressiveCfdBatch } from "../src/progressive-cfd";
import { materializeProgressiveCfdExecution } from "../src/progressive-cfd-execution";
import { acknowledgeProgressiveCfdExecutionStop, settleProgressiveCfdExecution } from "../src/progressive-cfd-settlement";
import {
  activateFastRhoCohort, disableFastRhoCohort, previewFastRhoCohort,
  REGISTERED_FINITE_D, REGISTERED_RHO_COHORT, REGISTERED_RHO_COMPACT, type FastRhoCohortScope,
} from "../src/progressive-fast-rho-cohort";
import { activateFastPassPolicy, previewFastPassPolicy } from "../src/progressive-fast-pass-policy";
import { applyPausedFastPassRefresh, previewPausedFastPassRefresh, refreshFastPassTargets } from "../src/progressive-fast-pass-planner";
import {
  activateFastGasSelectorPolicyV2, activateFastRhoTailPolicy, disableFastGasSelectorPolicyV2,
  disableFastRhoTailPolicy, previewFastGasSelectorPolicyV2, previewFastRhoTailPolicy,
} from "../src/progressive-fast-rho-tail-policy";
import { activateFastWakePolicy, disableFastWakePolicy, previewFastWakePolicy } from "../src/progressive-fast-wake-policy";
import { bindProgressiveRemoteDispatch } from "../src/progressive-remote-dispatch";
import { authorizeProgressiveRemoteStart } from "../src/progressive-remote-start";
import { REGISTERED_FAST_PILOT } from "../src/registered-fast-pilot";
import { OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID } from "../src/solver-implementations";
import {
  enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly, previewRegisteredShortWorkOnly,
  registeredShortWorkOnlyStatus, verifyRegisteredFastPilot,
} from "../src/registered-short-work-only";
import { pilotFixture } from "./progressive-targeted-diagnostic-recovery-fixture";

const {rollback,pilotWorkerObservation,exerciseFastPilotReport,verifyPilotWithdrawal} = pilotFixture;
type Report = Parameters<typeof exerciseFastPilotReport>;
type Envelope = Report[1];
type MixedHistory = {pilotReviewSha256:string; pilotProofSha256:string; sharpWindowId:string; sharp:Envelope; wake:Envelope;
  historySha256:string};
const credential = (solverId:string)=>`isolated-targeted-diagnostic-recovery-${solverId}`;

async function startThroughApi(db:DB, envelope:Envelope, windowId?:string) {
  const {solverId,scope:{executionId},contentSignature,promiseId} = envelope;
  expect(await bindProgressiveRemoteDispatch(db,{solverId,promiseId,simJobId:executionId}))
    .toEqual({replayed:true,envelope});
  const body = await withProgressiveSyncApi(db,async app=>{
    const response = await app.inject({method:"POST",url:`/api/sync/v1/progressive-executions/${executionId}/start`,
      headers:{"x-xfoilfoam-solver-token":credential(solverId)},payload:{contentSignature,pilotWindowId:windowId}});
    expect(response.statusCode,response.body).toBe(200);
    return response.body;
  });
  const {decision} = JSON.parse(body);
  expect(decision).toMatchObject({kind:"authorized",executionId,contentSignature});
  expect(await authorizeProgressiveRemoteStart(db,{solverId,executionId,contentSignature,pilotWindowId:windowId})).toEqual(decision);
  return body;
}

// Keep one registration, plan and generation for all three windows. A wake
// permit must come from an actual settled cold failure, never an edited unit.
export async function verifyMixedRhoCohort(db:DB, identity:Omit<FastRhoCohortScope,"pilotWindowId"|"unitIds">,
  archive:Report[2]) {
  const {scopeSignature,...base} = identity;
  const {solverId,campaignId,generationId,planRevisionId,epochId} = base;
  const campaign = {campaignId,planRevisionId,epochId};
  const prior = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  const started = Date.now();
  let step = "cold failure history";
  const mark = (phase:string) => {step=phase;};
  try {
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE="hub";
    await db.execute(sql`SET LOCAL jit=off`);
    await db.execute(sql`UPDATE solver_execution_pools SET enabled=true
      WHERE solver_implementation_id=${OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID}::uuid`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type='sweeps'`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type='polars'`);
    await db.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${createHash("sha256").update(credential(solverId)).digest("hex")}
      WHERE id=${solverId}::uuid`);
    const units = await db.execute<{id:string; work_id:string; finite:boolean; solver:string}>(sql`
      SELECT u.id,u.work_id,polar_geometry_requires_preservation(t.physical->'geometry') AS finite,
        u.recipe#>>'{selection,solver}' AS solver FROM progressive_cfd_units u
      JOIN progressive_work w ON w.id=u.work_id JOIN polar_analysis_targets t ON t.id=w.target_id
      WHERE w.generation_id=${generationId}::uuid AND w.stage=2
      ORDER BY t.mach DESC,(t.physical#>>'{reference,referenceLengthM}')::float8,u.id DESC`);
    const failures = units.filter(u=>u.finite && u.solver==="simpleFoam");
    const finite = units.filter(u=>u.finite && u.solver==="rhoSimpleFoam").map(u=>u.id);
    const sharp = units.filter(u=>!u.finite && u.solver==="rhoSimpleFoam").map(u=>u.id);
    expect([units.length,failures.length,finite.length,sharp.length]).toEqual([120,3,109,8]);
    for (const failed of failures) {
      const leases = await claimProgressiveCfdBatch(db,{owner:`remote-progressive-${solverId}`,leaseSeconds:120,
        preferredWorkId:failed.work_id,remoteSolverId:solverId,maximumUnits:1,solverBudgetVersion:2});
      expect(leases.map(l=>l.id)).toEqual([failed.id]);
      const parent = await pilotFixture.bindNext(db,{solverId},leases);
      await pilotFixture.diagnosticParent(db,parent,"hard_solver",{cold:true});
    }
    const adoption = await previewFastPassPolicy(db,campaign);
    await activateFastPassPolicy(db,campaign,adoption.reviewSha256);
    const wake = {...base,unitIds:failures.map(u=>u.id)};
    const operation = pilotFixture.outerOperation(db);
    const wakeDigest = (await previewFastWakePolicy(operation,wake)).reviewSha256;
    await activateFastWakePolicy(operation,wake,wakeDigest);
    for (let page=0;page<6;page++) if (!await refreshFastPassTargets(db,epochId)) break;
    await pauseCampaign(db,campaignId);
    const tail = {...base,unitIds:finite.slice(0,7)};
    const rhoDigest = (await previewFastRhoTailPolicy(db,tail)).reviewSha256;
    await activateFastRhoTailPolicy(db,tail,rhoDigest);

    async function runWindow(family:"mixed"|"gas-v2", reviews:{wakeReviewSha256:string;rhoReviewSha256:string}|{gasV2ReviewSha256:string}) {
      mark(`${family} approval`);
      const mixed = family==="mixed";
      const sample = async (disabled:boolean,fence:string) => {
        const samples = await pilotWorkerObservation(db,solverId,credential(solverId),family,{});
        await withProgressiveSyncApi(db,async app=>{
          const response = await app.inject({method:"POST",url:`/api/sync/v1/solvers/${solverId}/heartbeat`,
            headers:{"x-xfoilfoam-solver-token":credential(solverId),"x-xfoilfoam-fast-pilot-fence":"3"},payload:samples[disabled ? 1 : 0]});
          expect(response.statusCode,response.body).toBe(200);
          expect(response.headers["x-xfoilfoam-fast-pilot-fence"]).toBe(fence);
          expect(response.headers["x-xfoilfoam-fast-wake-probe"]).toBe(mixed ? "1" : undefined);
          expect(response.headers["x-xfoilfoam-fast-rho-tail-probe"]).toBe(mixed ? "1" : undefined);
          expect(response.headers["x-xfoilfoam-fast-gas-selector-probe"]).toBeUndefined();
          expect(response.headers["x-xfoilfoam-fast-gas-selector-v2-probe"]).toBe(mixed ? undefined : "2");
        });
      };
      await sample(true,"ordinary");
      const until = new Date(Date.now()+600_000);
      const proposal = await previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_FAST_PILOT,reviews);
      expect(proposal.plan).toMatchObject({version:3,...reviews,rhoUnitIds:mixed ? tail.unitIds : [],
        wakeUnitIds:mixed ? wake.unitIds : [],...(mixed ? {} : {gasUnitIds:sharp}),cpuCapacity:96,cpuBudget:96});
      const opened = await enableRegisteredShortWorkOnly(db,solverId,until,proposal.planSha256,REGISTERED_FAST_PILOT,reviews);
      const windowId = String(opened!.id);
      const expected = new Set(mixed ? [...wake.unitIds,...tail.unitIds] : sharp);
      const receipts = new Map<string,Envelope>();
      while (expected.size) {
        mark(`${family} assignment ${receipts.size+1}`);
        await sample(false,windowId);
        const next = await prepareProgressiveRemoteDispatch(db,solverId);
        if (next.kind!=="prepared") throw Error(`${family} admission stalled at ${receipts.size}: ${next.reason}`);
        const {envelope} = next;
        const [unit] = envelope.scope.units;
        expect(envelope.scope.units).toHaveLength(1);
        expect(expected.delete(unit.unitId)).toBe(true);
        const retry = wake.unitIds.includes(unit.unitId);
        expect(unit.activeBudgetSeconds).toBe(retry ? 893 : 900);
        expect(envelope.request.solver?.flow_solver_family).toBe(retry ? "simpleFoam" : "rhoSimpleFoam");
        expect(envelope.request.solver?.fast_rho_tail_version).toBe(mixed && !retry ? 1 : undefined);
        expect(envelope.request.solver?.fast_gas_selector_version).toBe(mixed ? undefined : 2);
        if (retry) expect(envelope.request.mesh?.mesher).toBe("blockmesh-cgrid-fast-wake-v1");
        await startThroughApi(db,envelope,windowId);
        mark(`${family} terminal ${receipts.size+1}`);
        await exerciseFastPilotReport(db,envelope,archive,"accepted-history");
        receipts.set(unit.unitId,envelope);
      }
      mark(`${family} end`);
      await sample(true,windowId);
      expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
      expect(await endRegisteredShortWorkOnly(db,solverId,windowId)).toMatchObject({id:windowId});
      expect(await registeredShortWorkOnlyStatus(db,solverId)).toMatchObject({id:windowId,current:false,pilot_hold:false});
      // The next window reads the preceding bulk history. All of it is still
      // uncommitted in this fixture, so autoanalyze cannot see its cardinality.
      await db.execute(sql`ANALYZE solver_evidence_archives,solver_evidence_artifact_members,
        solver_evidence_artifacts,solver_evidence_blobs,sync_brokered_evidence_uploads,result_attempts,
        progressive_cfd_attempts,progressive_cfd_evidence,progressive_remote_dispatches`);
      return {windowId,receipts,planSha256:proposal.planSha256};
    }

    const mixed = await runWindow("mixed",{wakeReviewSha256:wakeDigest,rhoReviewSha256:rhoDigest});
    await disableFastWakePolicy(db,wake,wakeDigest);
    await disableFastRhoTailPolicy(db,tail,rhoDigest);
    const selector = {...base,unitIds:sharp};
    const v2Digest = (await previewFastGasSelectorPolicyV2(db,selector)).reviewSha256;
    await activateFastGasSelectorPolicyV2(db,selector,v2Digest);
    const later = await runWindow("gas-v2",{gasV2ReviewSha256:v2Digest});
    await disableFastGasSelectorPolicyV2(db,selector,v2Digest);
    expect(later.windowId).not.toBe(mixed.windowId);
    mark("predecessor proof");
    const history = await predecessorProof(db,mixed,later,tail.unitIds,wake.unitIds,sharp,rhoDigest);
    await verifyRhoCohort(db,{...base,scopeSignature,pilotWindowId:mixed.windowId,unitIds:finite.slice(7,103)},
      finite[103],mixed.receipts.get(tail.unitIds[6])!,archive,history,mark);
    mark("unchanged history");
    expect(await predecessorProof(db,mixed,later,tail.unitIds,wake.unitIds,sharp,rhoDigest)).toEqual(history);
  } catch (error) {
    const {query} = ((error as {cause?:object}).cause ?? error) as {query?:string};
    console.error("Mixed pilot check failed",step,Date.now()-started,"ms",
      typeof query==="string" ? query.match(/\b(?:FROM|JOIN|UPDATE|INTO)\s+"?[a-z_]+/gi)?.slice(0,8) : undefined);
    throw error;
  } finally {
    if (prior===undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE=prior;
  }
}

type WindowProof = {windowId:string; planSha256:string; receipts:Map<string,Envelope>};

// Independently reconstruct the ordered pilot proof from the assignments and
// their accepted terminal receipts. No wake or sharp receipt can substitute.
async function predecessorProof(db:DB,mixed:WindowProof,later:WindowProof,tail:string[],wake:string[],sharp:string[],
  pilotReviewSha256:string):Promise<MixedHistory> {
  const expected = [...tail,...wake,...sharp].map(id=>(mixed.receipts.get(id) ?? later.receipts.get(id))!);
  const rows = await db.execute(sql`
    SELECT a.token,a.unit_id,a.sim_job_id,a.execution_recipe_id AS recipe_id,
      d.content_signature,e.result_attempt_id,e.evidence_signature,st.proof_signature,ar.id AS archive_id,ar.blob_id,
      j.request_payload->>'fastPilotWindowId' AS window_id, j.admission_cpu_slots AS slots,
      rt.unit_id AS tail, w.unit_id AS wake, gas.unit_id AS sharp, m.unit_id AS cohort
    FROM progressive_cfd_attempts a JOIN sim_jobs j ON j.id=a.sim_job_id
    JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
    JOIN progressive_cfd_execution_stops st ON st.sim_job_id=j.id AND st.engine_job_id=j.id::text
    JOIN progressive_cfd_evidence e ON e.attempt_token=a.token
    JOIN result_classifications cl ON cl.result_attempt_id=e.result_attempt_id AND cl.state='accepted'
    JOIN solver_evidence_archives ar ON ar.result_attempt_id=e.result_attempt_id AND ar.state='current'
    LEFT JOIN progressive_fast_rho_tail_claims rt ON rt.attempt_token=a.token
    LEFT JOIN progressive_fast_wake_claims w ON w.attempt_token=a.token
    LEFT JOIN progressive_fast_gas_selector_claims gas ON gas.attempt_token=a.token
    LEFT JOIN progressive_fast_rho_cohort_members m ON m.attempt_token=a.token
    WHERE a.token=ANY(${sql.param(expected.map(r=>r.scope.units[0].token))}::uuid[])
      AND a.outcome='complete' AND a.finished_at IS NOT NULL AND j."ingestedAt" IS NOT NULL ORDER BY a.token`);
  expect(rows).toHaveLength(18);
  const proof = expected.map(({scope,contentSignature},position)=>{
    const [{unitId,token}] = scope.units;
    const row = rows.find(r=>r.token===token)!;
    expect(row).toMatchObject({unit_id:unitId,sim_job_id:scope.executionId,recipe_id:scope.recipeId,slots:1,
      content_signature:contentSignature,window_id:sharp.includes(unitId) ? later.windowId : mixed.windowId,
      tail:tail.includes(unitId) ? unitId : null,wake:wake.includes(unitId) ? unitId : null,
      sharp:sharp.includes(unitId) ? unitId : null,cohort:null});
    const {result_attempt_id,evidence_signature,proof_signature,archive_id,blob_id} = row;
    return {unit_id:unitId,position,recipe_id:scope.recipeId,token,sim_job_id:scope.executionId,
      result_attempt_id,evidence_signature,content_signature:contentSignature,proof_signature,archive_id,blob_id,eligible:true};
  });
  return {pilotReviewSha256,pilotProofSha256:analysisContentHash([mixed.planSha256,proof.slice(0,7)]),
    sharpWindowId:later.windowId,sharp:expected[10],wake:expected[7],historySha256:analysisContentHash(rows)};
}

// The only seed for v4 is the real closed v3 approval + signed terminal
// report and current archive from this same fixture. No synthetic grants.
export async function verifyRhoCohort(db: DB, scope: FastRhoCohortScope, outside: string,
  previous: Report[1], archive: Report[2], history?:MixedHistory, mark?:(step:string)=>void) {
  mark?.("v4 predecessor review");
  const {campaignId,solverId,unitIds} = scope;
  const token = credential(solverId);
  const sample = async (tx: DB, disabled: boolean, fence = "ordinary", demand = true, staging?:Envelope, compact=false) => {
    const samples = await pilotWorkerObservation(tx,solverId,token,compact ? "rho-v2" : "rho",history ? {staging} : undefined);
    await withProgressiveSyncApi(tx,async app=>{
      const response = await app.inject({method:"POST",url:`/api/sync/v1/solvers/${solverId}/heartbeat`,
        headers:{"x-xfoilfoam-solver-token":token,"x-xfoilfoam-fast-pilot-fence":"3"},payload:samples[staging ? 2 : disabled ? 1 : 0]});
      expect(response.statusCode,response.body).toBe(200);
      expect(response.headers["x-xfoilfoam-fast-pilot-fence"]).toBe(fence);
      expect(response.headers["x-xfoilfoam-fast-rho-tail-probe"]).toBe(demand && !compact ? "1" : undefined);
      expect(response.headers["x-xfoilfoam-fast-rho-tail-v2-probe"]).toBe(demand && compact ? "2" : undefined);
      expect(response.headers["x-xfoilfoam-fast-wake-probe"]).toBeUndefined();
      expect(response.headers["x-xfoilfoam-fast-gas-selector-probe"]).toBeUndefined();
      expect(response.headers["x-xfoilfoam-fast-gas-selector-v2-probe"]).toBeUndefined();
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
  if (!history) {
    await expect(previewFastRhoCohort(db,scope)).rejects.toThrow("paused");
    await pauseCampaign(db,campaignId);
  } else {
    expect(await registeredShortWorkOnlyStatus(db,solverId)).toMatchObject({id:history.sharpWindowId,current:false,pilot_hold:false});
    await expect(previewFastRhoCohort(db,{...scope,pilotWindowId:history.sharpWindowId})).rejects.toThrow("v3");
    for (const other of [history.sharp,history.wake])
      await expect(previewFastRhoCohort(db,{...scope,unitIds:[other.scope.units[0].unitId]})).rejects.toThrow("fresh exact");
  }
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
  // Exercise an independent closed V4 followed by V5 without consuming
  // any of the original 96-member journey or changing its signed history.
  if (!history) {
    await rollback(db,"a separate, explicit compact window",tx=>
      verifyCompactCohort(tx,scope,archive,sample));
    // The rollback also restores the pre-V5 registration. Sample the real
    // V4 fixture again instead of using a heartbeat older than 60 seconds.
    await sample(db,true,"ordinary",false);
  }
  mark?.("v4 cohort activation");
  const {review,reviewSha256} = await previewFastRhoCohort(db,scope);
  if (history) expect(review.header).toMatchObject({pilotReviewSha256:history.pilotReviewSha256,
    pilotProofSha256:history.pilotProofSha256,worker:{cpuCapacity:96,cpuBudget:96}});
  expect(review.header.membersSha256).toBe(analysisContentHash(review.units.map(unit=>analysisContentHash(unit))));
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
  mark?.("v4 staged mirror and window");
  if (history) {
    await sample(db,true,"ordinary",true,history.sharp);
    await expect(preview(db)).rejects.toThrow("idle registered solver");
    await sample(db,true);
  }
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
    for (const [index,id] of unitIds.entries()) {
      mark?.(`v4 member ${index+1}`);
      if (history && index>0 && index%16===0) await sample(tx,false,windowId);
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
  mark?.("v4 dispatch");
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
  if (history) {
    const body = await startThroughApi(db,envelope,windowId);
    await pilotFixture.verifyPilotResume(db,envelope,token,windowId,body);
    expect(await authorizeProgressiveRemoteStart(db,{solverId,executionId:envelope.scope.executionId,
      contentSignature:envelope.contentSignature,pilotWindowId:history.sharpWindowId})).toMatchObject({kind:"wait"});
  }
  expect(await start(db)).toMatchObject({kind:"authorized",expiresAt:until.toISOString()});
  expect(await disable(db)).toMatchObject({disabled:true,enabled:false});
  expect(await start(db)).toMatchObject({kind:"wait"});
  expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
  mark?.("v4 terminal and drain");
  await rollback(db,"rejected v4 archive is retained without credit",tx=>exerciseFastPilotReport(tx,envelope,archive,"pressure-stop"));
  await exerciseFastPilotReport(db,envelope,archive,"accepted");
  await expect(end(db)).rejects.toThrow("Disable");
  if (history) {
    await sample(db,true,windowId,true,previous);
    await expect(end(db)).rejects.toThrow("Disable");
    expect(await registeredShortWorkOnlyStatus(db,solverId)).toMatchObject({id:windowId,pilot_hold:true});
  }
  await sample(db,true,windowId);
  expect(await end(db)).toMatchObject({id:windowId});
  expect(await enable(plan.planSha256)).toMatchObject({id:windowId,current:false,pilot_hold:false});
  await sample(db,true,"ordinary",false);
  if (!history) {
    await sample(db,true,"ordinary",false,undefined,true);
    await expect(previewFastRhoCohort(db,{...scope,policy:REGISTERED_RHO_COMPACT,
      pilotWindowId:windowId,unitIds:[outside]})).rejects.toThrow("terminal retained");
  }
  expect(await db.execute(sql`SELECT status FROM sim_campaigns WHERE id=${campaignId}::uuid`)).toEqual([{status:"paused"}]);
  expect(await db.execute(sql`SELECT token FROM progressive_cfd_attempts WHERE unit_id=${outside}::uuid`)).toEqual([]);
  expect(await db.execute(sql`SELECT unit_id FROM progressive_fast_rho_tail_claims
    WHERE unit_id=ANY(${sql.param(unitIds)}::uuid[])`)).toEqual([]);
}

// Enrollment has already migrated an empty private DB. Within the fixture's
// rollback transaction install the exact prior definitions touched by 0283,
// exercise them for V4/V5, then upgrade those populated rows in place.
async function installPriorRhoGuards(db:DB) {
  const prior = await readFile(new URL("../migrations/0276_paused_fast_rho_compact.sql",import.meta.url),"utf8");
  const check = prior.match(/ADD CONSTRAINT progressive_fast_rho_cohorts_identity CHECK [\s\S]*?;/);
  if (!check) throw Error("Missing 0276 cohort identity");
  await db.execute(sql.raw("ALTER TABLE progressive_fast_rho_cohorts DROP CONSTRAINT progressive_fast_rho_cohorts_identity, "+check[0]));
  const guards = prior.split("--> statement-breakpoint").filter(s=>s.includes("FUNCTION guard_fast_rho_") && s.includes("RETURNS trigger"));
  expect(guards).toHaveLength(2);
  for (const statement of guards) await db.execute(sql.raw(statement.replace("CREATE FUNCTION","CREATE OR REPLACE FUNCTION")));
}

async function upgradePopulatedRhoGuards(db:DB) {
  const capture = () => db.execute(sql`
    SELECT to_jsonb(c) AS cohort,to_jsonb(d) AS disabled,to_jsonb(m) AS member,
      to_jsonb(w) AS window,to_jsonb(a) AS attempt
    FROM progressive_fast_rho_cohorts c
    LEFT JOIN progressive_fast_rho_cohort_disables d USING(review_sha256)
    LEFT JOIN progressive_fast_rho_cohort_members m USING(review_sha256)
    LEFT JOIN registered_short_work_only_windows w ON w.id=m.window_id
    LEFT JOIN progressive_cfd_attempts a ON a.token=m.attempt_token ORDER BY c.activated_at,m.position`);
  const before = await capture();
  expect(before).toMatchObject([REGISTERED_RHO_COHORT,REGISTERED_RHO_COMPACT].map(policy=>({
    cohort:{header:{policy}},disabled:{disabled_at:expect.any(String)},member:{attempt_token:expect.any(String)},
    window:{ended_at:expect.any(String)},attempt:{outcome:"complete"},
  })));
  const upgrade = await readFile(new URL("../migrations/0283_paused_fast_finite_d.sql",import.meta.url),"utf8");
  for (const statement of upgrade.split("--> statement-breakpoint")) await db.execute(sql.raw(statement));
  expect(await capture()).toEqual(before);
}

// Start with an authentic, stopped V3 predecessor. Preserve its receipt and
// close two small real windows before reviewing the independent D experiment.
export async function verifyFiniteDCohort(db: DB, scope: FastRhoCohortScope, archive: Report[2]) {
  const {campaignId,solverId,unitIds,epochId} = scope;
  const until = new Date(Date.now()+600_000);
  const token = credential(solverId);
  const observe = async (tx:DB,family:"rho"|"rho-v2"|"finite",disabled:boolean,window="ordinary",demand=true)=>{
    const samples = await pilotWorkerObservation(tx,solverId,token,family,{});
    await withProgressiveSyncApi(tx,async app=>{
      const response = await app.inject({method:"POST",url:`/api/sync/v1/solvers/${solverId}/heartbeat`,
        headers:{"x-xfoilfoam-solver-token":token,"x-xfoilfoam-fast-pilot-fence":"3"},payload:samples[disabled ? 1 : 0]});
      expect(response.statusCode,response.body).toBe(200);
      expect(response.headers["x-xfoilfoam-fast-pilot-fence"]).toBe(window);
      expect(response.headers["x-xfoilfoam-fast-finite-d-probe"]).toBe(demand && family==="finite" ? "1" : undefined);
      if (family==="finite") for (const other of ["rho-tail","rho-tail-v2","gas-selector","gas-selector-v2","wake"])
        expect(response.headers[`x-xfoilfoam-fast-${other}-probe`]).toBeUndefined();
    });
  };
  await pauseCampaign(db,campaignId);
  await installPriorRhoGuards(db);
  let prior = scope.pilotWindowId;
  for (const compact of [false,true]) {
    const policy = compact ? REGISTERED_RHO_COMPACT : REGISTERED_RHO_COHORT;
    const family = compact ? "rho-v2" : "rho";
    await observe(db,family,true,"ordinary",false);
    const predecessor = {...scope,pilotWindowId:prior,unitIds:[unitIds[compact ? 4 : 1]],...(compact ? {policy} : {})};
    const {reviewSha256} = await previewFastRhoCohort(db,predecessor);
    await activateFastRhoCohort(db,predecessor,reviewSha256);
    await observe(db,family,true);
    const reviews = {cohortReviewSha256:reviewSha256};
    const plan = await previewRegisteredShortWorkOnly(db,solverId,until,policy,reviews);
    const opened = await enableRegisteredShortWorkOnly(db,solverId,until,plan.planSha256,policy,reviews);
    prior = String(opened!.id);
    await observe(db,family,false,prior);
    const dispatch = await prepareProgressiveRemoteDispatch(db,solverId);
    if (dispatch.kind!=="prepared") throw Error(dispatch.reason);
    await startThroughApi(db,dispatch.envelope,prior);
    await exerciseFastPilotReport(db,dispatch.envelope,archive,"accepted-history");
    await disableFastRhoCohort(db,predecessor,reviewSha256);
    await observe(db,family,true,prior);
    await endRegisteredShortWorkOnly(db,solverId,prior);
  }

  await upgradePopulatedRhoGuards(db);

  // Two exhausted gaps at other angles must neither confer credit nor
  // block the untouched zero. Let the planner choose its actual replacements.
  const [work] = await db.execute(sql`SELECT work_id FROM progressive_cfd_units WHERE id=${unitIds[2]}::uuid`);
  const workId = String(work.work_id);
  const gaps = await db.execute(sql`UPDATE progressive_cfd_units SET state='gap',attempts=2,active_seconds=2
    WHERE work_id=${workId}::uuid AND state='pending' AND attempts=0 RETURNING aoa_deg`);
  expect(gaps.map(g=>Number(g.aoa_deg)).sort((a,b)=>a-b)).toEqual([-2,6]);
  await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,outcome,active_seconds,finished_at)
    SELECT gen_random_uuid(),id,'earlier',clock_timestamp(),'failed',1,clock_timestamp()
    FROM progressive_cfd_units CROSS JOIN generate_series(1,2) WHERE work_id=${workId}::uuid`);
  // The automatic planner never supplies a paused campaign. Use the existing
  // separately hash-pinned one-page operator to nominate the unused angles.
  const refresh = async (tx:DB)=>{
    const exact = {campaignId,epochId,generationId:scope.generationId,planRevisionId:scope.planRevisionId,
      scopeSignature:scope.scopeSignature,workIds:[workId],expiresAt:new Date(Date.now()+300_000).toISOString()};
    const preview = await previewPausedFastPassRefresh(tx,exact);
    return applyPausedFastPassRefresh(tx,exact,preview.reviewSha256);
  };
  const page = await refresh(db);
  expect(page.review.targets).toMatchObject([{workId,quota:2,credited:0,nominations:[{alpha:0},{alpha:8}]}]);
  const nominees = await db.execute(sql`SELECT unit.id,unit.aoa_deg,unit.ordinal FROM progressive_cfd_units unit
    JOIN progressive_fast_pass_targets page USING(work_id)
    WHERE unit.work_id=${workId}::uuid AND page.credited=0 AND NOT page.dirty AND unit.id=ANY(page.ready_ids)
    ORDER BY ordinal`);
  expect(nominees).toMatchObject([{aoa_deg:0,ordinal:2},{aoa_deg:8,ordinal:3}]);
  const id = String(nominees[0].id);
  const input = {...scope,policy:REGISTERED_FINITE_D,pilotWindowId:prior,unitIds:[id],applicationSha256:"d".repeat(64)} as const;
  const args = ["preview","--campaign-id",campaignId,"--solver-id",solverId,"--generation-id",scope.generationId,
    "--plan-revision-id",scope.planRevisionId,"--epoch-id",epochId,"--expires-at",scope.expiresAt,
    "--scope-signature",scope.scopeSignature,"--pilot-window-id",prior,"--unit-id",id];
  const digest = ["--application-sha256",input.applicationSha256];
  expect(()=>parseFastRhoCohortCli([...args,...digest])).toThrow();
  expect(()=>parseFastRhoCohortCli([...args,"--policy",REGISTERED_FINITE_D])).toThrow();
  expect(parseFastRhoCohortCli([...args,"--policy",REGISTERED_FINITE_D,...digest])).toEqual({action:"preview",scope:input});
  for (const applicationSha256 of ["","d".repeat(63),"D".repeat(64)])
    expect(()=>previewFastRhoCohort(db,{...input,applicationSha256})).toThrow("application digest");
  await expect(previewFastRhoCohort(db,input)).rejects.toThrow("gateway");
  await observe(db,"finite",true,"ordinary",false);
  await expect(previewFastRhoCohort(db,{...input,unitIds:[String(nominees[1].id)]})).rejects.toThrow("fresh exact");
  await expect(previewFastRhoCohort(db,{...input,pilotWindowId:scope.pilotWindowId})).rejects.toThrow("ended V5");
  await rollback(db,"paid zero despite stale counters",async tx=>{
    await tx.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,outcome,active_seconds,finished_at)
      VALUES(gen_random_uuid(),${id}::uuid,'earlier',clock_timestamp(),'failed',1,clock_timestamp())`);
    await refresh(tx);
    await expect(previewFastRhoCohort(tx,input)).rejects.toThrow("fresh exact");
  });
  const {review,reviewSha256} = await previewFastRhoCohort(db,input);
  expect(review.units).toMatchObject([{unitId:id,alpha:0,fastFiniteDVersion:1,speedMps:166,credited:0,quota:2,remainingSeconds:900}]);
  expect(review.units[0]).not.toHaveProperty("fastRhoTailVersion");
  expect(reviewSha256).toBe(analysisContentHash(review.header));
  const hashes = review.units.map(unit=>analysisContentHash(unit));
  const insert = (overrides:Partial<typeof review.header>)=>db.transaction(tx=>{
    const h = {...review.header,...overrides};
    return tx.execute(sql`INSERT INTO progressive_fast_rho_cohorts
      (review_sha256,plan_revision_id,generation_id,solver_id,pilot_window_id,predecessor_review_sha256,header,member_hashes,expires_at)
      VALUES (${analysisContentHash(h)},${scope.planRevisionId}::uuid,${scope.generationId}::uuid,${solverId}::uuid,
        ${h.pilotWindowId}::uuid,${h.pilotReviewSha256},${JSON.stringify(h)}::jsonb,${sql.param(hashes)}::text[],${scope.expiresAt}::timestamptz)`);
  });
  const invalid = {code:"23514",constraint_name:"progressive_fast_rho_cohorts_identity"};
  await expect(insert({applicationSha256:"invalid"})).rejects.toMatchObject(invalid);
  await expect(insert({membersSha256:"0".repeat(64)})).rejects.toMatchObject(invalid);
  await expect(insert({pilotWindowId:scope.pilotWindowId})).rejects.toThrow("ended V5");
  await expect(activateFastRhoCohort(db,input,"0".repeat(64))).rejects.toThrow("review changed");
  await expect(activateFastRhoCohort(db,{...input,applicationSha256:"a".repeat(64)},reviewSha256))
    .rejects.toThrow("review changed");
  await activateFastRhoCohort(db,input,reviewSha256);
  await observe(db,"finite",true);
  const reviews = {cohortReviewSha256:reviewSha256};
  const preview = (tx:DB)=>previewRegisteredShortWorkOnly(tx,solverId,until,REGISTERED_FINITE_D,reviews);
  await expect(previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_RHO_COMPACT,reviews)).rejects.toThrow();
  await rollback(db,"V5 archive withdrawn before opening D",async tx=>{
    const removed = await tx.execute(sql`UPDATE solver_evidence_archives SET state='superseded',"supersededAt"=clock_timestamp()
      WHERE result_attempt_id IN (SELECT e.result_attempt_id FROM progressive_cfd_evidence e
        JOIN progressive_fast_rho_cohort_members m USING(attempt_token) WHERE m.window_id=${prior}::uuid)
      RETURNING id`);
    expect(removed).toHaveLength(1);
    await expect(preview(tx)).rejects.toThrow("terminal retained");
  });
  await rollback(db,"worker build drift",async tx=>{
    await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=jsonb_set(metadata,
      '{progressiveExecution,fastFiniteDEngineBuild}','"different"') WHERE id=${solverId}::uuid`);
    await expect(preview(tx)).rejects.toThrow();
  });
  const plan = await preview(db);
  expect(plan.plan).toMatchObject({version:6,engineBuild:"isolated-reported-evidence",memberCount:1,
    maxCases:1,maxActiveSeconds:900,cpuCapacity:96,cpuBudget:96});
  const window = await enableRegisteredShortWorkOnly(db,solverId,until,plan.planSha256,REGISTERED_FINITE_D,reviews);
  const windowId = String(window!.id);
  await observe(db,"finite",false,windowId);
  expect(await claimProgressiveCfdBatch(db,{owner:`remote-progressive-${solverId}`,remoteSolverId:solverId,
    maximumUnits:96,leaseSeconds:120,requireSweeperEnabled:true,solverBudgetVersion:2,fastRhoTailV2Version:2})).toEqual([]);
  const ready = await prepareProgressiveRemoteDispatch(db,solverId);
  if (ready.kind!=="prepared") throw Error(ready.reason);
  const {envelope} = ready;
  expect(envelope).toMatchObject({fastFiniteD:{engineBuild:"isolated-reported-evidence",applicationSha256:input.applicationSha256},
    request:{speeds:[166],aoa:{angles:[0]},solver:{fast_finite_d_version:1,n_iterations:2300,
      compressible_startup:"uniform_freestream",compressible_transonic:false},
      resources:{case_concurrency:1,cpu_budget:1,solver_processes:1,case_solver_budget_seconds:900}},
    scope:{stage:2,units:[{alpha:0,unitId:id,activeBudgetSeconds:900}]}});
  expect(envelope.request.solver).not.toHaveProperty("fast_rho_tail_version");
  expect(envelope.fastRhoRollout).toBeUndefined();
  const start = await startThroughApi(db,envelope,windowId);
  await pilotFixture.verifyPilotResume(db,envelope,token,windowId,start);
  for (const outcome of ["changed-startup","changed-final","pressure-stop"] as const)
    await rollback(db,outcome,async tx=>{
      await exerciseFastPilotReport(tx,envelope,archive,outcome);
      expect(await prepareProgressiveRemoteDispatch(tx,solverId)).toMatchObject({kind:"waiting"});
    });
  await exerciseFastPilotReport(db,envelope,archive,"accepted");
  expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
  await disableFastRhoCohort(db,input,reviewSha256);
  await observe(db,"finite",true,windowId);
  await endRegisteredShortWorkOnly(db,solverId,windowId);
  await observe(db,"finite",true,"ordinary",false);
  expect(await db.execute(sql`SELECT status FROM sim_campaigns WHERE id=${campaignId}::uuid`)).toEqual([{status:"paused"}]);
}

async function verifyCompactCohort(db:DB,scope:FastRhoCohortScope,archive:Report[2],
  sample:(tx:DB,disabled:boolean,fence?:string,demand?:boolean,staging?:Envelope,compact?:boolean)=>Promise<void>) {
  const {solverId,unitIds} = scope;
  const until = new Date(Date.now()+600_000);
  const observe = (tx:DB,disabled:boolean,fence:string,demand=true)=>sample(tx,disabled,fence,demand,undefined,true);
  // One 166 m/s V4 start. The remainder includes both 166 and 90 m/s
  // nominations. Keep all original selections and archived generations.
  const tail = {...scope,unitIds:[unitIds[0]]};
  const v4 = await previewFastRhoCohort(db,tail);
  expect(v4.review.units[0].speedMps).toBe(166);
  expect(v4.review.units[0]).not.toHaveProperty("fastRhoTailVersion");
  await activateFastRhoCohort(db,tail,v4.reviewSha256);
  await sample(db,true);
  const v4Reviews = {cohortReviewSha256:v4.reviewSha256};
  await expect(previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_RHO_COMPACT,v4Reviews)).rejects.toThrow();
  const old = await previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_RHO_COHORT,v4Reviews);
  const prior = await enableRegisteredShortWorkOnly(db,solverId,until,old.planSha256,REGISTERED_RHO_COHORT,v4Reviews);
  const pilotWindowId = String(prior!.id);
  await sample(db,false,pilotWindowId);
  const first = await prepareProgressiveRemoteDispatch(db,solverId);
  if (first.kind!=="prepared") throw Error(`V4 precursor failed: ${first.reason}`);
  await startThroughApi(db,first.envelope,pilotWindowId);
  await exerciseFastPilotReport(db,first.envelope,archive,"accepted-history");
  await disableFastRhoCohort(db,tail,v4.reviewSha256);
  await sample(db,true,pilotWindowId);
  await endRegisteredShortWorkOnly(db,solverId,pilotWindowId);
  await refreshFastPassTargets(db,scope.epochId);

  const compact:FastRhoCohortScope = {...scope,pilotWindowId,policy:REGISTERED_RHO_COMPACT,unitIds:unitIds.slice(-2)};
  const args = ["preview","--campaign-id",scope.campaignId,"--solver-id",solverId,"--generation-id",scope.generationId,
    "--plan-revision-id",scope.planRevisionId,"--epoch-id",scope.epochId,"--expires-at",scope.expiresAt,
    "--scope-signature",scope.scopeSignature,"--pilot-window-id",pilotWindowId,"--policy",REGISTERED_RHO_COMPACT,
    ...compact.unitIds.flatMap(id=>["--unit-id",id])];
  expect(parseFastRhoCohortCli(args)).toEqual({action:"preview",scope:compact});
  expect(()=>parseFastRhoCohortCli([...args,"--policy",REGISTERED_RHO_COMPACT])).toThrow();
  // A v1-only worker, v3 window, prior spend, wrong speed and missing archive
  // cannot substitute for compact authority.
  await expect(previewFastRhoCohort(db,compact)).rejects.toThrow("gateway");
  await observe(db,true,"ordinary",false);
  await expect(previewFastRhoCohort(db,{...compact,pilotWindowId:scope.pilotWindowId})).rejects.toThrow("ended v4");
  await expect(previewFastRhoCohort(db,{...compact,unitIds:tail.unitIds})).rejects.toThrow("fresh exact");
  await expect(previewFastRhoCohort(db,{...compact,unitIds:[unitIds[1]]})).rejects.toThrow("90 m/s");
  await rollback(db,"the exact V4 archive is necessary",async tx=>{
    await tx.execute(sql`UPDATE solver_evidence_archives SET state='superseded',"supersededAt"=clock_timestamp()
      WHERE result_attempt_id IN (SELECT result_attempt_id FROM progressive_cfd_evidence
        WHERE attempt_token=${first.envelope.scope.units[0].token}::uuid)`);
    await expect(previewFastRhoCohort(tx,compact)).rejects.toThrow("terminal retained");
  });

  const {review,reviewSha256} = await previewFastRhoCohort(db,compact);
  expect(review.header).toMatchObject({policy:REGISTERED_RHO_COMPACT,recipe:"openfoam-fast-rho-tail-v2",
    pilotWindowId,pilotReviewSha256:v4.reviewSha256,memberCount:2});
  expect(analysisContentHash(review.header)).toBe(reviewSha256);
  expect(review.header.membersSha256).toBe(analysisContentHash(review.units.map(u=>analysisContentHash(u))));
  expect(review.units.map(u=>u.unitId)).toEqual(compact.unitIds);
  for (const receipt of review.units) expect(receipt).toMatchObject({speedMps:90,targetYPlus:40,fastRhoTailVersion:2,
    actualMesher:"blockmesh-cgrid-finite-compact-v1",meshCacheVersion:"finite-edge-compact-v1",remainingSeconds:900});
  await expect(activateFastRhoCohort(db,compact,v4.reviewSha256)).rejects.toThrow("review changed");
  await expect(activateFastRhoCohort(db,{...compact,unitIds:[...compact.unitIds].reverse()},reviewSha256))
    .rejects.toThrow("review changed");
  expect(await activateFastRhoCohort(db,compact,reviewSha256)).toMatchObject({activated:true,enabled:true});
  expect(await activateFastRhoCohort(db,compact,reviewSha256)).toMatchObject({activated:false,enabled:true});
  await expect(activateFastRhoCohort(db,{...compact,unitIds:[unitIds[90]]},reviewSha256)).rejects.toThrow("different cohort");
  expect(await activateFastRhoCohort(db,tail,v4.reviewSha256)).toMatchObject({activated:false,enabled:false});
  expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});

  await observe(db,true,"ordinary");
  const reviews = {cohortReviewSha256:reviewSha256};
  const preview = (tx:DB)=>previewRegisteredShortWorkOnly(tx,solverId,until,REGISTERED_RHO_COMPACT,reviews);
  await expect(previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_RHO_COHORT,reviews)).rejects.toThrow();
  await expect(previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_RHO_COMPACT,
    {...reviews,rhoReviewSha256:v4.reviewSha256})).rejects.toThrow();
  await rollback(db,"V5 rechecks nominations on opening",async tx=>{
    await tx.execute(sql`UPDATE progressive_fast_pass_targets SET dirty=true,ready_ids='{}'
      WHERE work_id=${review.units[1].workId}::uuid`);
    await expect(preview(tx)).rejects.toThrow("fresh exact");
  });
  const plan = await preview(db);
  expect(plan.plan).toMatchObject({version:5,policy:REGISTERED_RHO_COMPACT,...reviews,
    maxCases:1,maxActiveSeconds:900,rhoUnitIds:[],wakeUnitIds:[],memberCount:2});
  const enable = (digest:string)=>enableRegisteredShortWorkOnly(db,solverId,until,digest,REGISTERED_RHO_COMPACT,reviews);
  await expect(enable(old.planSha256)).rejects.toThrow("mismatch");
  const opened = (await enable(plan.planSha256))!;
  const windowId = String(opened.id);
  expect(windowId).not.toBe(pilotWindowId);
  await observe(db,false,windowId);
  expect(await verifyRegisteredFastPilot(db,solverId,windowId,plan.planSha256)).toMatchObject({pilot_hold:true});
  const claim = (version?:number)=>claimProgressiveCfdBatch(db,{owner:`remote-progressive-${solverId}`,leaseSeconds:120,
    requireSweeperEnabled:true,remoteSolverId:solverId,maximumUnits:8,solverBudgetVersion:2,fastRhoTailVersion:1,
    fastRhoTailV2Version:version});
  expect(await claim()).toEqual([]);
  expect(await claim(1)).toEqual([]);
  await rollback(db,"expired V5 remains fenced with V2-only drain demand",async tx=>{
    const past = new Date(new Date(opened.opened_at as string | Date).getTime()+1).toISOString();
    const expired = {...plan.plan,expiresAt:past};
    await tx.execute(sql`UPDATE registered_short_work_only_windows SET expires_at=${past}::timestamptz,
      plan=${JSON.stringify(expired)}::jsonb,plan_sha256=${analysisContentHash(expired)} WHERE id=${windowId}::uuid`);
    await observe(tx,false,windowId);
    expect(await registeredShortWorkOnlyStatus(tx,solverId)).toMatchObject({id:windowId,current:false,pilot_hold:true});
    expect(await prepareProgressiveRemoteDispatch(tx,solverId)).toMatchObject({kind:"waiting"});
  });
  const end = ()=>endRegisteredShortWorkOnly(db,solverId,windowId);
  await expect(end()).rejects.toThrow("Disable");

  // Keep the mixed V5 journey below. Independently validate a completely
  // successful V5, including both actual signed reports and retained archives.
  await rollback(db,"ordinary rollout only after successful V5 closeout",async tx=>{
    for (const id of compact.unitIds) {
      await observe(tx,false,windowId);
      const next = await prepareProgressiveRemoteDispatch(tx,solverId);
      if (next.kind!=="prepared") throw Error(next.reason);
      expect(next.envelope.scope.units[0].unitId).toBe(id);
      expect(next.envelope.fastRhoRollout).toBeUndefined();
      const startBody = await startThroughApi(tx,next.envelope,windowId);
      if (id===compact.unitIds[0]) await pilotFixture.verifyPilotResume(tx,next.envelope,credential(solverId),windowId,startBody);
      await exerciseFastPilotReport(tx,next.envelope,archive,"accepted");
    }
    await disableFastRhoCohort(tx,compact,reviewSha256);
    await observe(tx,true,windowId);
    await verifyOrdinaryCompact(tx,compact,windowId,archive,observe);
  });

  for (const [i,member] of review.units.entries()) {
    await observe(db,false,windowId);
    const next = await prepareProgressiveRemoteDispatch(db,solverId);
    if (next.kind!=="prepared") throw Error(`V5 admission failed: ${next.reason}`);
    const {envelope} = next;
    expect(envelope.scope.units).toEqual([expect.objectContaining({unitId:member.unitId,activeBudgetSeconds:900})]);
    expect(envelope.scope.recipeId).toBe(member.recipeId);
    expect(envelope.request).toMatchObject({speeds:[90],mesh:{mesher:"blockmesh-cgrid",target_y_plus:40},
      solver:{fast_rho_tail_version:2,flow_solver_family:"rhoSimpleFoam",n_iterations:2300,force_transient:false,
        transient_fallback:false},resources:{case_solver_budget_seconds:900,case_concurrency:1}});
    expect(envelope.request.solver).not.toHaveProperty("fast_gas_selector_version");
    expect(await authorizeProgressiveRemoteStart(db,{solverId,executionId:envelope.scope.executionId,
      contentSignature:envelope.contentSignature,pilotWindowId})).toMatchObject({kind:"wait"});
    if (i===0) await rollback(db,"withdrawal blocks compact before native start",async tx=>{
      await disableFastRhoCohort(tx,compact,reviewSha256);
      expect(await authorizeProgressiveRemoteStart(tx,{solverId,executionId:envelope.scope.executionId,
        contentSignature:envelope.contentSignature,pilotWindowId:windowId})).toMatchObject({kind:"wait"});
    });
    await startThroughApi(db,envelope,windowId);
    if (i===0) {
      await exerciseFastPilotReport(db,envelope,archive,"pressure-stop");
    } else {
      // Only the signed report and guard agree on the substituted hash.
      // Keep the original authorized attempt for each custody/replay refusal
      // and the subsequent delivery of its exact archived bytes.
      for (const change of ["changed-mesh","changed-final"] as const) {
        await rollback(db,change,tx=>exerciseFastPilotReport(tx,envelope,archive,change));
      }
      await exerciseFastPilotReport(db,envelope,archive,"accepted");
    }
    // A pressure refusal must leave a terminal gap with no retry or URANS plan.
    expect(await db.execute(sql`SELECT u.state,u.attempts,a.outcome,
        a.finished_at IS NOT NULL AS finished,a.token=m.attempt_token AS exact_spend,
        recipe.recipe#>>'{selection,solver}' AS family,recipe.recipe->>'recipe_id' AS recipe,
        EXISTS (SELECT FROM progressive_cfd_recovery_plans p WHERE p.unit_id=u.id) AS recovery,
        EXISTS (SELECT FROM progressive_cfd_budget_extensions b WHERE b.unit_id=u.id) AS extension
      FROM progressive_cfd_units u JOIN progressive_cfd_attempts a ON a.unit_id=u.id
      JOIN progressive_fast_rho_cohort_members m ON m.unit_id=u.id AND m.window_id=${windowId}::uuid
      JOIN progressive_cfd_execution_recipes recipe ON recipe.id=a.execution_recipe_id
      WHERE u.id=${member.unitId}::uuid`)).toEqual([{
      state:i===0 ? "gap" : "complete",attempts:1,outcome:i===0 ? "failed" : "complete",
      exact_spend:true,finished:true,family:"rhoSimpleFoam",recipe:"openfoam-fast-rho-tail-v2",recovery:false,extension:false,
    }]);
  }
  await observe(db,false,windowId);
  expect(await claim(2)).toEqual([]);
  expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
  expect(await db.execute(sql`SELECT count(*)::int AS attempts FROM progressive_cfd_attempts
    WHERE unit_id=ANY(${sql.param(compact.unitIds)}::uuid[])`)).toEqual([{attempts:2}]);
  expect(await disableFastRhoCohort(db,compact,reviewSha256)).toMatchObject({disabled:true,enabled:false});
  await expect(end()).rejects.toThrow("Disable");
  await observe(db,true,windowId);
  expect(await end()).toMatchObject({id:windowId});
  expect(await enable(plan.planSha256)).toMatchObject({id:windowId,current:false,pilot_hold:false});
  expect(await activateFastRhoCohort(db,compact,reviewSha256)).toMatchObject({activated:false,enabled:false});
  expect(await db.execute(sql`SELECT header FROM progressive_fast_rho_cohorts
    WHERE review_sha256=${v4.reviewSha256}`)).toEqual([{header:v4.review.header}]);
  await observe(db,true,"ordinary",false);
  expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
  await expect(previewFastRhoRollout(db,rolloutScope(scope,windowId))).rejects.toThrow("Every V5 member");
}

function rolloutScope(scope:FastRhoCohortScope,pilotWindowId:string) {
  const {campaignId,generationId,planRevisionId,epochId,scopeSignature,solverId,expiresAt} = scope;
  return {campaignId,generationId,planRevisionId,epochId,scopeSignature,solverId,expiresAt,pilotWindowId,
    engineBuild:"isolated-reported-evidence",applicationSha256:"d".repeat(64),maxInFlight:1,maxSuccesses:2,maxAttempts:3};
}

async function verifyOrdinaryCompact(db:DB,scope:FastRhoCohortScope,windowId:string,archive:Report[2],
  observe:(tx:DB,disabled:boolean,fence:string,demand?:boolean)=>Promise<void>) {
  const s = rolloutScope(scope,windowId);
  const {solverId,campaignId} = s;
  const input = ["--campaign-id",campaignId,"--epoch-id",s.epochId,"--generation-id",s.generationId,
    "--plan-revision-id",s.planRevisionId,"--solver-id",solverId,"--scope-signature",s.scopeSignature,
    "--expires-at",s.expiresAt,"--pilot-window-id",windowId,"--engine-build",s.engineBuild,
    "--application-sha256",s.applicationSha256,"--max-in-flight","1","--max-attempts","3","--max-successes","2"];
  expect(parseFastRhoRolloutCli(["preview",...input])).toEqual({action:"preview",scope:s});
  for (const extra of [["--max-in-flight","2"],["--unit-id",scope.unitIds[0]],["--review-sha256","a".repeat(64)]])
    expect(()=>parseFastRhoRolloutCli(["preview",...input,...extra])).toThrow();
  expect(()=>parseFastRhoRolloutCli(["activate",...input])).toThrow();
  await expect(previewFastRhoRollout(db,s)).rejects.toThrow("closed V5");
  await endRegisteredShortWorkOnly(db,solverId,windowId);
  await observe(db,true,"ordinary",false);
  expect(await db.execute(sql`SELECT build_version,metadata#>>'{progressiveExecution,fastRhoRolloutEngineBuild}' AS engine
    FROM registered_remote_solvers WHERE id=${solverId}::uuid`)).toEqual([
    {build_version:"isolated-compact-controller",engine:s.engineBuild}]);
  await rollback(db,"controller build is required",async tx=>{
    await tx.execute(sql`UPDATE registered_remote_solvers SET build_version=NULL WHERE id=${solverId}::uuid`);
    await expect(previewFastRhoRollout(tx,s)).rejects.toThrow("gateway");
  });
  await expect(previewFastRhoRollout(db,{...s,applicationSha256:"0".repeat(64)})).rejects.toThrow("Every V5 member");
  await expect(previewFastRhoRollout(db,{...s,engineBuild:"different-build"})).rejects.toThrow("gateway");
  await expect(previewFastRhoRollout(db,{...s,expiresAt:new Date(0).toISOString()})).rejects.toThrow("expiry");
  await expect(previewFastRhoRollout(db,{...s,scopeSignature:"0".repeat(64)})).rejects.toThrow("current paused scope");
  expect(()=>previewFastRhoRollout(db,{...s,maxAttempts:97})).toThrow("limits");
  const {reviewSha256:digest,header} = await previewFastRhoRollout(db,s);
  expect(header).toMatchObject({verifiedMembers:2,maxFailures:1,policy:"ordinary-fast-rho-compact-v1"});
  const ordinary = async (tx:DB) => {
    const result = await prepareProgressiveRemoteDispatch(tx,solverId);
    if (result.kind!=="prepared") throw Error(`ordinary dispatch failed: ${result.reason}`);
    return result.envelope;
  };
  // Keep only clean 90 m/s pages. Compare to the unmodified scheduler's
  // locked head in a savepoint. No test creates a grant or credited page.
  await refreshFastPassTargets(db,s.epochId);
  await db.execute(sql`UPDATE progressive_fast_pass_targets p SET dirty=true,ready_ids='{}'
    FROM polar_analysis_targets t WHERE t.id=p.target_id AND p.generation_id=${s.generationId}::uuid
      AND t.physical#>>'{flow,speedMps}'<>'90'`);
  let head:string|undefined;
  await rollback(db,"no ordinary approval",async tx=>{
    await resumeCampaign(tx,campaignId);
    const base=await ordinary(tx);
    expect(base.fastRhoRollout).toBeUndefined();
    expect(base.request.solver?.fast_rho_tail_version).toBeUndefined();
    head=base.scope.units[0].unitId;
  });
  await expect(activateFastRhoRollout(db,{...s,maxAttempts:4},digest)).rejects.toThrow("changed");
  await rollback(db,"stale prior archive",async tx=>{
    await tx.execute(sql`UPDATE solver_evidence_archives SET state='superseded',"supersededAt"=clock_timestamp()
      WHERE result_attempt_id IN (SELECT e.result_attempt_id FROM progressive_cfd_evidence e
        JOIN progressive_fast_rho_cohort_members m ON m.attempt_token=e.attempt_token WHERE m.window_id=${windowId}::uuid)`);
    await expect(activateFastRhoRollout(tx,s,digest)).rejects.toThrow("Every V5 member");
  });
  expect(await activateFastRhoRollout(db,s,digest)).toMatchObject({activated:true});
  expect(await activateFastRhoRollout(db,s,digest)).toMatchObject({activated:false});
  const usage = (tx:DB)=>inspectFastRhoRollout(tx,s,digest);
  await observe(db,true,"ordinary");
  expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
  await resumeCampaign(db,campaignId);
  await observe(db,false,"ordinary");
  for (const field of ["fastRhoRolloutVersion","fastRhoTailV2Version","fastGasProjectionVersion"]) {
    await rollback(db,field,async tx=>{
      await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=metadata #- ARRAY['progressiveExecution',${field}::text]
        WHERE id=${solverId}::uuid`);
      expect((await ordinary(tx)).fastRhoRollout).toBeUndefined();
      expect((await usage(tx)).members).toEqual([]);
    });
  }
  const first=await ordinary(db);
  expect(first.fastRhoRollout).toMatchObject({version:1,reviewSha256:digest,engineBuild:s.engineBuild});
  await expect(db.transaction(async tx=>tx.execute(sql`DELETE FROM progressive_fast_rho_rollout_members
    WHERE attempt_token=${first.scope.units[0].token}::uuid`))).rejects.toThrow();
  expect(first.scope.units).toEqual([expect.objectContaining({unitId:head,activeBudgetSeconds:900})]);
  expect(first.request).toMatchObject({speeds:[90],mesh:{target_y_plus:40},solver:{fast_rho_tail_version:2,
    flow_solver_family:"rhoSimpleFoam",n_iterations:2300,force_transient:false,transient_fallback:false}});
  const start = {solverId,executionId:first.scope.executionId,contentSignature:first.contentSignature};
  expect(()=>verifyProgressiveRemoteExecution({...first,fastRhoRollout:{...first.fastRhoRollout,engineBuild:"other"}},
    {...start,promiseId:first.promiseId})).toThrow("immutable");
  expect(await authorizeProgressiveRemoteStart(db,{...start,pilotWindowId:windowId})).toMatchObject({kind:"wait"});
  await rollback(db,"withdrawn before start",async tx=>{
    await disableFastRhoRollout(tx,s,digest);
    expect(await authorizeProgressiveRemoteStart(tx,start)).toMatchObject({kind:"wait"});
    expect(await activateFastRhoRollout(tx,s,digest)).toMatchObject({activated:false});
  });
  await rollback(db,"worker changed before start",async tx=>{
    await tx.execute(sql`UPDATE registered_remote_solvers SET build_version='changed' WHERE id=${solverId}::uuid`);
    expect(await authorizeProgressiveRemoteStart(tx,start)).toMatchObject({kind:"wait"});
  });
  await rollback(db,"obsolete registration",async tx=>{
    await tx.execute(sql`UPDATE registered_remote_solvers SET credential_version=credential_version+1
      WHERE id=${solverId}::uuid`);
    expect(await authorizeProgressiveRemoteStart(tx,start)).toMatchObject({kind:"wait"});
  });
  await rollback(db,"stale worker observation",async tx=>{
    await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=jsonb_set(metadata,
      '{progressiveExecutionObservedAt}',to_jsonb(clock_timestamp()-interval '61 seconds'))
      WHERE id=${solverId}::uuid`);
    expect(await authorizeProgressiveRemoteStart(tx,start)).toMatchObject({kind:"wait"});
  });
  // An ordinary no-start can retry. A spent rollout cannot, even if its
  // request marker disappears or points to the older tail family.
  for (const marker of ["missing","v1","v2"] as const) {
    await rollback(db,`no-start ends admission (${marker})`,async tx=>{
      const {executionId,units:[unit]} = first.scope;
      const payload = marker==="missing" ? sql`request_payload #- '{engineRequest,solver,fast_rho_tail_version}'`
        : marker==="v1" ? sql`jsonb_set(request_payload,'{engineRequest,solver,fast_rho_tail_version}','1')`
        : sql`request_payload`;
      await tx.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_job_id=id::text,engine_state='cancelled',
        "ingestedAt"=clock_timestamp(),"finishedAt"=clock_timestamp(),request_payload=${payload}
        WHERE id=${executionId}::uuid`);
      await acknowledgeProgressiveCfdExecutionStop(tx,{simJobId:executionId,proof:{
        version:1,job_id:executionId,execution_stopped:true,producer_stopped:true,namespace_verified:true,
        remaining:[],observed_at:new Date().toISOString(),error:null,fence:"cancel_marker",
        ownership_basis:"never_started_cancellation_fence",
      }});
      expect(await settleProgressiveCfdExecution(tx,executionId))
        .toEqual({complete:0,retry:0,gaps:1,cancelled:0,waiting:0});
      expect(await tx.execute(sql`SELECT state,attempts,lease_token FROM progressive_cfd_units
        WHERE id=${unit.unitId}::uuid`)).toEqual([{state:"gap",attempts:1,lease_token:null}]);
      expect(await usage(tx)).toMatchObject({withdrawn:"cancelled",
        members:[{attempt_token:unit.token,outcome:"cancelled"}]});
    });
  }
  await rollback(db,"in-flight cap",async tx=>{
    expect((await ordinary(tx)).fastRhoRollout).toBeUndefined();
    expect((await usage(tx)).members).toHaveLength(1);
  });
  const startBody = await startThroughApi(db,first);
  await pilotFixture.verifyOrdinaryCompactResume(db,first,credential(solverId),startBody);
  await rollback(db,"failed attempt closes all future admissions",async tx=>{
    await exerciseFastPilotReport(tx,first,archive,"pressure-stop");
    expect((await usage(tx)).withdrawn).toBe("failed");
    expect((await ordinary(tx)).fastRhoRollout).toBeUndefined();
  });
  await exerciseFastPilotReport(db,first,archive,"accepted");
  await observe(db,false,"ordinary");
  const second=await ordinary(db);
  expect(second.fastRhoRollout?.reviewSha256).toBe(digest);
  expect(second.scope.units[0].unitId).not.toBe(head);
  await observe(db,false,"ordinary");
  await startThroughApi(db,second);
  await rollback(db,"success cap removes probe demand",async tx=>{
    await exerciseFastPilotReport(tx,second,archive,"accepted");
    await observe(tx,false,"ordinary",false);
    expect((await ordinary(tx)).fastRhoRollout).toBeUndefined();
  });
  await disableFastRhoRollout(db,s,digest);
  expect(await authorizeProgressiveRemoteStart(db,{solverId,executionId:second.scope.executionId,
    contentSignature:second.contentSignature})).toMatchObject({kind:"wait"});
  await exerciseFastPilotReport(db,second,archive,"accepted");
  const result = await usage(db);
  expect(result.withdrawn).toBe("operator");
  expect(result.members.map(m=>[m.outcome,m.attempt_token,m.content_signature])).toEqual(
    [first,second].map(e=>["complete",e.scope.units[0].token,e.contentSignature]));
  expect(result.members.every(m=>m.proof_signature && m.finished_at)).toBe(true);
}
