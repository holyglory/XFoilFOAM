import { createHash, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import { withProgressiveSyncApi } from "../../../apps/api/test/progressive-polar-import-fixture";
import { parseFastWakePolicyCli } from "../../../apps/sweeper/src/fast-wake-policy-cli";
import { prepareProgressiveRemoteDispatch } from "../../../apps/sweeper/src/progressive-remote-admission";
import { pauseCampaign } from "../src/campaigns";
import type { DB } from "../src/client";
import { claimProgressiveCfdBatch } from "../src/progressive-cfd";
import { activateFastPassPolicy, previewFastPassPolicy } from "../src/progressive-fast-pass-policy";
import { applyPausedFastPassRefresh, previewPausedFastPassRefresh } from "../src/progressive-fast-pass-planner";
import { fastRansCreditSql } from "../src/progressive-fast-rans-credit";
import { activateFastWakePolicy, disableFastWakePolicy, previewFastWakePolicy,
  type FastWakePolicyScope } from "../src/progressive-fast-wake-policy";
import { verifyWakePredecessor } from "../src/progressive-fast-wake-predecessor";
import { FastWakeWorkerIdentityError } from "../src/progressive-fast-wake-identity";
import { authorizeProgressiveRemoteStart } from "../src/progressive-remote-start";
import { recoverTargetedDiagnosticRetries } from "../src/progressive-targeted-diagnostic-recovery";
import { REGISTERED_FAST_PILOT } from "../src/registered-fast-pilot";
import { enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly, previewRegisteredShortWorkOnly,
  verifyRegisteredFastPilot } from "../src/registered-short-work-only";
import { OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID } from "../src/solver-implementations";
import { pilotFixture } from "./progressive-targeted-diagnostic-recovery-fixture";

const {rollback,bindNext,pilotWorkerObservation,exerciseFastPilotReport,outerOperation} = pilotFixture;
type Report = Parameters<typeof exerciseFastPilotReport>;
type Envelope = Report[1];

export async function verifyPaidWakeSuccessor(root: DB,campaignId:string,archive:Report[2]) {
  const prior = process.env;
  let step = "stock sweeps";
  try {
    process.env={...prior,AIRFOILFOAM_DEPLOYMENT_ROLE:"hub",AIRFOILFOAM_BUILD_ID:"isolated-wake-controller"};
    await rollback(root,"two consecutive separately authorized paid wake windows",async db=>{
      // Bound PostgreSQL planning across the 48 stock and 24 cold
      // assignments in this rollback-only fixture. Keep every real join.
      await db.execute(sql`SET LOCAL jit=off; SET LOCAL join_collapse_limit=1; SET LOCAL from_collapse_limit=1`);
      const [generation] = await db.execute(sql`SELECT id,plan_revision_id,epoch_id,scope_signature FROM progressive_generations
        WHERE campaign_id=${campaignId}::uuid AND status='active'`);
      const campaign = {campaignId,planRevisionId:String(generation.plan_revision_id),epochId:String(generation.epoch_id)};
      const generationId=String(generation.id),scopeSignature=String(generation.scope_signature);
      const solverId = randomUUID();
      const token = `isolated-targeted-diagnostic-recovery-${solverId}`;
      const operation=outerOperation(db);
      await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
      await db.execute(sql`UPDATE solver_execution_pools SET enabled=true
        WHERE solver_implementation_id=${OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID}::uuid`);
      await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type='sweeps'`);
      await db.execute(sql`INSERT INTO registered_remote_solvers
        (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash,credential_version,last_heartbeat_at)
        VALUES (${solverId}::uuid,${randomUUID()}::uuid,'paid FAST successor',96,96,96,
          ${createHash("sha256").update(token).digest("hex")},1,clock_timestamp())`);
      const works=await db.execute<{id:string}>(sql`SELECT id FROM progressive_work
        WHERE generation_id=${generationId}::uuid AND stage=2 ORDER BY id`);
      expect(works).toHaveLength(24);
      const candidates:string[]=[];
      const siblings:string[]=[];
      for (const work of works) {
        const run=async()=>{
          const leases=await claimProgressiveCfdBatch(db,{owner:"targeted-diagnostic-acceptance",leaseSeconds:120,
            preferredWorkId:work.id,maximumUnits:2,solverBudgetVersion:2,localTimeStepVersion:1,remoteSolverId:solverId});
          expect(leases).toHaveLength(2);
          expect(leases.every(l=>l.workId===work.id && (l.alpha<0 || l.alpha>5))).toBe(true);
          const e=await bindNext(db,{solverId},leases);
          await pilotFixture.diagnosticParent(db,e,"hard_solver",{cold:true,failedJob:true});
          await pilotFixture.pending(db,e);
          return e;
        };
        const a=await run(),b=await run();
        expect(a.scope.recipeId).toBe(b.scope.recipeId);
        const simJobId=b.scope.executionId;
        const proposal=await recoverTargetedDiagnosticRetries(operation,{simJobId,mode:"dry-run"});
        expect(proposal.eligible).toBe(2);
        expect(await recoverTargetedDiagnosticRetries(operation,{simJobId,mode:"apply",expectedSignature:proposal.scopeSignature}))
          .toMatchObject({inserted:2});
        candidates.push(b.scope.units[0].unitId);
        siblings.push(b.scope.units[1].unitId);
      }
      const history=()=>db.execute(sql`SELECT to_jsonb(p) AS plan,to_jsonb(a) AS attempt
        FROM progressive_cfd_recovery_plans p JOIN progressive_cfd_attempts a ON a.unit_id=p.unit_id
        WHERE p.unit_id=ANY(${sql.param([...candidates,...siblings])}::uuid[]) AND a.outcome='failed' ORDER BY a.token`);
      const original=await history();
      expect(original).toHaveLength(96);
      const pass=await previewFastPassPolicy(db,campaign);
      await activateFastPassPolicy(db,campaign,pass.reviewSha256);
      await pauseCampaign(db,campaignId);
      const base={...campaign,solverId,generationId,expiresAt:new Date(Date.now()+3600_000).toISOString()};
      const v1={...base,history:"two-paid-hard-v1" as const,unitIds:candidates.slice(0,8)};
      const beat=async(tx:DB,disabled:boolean,fence:string)=>{
        const samples=await pilotWorkerObservation(tx,solverId,token,"wake");
        await withProgressiveSyncApi(tx,async app=>{
          const response=await app.inject({method:"POST",url:`/api/sync/v1/solvers/${solverId}/heartbeat`,
            headers:{"x-xfoilfoam-solver-token":token,"x-xfoilfoam-fast-pilot-fence":"3"},payload:samples[disabled ? 1 : 0]});
          expect(response.statusCode,response.body).toBe(200);
          expect(response.headers["x-xfoilfoam-fast-pilot-fence"]).toBe(fence);
        });
      };
      const open=async(scope:FastWakePolicyScope,digest:string)=>{
        for (let offset=0;offset<scope.unitIds.length;offset+=8) {
          const workIds=scope.unitIds.slice(offset,offset+8).map(id=>works[candidates.indexOf(id)].id);
          const page={...campaign,generationId,scopeSignature,workIds,expiresAt:new Date(Date.now()+300_000).toISOString()};
          const review=await previewPausedFastPassRefresh(db,page);
          expect(review.review.targets.every(t=>t.credited===0 && t.quota===2 && t.nominations.length===2 &&
            t.nominations.some(n=>n.unitId && scope.unitIds.includes(n.unitId)))).toBe(true);
          expect(await applyPausedFastPassRefresh(db,page,review.reviewSha256)).toMatchObject({applied:true});
        }
        await beat(db,true,"ordinary");
        const reviews={wakeReviewSha256:digest}, until=new Date(Date.now()+600_000);
        const pilot=await previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_FAST_PILOT,reviews);
        const opened=await enableRegisteredShortWorkOnly(db,solverId,until,pilot.planSha256,REGISTERED_FAST_PILOT,reviews);
        const windowId=String(opened!.id);
        expect(await verifyRegisteredFastPilot(db,solverId,windowId,pilot.planSha256)).toMatchObject({id:windowId});
        await beat(db,false,windowId);
        return windowId;
      };
      const start=(tx:DB,e:Envelope,windowId:string)=>authorizeProgressiveRemoteStart(tx,{
        solverId,executionId:e.scope.executionId,contentSignature:e.contentSignature,pilotWindowId:windowId});
      const dispatch=async(waiting:Set<string>)=>{
        const next=await prepareProgressiveRemoteDispatch(db,solverId);
        if (next.kind!=="prepared") throw Error("Paid cohort waiting: "+next.reason);
        const [u]=next.envelope.scope.units;
        expect(next.envelope.scope.units).toHaveLength(1);
        expect(waiting.delete(u.unitId)).toBe(true);
        expect(u.activeBudgetSeconds).toBe(886);
        expect(next.envelope.request.mesh?.mesher).toBe("blockmesh-cgrid-fast-wake-v1");
        return next.envelope;
      };
      const close=async(scope:FastWakePolicyScope,digest:string,windowId:string)=>{
        await disableFastWakePolicy(db,scope,digest);
        await beat(db,true,windowId);
        expect(await endRegisteredShortWorkOnly(db,solverId,windowId)).toMatchObject({id:windowId});
        await beat(db,true,"ordinary");
      };

      step="eight approved V1 grants";
      const first=await previewFastWakePolicy(operation,v1);
      await activateFastWakePolicy(operation,v1,first.reviewSha256);
      const predecessorWindowId=await open(v1,first.reviewSha256);
      const v2={...base,history:"two-paid-hard-v2" as const,scopeSignature,predecessorWindowId,unitIds:candidates.slice(8)};
      expect(v2.unitIds).toHaveLength(16);
      await expect(previewFastWakePolicy(operation,v2)).rejects.toThrow("ended");
      const previous=new Set(v1.unitIds);
      const successes:Envelope[]=[];
      while (previous.size) {
        step="predecessor job "+(successes.length+1);
        const e=await dispatch(previous);
        expect(await start(db,e,predecessorWindowId)).toMatchObject({kind:"authorized"});
        await exerciseFastPilotReport(db,e,archive,"accepted");
        successes.push(e);
      }
      step="predecessor closure";
      await close(v1,first.reviewSha256,predecessorWindowId);
      // Autovacuum can't observe this rollback-only transaction. Give the
      // planner current fixture statistics at each completed window.
      const refreshStats=()=>db.execute(sql`ANALYZE solver_evidence_archives,solver_evidence_artifact_members,
        solver_evidence_artifacts,solver_evidence_blobs,sync_brokered_evidence_uploads,result_attempts,
        progressive_cfd_attempts,progressive_cfd_evidence,progressive_remote_dispatches,
        progressive_cfd_units,progressive_work,sim_jobs,progressive_fast_wake_grants,progressive_fast_wake_claims`);
      await refreshStats();
      // Execute the operator's SELECT inside this rollback-only fixture.
      // Bind values through the driver instead of interpolating psql text.
      const screen=async (tx:DB,after_target="")=>{
        const values:Record<string,string>={generation:generationId,campaign:campaignId,epoch:campaign.epochId,
          plan:campaign.planRevisionId,signature:scopeSignature,solver:solverId,after_target};
        const source=readFileSync(new URL("../../../docs/paid-wake-candidates.sql",import.meta.url),"utf8");
        const query=source.slice(source.indexOf("WITH pinned"),source.indexOf(";\nROLLBACK"));
        const parts=query.split(/:'([a-z_]+)'/);
        expect(parts).toHaveLength(15);
        const [row]=await tx.execute(sql.join(parts.map((part,i)=>i%2 ? sql`${values[part]}` : sql.raw(part)),sql``));
        expect(row.scope_current).toBe(true);
        return row;
      };
      step="unspent metadata screen";
      const available=await screen(db);
      expect(Number(available.possible_polars)).toBe(16);
      expect(Number((await screen(db,String(available.next_target))).scanned)).toBe(0);
      const cli=["preview","--campaign-id",campaignId,"--generation-id",generationId,"--epoch-id",campaign.epochId,
        "--plan-revision-id",campaign.planRevisionId,"--solver-id",solverId,"--history",v2.history,
        "--scope-signature",scopeSignature,"--predecessor-window-id",predecessorWindowId,"--expires-at",base.expiresAt];
      const ids=(list:string[])=>list.flatMap(id=>["--unit-id",id]);
      expect(parseFastWakePolicyCli([...cli,...ids(v2.unitIds)]).scope).toEqual(v2);
      expect(parseFastWakePolicyCli([...cli,...ids(Array.from({length:16},()=>randomUUID()))]).scope.unitIds).toHaveLength(16);
      expect(()=>parseFastWakePolicyCli([...cli,...ids(Array.from({length:17},()=>randomUUID()))])).toThrow();
      expect(()=>parseFastWakePolicyCli([...cli,...ids(v2.unitIds),"--predecessor-window-id",randomUUID()])).toThrow();
      await expect(previewFastWakePolicy(operation,{...v1,unitIds:v2.unitIds})).rejects.toThrow("1–8 distinct units");
      await expect(previewFastWakePolicy(operation,{...v1,unitIds:v2.unitIds.slice(0,8)})).rejects.toThrow("missing failed parent");
      await expect(previewFastWakePolicy(operation,{...v2,unitIds:v1.unitIds})).rejects.toThrow("missing failed parent");
      await expect(previewFastWakePolicy(operation,{...v2,scopeSignature:"0".repeat(64)})).rejects.toThrow();
      await expect(previewFastWakePolicy(operation,{...v2,predecessorWindowId:randomUUID()})).rejects.toThrow();
      await rollback(db,"later membership never ignores sibling evidence",async tx=>{
        // An unrelated retained receipt on the other original angle must
        // close the entire sweep, even with two authentic selected failures.
        await pilotFixture.shadow(tx,"progressive_cfd_evidence");
        await tx.execute(sql`INSERT INTO pg_temp.progressive_cfd_evidence(attempt_token)
          SELECT token FROM progressive_cfd_attempts WHERE unit_id=${siblings[8]}::uuid ORDER BY started_at LIMIT 1`);
        expect(Number((await screen(tx)).possible_polars)).toBe(15);
        await expect(previewFastWakePolicy(outerOperation(tx),v2)).rejects.toThrow("unambiguous original diagnostic coverage");
      });
      step="successor review";
      await rollback(db,"the exact archive proof restores the caller's planner settings",async tx=>{
        await tx.execute(sql`SELECT set_config('jit','on',true),set_config('join_collapse_limit','4',true),
          set_config('from_collapse_limit','3',true)`);
        expect((await verifyWakePredecessor(tx,v2)).verifiedMembers).toBe(8);
        const [settings]=await tx.execute(sql`SELECT current_setting('jit') AS jit,
          current_setting('join_collapse_limit') AS joins,current_setting('from_collapse_limit') AS sources`);
        expect(settings).toEqual({jit:"on",joins:"4",sources:"3"});
      });
      const next=await previewFastWakePolicy(operation,v2);
      expect(next.review.predecessor).toMatchObject({reviewSha256:first.reviewSha256,verifiedMembers:8,maxInFlight:4});
      const revoke=async(tx:DB)=>tx.execute(sql`UPDATE solver_evidence_archives SET state='superseded',"supersededAt"=clock_timestamp()
        WHERE result_attempt_id IN (SELECT result_attempt_id FROM progressive_cfd_evidence
          WHERE attempt_token=${successes[0].scope.units[0].token}::uuid)`);
      await rollback(db,"no adoption of an assignment without its exact start",async tx=>{
        await tx.execute(sql`UPDATE sim_jobs SET request_payload=request_payload-'remoteStartAuthorization'
          WHERE id=${successes[0].scope.executionId}::uuid`);
        await expect(previewFastWakePolicy(outerOperation(tx),v2)).rejects.toThrow("currently credited");
      });
      await rollback(db,"lost physical fvSchemes membership after review blocks the successor",async tx=>{
        const lost=await tx.execute(sql`DELETE FROM solver_evidence_artifact_members member
          USING solver_evidence_archives ar,progressive_cfd_evidence ev
          WHERE ev.attempt_token=${successes[0].scope.units[0].token}::uuid
            AND ar.result_attempt_id=ev.result_attempt_id AND ar.state='current'
            AND member.archive_id=ar.id AND member.member_path='openfoam/system/fvSchemes'
          RETURNING member.artifact_id`);
        expect(lost).toHaveLength(1);
        await expect(activateFastWakePolicy(outerOperation(tx),v2,next.reviewSha256)).rejects.toThrow("currently credited");
      });
      await rollback(db,"archive superseded after preview",async tx=>{
        await revoke(tx);
        await expect(activateFastWakePolicy(outerOperation(tx),v2,next.reviewSha256)).rejects.toThrow("currently credited");
      });
      const predecessorState = (tx: DB) => tx.execute(sql`
        SELECT unit.id,unit.attempts,unit.active_seconds,e.result_attempt_id,e.evidence_signature,
          runtime.build_id,runtime.application_source_sha256,win.plan,win.plan_sha256,
          (SELECT count(*)::int FROM progressive_fast_wake_grants) AS grants,
          (SELECT count(*)::int FROM progressive_fast_wake_claims) AS claims,
          (SELECT count(*)::int FROM progressive_fast_wake_policies) AS policies
        FROM progressive_cfd_units unit JOIN progressive_fast_wake_claims claim ON claim.unit_id=unit.id
        JOIN progressive_cfd_evidence e ON e.attempt_token=claim.attempt_token
        JOIN result_attempts raw ON raw.id=e.result_attempt_id
        JOIN solver_runtime_builds runtime ON runtime.id=raw.solver_runtime_build_id
        JOIN registered_short_work_only_windows win ON win.id=${predecessorWindowId}::uuid
        WHERE unit.id=ANY(${sql.param(v1.unitIds)}::uuid[]) ORDER BY unit.id`);
      await rollback(db,"changed build refuses preview and activation without relabelling or spending prior credit",async tx=>{
        const preserved = await predecessorState(tx);
        expect(preserved).toHaveLength(8);
        await tx.execute(sql`UPDATE registered_remote_solvers SET build_version='different' WHERE id=${solverId}::uuid`);
        const refusal = await previewFastWakePolicy(outerOperation(tx),v2).catch(error=>error);
        expect(refusal).toBeInstanceOf(FastWakeWorkerIdentityError);
        expect(refusal.previewDiagnostic).toEqual({version:1,code:"paid_wake_predecessor_worker_mismatch",
          currentBindingAvailable:true,gatewayReady:true,currentBuildPresent:true,changedFields:["workerBuild"],
          buildTransitionSupported:false});
        await expect(activateFastWakePolicy(outerOperation(tx),v2,next.reviewSha256)).rejects.toThrow("worker identity");
        expect(await predecessorState(tx)).toEqual(preserved);
        expect(await history()).toEqual(original);
      });
      await rollback(db,"missing current worker binding remains a refusal with no invented identity",async tx=>{
        await tx.execute(sql`UPDATE registered_remote_solvers SET last_heartbeat_at=clock_timestamp()-interval '3 minutes'
          WHERE id=${solverId}::uuid`);
        const refusal = await previewFastWakePolicy(outerOperation(tx),v2).catch(error=>error);
        expect(refusal).toBeInstanceOf(FastWakeWorkerIdentityError);
        expect(refusal.previewDiagnostic).toMatchObject({currentBindingAvailable:false,gatewayReady:false,
          currentBuildPresent:false,changedFields:[],buildTransitionSupported:false});
      });
      await rollback(db,"lost wake gateway remains distinct from a changed build",async tx=>{
        await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=jsonb_set(metadata,'{progressiveExecution}',
          (metadata->'progressiveExecution')-'fastWakeGatewayVersion') WHERE id=${solverId}::uuid`);
        const refusal = await previewFastWakePolicy(outerOperation(tx),v2).catch(error=>error);
        expect(refusal).toBeInstanceOf(FastWakeWorkerIdentityError);
        expect(refusal.previewDiagnostic).toMatchObject({currentBindingAvailable:true,gatewayReady:false,
          changedFields:["workerCapabilitiesSha256"],buildTransitionSupported:false});
      });
      expect(await activateFastWakePolicy(operation,v2,next.reviewSha256)).toMatchObject({activated:true});
      expect(await activateFastWakePolicy(operation,v2,next.reviewSha256)).toMatchObject({activated:false});
      await expect(previewFastWakePolicy(operation,v2)).rejects.toThrow("unspent predecessor");
      step="successor V3 opening";
      await rollback(db,"a changed build cannot open a policy reviewed on the original worker",async tx=>{
        const preserved = await predecessorState(tx);
        await tx.execute(sql`UPDATE registered_remote_solvers SET build_version='different' WHERE id=${solverId}::uuid`);
        await expect(previewRegisteredShortWorkOnly(tx,solverId,new Date(Date.now()+300_000),REGISTERED_FAST_PILOT,
          {wakeReviewSha256:next.reviewSha256})).rejects.toThrow();
        expect(await predecessorState(tx)).toEqual(preserved);
      });
      const active=await open(v2,next.reviewSha256);
      await expect(endRegisteredShortWorkOnly(db,solverId,active)).rejects.toThrow("fresh disabled");
      const waiting=new Set(v2.unitIds);
      const one=await dispatch(waiting);
      expect(await start(db,one,active)).toMatchObject({kind:"authorized"});
      const two=await dispatch(waiting);
      async function refusesErase(tx:DB,action:Parameters<DB["execute"]>[0]) {
        const erase=tx.transaction(async savepoint=>savepoint.execute(action)).catch(error=>{
          throw error.cause ?? error;
        });
        await expect(erase).rejects.toThrow("Paid wake successor authority is immutable");
      }
      await refusesErase(db,sql`DELETE FROM progressive_fast_wake_claims WHERE attempt_token=${two.scope.units[0].token}::uuid`);
      const blocked=async(tx:DB,disposition:"wait"|"stop")=>{
        const disables=await tx.execute(sql`SELECT FROM progressive_fast_wake_disables WHERE review_sha256=${next.reviewSha256}`);
        expect(disables).toHaveLength(1);
        await refusesErase(tx,sql`DELETE FROM progressive_fast_wake_disables WHERE review_sha256=${next.reviewSha256}`);
        expect(await prepareProgressiveRemoteDispatch(tx,solverId)).toMatchObject({kind:"waiting"});
        expect(await start(tx,two,active)).toMatchObject({kind:disposition});
        expect(await tx.execute(sql`SELECT FROM progressive_cfd_recovery_claims c JOIN progressive_cfd_recovery_plans p
          ON c.recovery_plan_id=p.id WHERE p.unit_id=ANY(${sql.param(candidates)}::uuid[])`)).toHaveLength(0);
      };
      step="first adverse result";
      await rollback(db,"rejection stops grants and unstarted reservations",async tx=>{
        await exerciseFastPilotReport(tx,one,archive,"rejected");
        await blocked(tx,"wait");
      });
      await rollback(db,"wrong effective order withdraws all remaining starts",async tx=>{
        await exerciseFastPilotReport(tx,one,archive,"wrong-order");
        await blocked(tx,"wait");
      });
      await rollback(db,"a no-start also spends the grant and halts the cohort",async tx=>{
        await pilotFixture.cancelNeverStarted(tx,two,tx,true);
        await blocked(tx,"stop");
        await exerciseFastPilotReport(tx,one,archive,"accepted");
        await disableFastWakePolicy(tx,v2,next.reviewSha256);
        await beat(tx,true,active);
        await endRegisteredShortWorkOnly(tx,solverId,active);
        expect(await tx.execute(sql`SELECT FROM progressive_fast_pass_targets page
          WHERE page.ready_ids && ${sql.param(v2.unitIds)}::uuid[]`)).toHaveLength(0);
        await expect(previewFastWakePolicy(outerOperation(tx),{...v2,predecessorWindowId:active,unitIds:[siblings[10]]}))
          .rejects.toThrow("currently credited");
      });
      step="bounded forward progress";
      expect(await start(db,two,active)).toMatchObject({kind:"authorized"});
      const reserved=[two];
      for (let i=0;i<2;i++) {
        const e=await dispatch(waiting);
        expect(await start(db,e,active)).toMatchObject({kind:"authorized"});
        reserved.push(e);
      }
      expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
      expect(waiting.size).toBe(v2.unitIds.length-4);
      await exerciseFastPilotReport(db,one,archive,"accepted");
      for (const e of reserved) await exerciseFastPilotReport(db,e,archive,"accepted");
      const follow={...v2,predecessorWindowId:active};
      while (waiting.size) {
        // A 12/16 close cannot be reused as a fully successful 12-member list.
        if (waiting.size===4) await rollback(db,"partial closure cannot sponsor a new list",async tx=>{
          await disableFastWakePolicy(tx,v2,next.reviewSha256);
          await beat(tx,true,active);
          await endRegisteredShortWorkOnly(tx,solverId,active);
          await expect(verifyWakePredecessor(tx,follow)).rejects.toThrow("currently credited");
        });
        step="successor group starting at "+(17-waiting.size);
        await beat(db,false,active);
        const jobs:Envelope[]=[];
        for (let i=0;i<4;i++) {
          const e=await dispatch(waiting);
          expect(await start(db,e,active)).toMatchObject({kind:"authorized"});
          jobs.push(e);
        }
        for (const e of jobs) await exerciseFastPilotReport(db,e,archive,"accepted");
      }
      expect(waiting.size).toBe(0);
      step="full successor close";
      await close(v2,next.reviewSha256,active);
      await refreshStats();
      // Verify only the predecessor, with no new activation or reselection.
      step="sixteen current stopped archive witnesses";
      // Even with incomplete statistics on the newly inserted history, an
      // unrelated result must not multiply a unit's dispatch and archive reads.
      const [sample]=await db.execute(sql`EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF)
        SELECT (${fastRansCreditSql()}) IS TRUE AS credited FROM progressive_cfd_units unit
        JOIN progressive_work work ON unit.work_id=work.id
        JOIN progressive_generations generation ON generation.id=work.generation_id
        WHERE unit.id=${v2.unitIds[0]}::uuid`);
      type PlanNode = {Alias?:string;"Actual Loops":number;Plans?:PlanNode[]};
      function reads(node:PlanNode):number {
        const loops=node.Alias==="fr_dispatch" ? node["Actual Loops"] : 0;
        return loops+(node.Plans??[]).reduce((sum,child)=>sum+reads(child),0);
      }
      const measured=sample["QUERY PLAN"][0];
      expect(reads(measured.Plan)).toBe(1);
      console.info("one archived credit ms",measured["Execution Time"]);
      const statements:string[]=[];
      const started=Date.now();
      expect(await verifyWakePredecessor(outerOperation(db,undefined,statements),follow))
        .toMatchObject({reviewSha256:next.reviewSha256,verifiedMembers:16});
      expect(statements.filter(q=>q.includes("openfoam/system/fvschemes"))).toHaveLength(1);
      console.info("16-member signed wake predecessor verified in ms",Date.now()-started);
      step="spent unit refusal";
      await expect(previewFastWakePolicy(operation,follow)).rejects.toThrow("missing failed parent");
      expect(Number((await screen(db)).possible_polars)).toBe(0);
      expect(await history()).toEqual(original);
      step="all 24 current FAST credits";
      const credits=await db.execute(sql`SELECT unit.id, (${fastRansCreditSql()}) IS TRUE AS credited
        FROM progressive_cfd_units unit JOIN progressive_work work ON unit.work_id=work.id
        JOIN progressive_generations generation ON generation.id=work.generation_id
        WHERE unit.id=ANY(${sql.param(candidates)}::uuid[])`);
      expect(credits).toHaveLength(24);
      expect(credits.every(row=>row.credited===true)).toBe(true);
      expect(await db.execute(sql`SELECT FROM progressive_fast_wake_claims WHERE unit_id=ANY(${sql.param(siblings)}::uuid[])`))
        .toHaveLength(0);
    });
  } catch (error) {
    console.error("Paid wake successor phase",step);
    throw error;
  } finally {process.env=prior;}
}
