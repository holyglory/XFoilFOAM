import { createHash, randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import type { DB } from "../src/client";
import { pilotFixture } from "./progressive-targeted-diagnostic-recovery-fixture";
import { withProgressiveSyncApi } from "../../../apps/api/test/progressive-polar-import-fixture";
import { claimProgressiveCfdBatch } from "../src/progressive-cfd";
import { activateFastPassPolicy, previewFastPassPolicy } from "../src/progressive-fast-pass-policy";
import { refreshFastPassTargets,previewPausedFastPassRefresh,applyPausedFastPassRefresh } from "../src/progressive-fast-pass-planner";
import { pauseCampaign } from "../src/campaigns";
import { activateFirstWake, disableFirstWake, previewFirstWake, type FirstWakeScope } from "../src/progressive-first-wake-policy";
import { FIRST_WAKE_POLICY } from "../src/progressive-first-wake";
import { observeFirstWake } from "../src/progressive-first-wake-observer";
import { enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly, previewRegisteredShortWorkOnly } from "../src/registered-short-work-only";
import { authorizeProgressiveRemoteStart } from "../src/progressive-remote-start";
import { wantsFastWakeProbe } from "../src/progressive-fast-wake-probe";

type Archive=Parameters<typeof pilotFixture.exerciseFastPilotReport>[2];

export async function verifyFirstWakePilot(root:DB,campaignId:string,archive:Archive,historicalCampaign:string) {
  const prior=process.env;
  process.env={...prior,AIRFOILFOAM_DEPLOYMENT_ROLE:"hub",AIRFOILFOAM_BUILD_ID:"fixture-r105"};
  try {
  await pilotFixture.rollback(root,"independent fresh wake fixture",async db=>{
    const [generation]=await db.execute(sql`SELECT id,epoch_id,plan_revision_id,scope_signature
      FROM progressive_generations WHERE campaign_id=${campaignId}::uuid AND status='active'`);
    const solverId=randomUUID(),token=`isolated-targeted-diagnostic-recovery-${solverId}`;
    await db.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_enabled=false WHERE id=1`);
    await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type='sweeps'`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type='polars'`);
    await db.execute(sql`INSERT INTO registered_remote_solvers
      (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash,credential_version,build_version,last_heartbeat_at)
      VALUES (${solverId}::uuid,${randomUUID()},'first-attempt fixture',3,3,3,
        ${createHash('sha256').update(token).digest('hex')},1,'fixture-r105',clock_timestamp())`);
    const adoptionScope={campaignId,planRevisionId:String(generation.plan_revision_id),epochId:String(generation.epoch_id)};
    const adopt=await previewFastPassPolicy(db,adoptionScope);
    await activateFastPassPolicy(db,adoptionScope,adopt.reviewSha256);
    for (let i=0;i<5;i++) if (!await refreshFastPassTargets(db,String(generation.epoch_id))) break;
    const units=await db.execute(sql`SELECT u.id,u.work_id FROM progressive_cfd_units u JOIN progressive_work w ON w.id=u.work_id
      WHERE w.generation_id=${generation.id}::uuid AND w.stage=2 AND u.aoa_deg=0 ORDER BY w.target_id`);
    expect(units).toHaveLength(3);
    await pauseCampaign(db,campaignId);
    const scope:FirstWakeScope={campaignId,epochId:String(generation.epoch_id),generationId:String(generation.id),
      planRevisionId:String(generation.plan_revision_id),scopeSignature:String(generation.scope_signature),solverId,
      unitIds:units.map(u=>String(u.id)),capacity:2,expiresAt:new Date(Date.now()+3600_000).toISOString()};
    const beat=async(disabled:boolean)=>{
      const samples=await pilotFixture.pilotWorkerObservation(db,solverId,token,"wake");
      await withProgressiveSyncApi(db,async app=>{
        const response=await app.inject({method:"POST",url:`/api/sync/v1/solvers/${solverId}/heartbeat`,
          headers:{"x-xfoilfoam-solver-token":token,"x-xfoilfoam-fast-pilot-fence":"3"},payload:samples[disabled ? 1 : 0]});
        expect(response.statusCode,response.body).toBe(200);
      });
    };
    await beat(true);
    const claim=(tx:DB=db)=>claimProgressiveCfdBatch(tx,{owner:`remote-progressive-${solverId}`,leaseSeconds:120,
      maximumUnits:48,remoteSolverId:solverId,requireSweeperEnabled:true,solverBudgetVersion:2,fastWakeVersion:1,
      allowedSolverFamilies:["simpleFoam"]});
    expect(await claim()).toEqual([]);
    const original=await db.execute(sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u
      JOIN progressive_work w ON w.id=u.work_id WHERE w.generation_id=${generation.id}::uuid ORDER BY u.id`);
    const preview=await previewFirstWake(db,scope),digest=preview.reviewSha256;
    expect(preview.review.units.map(u=>u.unitId)).toEqual(scope.unitIds);
    expect(await db.execute(sql`SELECT FROM progressive_first_wake_policies`)).toEqual([]);
    const historical=async(tx:DB,angle:number,running=false,retryOnly=false)=>{
      const [old]=await tx.execute(sql`SELECT gen.id FROM progressive_generations gen
        JOIN progressive_generation_targets s ON s.generation_id=gen.id
        WHERE gen.campaign_id=${historicalCampaign}::uuid AND s.target_id=${preview.review.units[0].targetId}`);
      expect(old).toBeTruthy();
      const [oldWork]=await tx.execute(sql`SELECT id FROM progressive_work WHERE generation_id=${old.id}::uuid
        AND target_id=${preview.review.units[0].targetId} AND stage=3`);
      const workId=oldWork ? String(oldWork.id) : randomUUID();
      const unitId=randomUUID(),attemptToken=randomUUID();
      if (!oldWork) await tx.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage)
        VALUES (${workId}::uuid,${old.id}::uuid,${preview.review.units[0].targetId},3)`);
      await tx.execute(sql`INSERT INTO progressive_cfd_units
        SELECT copy.* FROM progressive_cfd_units original CROSS JOIN LATERAL jsonb_populate_record(original,
          jsonb_build_object('id',${unitId}::uuid,'work_id',${workId}::uuid,'aoa_deg',${angle}::float8,'state','pending',
            'attempts',0,'active_seconds',0,'recipe',jsonb_set(original.recipe,'{mesh,nSurface}','128'::jsonb))) copy
        WHERE original.id=${scope.unitIds[0]}::uuid`);
      if (retryOnly) {
        await tx.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour',
          error='prior retry debt with zero counters' WHERE id=${unitId}::uuid`);
        return unitId;
      }
      await tx.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,outcome,active_seconds,finished_at)
        VALUES (${attemptToken}::uuid,${unitId}::uuid,'other-campaign',clock_timestamp()+interval '1 minute',
          ${running ? 'running' : 'cancelled'},0,${running ? sql`NULL` : sql`clock_timestamp()`})`);
      return unitId;
    };
    await pilotFixture.rollback(db,"closed alternate history at eight across campaigns",async tx=>{
      const prior=await historical(tx,8);
      const before=await tx.execute(sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u WHERE id=${prior}::uuid`);
      expect((await previewFirstWake(tx,scope)).reviewSha256).toBe(digest);
      expect(await tx.execute(sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u WHERE id=${prior}::uuid`)).toEqual(before);
    });
    await pilotFixture.rollback(db,"zero no-start in another campaign and precise recipe",async tx=>{
      await historical(tx,0);
      await expect(previewFirstWake(tx,scope)).rejects.toThrow();
    });
    await pilotFixture.rollback(db,"zero retry debt in another campaign with no attempt row",async tx=>{
      await historical(tx,0,false,true);
      await expect(previewFirstWake(tx,scope)).rejects.toThrow();
    });
    await pilotFixture.rollback(db,"other-angle retry debt remains independent",async tx=>{
      const prior=await historical(tx,8,false,true);
      const before=await tx.execute(sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u WHERE id=${prior}::uuid`);
      expect((await previewFirstWake(tx,scope)).reviewSha256).toBe(digest);
      expect(await tx.execute(sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u WHERE id=${prior}::uuid`)).toEqual(before);
    });
    await pilotFixture.rollback(db,"live other angle in another campaign",async tx=>{
      await historical(tx,8,true);
      await expect(previewFirstWake(tx,scope)).rejects.toThrow();
    });
    await pilotFixture.rollback(db,"live stage-one owner in another campaign",async tx=>{
      await tx.execute(sql`INSERT INTO progressive_work(generation_id,target_id,stage,state,lease_token,lease_owner,lease_until)
        SELECT s.generation_id,s.target_id,1,'leased',${randomUUID()}::uuid,'other-prediction',clock_timestamp()+interval '1 hour'
        FROM progressive_generation_targets s JOIN progressive_generations g ON g.id=s.generation_id
        WHERE g.campaign_id=${historicalCampaign}::uuid AND s.target_id=${preview.review.units[0].targetId}
        ON CONFLICT (generation_id,target_id,stage) DO UPDATE SET state=excluded.state,lease_token=excluded.lease_token,
          lease_owner=excluded.lease_owner,lease_until=excluded.lease_until`);
      await expect(previewFirstWake(tx,scope)).rejects.toThrow();
    });
    const normalize=async(tx:DB)=>{
      const paused={campaignId,epochId:scope.epochId,generationId:scope.generationId,planRevisionId:scope.planRevisionId,
        scopeSignature:scope.scopeSignature,expiresAt:new Date(Date.now()+300_000).toISOString(),workIds:[String(units[0].work_id)]};
      const reviewed=await previewPausedFastPassRefresh(tx,paused);
      await applyPausedFastPassRefresh(tx,paused,reviewed.reviewSha256);
    };
    await pilotFixture.rollback(db,"closed other-angle debt is independent",async tx=>{
      const [other]=await tx.execute(sql`SELECT id FROM progressive_cfd_units WHERE work_id=${units[0].work_id}::uuid AND aoa_deg=8`);
      await tx.execute(sql`UPDATE progressive_cfd_units SET state='gap',attempts=1,active_seconds=7,error='closed historical angle'
        WHERE id=${other.id}::uuid`);
      await tx.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,outcome,active_seconds,finished_at)
        VALUES (${randomUUID()}::uuid,${other.id}::uuid,'closed-history',clock_timestamp()-interval '1 second','failed',7,clock_timestamp())`);
      await normalize(tx);
      const historical=await tx.execute(sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u WHERE id=${other.id}::uuid`);
      const independent=await previewFirstWake(tx,scope);
      expect(independent.review.units.map(u=>u.unitId)).toEqual(scope.unitIds);
      await activateFirstWake(tx,scope,independent.reviewSha256);
      const reviews={firstWakeReviewSha256:independent.reviewSha256};
      const proposed=await previewRegisteredShortWorkOnly(tx,solverId,new Date(scope.expiresAt),FIRST_WAKE_POLICY,reviews);
      await enableRegisteredShortWorkOnly(tx,solverId,new Date(scope.expiresAt),proposed.planSha256,FIRST_WAKE_POLICY,reviews);
      const fresh=await claim(tx);
      expect(fresh).toHaveLength(1);
      expect(fresh[0]).toMatchObject({id:scope.unitIds[0],alpha:0,remainingActiveSeconds:900});
      expect(await tx.execute(sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u WHERE id=${other.id}::uuid`)).toEqual(historical);
    });
    await pilotFixture.rollback(db,"live other-angle attempt blocks the polar",async tx=>{
      const [other]=await tx.execute(sql`SELECT id FROM progressive_cfd_units WHERE work_id=${units[0].work_id}::uuid AND aoa_deg=8`);
      await tx.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until)
        VALUES (${randomUUID()}::uuid,${other.id}::uuid,'live-history',clock_timestamp()+interval '1 minute')`);
      await expect(previewFirstWake(tx,scope)).rejects.toThrow();
    });
    for (const change of [{capacity:0},{capacity:4},{unitIds:[scope.unitIds[0],scope.unitIds[0]]},
      {unitIds:Array.from({length:49},()=>randomUUID())},{scopeSignature:'f'.repeat(64)}])
      await expect(previewFirstWake(db,{...scope,...change})).rejects.toThrow();
    for (const [label,mutation] of [
      ["cost",sql`UPDATE progressive_cfd_units SET active_seconds=1 WHERE id=${scope.unitIds[0]}::uuid`],
      ["count",sql`UPDATE progressive_cfd_units SET attempts=1 WHERE id=${scope.unitIds[0]}::uuid`],
      ["lease",sql`UPDATE progressive_cfd_units SET lease_owner='competing' WHERE id=${scope.unitIds[0]}::uuid`],
      ["dirty",sql`UPDATE progressive_fast_pass_targets SET dirty=true,ready_ids='{}' WHERE work_id=${units[0].work_id}::uuid`],
      ["precise",sql`INSERT INTO progressive_work(generation_id,target_id,stage,state,lease_token,lease_owner,lease_until)
        SELECT w.generation_id,w.target_id,3,'leased',${randomUUID()}::uuid,'other',clock_timestamp()+interval '1 hour'
          FROM progressive_work w WHERE w.id=${units[0].work_id}::uuid
        ON CONFLICT (generation_id,target_id,stage) DO UPDATE SET state=excluded.state,lease_token=excluded.lease_token,
          lease_owner=excluded.lease_owner,lease_until=excluded.lease_until`],
    ] as const) await pilotFixture.rollback(db,label,async tx=>{
      await tx.execute(mutation);
      await expect(previewFirstWake(tx,scope),label).rejects.toThrow();
    });
    await expect(activateFirstWake(db,{...scope,capacity:1},digest)).rejects.toThrow("review changed");
    expect(await activateFirstWake(db,scope,digest)).toMatchObject({activated:true,enabled:true});
    expect(await activateFirstWake(db,scope,digest)).toMatchObject({activated:false,enabled:true});
    expect(await db.execute(sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u
      JOIN progressive_work w ON w.id=u.work_id WHERE w.generation_id=${generation.id}::uuid ORDER BY u.id`)).toEqual(original);
    expect(await claim()).toEqual([]);
    const gateway={version:1,solverBudgetVersion:2,meshRecoveryVersion:3,uransRecoveryVersion:14,
      executionPools:["openfoam-opencfd-2606-numerics-2"],fastWakeGatewayVersion:1,
      engine:(await import("../../engine-client/src/engine-identity")).OPENCFD_2606_NUMERICS2_ENGINE};
    expect(await wantsFastWakeProbe(db,solverId,gateway)).toBe(true);
    await beat(true);
    const reviews={firstWakeReviewSha256:digest};
    const open=()=>previewRegisteredShortWorkOnly(db,solverId,new Date(scope.expiresAt),FIRST_WAKE_POLICY,reviews);
    await pilotFixture.rollback(db,"build refusal",async tx=>{
      await tx.execute(sql`UPDATE registered_remote_solvers SET build_version='other-build' WHERE id=${solverId}::uuid`);
      await expect(previewRegisteredShortWorkOnly(tx,solverId,new Date(scope.expiresAt),FIRST_WAKE_POLICY,reviews)).rejects.toThrow();
    });
    const window=await open();
    expect(window.plan).toMatchObject({version:7,capacity:2,wakeUnitIds:scope.unitIds});
    const opened=await enableRegisteredShortWorkOnly(db,solverId,new Date(scope.expiresAt),window.planSha256,FIRST_WAKE_POLICY,reviews);
    const first=await claim();
    expect(first).toHaveLength(1);
    expect(first[0]).toMatchObject({alpha:0,remainingActiveSeconds:900,recipe:{mesh:{mesher:"blockmesh-cgrid-fast-wake-v1"}}});
    const envelope=await pilotFixture.bindNext(db,{solverId},first,1);
    const input={solverId,executionId:envelope.scope.executionId,contentSignature:envelope.contentSignature,
      pilotWindowId:String(opened!.id)};
    await pilotFixture.rollback(db,"execution worker check",async tx=>{
      await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=jsonb_set(metadata,
        '{progressiveExecution,fastWakeVersion}','0') WHERE id=${solverId}::uuid`);
      expect(await authorizeProgressiveRemoteStart(tx,input)).toMatchObject({kind:"wait"});
    });
    const start=await authorizeProgressiveRemoteStart(db,input);
    expect(start.kind,JSON.stringify(start)).toBe("authorized");
    const second=await claim();
    expect(second).toHaveLength(1);
    expect(second[0].targetId).not.toBe(first[0].targetId);
    const secondEnvelope=await pilotFixture.bindNext(db,{solverId},second,1);
    const statements:string[]=[];
    const capped=pilotFixture.outerOperation(db,undefined,statements);
    const capStart=performance.now();
    for (let i=0;i<3;i++) expect(await claim(capped)).toEqual([]);
    const capMs=performance.now()-capStart;
    expect(statements.some(text=>text.includes("select g.unit_id from progressive_first_wake_grants"))).toBe(false);
    expect(capMs).toBeLessThan(10_000);
    console.log(JSON.stringify({component:"first-wake-capped-admission",calls:3,capacity:2,reviewed:3,
      statements:statements.length,elapsedMs:capMs,remainingHeadScans:0}));
    const observed=await observeFirstWake(db,digest,solverId);
    expect(observed.counts).toMatchObject({reviewed:3,claimed:2,running:2,credited:0});
    await pilotFixture.rollback(db,"first report accepted",async tx=>{
      await pilotFixture.exerciseFastPilotReport(tx,envelope,archive,"accepted");
      expect((await observeFirstWake(tx,digest,solverId)).counts).toMatchObject({credited:1,activeSeconds:1});
      expect(await claim(tx)).toHaveLength(1);
    });
    await pilotFixture.rollback(db,"rejected archive",async tx=>{
      await pilotFixture.exerciseFastPilotReport(tx,envelope,archive,"rejected");
      expect((await observeFirstWake(tx,digest,solverId)).counts.credited).toBe(0);
      expect(await tx.execute(sql`SELECT id FROM progressive_cfd_recovery_plans
        WHERE unit_id=${envelope.scope.units[0].unitId}::uuid`)).toEqual([]);
      expect(await tx.execute(sql`SELECT state,error FROM progressive_cfd_units
        WHERE id=${envelope.scope.units[0].unitId}::uuid`)).toEqual([
          {state:"gap",error:"stored RANS diagnosis; steady FAST excludes URANS recovery"},
        ]);
      expect(await claim(tx)).toHaveLength(1);
    });
    await pilotFixture.rollback(db,"changed archive",async tx=>{
      await pilotFixture.exerciseFastPilotReport(tx,envelope,archive,"changed-log");
      expect((await observeFirstWake(tx,digest,solverId)).counts.credited).toBe(0);
    });
    expect(await disableFirstWake(db,digest,solverId)).toMatchObject({disabled:true,enabled:false});
    expect(await disableFirstWake(db,digest,solverId)).toMatchObject({disabled:false,enabled:false});
    await expect(claim()).rejects.toThrow(/fenced|unavailable/);
    await expect(endRegisteredShortWorkOnly(db,solverId,String(opened!.id))).rejects.toThrow(/drain/);
    expect((await observeFirstWake(db,digest,solverId)).counts.credited).toBe(0);
    expect(await authorizeProgressiveRemoteStart(db,{solverId,executionId:secondEnvelope.scope.executionId,
      contentSignature:secondEnvelope.contentSignature,pilotWindowId:String(opened!.id)})).toMatchObject({kind:"wait"});
    await pilotFixture.cancelNeverStarted(db,secondEnvelope);
    await pilotFixture.exerciseFastPilotReport(db,envelope,archive,"accepted");
    expect((await observeFirstWake(db,digest,solverId)).counts).toMatchObject({claimed:2,running:0,credited:1,activeSeconds:1});
    await beat(true);
    expect(await endRegisteredShortWorkOnly(db,solverId,String(opened!.id))).toMatchObject({id:opened!.id});
    await expect(open()).rejects.toThrow();
    expect(await claim()).toEqual([]);
    expect(await db.execute(sql`SELECT status FROM sim_campaigns WHERE id=${campaignId}::uuid`)).toEqual([{status:"paused"}]);
  });
  } finally { process.env=prior; }
}
