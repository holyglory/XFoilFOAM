import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { sql } from "drizzle-orm";
import { createClient,airfoils,categories,mediums,analysisContentHash,sealProgressiveRemoteExecution,type ProgressiveRemoteReport } from "@aerodb/db";
import { databaseUrl } from "@aerodb/db/env";
import { parseCoordinates } from "@aerodb/core";
import { OPENCFD_2606_ENGINE } from "@aerodb/engine-client";
import { seedRuntimeProfiles } from "../../../packages/db/seed/runtime-profiles";
import { createMinimalSolverFixture } from "../../../packages/db/test/solver-fixture";

/** Same real schema/dispatch/report fixture as the existing live-lane journey,
 * committed in its own disposable database so a real child can read it. */
export async function liveReportAssistFixture(){
  if(!process.env.DEVCOORDINATOR_RUN_ID)throw Error("Live assist integration requires its governed database");
  const namespace="live_assist_"+randomUUID().replaceAll("-","");
  const source=new URL(databaseUrl()),adminUrl=new URL(source);adminUrl.pathname="/postgres";
  const admin=createClient({url:adminUrl.toString(),max:1});
  const target=new URL(source);target.pathname="/"+namespace;
  await admin.db.execute(sql`CREATE DATABASE ${sql.identifier(namespace)}`);
  const parent=createClient({url:target.toString(),max:3});
  const observer=createClient({url:target.toString(),max:1});
  const close=async()=>{
    await observer.sql.end({timeout:2});await parent.sql.end({timeout:2});
    try {await admin.db.execute(sql`DROP DATABASE ${sql.identifier(namespace)} WITH (FORCE)`);}
    finally {await admin.sql.end();}
  };
  try {
    const root=fileURLToPath(new URL("../../../",import.meta.url));
    await promisify(execFile)(process.execPath,["--import","tsx","packages/db/src/migrate.ts"],{
      cwd:root,env:{...process.env,DATABASE_URL:target.toString(),PGDATABASE:namespace},timeout:120_000,maxBuffer:2**20,
    });
    const db=parent.db;
    await seedRuntimeProfiles(db);
    await db.execute(sql`INSERT INTO sync_api_settings(id,instance_id) VALUES(1,${randomUUID()}::uuid) ON CONFLICT(id) DO NOTHING`);
    await db.execute(sql`INSERT INTO calculation_epochs(current,reason)
      SELECT true,'isolated live assist fixture' WHERE NOT EXISTS(SELECT FROM calculation_epochs WHERE current)`);
    const [epoch]=await db.execute(sql`SELECT id FROM calculation_epochs WHERE current`);
    const medium=namespace+"-air";
    await db.insert(mediums).values({slug:medium,name:medium,phase:"gas",density:1.225,
      viscosityModel:"constant",constantDynamicViscosity:1.8375e-5,dynamicViscosity:1.8375e-5,
      kinematicViscosity:1.5e-5,speedOfSound:340.3});
    const [category]=await db.insert(categories).values({slug:namespace,name:namespace,path:namespace,depth:0}).returning();
    const geometry=parseCoordinates(readFileSync(new URL("../../../packages/db/seed/selig-database/ag24.dat",import.meta.url),"utf8"));
    const [foil]=await db.insert(airfoils).values({slug:namespace,name:namespace,categoryId:category!.id,
      points:geometry.points,pointFormat:geometry.format,source:"selig-database"}).returning();
    const setup=await createMinimalSolverFixture(db,namespace,medium);
    const campaign=async()=>{
      const id=randomUUID();await db.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,status)
        VALUES(${id}::uuid,${id},'Live assist fixture',${id},'active')`);return id;
    };
    const make=async(campaignId:string,status:"running"|"ingesting"|"done"="running")=>{
      const id=randomUUID(),solverId=randomUUID(),promiseId=randomUUID(),token=randomUUID(),pool=namespace+"-pool";
      const scope={executionContract:"progressive-cfd-v1" as const,executionId:id,epochId:String(epoch!.id),generationId:randomUUID(),
        targetId:analysisContentHash({namespace,id}),stage:3,recipeId:analysisContentHash({revision:setup.revisionId}),tokens:[token],
        units:[{unitId:randomUUID(),token,alpha:0,activeBudgetSeconds:900}]};
      const request={execution_id:id,airfoil:{name:foil!.slug},chord_lengths:[0.987654],speeds:[19.876543],aoa:{angles:[0]},
        expected_engine:OPENCFD_2606_ENGINE,expected_execution_pool:pool,expected_solver_budget_version:2,expected_mesh_recovery_version:3,
        solver:{warm_start:true},resources:{case_concurrency:1,case_solver_budget_seconds:900}};
      const envelope=sealProgressiveRemoteExecution({solverId,promiseId,scope,request});
      await db.execute(sql`INSERT INTO sim_jobs(id,airfoil_id,bc_ids,reference_chord_m,simulation_preset_revision_id,campaign_id,
        engine_job_id,status,engine_state,total_cases,completed_cases,request_payload)
        VALUES(${id}::uuid,${foil!.id}::uuid,${JSON.stringify([setup.bcId])}::jsonb,0.987654,${setup.revisionId}::uuid,
          ${campaignId}::uuid,${id},${status},${status==="running"?"running":"completed"},1,0,
          ${JSON.stringify({engineRequest:request,progressive:scope})}::jsonb)`);
      await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name)
        VALUES(${solverId}::uuid,${id},'Live assist fixture')`);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,status,"expiresAt")
        VALUES(${promiseId}::uuid,${solverId}::uuid,${foil!.id}::uuid,${setup.revisionId}::uuid,1,'active',clock_timestamp()+interval '1 hour')`);
      await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
        VALUES(${id}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
      const report:ProgressiveRemoteReport={version:1,executionId:id,solverId,promiseId,assignmentSignature:envelope.contentSignature,sequence:1,
        status:{job_id:id,state:"running",engine:{...OPENCFD_2606_ENGINE,build_id:pool,application_source_sha256:analysisContentHash({namespace})},
          completed_cases:0,total_cases:1},result:null,stopProof:null};
      return {id,solverId,promiseId,report,epochId:scope.epochId};
    };
    return {parent,observer,url:target.toString(),campaign,make,close};
  }catch(error){await close();throw error;}
}
