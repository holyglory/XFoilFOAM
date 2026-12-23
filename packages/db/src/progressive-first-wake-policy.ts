import { PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { diagnosticPhysicalTarget } from "./progressive-targeted-diagnostic-source";
import { targetedDiagnosticTransaction, sameDiagnosticValue as same, type DiagnosticRow,
  TARGETED_DIAGNOSTIC_UUID as UUID, TARGETED_DIAGNOSTIC_SHA as SHA } from "./progressive-targeted-diagnostic-state";
import { fastPassAllowsUnitSql, fastPassFrontierSql } from "./progressive-fast-pass-admission";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import { effectiveProgressiveStageSql } from "./progressive-execution-policy";
import { steadyMaintenanceBinding, type SteadyMaintenanceBinding } from "./registered-steady-maintenance";
import { stablePilotCapabilities } from "./progressive-fast-wake-predecessor";
import { FIRST_WAKE_LIMIT, FIRST_WAKE_POLICY, firstWakeFreshSql, firstWakeHasRoom } from "./progressive-first-wake";
import { FAST_WAKE_MESHER_V1, isFastWakeEngine } from "../../engine-client/src/fast-wake";
import { OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID } from "./solver-implementations";
import type { FirstWakePredecessor } from "./progressive-first-wake-chain";

export interface FirstWakeScope {
  campaignId: string; epochId: string; generationId: string; planRevisionId: string;
  scopeSignature: string; solverId: string; expiresAt: string;
  unitIds: readonly string[]; capacity: number;
}
export class FirstWakeRefused extends Error {}
export function requireFirstWake(condition: unknown, reason: string): asserts condition {
  if (!condition) throw new FirstWakeRefused("First-attempt FAST wake: " + reason);
}
export function validateFirstWakeScope(scope: FirstWakeScope): FirstWakeScope {
  requireFirstWake(Object.keys(scope).sort().join()===
    "campaignId,capacity,epochId,expiresAt,generationId,planRevisionId,scopeSignature,solverId,unitIds" &&
    Array.isArray(scope.unitIds) && scope.unitIds.length>=1 && scope.unitIds.length<=FIRST_WAKE_LIMIT &&
    new Set(scope.unitIds).size===scope.unitIds.length && Number.isInteger(scope.capacity) &&
    scope.capacity>=1 && scope.capacity<=scope.unitIds.length &&
    [scope.campaignId,scope.epochId,scope.generationId,scope.planRevisionId,scope.solverId,...scope.unitIds]
      .every(id=>typeof id==="string" && UUID.test(id)) && SHA.test(scope.scopeSignature) &&
    typeof scope.expiresAt==="string" && Number.isFinite(Date.parse(scope.expiresAt)) &&
    new Date(scope.expiresAt).toISOString()===scope.expiresAt,
  "exact scope, 1–48 distinct units, explicit capacity within list size and UTC expiry required");
  return {...scope,unitIds:[...scope.unitIds]};
}

type WorkerPlan = Pick<SteadyMaintenanceBinding["plan"], "solverId" | "workerInstanceId" | "workerName" |
  "credentialVersion" | "workerBuild" | "cpuCapacity" | "cpuBudget" | "maxActivePolarPromises" | "computePolicy">;
export function firstWakeWorker(plan: WorkerPlan, caps: SteadyMaintenanceBinding["capabilities"]) {
  const {solverId,workerInstanceId,workerName,credentialVersion,workerBuild,cpuCapacity,cpuBudget,
    maxActivePolarPromises,computePolicy} = plan;
  const {stable} = stablePilotCapabilities(caps);
  return {solverId,workerInstanceId,workerName,credentialVersion,workerBuild,cpuCapacity,cpuBudget,
    maxActivePolarPromises,computePolicy,workerCapabilitiesSha256:analysisContentHash({...stable,fastWakeGatewayVersion:1})};
}

/** Read the real clean planner page. No demand creation, page refresh or debt
 * repair is allowed in this path. Calling again under claim locks is mandatory. */
export async function inspectFirstWakeMembers(db: DB, scope: FirstWakeScope, lock: boolean, ownReview?: string) {
  const rows = await db.execute<DiagnosticRow>(sql`WITH ${fastPassFrontierSql(scope.epochId)}
    SELECT to_jsonb(unit) AS unit,work.target_id,generation.scope_signature,target.physical,target.mach,
      sealed.revision_id,sealed.recipes->'fast' AS original,revision.snapshot,
      airfoil.points AS source_points,airfoil.point_format,page.ready_ids,page.required,page.credited
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
    JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id AND campaign.status='paused'
    JOIN progressive_generation_targets sealed ON sealed.generation_id=generation.id AND sealed.target_id=work.target_id
    JOIN simulation_preset_revisions revision ON revision.id=sealed.revision_id
    JOIN polar_analysis_targets target ON target.id=work.target_id
    JOIN sim_campaign_airfoils member ON member.campaign_id=campaign.id AND member.airfoil_id=target.airfoil_id
    JOIN airfoils airfoil ON airfoil.id=target.airfoil_id AND airfoil."deletedAt" IS NULL AND airfoil."archivedAt" IS NULL
    JOIN progressive_generation_cohort_targets cohort ON cohort.generation_id=generation.id
      AND cohort.target_id=work.target_id AND cohort.cohort='low'
    JOIN progressive_fast_pass_targets page ON page.work_id=work.id
    WHERE generation.id=${scope.generationId}::uuid AND generation.status='active' AND generation.stage>=2
      AND generation.scope_signature=${scope.scopeSignature} AND generation.epoch_id=${scope.epochId}::uuid
      AND generation.campaign_id=${scope.campaignId}::uuid AND generation.plan_revision_id=${scope.planRevisionId}::uuid
      AND campaign.current_plan_revision_id=generation.plan_revision_id
      AND NOT generation.benchmark_only AND generation.retained_benchmark_campaign_id IS NULL
      AND work.stage=2 AND work.stage=${effectiveProgressiveStageSql()} AND unit.policy_version=${PROGRESSIVE_COMPUTE_POLICY.version}
      AND unit.purpose IN ('initial','adaptive') AND NOT page.high
      AND unit.id=ANY(${sql.param([...scope.unitIds])}::uuid[]) AND ${fastPassAllowsUnitSql()}
      AND polar_geometry_requires_preservation(target.physical->'geometry')
      AND ${firstWakeFreshSql(ownReview)}
    ORDER BY unit.id
    ${lock ? sql`FOR UPDATE OF generation,work,unit,page FOR SHARE OF sealed,revision,target,member,airfoil NOWAIT` : sql``}`);
  requireFirstWake(rows.length===scope.unitIds.length && new Set(rows.map(r=>r.target_id)).size===rows.length,
    "requires distinct current clean paused stage-two nominations without zero-degree history/debt or live polar conflicts");
  const members = scope.unitIds.map(id=>{
    const row = rows.find(r=>r.unit.id===id)!;
    const {unit,physical,snapshot} = row;
    const recipe=unit.recipe;
    const mesh=recipe.mesh;
    const solver=recipe.solver;
    requireFirstWake(analysisContentHash(physical)===row.target_id &&
      diagnosticPhysicalTarget(physical,snapshot)===row.target_id && Array.isArray(row.source_points) &&
      same(row.source_points.map((p:{x:number;y:number})=>[p.x,p.y]),physical.geometry) &&
      row.point_format==="selig" && physical.flow.speedMps===30 && physical.flow.temperatureK===288.15 &&
      physical.flow.pressurePa===101325 && [0.5,1,2].includes(physical.reference.referenceLengthM) &&
      physical.reference.geometryType==="airfoil_2d" && physical.reference.referenceLengthKind==="chord" && physical.derived.mach===row.mach &&
      row.mach>0 && row.mach<PROGRESSIVE_COMPUTE_POLICY.incompressibleMachLimit &&
      snapshot.flowState.mediumSlug==="air" && snapshot.material?.phase==="gas" &&
      snapshot.material.refTemperatureK===288.15 && snapshot.material.refPressurePa===101325 &&
      physical.transition.model==="fully_turbulent" &&
      same(physical.boundary,{sandGrainHeight:0,roughnessConstant:0.5,turbulenceIntensity:0.001,viscosityRatio:10}) &&
      snapshot.engine?.implementationId===OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID &&
      (snapshot.scheduling.solverProcesses==null || snapshot.scheduling.solverProcesses===1),
    "requires unchanged finite source geometry, standard air, 30 m/s and reviewed .5/1/2 m target");
    requireFirstWake(recipe.recipe_id==="openfoam-fast-wall-v2" && !("publication" in recipe) &&
      !("timeCoordinate" in recipe) && same(recipe,{...row.original,selection:{solver:"simpleFoam",
        reason:"low_mach_with_sonic_margin",pressureKind:"kinematic"},turbulentPrandtl:null}) &&
      same(mesh,{mesher:"blockmesh-cgrid",nSurface:84,nRadial:52,nWake:40,targetYPlus:40,
        farfieldRadiusChords:15,wakeLengthChords:12,spanChords:0.1}) &&
      solver.nIterations===1500 && solver.turbulenceModel==="kOmegaSST" && solver.momentumScheme==="linearUpwind" &&
      solver.convergenceTolerance===1e-4 && solver.localTimeStepSmoothing==null &&
      !Object.hasOwn(snapshot.solver,"fastRhoTailVersion") && !Object.hasOwn(snapshot.solver,"fastFiniteDVersion") &&
      !Object.hasOwn(snapshot.solver,"fastGasSelectorVersion"),
    "requires the unmodified stock steady FAST 84/52/40 y+40 recipe");
    const variant={...recipe,mesh:{...mesh,mesher:FAST_WAKE_MESHER_V1}};
    const recipeId=analysisContentHash({sourceRevisionId:row.revision_id,recipe:variant});
    return {variant,receipt:{unitId:id,workId:String(unit.work_id),targetId:String(row.target_id),alpha:0,
      sourceRevisionId:String(row.revision_id),sourceRecipeId:analysisContentHash({sourceRevisionId:row.revision_id,recipe}),
      recipeId,physicalSha256:analysisContentHash(physical),sourceSnapshotSha256:analysisContentHash(snapshot),
      nominationSha256:analysisContentHash({ids:row.ready_ids,required:row.required,credited:row.credited}),
      activeBudgetSeconds:900}};
  });
  // Refuse prior evidence and debt at this exact physical zero across source
  // and resolved revisions. Live promises at ANY angle still hold the polar.
  const [free] = await db.execute(sql`WITH cells AS (
    SELECT * FROM jsonb_to_recordset(${JSON.stringify(members.map(m=>m.receipt))}::jsonb)
      AS c("sourceRevisionId" uuid,"targetId" text,"recipeId" text)
  ), sources AS (
    SELECT "targetId", "sourceRevisionId" AS id FROM cells UNION
    SELECT s.target_id,s.revision_id FROM progressive_generation_targets s JOIN cells c ON c."targetId"=s.target_id
  ), revisions AS (
    SELECT * FROM sources UNION
    SELECT s."targetId",r.execution_revision_id FROM sources s JOIN progressive_cfd_execution_recipes r
      ON r.source_revision_id=s.id UNION
    SELECT c."targetId",r.execution_revision_id FROM cells c JOIN progressive_cfd_execution_recipes r ON r.id=c."recipeId"
  ) SELECT 1 WHERE NOT EXISTS (SELECT FROM result_attempts a JOIN revisions r ON r.id=a.simulation_preset_revision_id
      JOIN polar_analysis_targets t ON t.id=r."targetId" WHERE a.airfoil_id=t.airfoil_id AND a.aoa_deg=0)
    AND NOT EXISTS (SELECT FROM results a JOIN revisions r ON r.id=a.simulation_preset_revision_id
      JOIN polar_analysis_targets t ON t.id=r."targetId" WHERE a.airfoil_id=t.airfoil_id AND a.aoa_deg=0
        AND (a.status IN ('queued','running','done') OR a.current_result_attempt_id IS NOT NULL OR a.current_canonical_selection_id IS NOT NULL))
    AND NOT EXISTS (SELECT FROM results a JOIN revisions r ON r.id=a.simulation_preset_revision_id
      JOIN polar_analysis_targets t ON t.id=r."targetId" WHERE a.airfoil_id=t.airfoil_id AND a.status IN ('queued','running'))
    AND NOT EXISTS (SELECT FROM sim_jobs job JOIN revisions r ON r.id=job.simulation_preset_revision_id
      JOIN polar_analysis_targets t ON t.id=r."targetId" WHERE job.airfoil_id=t.airfoil_id AND job.status IN ('pending','running'))
    AND NOT EXISTS (SELECT FROM sync_sweep_promise_points point JOIN revisions r ON r.id=point.simulation_preset_revision_id
      JOIN polar_analysis_targets t ON t.id=r."targetId" JOIN sync_sweep_promises p ON p.id=point.promise_id
      WHERE point.airfoil_id=t.airfoil_id AND point.status='active' AND p.status='active' AND p."expiresAt">clock_timestamp())`);
  requireFirstWake(free,"existing result, raw attempt or promise owns a selected polar");
  return members;
}

async function prepare(db:DB,scope:FirstWakeScope,lock:boolean,ownReview?:string,predecessorReviewSha256?:string) {
  const worker=await steadyMaintenanceBinding(db,scope.solverId,new Date(scope.expiresAt));
  requireFirstWake(worker && worker.plan.workerBuild && isFastWakeEngine(worker.capabilities.engine) &&
    worker.capabilities.fastWakeGatewayVersion===1 && worker.capabilities.solverBudgetVersion===2 &&
    worker.capabilities.meshRecoveryVersion===3 && scope.capacity<=worker.plan.cpuCapacity &&
    scope.capacity<=worker.plan.cpuBudget && scope.capacity<=worker.plan.maxActivePolarPromises,
  "current registered stock worker, bounded expiry and explicit capacity within registered limits required");
  const [existing]=await db.execute(sql`SELECT FROM progressive_first_wake_policies
    WHERE generation_id=${scope.generationId}::uuid LIMIT 1`);
  requireFirstWake(predecessorReviewSha256!==undefined || !existing,
    "generation already has a root; a separately reviewed explicit predecessor is required");
  let predecessor:FirstWakePredecessor|undefined;
  if(predecessorReviewSha256!==undefined) {
    requireFirstWake(typeof predecessorReviewSha256==="string" && SHA.test(predecessorReviewSha256),"exact predecessor review hash required");
    const previous=await readFirstWakeReview(db,predecessorReviewSha256,scope.solverId,undefined,true);
    requireFirstWake(previous,"matching immutable predecessor review required");
    const {verifyFirstWakePredecessor}=await import("./progressive-first-wake-chain");
    predecessor=await verifyFirstWakePredecessor(db,scope,predecessorReviewSha256,previous.review,
      firstWakeWorker(worker.plan,worker.capabilities));
  }
  const members=await inspectFirstWakeMembers(db,scope,lock,ownReview);
  const review={version:1 as const,policy:FIRST_WAKE_POLICY,scope,mesher:FAST_WAKE_MESHER_V1,
    worker:firstWakeWorker(worker.plan,worker.capabilities),units:members.map(m=>m.receipt),
    ...(predecessor ? {predecessor} : {})};
  return {review,reviewSha256:analysisContentHash(review),members};
}
export type FirstWakeReview=Awaited<ReturnType<typeof prepare>>["review"];

// Replaying a receipt never re-arms a list, even after its own closure.
// Opening additionally requires the existing measured idle-worker gate.
async function assertStoredPredecessor(db:DB,review:FirstWakeReview,digest:string,mode:"replay"|"open") {
  const {predecessor,scope}=review;
  if(!predecessor) return;
  const previous=await readFirstWakeReview(db,predecessor.reviewSha256,scope.solverId,undefined,true);
  requireFirstWake(previous,"matching immutable predecessor review required");
  const {verifyFirstWakePredecessor}=await import("./progressive-first-wake-chain");
  const observed=await verifyFirstWakePredecessor(db,scope,predecessor.reviewSha256,
    previous.review,review.worker,{digest,mode});
  requireFirstWake(same(observed,predecessor),"predecessor receipt changed after review");
}

export async function previewFirstWake(db:DB,input:FirstWakeScope,predecessorReviewSha256?:string) {
  const scope=validateFirstWakeScope(input);
  const {review,reviewSha256}=await prepare(db,scope,false,undefined,predecessorReviewSha256);
  return {review,reviewSha256};
}
export async function activateFirstWake(db:DB,input:FirstWakeScope,digest:string,predecessorReviewSha256?:string) {
  const scope=validateFirstWakeScope(input);
  requireFirstWake(typeof digest==="string" && SHA.test(digest),"exact reviewed digest required");
  const activate=()=>targetedDiagnosticTransaction(db,async tx=>{
    requireFirstWake(await tryProgressiveAdmissionLock(tx),"admission busy");
    await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id=${scope.campaignId}::uuid FOR UPDATE`);
    const old=await readFirstWakeReview(tx,digest,scope.solverId,undefined,true);
    if (old) {
      requireFirstWake(same(old.review.scope,scope) &&
        old.review.predecessor?.reviewSha256===predecessorReviewSha256,"review scope or explicit predecessor changed");
      await assertStoredPredecessor(tx,old.review,digest,"replay");
      return {reviewSha256:digest,activated:false,enabled:old.enabled};
    }
    await tx.execute(sql`SELECT id FROM registered_remote_solvers WHERE id=${scope.solverId}::uuid FOR UPDATE NOWAIT`);
    const {review,reviewSha256,members}=await prepare(tx,scope,true,digest,predecessorReviewSha256);
    requireFirstWake(reviewSha256===digest,"review changed; preview and review again");
    await tx.execute(sql`INSERT INTO progressive_first_wake_policies(review_sha256,generation_id,solver_id,review,expires_at,predecessor_review_sha256)
      VALUES (${digest},${scope.generationId}::uuid,${scope.solverId}::uuid,${JSON.stringify(review)}::jsonb,${scope.expiresAt}::timestamptz,
        ${predecessorReviewSha256??null})`);
    for (const [position,{receipt}] of members.entries()) await tx.execute(sql`
      INSERT INTO progressive_first_wake_grants(unit_id,target_id,work_id,review_sha256,position,recipe_id,receipt,receipt_sha256)
      VALUES (${receipt.unitId}::uuid,${receipt.targetId},${receipt.workId}::uuid,${digest},${position},${receipt.recipeId},
        ${JSON.stringify(receipt)}::jsonb,${analysisContentHash(receipt)})`);
    return {reviewSha256:digest,activated:true,enabled:true};
  });
  if(predecessorReviewSha256===undefined) return activate();
  requireFirstWake(typeof predecessorReviewSha256==="string" && SHA.test(predecessorReviewSha256),"exact predecessor review hash required");
  const {withFirstWakeDiagnostics}=await import("./progressive-first-wake-diagnostic");
  return withFirstWakeDiagnostics(db,scope.solverId,{predecessor:predecessorReviewSha256},activate);
}

export async function readFirstWakeReview(db:DB,digest:string,solverId:string,until?:Date,observation=false) {
  if (!SHA.test(digest) || !UUID.test(solverId)) return null;
  const [row]=await db.execute(sql`SELECT p.review,p.expires_at,p.predecessor_review_sha256,
      NOT EXISTS(SELECT FROM progressive_first_wake_disables d WHERE d.review_sha256=p.review_sha256)
        AND p.expires_at>clock_timestamp() AS enabled
    FROM progressive_first_wake_policies p WHERE p.review_sha256=${digest} AND p.solver_id=${solverId}::uuid`);
  if (!row || (!observation && row.enabled!==true)) return null;
  const review=row.review as FirstWakeReview;
  if (analysisContentHash(review)!==digest || review.policy!==FIRST_WAKE_POLICY || review.version!==1 ||
      review.scope.solverId!==solverId || review.mesher!==FAST_WAKE_MESHER_V1 ||
      (until && Date.parse(review.scope.expiresAt)<until.getTime())) return null;
  validateFirstWakeScope(review.scope);
  const predecessor=review.predecessor;
  if(row.predecessor_review_sha256==null ? predecessor!==undefined :
    !predecessor || predecessor.reviewSha256!==row.predecessor_review_sha256 || !SHA.test(predecessor.reviewSha256) ||
    !SHA.test(predecessor.proofSha256) || !SHA.test(predecessor.windowPlanSha256) || !UUID.test(predecessor.windowId) ||
    !Number.isInteger(predecessor.claimed) || predecessor.claimed<0 || predecessor.claimed>FIRST_WAKE_LIMIT ||
    !/^\d+\.\d{6}$/.test(predecessor.disabledAt) || !/^\d+\.\d{6}$/.test(predecessor.closedAt) ||
    Number(predecessor.disabledAt)>Number(predecessor.closedAt)) return null;
  if (!observation) {
    const [current]=await db.execute(sql`SELECT FROM progressive_generations g
      JOIN sim_campaigns c ON c.id=g.campaign_id JOIN calculation_epochs e ON e.id=g.epoch_id AND e.current
      WHERE g.id=${review.scope.generationId}::uuid AND g.status='active' AND c.status='paused'
        AND c.current_plan_revision_id=g.plan_revision_id AND g.plan_revision_id=${review.scope.planRevisionId}::uuid
        AND g.campaign_id=${review.scope.campaignId}::uuid AND g.epoch_id=${review.scope.epochId}::uuid
        AND g.scope_signature=${review.scope.scopeSignature} AND NOT g.benchmark_only
        AND g.retained_benchmark_campaign_id IS NULL`);
    if (!current) return null;
  }
  const grants=await db.execute(sql`SELECT position,unit_id,work_id,target_id,recipe_id,receipt,receipt_sha256 FROM progressive_first_wake_grants
    WHERE review_sha256=${digest} ORDER BY position LIMIT 49`);
  if (grants.length!==review.units.length || grants.length!==review.scope.unitIds.length || grants.some((g,i)=>
      g.position!==i || g.unit_id!==review.scope.unitIds[i] || g.unit_id!==review.units[i].unitId ||
      g.work_id!==review.units[i].workId || g.target_id!==review.units[i].targetId || g.recipe_id!==review.units[i].recipeId ||
      !same(g.receipt,review.units[i]) || analysisContentHash(g.receipt)!==g.receipt_sha256)) return null;
  return {review,enabled:row.enabled===true};
}
export async function disableFirstWake(db:DB,digest:string,solverId:string) {
  return targetedDiagnosticTransaction(db,async tx=>{
    requireFirstWake(await readFirstWakeReview(tx,digest,solverId,undefined,true),"matching immutable review required");
    await tx.execute(sql`SELECT review_sha256 FROM progressive_first_wake_policies WHERE review_sha256=${digest} FOR UPDATE`);
    const rows=await tx.execute(sql`INSERT INTO progressive_first_wake_disables(review_sha256)
      VALUES (${digest}) ON CONFLICT DO NOTHING RETURNING review_sha256`);
    return {reviewSha256:digest,disabled:rows.length===1,enabled:false};
  });
}

export async function assertFirstWakeOpening(db:DB,digest:string,solverId:string,until:Date) {
  const stored=await readFirstWakeReview(db,digest,solverId,until);
  requireFirstWake(stored,"matching enabled first-attempt review required");
  await assertStoredPredecessor(db,stored.review,digest,"open");
  const {review}=stored;
  await inspectFirstWakeMembers(db,review.scope,false,digest);
  const [opened]=await db.execute(sql`SELECT id FROM registered_short_work_only_windows
    WHERE plan->>'firstWakeReviewSha256'=${digest} LIMIT 1`);
  requireFirstWake(!opened,"a first-attempt list can open only once");
}

/** A short savepoint keeps a contended or changed nomination from leaking a
 * partial lease. No archive reads or demand creation occur inside admission. */
export async function tryFirstWakeGrant(db:DB,digest:string,solverId:string,unitId:string,
  select:(tx:DB)=>Promise<Record<string,unknown>|undefined>) {
  return db.transaction(async raw=>{
    const tx=raw as unknown as DB;
    if (!await firstWakeHasRoom(tx,digest,true)) return null;
    const stored=await readFirstWakeReview(tx,digest,solverId);
    if (!stored || !stored.review.scope.unitIds.includes(unitId)) return null;
    const selected=await select(tx);
    if (!selected || selected.attempts!==0 || selected.remaining_active_seconds!==900 ||
        selected.recovery_plan_id || selected.recovery_parent_job_id || selected.local_step_policy_id ||
        selected.publication_recovery || selected.budget_extension_id) return null;
    const [member]=await inspectFirstWakeMembers(tx,{...stored.review.scope,unitIds:[unitId]},true,digest);
    requireFirstWake(same(member.receipt,stored.review.units.find(u=>u.unitId===unitId)),"nomination or immutable setup changed before claim");
    return {...selected,recipe:member.variant,wake:true};
  });
}
