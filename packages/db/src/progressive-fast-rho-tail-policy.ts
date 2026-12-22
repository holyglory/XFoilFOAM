import { PROGRESSIVE_COMPUTE_POLICY } from "@aerodb/core";
import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import { fastPassAllowsUnitSql, fastPassFrontierSql } from "./progressive-fast-pass-admission";
import {
  REGISTERED_FINITE_D, REGISTERED_RHO_COHORT, REGISTERED_RHO_COMPACT, type RhoTailKind,
  closedFastGasTipSql, rhoPilot, type RhoPilotKind, RHO_TAIL_LIMIT, reviewedRhoAir, RhoTailAuthorityError,
} from "./progressive-fast-rho-tail";
import { closedFastGasGeometry, finiteDAirProvenance, finiteRhoGeometry } from "../../engine-client/src/fast-rho-tail";
import { observedProgressiveRemoteCapabilities } from "./progressive-remote-capabilities";
import { diagnosticPhysicalTarget } from "./progressive-targeted-diagnostic-source";
import {
  type DiagnosticRow, sameDiagnosticValue as same, targetedDiagnosticTransaction,
  TARGETED_DIAGNOSTIC_SHA, TARGETED_DIAGNOSTIC_UUID,
} from "./progressive-targeted-diagnostic-state";
import { OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID } from "./solver-implementations";

export interface FastRhoTailScope {
  campaignId: string;
  generationId: string;
  planRevisionId: string;
  epochId: string;
  solverId: string;
  unitIds: readonly string[];
  expiresAt: string;
}

export type FastGasSelectorScope = FastRhoTailScope;

function requireTail(condition: unknown, reason: string): asserts condition {
  if (!condition) throw new RhoTailAuthorityError(`FAST rho tail: ${reason}`);
}

function validate(input: FastRhoTailScope) {
  requireTail(Object.keys(input).sort().join() === "campaignId,epochId,expiresAt,generationId,planRevisionId,solverId,unitIds" &&
    Array.isArray(input.unitIds) && input.unitIds.length >= 1 && input.unitIds.length <= RHO_TAIL_LIMIT &&
    new Set(input.unitIds).size === input.unitIds.length &&
    [input.campaignId,input.generationId,input.planRevisionId,input.epochId,input.solverId,...input.unitIds]
      .every(id => typeof id === "string" && TARGETED_DIAGNOSTIC_UUID.test(id)) &&
    typeof input.expiresAt === "string" && Number.isFinite(Date.parse(input.expiresAt)) &&
    new Date(input.expiresAt).toISOString() === input.expiresAt, "exact scope, 1–8 distinct units and UTC expiry required");
  return { ...input, unitIds: [...input.unitIds] };
}

async function lockScope(db: DB, scope: FastRhoTailScope) {
  const [epoch] = await db.execute(sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`);
  requireTail(epoch?.id === scope.epochId && await tryProgressiveAdmissionLock(db), "obsolete epoch or admission busy");
  const [campaign] = await db.execute(sql`SELECT id FROM sim_campaigns WHERE id=${scope.campaignId}::uuid
    AND current_plan_revision_id=${scope.planRevisionId}::uuid AND status IN ('active','attention','paused') FOR UPDATE`);
  requireTail(campaign, "obsolete plan or closed campaign");
}

// Unattempted means no attempt at all, including a no-start. Only the exact
// clean nominations at the current pass can be reviewed or claimed.
async function inspectMembers(db: DB, scope: FastRhoTailScope, lock: boolean, kind: RhoPilotKind, cohort = false, ordinary = false) {
  const finite = kind==="finite_d";
  requireTail(!finite || (cohort && !ordinary),"finite D requires a dedicated pilot");
  requireTail(kind!=="rho_tail_v2" || cohort,"compact requires a dedicated cohort");
  const pilot = rhoPilot(kind);
  const rows = await db.execute<DiagnosticRow>(sql`
    WITH ${fastPassFrontierSql(scope.epochId)}
    SELECT to_jsonb(unit) AS unit, work.target_id, generation.scope_signature,
      target.physical, target.mach, sealed.revision_id, sealed.recipes->'fast' AS original,
      revision.snapshot, page.credited, page.required, pass.quota
      ${pilot.selector || cohort ? sql`,airfoil.points AS source_points,airfoil.point_format` : sql``}
    FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
    JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
    JOIN progressive_generation_targets sealed ON sealed.generation_id=generation.id AND sealed.target_id=work.target_id
    JOIN simulation_preset_revisions revision ON revision.id=sealed.revision_id
    JOIN progressive_generation_cohort_targets member ON member.generation_id=generation.id
      AND member.target_id=work.target_id AND member.cohort='low'
    JOIN progressive_fast_pass_targets page ON page.work_id=work.id
    JOIN fast_pass_frontier pass ON pass.campaign_id=campaign.id AND NOT pass.high AND NOT pass.fast_complete
    JOIN polar_analysis_targets target ON target.id=sealed.target_id
    JOIN sim_campaign_airfoils membership ON membership.airfoil_id=target.airfoil_id AND membership.campaign_id=campaign.id
    JOIN airfoils airfoil ON airfoil.id=target.airfoil_id AND airfoil."deletedAt" IS NULL AND airfoil."archivedAt" IS NULL
    JOIN registered_remote_solvers worker ON worker.id=${scope.solverId}::uuid AND worker.revoked_at IS NULL
      AND worker.credential_version>0 AND worker.auth_token_hash IS NOT NULL
    WHERE generation.id=${scope.generationId}::uuid AND epoch.id=${scope.epochId}::uuid
      AND campaign.id=${scope.campaignId}::uuid AND campaign.current_plan_revision_id=${scope.planRevisionId}::uuid
      AND generation.plan_revision_id=campaign.current_plan_revision_id AND campaign.status IN ('active','attention','paused')
      AND (generation.status='active' OR (generation.status='paused' AND campaign.status='paused'))
      AND NOT generation.benchmark_only AND generation.retained_benchmark_campaign_id IS NULL
      AND work.stage=2 AND work.state='pending' AND work.lease_token IS NULL
      AND work.lease_owner IS NULL AND work.lease_until IS NULL
      AND unit.id=ANY(${sql.param(scope.unitIds)}::uuid[]) AND unit.state='pending' AND unit.attempts=0 AND unit.active_seconds=0
      AND unit.active_budget_seconds=900 AND unit.policy_version=${PROGRESSIVE_COMPUTE_POLICY.version}
      AND unit.error IS NULL AND unit.retry_after IS NULL AND unit.lease_token IS NULL
      AND unit.lease_owner IS NULL AND unit.lease_until IS NULL AND ${fastPassAllowsUnitSql()}
      AND ${scope.expiresAt}::timestamptz>clock_timestamp()
      AND ${scope.expiresAt}::timestamptz<=clock_timestamp()+interval '24 hours'
      AND ${pilot.selector ? sql`campaign.status='paused' AND generation.status='active'
        AND ${closedFastGasTipSql(sql`target.physical->'geometry'`)}
        AND NOT polar_geometry_requires_preservation(target.physical->'geometry')
        AND NOT EXISTS (SELECT FROM progressive_fast_rho_tail_grants conflict WHERE conflict.unit_id=unit.id)`
        : sql`polar_geometry_requires_preservation(target.physical->'geometry')`}
      ${cohort ? sql`AND ${ordinary ? sql`campaign.status IN ('active','attention')` : sql`campaign.status='paused'`}
        AND generation.status='active'
        AND NOT EXISTS (SELECT FROM progressive_fast_rho_tail_grants conflict WHERE conflict.unit_id=unit.id)
        AND NOT EXISTS (SELECT FROM progressive_fast_gas_selector_grants conflict WHERE conflict.unit_id=unit.id)` : sql``}
      ${finite ? sql`AND unit.aoa_deg=0 AND pass.quota=2 AND page.credited IN (0,1)
        AND worker.cpu_capacity=96 AND worker.cpu_budget=96
        AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_members prior
          JOIN progressive_fast_rho_cohorts c USING(review_sha256)
          WHERE prior.unit_id=unit.id AND c.header->>'policy'<>${REGISTERED_FINITE_D})` : sql``}
      ${kind==="rho_tail_v2" ? sql`AND NOT EXISTS (
        SELECT FROM progressive_fast_rho_cohort_members prior
        JOIN progressive_fast_rho_cohorts c USING(review_sha256)
        WHERE prior.unit_id=unit.id ${ordinary ? sql`` : sql`AND c.header->>'policy'<>${REGISTERED_RHO_COMPACT}`})` : sql``}
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts a WHERE a.unit_id=unit.id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans r WHERE r.unit_id=unit.id)
      AND NOT EXISTS (SELECT FROM progressive_publication_recoveries r WHERE r.unit_id=unit.id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions e WHERE e.unit_id=unit.id)
      AND NOT EXISTS (SELECT FROM progressive_diagnostic_retry_reviews r WHERE r.unit_id=unit.id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_evidence_reuses r WHERE r.successor_unit_id=unit.id)
      AND NOT EXISTS (SELECT FROM progressive_fast_wake_grants g WHERE g.unit_id=unit.id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_units sibling JOIN progressive_work other ON other.id=sibling.work_id
        WHERE other.target_id=work.target_id AND sibling.aoa_deg=unit.aoa_deg AND sibling.id<>unit.id
          AND (sibling.lease_token IS NOT NULL OR sibling.lease_owner IS NOT NULL OR sibling.lease_until IS NOT NULL
            ${finite ? sql`OR sibling.attempts<>0 OR sibling.active_seconds<>0` : sql``}
            OR sibling.state IN ('leased','complete') OR EXISTS (
              SELECT FROM progressive_cfd_attempts a WHERE a.unit_id=sibling.id)))
    ORDER BY unit.id
    ${lock ? sql`FOR UPDATE OF generation,work,unit,page FOR SHARE OF sealed,revision,target,membership,airfoil` : sql``}`);
  const byId = new Map(rows.map(row => [row.unit.id,row]));
  requireTail(rows.length===scope.unitIds.length && byId.size===rows.length,
    "requires a fresh exact low FAST nomination, active registration and current scope");
  const members = scope.unitIds.map(unitId => inspectRecipe(byId.get(unitId)!,kind,cohort));
  // One bounded input relation, including both possible execution revisions.
  const [free] = await db.execute(sql`
    WITH requested AS (
      SELECT * FROM jsonb_to_recordset(${JSON.stringify(members.map(m => m.cell))}::jsonb)
        AS cell(airfoil uuid,alpha float8,revision uuid,original text,variant text,tail_v1 text)
    ), revisions AS (
      SELECT airfoil,alpha,revision AS id FROM requested UNION ALL
      SELECT cell.airfoil,cell.alpha,r.execution_revision_id FROM requested cell
      JOIN progressive_cfd_execution_recipes r ON r.id IN (cell.original,cell.variant,cell.tail_v1)
    )
    SELECT 1 WHERE NOT EXISTS (SELECT FROM results cell JOIN revisions r ON r.id=cell.simulation_preset_revision_id
      WHERE cell.airfoil_id=r.airfoil AND cell.aoa_deg=r.alpha
        AND (cell.current_result_attempt_id IS NOT NULL OR cell.current_canonical_selection_id IS NOT NULL
          OR cell.status IN ('queued','running','done')))
    ${finite ? sql`AND NOT EXISTS (SELECT FROM result_attempts paid JOIN revisions r
      ON r.id=paid.simulation_preset_revision_id WHERE paid.airfoil_id=r.airfoil AND paid.aoa_deg=r.alpha)` : sql``}
    AND NOT EXISTS (SELECT FROM sync_sweep_promise_points point JOIN revisions r ON r.id=point.simulation_preset_revision_id
      JOIN sync_sweep_promises promise ON promise.id=point.promise_id
      WHERE point.airfoil_id=r.airfoil AND point.aoa_deg=r.alpha
        AND point.status='active' AND promise.status='active' AND promise."expiresAt">clock_timestamp())`);
  requireTail(free, "another execution, promise or result owns this angle");
  return members;
}

function inspectRecipe(row: DiagnosticRow, kind: RhoPilotKind, cohort: boolean) {
  const pilot = rhoPilot(kind);
  const { unit, physical, snapshot } = row;
  const unitId = String(unit.id);
  if (cohort) requireTail(Array.isArray(row.source_points) &&
    same(row.source_points.map(point => [point.x,point.y]),physical.geometry) &&
    !Object.hasOwn(snapshot.solver,"fastFiniteDVersion") && !Object.hasOwn(snapshot.solver,"fastRhoTailVersion") && !Object.hasOwn(snapshot.solver,"fastGasSelectorVersion"),
  "cohort requires unchanged source geometry and ordinary solver settings");
  if (pilot.selector) {
    requireTail(closedFastGasGeometry(physical.geometry) && (pilot.version!==2 || physical.geometry.length>=5) &&
      Array.isArray(row.source_points) &&
      same(row.source_points.map(point => [point.x, point.y]), physical.geometry) &&
      !Object.hasOwn(snapshot.solver, "fastRhoTailVersion") && !Object.hasOwn(snapshot.solver, "fastGasSelectorVersion"),
    "selector requires the exact original closed geometry and ordinary source setup");
  }
  const { recipe } = unit;
  const { solver, mesh } = recipe;
  const { flow } = physical;
  requireTail(physical.derived.mach===row.mach && row.mach>0 && row.mach<0.5 &&
    [90,166].includes(flow.speedMps) && flow.temperatureK===288.15 && flow.pressurePa===101325 &&
    reviewedRhoAir(snapshot.material?.gasThermodynamics) &&
    analysisContentHash(physical)===row.target_id && diagnosticPhysicalTarget(physical,snapshot)===row.target_id &&
    physical.transition.model==="fully_turbulent" &&
    snapshot.engine?.implementationId===OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID &&
    (snapshot.scheduling.solverProcesses==null || snapshot.scheduling.solverProcesses===1),
  "physical target, implementation or tested air envelope changed");
  requireTail(["openfoam-fast-v1","openfoam-fast-wall-v2"].includes(recipe.recipe_id) &&
    same(recipe,{ ...row.original, selection: {
      solver: "rhoSimpleFoam", reason: "compressible_or_unknown_sonic_margin", pressureKind: "absolute",
    }, turbulentPrandtl: 0.85 }) && !("publication" in recipe) && !("timeCoordinate" in recipe) &&
    !("compressibleFarfieldBoundary" in recipe) && solver.nIterations===1500 &&
    solver.turbulenceModel==="kOmegaSST" && solver.momentumScheme==="linearUpwind" &&
    solver.convergenceTolerance===1e-4 && solver.localTimeStepSmoothing==null &&
    mesh.mesher==="blockmesh-cgrid" && mesh.nSurface===84 && mesh.nRadial===52 && mesh.nWake===40 &&
    [1,40].includes(mesh.targetYPlus) && mesh.spanChords===0.1 && mesh.farfieldRadiusChords===15 && mesh.wakeLengthChords===12,
  "requires the original unmodified FAST rhoSimpleFoam selection, mesh and controls");
  const finite = kind==="finite_d";
  const compact = finite || kind==="rho_tail_v2";
  // A prior gap at another angle does not spend the nominated 0° cell.
  // Nomination, remaining quota and exact angle history take precedence over ordinal.
  if (finite) requireTail(finiteDAirProvenance(snapshot.material?.gasThermodynamics?.provenance) &&
    row.point_format==="selig" && finiteRhoGeometry(physical.geometry) &&
    [0.05,0.1,0.5,1].includes(physical.reference.referenceLengthM) && unit.aoa_deg===0,
    "finite D requires the unmodified finite contour, reviewed chord and zero angle");
  if (compact) requireTail(flow.speedMps===(finite ? 166 : 90) && mesh.targetYPlus===40 &&
    same(physical.boundary,{sandGrainHeight:0,roughnessConstant:0.5,turbulenceIntensity:0.001,viscosityRatio:10}),
  finite ? "finite D requires the exact 166 m/s smooth y+40 FAST boundary" :
  "compact requires the exact 90 m/s smooth y+40 FAST boundary");
  const variant = { ...recipe, recipe_id: pilot.recipe, solver: { ...solver,nIterations:2300 } };
  const id = (values: unknown) => analysisContentHash({ sourceRevisionId: row.revision_id, recipe: values });
  const recipeId = id(variant);
  return { variant, cell: {airfoil:physical.airfoilId,alpha:unit.aoa_deg,revision:row.revision_id,
    original:id(recipe),variant:recipeId,
    ...(compact ? {tail_v1:id({...variant,recipe_id:rhoPilot("rho_tail").recipe})} : {})}, receipt: {
    ...(compact ? {...(finite ? {fastFiniteDVersion:1 as const} : {fastRhoTailVersion:2 as const}),targetYPlus:40 as const,
      actualMesher:"blockmesh-cgrid-finite-compact-v1",meshCacheVersion:"finite-edge-compact-v1"} : {}),
    unitId, workId: String(unit.work_id), targetId: String(row.target_id), alpha: Number(unit.aoa_deg),
    originalRecipeId: id(recipe), recipeId, remainingSeconds: 900, speedMps: Number(flow.speedMps),
    mach: Number(row.mach), required: Number(row.required), credited: Number(row.credited), quota: Number(row.quota),
    sourceSha256: analysisContentHash({ unit, snapshot, generation:row.scope_signature }),
  } };
}

export function inspectRhoCohort(db: DB, scope: FastRhoTailScope, lock: boolean, kind: RhoTailKind = "rho_tail") {
  return inspectMembers(db,scope,lock,kind,true);
}

// Only the already chosen ordinary head may change recipe. Reuse every
// V5 physical, history, page, quota, results and promise check under lock.
export async function inspectOrdinaryCompactUnit(db: DB, scope: Omit<FastRhoTailScope,"unitIds">, unitId:string) {
  const [member] = await inspectMembers(db,{...scope,unitIds:[unitId]},true,"rho_tail_v2",true,true);
  return member;
}

type Receipt = ReturnType<typeof inspectRecipe>["receipt"];
type Review = { recipe: string; scope: FastRhoTailScope; units: Receipt[] };

async function prepare(db: DB,scope: FastRhoTailScope,lock: boolean,kind: RhoPilotKind) {
  const units = (await inspectMembers(db,scope,lock,kind)).map(member => member.receipt);
  const review = { recipe:rhoPilot(kind).recipe,scope,units };
  return { review, reviewSha256:analysisContentHash(review) };
}

async function current(db: DB,scope: FastRhoTailScope,digest: string,kind: RhoPilotKind) {
  const pilot = rhoPilot(kind);
  requireTail(typeof digest==="string" && TARGETED_DIAGNOSTIC_SHA.test(digest),"review digest required");
  const [row] = await db.execute(sql`
    SELECT policy.review,policy.review_sha256,policy.expires_at>clock_timestamp() AND closed.review_sha256 IS NULL AS enabled
    FROM ${pilot.policies} policy LEFT JOIN ${pilot.disables} closed USING(review_sha256)
    WHERE policy.plan_revision_id=${scope.planRevisionId}::uuid`);
  if (!row) return null;
  const review = row.review as unknown as Review;
  requireTail(row.review_sha256===digest && analysisContentHash(review)===digest &&
    review.recipe===pilot.recipe && same(review.scope,scope),"different review already owns this plan");
  return { review, reviewSha256:digest, activated:false, enabled:row.enabled===true };
}

async function preview(kind: RhoPilotKind,db: DB,input: FastRhoTailScope) {
  const scope = validate(input);
  return targetedDiagnosticTransaction(db,tx => prepare(tx,scope,false,kind));
}

async function activate(kind: RhoPilotKind,db: DB,input: FastRhoTailScope,digest: string) {
  const pilot = rhoPilot(kind);
  const scope = validate(input);
  return targetedDiagnosticTransaction(db,async tx => {
    await lockScope(tx,scope);
    const replay = await current(tx,scope,digest,kind);
    if (replay) return replay;
    const {review,reviewSha256} = await prepare(tx,scope,true,kind);
    requireTail(digest===reviewSha256,"source, stage or review changed");
    await tx.execute(sql`INSERT INTO ${pilot.policies}
      (review_sha256,generation_id,plan_revision_id,solver_id,review,expires_at)
      VALUES (${digest},${scope.generationId}::uuid,${scope.planRevisionId}::uuid,${scope.solverId}::uuid,
        ${JSON.stringify(review)}::jsonb,${scope.expiresAt}::timestamptz)`);
    for (const [position,unit] of review.units.entries()) await tx.execute(sql`
      INSERT INTO ${pilot.grants}(unit_id,review_sha256,position,recipe_id)
      VALUES (${unit.unitId}::uuid,${digest},${position},${unit.recipeId})`);
    await tx.execute(sql`SELECT pg_notify('progressive_work_changed','')`);
    return { review, reviewSha256, activated:true, enabled:true };
  });
}

async function disable(kind: RhoPilotKind,db: DB,input: FastRhoTailScope,digest: string) {
  const pilot = rhoPilot(kind);
  const scope = validate(input);
  return targetedDiagnosticTransaction(db,async tx => {
    // Disable remains possible after plan/epoch replacement or expiry.
    await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id=${scope.campaignId}::uuid FOR UPDATE`);
    requireTail(await current(tx,scope,digest,kind),"no matching activation");
    const rows = await tx.execute(sql`INSERT INTO ${pilot.disables}(review_sha256)
      VALUES (${digest}) ON CONFLICT DO NOTHING RETURNING review_sha256`);
    if (rows.length) await tx.execute(sql`SELECT pg_notify('progressive_work_changed','')`);
    return {reviewSha256:digest,disabled:rows.length===1,enabled:false};
  });
}

// Separate public entry points keep operator scopes independent. The digest
// includes the versioned recipe, so a replay cannot cross families.
export const previewFastRhoTailPolicy = preview.bind(null, "rho_tail");
export const activateFastRhoTailPolicy = activate.bind(null, "rho_tail");
export const disableFastRhoTailPolicy = disable.bind(null, "rho_tail");
export const previewFastGasSelectorPolicy = preview.bind(null, "gas_selector");
export const activateFastGasSelectorPolicy = activate.bind(null, "gas_selector");
export const disableFastGasSelectorPolicy = disable.bind(null, "gas_selector");
export const previewFastGasSelectorPolicyV2 = preview.bind(null, "gas_selector_v2");
export const activateFastGasSelectorPolicyV2 = activate.bind(null, "gas_selector_v2");
export const disableFastGasSelectorPolicyV2 = disable.bind(null, "gas_selector_v2");

// Also used by direct DB claimers. An input field alone can never attest the
// selected solver, nor can a gateway-only or expired heartbeat spend a grant.
export async function rhoTailWorkerReady(db: DB,solverId: string,kind: RhoPilotKind = "rho_tail") {
  const [worker] = await db.execute(sql`
    SELECT metadata, clock_timestamp() AS checked_at FROM registered_remote_solvers
    WHERE id=${solverId}::uuid AND revoked_at IS NULL AND auth_token_hash IS NOT NULL AND credential_version>0
      AND last_heartbeat_at>clock_timestamp()-interval '2 minutes'`);
  if (!worker) return false;
  const capabilities = observedProgressiveRemoteCapabilities(worker.metadata,new Date(worker.checked_at as string | Date));
  return !!capabilities && capabilities[rhoPilot(kind).capability]===rhoPilot(kind).version &&
    (kind!=="rho_tail_v2" || (capabilities.fastRhoTailGatewayVersion===1 &&
      capabilities.fastRhoTailV2GatewayVersion===2 && capabilities.fastGasProjectionVersion===1));
}

export async function tryRhoTailGrant(db: DB,solverId: string,read: (tx: DB)=>Promise<DiagnosticRow|undefined>,
                                      kind: RhoPilotKind = "rho_tail", cohortDigest?: string) {
  if ((kind==="rho_tail_v2" || kind==="finite_d") && !cohortDigest) return null;
  const pilot = rhoPilot(kind);
  try {
    return await db.transaction(async transaction => {
      const tx = transaction as unknown as DB;
      const selected = await read(tx);
      if (!selected) return null;
      requireTail(!selected.wake && selected.stage===2 && !selected.local_step_policy_id &&
        !selected.budget_extension_id && !selected.recovery_plan_id && !selected.publication_recovery &&
        selected.attempts===0 && selected.remaining_active_seconds===900,"competing authority");
      if (cohortDigest) {
        requireTail(kind==="rho_tail" || kind==="rho_tail_v2" || kind==="finite_d","wrong cohort recipe");
        const [pin] = await tx.execute(sql`
          SELECT m.receipt,m.receipt_sha256,c.header FROM progressive_fast_rho_cohort_members m
          JOIN progressive_fast_rho_cohorts c USING(review_sha256)
          WHERE m.unit_id=${selected.id}::uuid AND m.review_sha256=${cohortDigest}
            AND c.solver_id=${solverId}::uuid
            AND c.header->>'policy'=${kind==="finite_d" ? REGISTERED_FINITE_D : kind==="rho_tail_v2" ? REGISTERED_RHO_COMPACT : REGISTERED_RHO_COHORT}
            AND c.header->>'recipe'=${pilot.recipe} AND c.member_hashes[m.position+1]=m.receipt_sha256
            AND m.attempt_token IS NULL AND c.expires_at>clock_timestamp()
            AND NOT EXISTS (SELECT FROM progressive_fast_rho_cohort_disables d WHERE d.review_sha256=c.review_sha256)
          FOR UPDATE OF m FOR SHARE OF c`);
        requireTail(pin && analysisContentHash(pin.header)===cohortDigest &&
          analysisContentHash(pin.receipt)===pin.receipt_sha256,"missing or changed cohort member");
        const [checked] = await inspectRhoCohort(tx,{...pin.header as FastRhoTailScope,unitIds:[String(selected.id)]},true,kind);
        requireTail(same(pin.receipt,checked.receipt) && await rhoTailWorkerReady(tx,solverId,kind),
          "cohort member, owner or serving worker changed");
        return {...selected,recipe:checked.variant,rhoPilot:kind};
      }
      const [row] = await tx.execute(sql`
        SELECT policy.review,policy.review_sha256,permit.position,permit.recipe_id
        FROM ${pilot.grants} permit JOIN ${pilot.policies} policy USING(review_sha256)
        WHERE permit.unit_id=${selected.id}::uuid AND policy.solver_id=${solverId}::uuid
          AND policy.expires_at>clock_timestamp() AND NOT EXISTS (
            SELECT FROM ${pilot.disables} closed WHERE closed.review_sha256=permit.review_sha256)
          AND NOT EXISTS (SELECT FROM ${pilot.claims} spent WHERE spent.unit_id=permit.unit_id)
        FOR SHARE OF permit,policy`);
      requireTail(row,"missing or closed review");
      const review = row.review as unknown as Review;
      const receipt = review.units[Number(row.position)];
      requireTail(receipt?.unitId===selected.id && receipt.recipeId===row.recipe_id &&
        review.scope.solverId===solverId && review.recipe===pilot.recipe &&
        analysisContentHash(review)===row.review_sha256,"changed review identity");
      const [checked] = await inspectMembers(tx,{...review.scope,unitIds:[receipt.unitId]},true,kind);
      requireTail(same(receipt,checked.receipt) && await rhoTailWorkerReady(tx,solverId,kind),
        "review, owner or serving worker changed");
      return { ...selected,recipe:checked.variant,rhoPilot:kind };
    });
  } catch (error) {
    if (error instanceof RhoTailAuthorityError) return null;
    throw error;
  }
}
