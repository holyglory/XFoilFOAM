import { createHash } from "node:crypto";
import { sql, type SQL, type SQLWrapper } from "drizzle-orm";
import type { GasThermodynamicModel } from "@aerodb/core";
import {
  FAST_FINITE_D_RECIPE, isFastFiniteDRequest, usesFastFiniteD,
  FAST_RHO_TAIL_RECIPE, FAST_RHO_TAIL_RECIPE_V2, isFastRhoTailRequestV1, isFastRhoTailRequestV2, usesFastRhoTail,
  FAST_GAS_SELECTOR_RECIPE, FAST_GAS_SELECTOR_RECIPE_V2, isFastGasSelectorRequestV1, isFastGasSelectorRequestV2, usesFastGasSelector,
} from "../../engine-client/src/fast-rho-tail";
import { validateProgressiveExecutionScope } from "../../engine-client/src/progressive-execution";
import type { PolarRequest } from "../../engine-client/src/types";
import type { DB } from "./client";
import { rhoRolloutBindingSql } from "./progressive-fast-rho-rollout-binding";

export { FAST_FINITE_D_RECIPE, FAST_RHO_TAIL_RECIPE, FAST_RHO_TAIL_RECIPE_V2, FAST_GAS_SELECTOR_RECIPE, FAST_GAS_SELECTOR_RECIPE_V2 };

// These families share the stock gas controls but have disjoint authority,
// recipes, worker probes and physical eligibility. Table names are fixed here,
// never derived from operator arguments or a submitted request.
export const REGISTERED_RHO_COHORT = "paused-fast-rho-cohort-v4";
export const REGISTERED_RHO_COMPACT = "paused-fast-rho-compact-v5";
export const REGISTERED_FINITE_D = "paused-fast-finite-d-v6";
export type RhoCohortPolicy = typeof REGISTERED_FINITE_D | typeof REGISTERED_RHO_COHORT | typeof REGISTERED_RHO_COMPACT;
export function isRhoCohortPolicy(value: unknown): value is RhoCohortPolicy {
  return value===REGISTERED_FINITE_D || value===REGISTERED_RHO_COHORT || value===REGISTERED_RHO_COMPACT;
}
export type RhoTailKind = "finite_d" | "rho_tail" | "rho_tail_v2";
export type RhoPilotKind = RhoTailKind | "gas_selector" | "gas_selector_v2";

export function cohortKind(policy: RhoCohortPolicy): RhoTailKind {
  return policy===REGISTERED_FINITE_D ? "finite_d" : policy===REGISTERED_RHO_COMPACT ? "rho_tail_v2" : "rho_tail";
}

export function rhoTailRecipeVersion(recipeId: unknown): 1 | 2 | undefined {
  return recipeId === FAST_RHO_TAIL_RECIPE_V2 ? 2 : recipeId === FAST_RHO_TAIL_RECIPE ? 1 : undefined;
}

export function rhoTailRequestVersion(request: PolarRequest): 1 | 2 | undefined {
  if (request.solver?.fast_rho_tail_version===2) return isFastRhoTailRequestV2(request) ? 2 : undefined;
  return isFastRhoTailRequestV1(request) ? 1 : undefined;
}

export function gasSelectorRecipeVersion(recipeId: unknown): 1 | 2 | undefined {
  return recipeId === FAST_GAS_SELECTOR_RECIPE_V2 ? 2 : recipeId === FAST_GAS_SELECTOR_RECIPE ? 1 : undefined;
}

export function gasSelectorRequestVersion(request: PolarRequest): 1 | 2 | undefined {
  return isFastGasSelectorRequestV2(request) ? 2 : isFastGasSelectorRequestV1(request) ? 1 : undefined;
}

export function rhoPilot(kind: RhoPilotKind) {
  const selector = kind === "gas_selector" || kind === "gas_selector_v2";
  const v2 = kind === "gas_selector_v2" || kind === "rho_tail_v2";
  const prefix = selector ? "progressive_fast_gas_selector" : "progressive_fast_rho_tail";
  return {
    policies: sql.identifier(prefix + "_policies"), grants: sql.identifier(prefix + "_grants"),
    disables: sql.identifier(prefix + "_disables"), claims: sql.identifier(prefix + "_claims"),
    version: v2 ? 2 as const : 1 as const,
    recipe: kind==="finite_d" ? FAST_FINITE_D_RECIPE : selector ? (v2 ? FAST_GAS_SELECTOR_RECIPE_V2 : FAST_GAS_SELECTOR_RECIPE)
      : (v2 ? FAST_RHO_TAIL_RECIPE_V2 : FAST_RHO_TAIL_RECIPE),
    capability: kind==="finite_d" ? "fastFiniteDVersion" as const : selector ? (v2 ? "fastGasSelectorV2Version" as const : "fastGasSelectorVersion" as const)
      : (v2 ? "fastRhoTailV2Version" as const : "fastRhoTailVersion" as const),
    selector,
  };
}
export class RhoTailAuthorityError extends Error {}
export const RHO_TAIL_LIMIT = 8;

// Source air audit 92e5e597. Match the physical coefficients, never the
// attribution string or a rounded Mach. The native validator uses the same
// 37 network-order doubles, including the two model domains.
export function reviewedRhoAir(gas?: GasThermodynamicModel | null) {
  if (gas?.equation_of_state !== "perfect_gas" || gas.heat_capacity_model !== "nasa7" ||
      gas.transport_model !== "polynomial" || !gas.nasa7 || !gas.polynomial_transport) return false;
  const c = gas.nasa7, t = gas.polynomial_transport;
  const values = [gas.gas_constant, c.minimum_temperature_k, c.common_temperature_k,
    c.maximum_temperature_k, c.entropy_reference_pressure_pa, ...c.low_coefficients, ...c.high_coefficients,
    t.minimum_temperature_k, t.maximum_temperature_k, ...t.dynamic_viscosity_coefficients,
    ...t.thermal_conductivity_coefficients];
  if (values.length !== 37 || !values.every(Number.isFinite)) return false;
  const bytes = Buffer.alloc(values.length * 8);
  values.forEach((value,i) => bytes.writeDoubleBE(value!, i*8));
  return createHash("sha256").update(bytes).digest("hex") ===
    "2fc72e3e9208e931ca2acf3143c4e1411a5bddffaea73cf27c6085f8877bfce1";
}

// Compare both coordinates, then exclude a closing vertical segment even
// when the first vertex was repeated. See closedFastGasGeometry on the wire.
export function closedFastGasTipSql(geometry: SQL) {
  return sql`((${geometry})->0=(${geometry})->-1
    AND (${geometry})#>'{1,0}' < (${geometry})#>'{0,0}'
    AND (${geometry})#>'{-2,0}' < (${geometry})#>'{0,0}')`;
}

export function rhoTailRecipeSql(original: SQL, kind: RhoPilotKind = "rho_tail") {
  return sql`jsonb_set(jsonb_set(${original},'{recipe_id}',to_jsonb(${rhoPilot(kind).recipe}::text),false),
    '{solver,nIterations}','2300'::jsonb,false)`;
}

// The bounded grant set drives this query. Exclude live reservations even
// from local, short-window and same-target fills. Disable/expiry restores
// ordinary admission of unspent units without touching already leased work.
export function rhoTailOffersSql(solverId?: string, kind: RhoPilotKind = "rho_tail") {
  // Neither V5 nor ordinary rollout authority is a v3 offer or a preferred head.
  if (kind==="rho_tail_v2" || kind==="finite_d") return sql`SELECT NULL::uuid AS unit_id WHERE false`;
  const pilot = rhoPilot(kind);
  return sql`SELECT permit.unit_id FROM ${pilot.policies} policy
    JOIN ${pilot.grants} permit USING(review_sha256)
    LEFT JOIN ${pilot.claims} spent USING(unit_id)
    WHERE spent.unit_id IS NULL AND policy.expires_at>statement_timestamp()
      ${solverId ? sql`AND policy.solver_id=${solverId}::uuid` : sql``}
      AND NOT EXISTS (SELECT FROM ${pilot.disables} closed
        WHERE closed.review_sha256=policy.review_sha256)`;
}

// Durable v4/v5 provenance. A disable/expiry closes starts, never the ability to
// settle a real execution. The job exists only after the first recipe bind.
export function rhoCohortBindingSql(token: SQL, u: SQLWrapper, w: SQLWrapper, g: SQLWrapper,
                                     recipeId?: SQL, solverId?: SQL, kind: RhoTailKind = "rho_tail") {
  const finite = kind==="finite_d", compact = finite || kind==="rho_tail_v2";
  return sql`EXISTS (SELECT FROM progressive_fast_rho_cohort_members rc
    JOIN progressive_fast_rho_cohorts rc_policy USING(review_sha256)
    JOIN registered_short_work_only_windows rc_window ON rc_window.id=rc.window_id
      AND rc_window.solver_id=rc_policy.solver_id AND rc_window.plan->>'cohortReviewSha256'=rc.review_sha256
      AND rc_window.plan->>'policy'=${finite ? REGISTERED_FINITE_D : compact ? REGISTERED_RHO_COMPACT : REGISTERED_RHO_COHORT}
      AND rc_window.plan->'version'=to_jsonb(${finite ? 6 : compact ? 5 : 4}::int)
      AND rc_policy.header->>'policy'=rc_window.plan->>'policy' AND rc_policy.header->>'recipe'=${rhoPilot(kind).recipe}
      AND rc_policy.member_hashes[rc.position+1]=rc.receipt_sha256
    JOIN progressive_cfd_attempts rc_attempt ON rc_attempt.token=rc.attempt_token AND rc_attempt.unit_id=rc.unit_id
    LEFT JOIN sim_jobs rc_job ON rc_job.id=rc_attempt.sim_job_id
    WHERE rc.unit_id=${u}.id AND rc.attempt_token=${token}
      AND rc.work_id=${u}.work_id AND rc.work_id=${w}.id AND rc.target_id=${w}.target_id AND ${w}.stage=2
      AND ${w}.generation_id=${g}.id AND rc_policy.generation_id=${g}.id AND rc_policy.plan_revision_id=${g}.plan_revision_id
      AND rc_policy.header->>'epochId'=${g}.epoch_id::text AND rc_policy.header->>'campaignId'=${g}.campaign_id::text
      AND rc.receipt @> jsonb_build_object('unitId',${u}.id,'workId',${w}.id,'targetId',${w}.target_id,
        'alpha',${u}.aoa_deg,'remainingSeconds',900)
      ${compact ? sql`AND ${finite ? sql`rc.receipt @> '{"fastFiniteDVersion":1,"speedMps":166,"alpha":0,"quota":2}'::jsonb
          AND rc_policy.header->>'engineBuild'=rc_window.plan->>'engineBuild'
          AND rc_policy.header->>'applicationSha256'=rc_window.plan->>'applicationSha256'
          AND (rc_attempt.sim_job_id IS NULL OR rc_job.request_payload->'fastFiniteD'=jsonb_build_object(
            'engineBuild',rc_policy.header->>'engineBuild','applicationSha256',rc_policy.header->>'applicationSha256'))` : sql`rc.receipt @> '{"fastRhoTailVersion":2,"speedMps":90}'::jsonb`}
        AND rc.receipt @> '{"targetYPlus":40,
          "actualMesher":"blockmesh-cgrid-finite-compact-v1","meshCacheVersion":"finite-edge-compact-v1"}'::jsonb
        AND rc_window.plan->>'generationId'=${g}.id::text AND rc_window.plan->>'planRevisionId'=${g}.plan_revision_id::text
        AND rc_window.plan->>'epochId'=${g}.epoch_id::text AND rc_window.plan->>'campaignId'=${g}.campaign_id::text
        AND rc_window.plan->>'solverId'=rc_policy.solver_id::text` : sql``}
      AND (rc_attempt.sim_job_id IS NULL OR (rc_job.request_payload->>'fastPilotWindowId'=rc.window_id::text
        AND rc_job.admission_cpu_slots=1 AND rc_attempt.execution_recipe_id=rc.receipt->>'recipeId'))
      ${recipeId ? sql`AND rc.receipt->>'recipeId'=${recipeId}` : sql``}
      ${solverId ? sql`AND rc_policy.solver_id=${solverId}` : sql``})`;
}

export function rhoTailBindingSql(token: SQL, u: SQLWrapper, w: SQLWrapper, g: SQLWrapper,
                                  recipeId?: SQL, solverId?: SQL, kind: RhoPilotKind = "rho_tail") {
  const pilot = rhoPilot(kind);
  if (kind==="finite_d") return rhoCohortBindingSql(token,u,w,g,recipeId,solverId,kind);
  if (kind==="rho_tail_v2") return sql`(${rhoCohortBindingSql(token,u,w,g,recipeId,solverId,kind)}
    OR ${rhoRolloutBindingSql(token,u,w,g,recipeId,solverId)})`;
  const singleList = sql`EXISTS (SELECT FROM ${pilot.claims} spent
    JOIN ${pilot.grants} permit USING(unit_id)
    JOIN ${pilot.policies} policy USING(review_sha256)
    WHERE spent.unit_id=${u}.id AND spent.attempt_token=${token}
      AND ${w}.stage=2 AND ${u}.work_id=${w}.id AND ${w}.generation_id=${g}.id
      AND policy.review->>'recipe'=${pilot.recipe}
      AND policy.generation_id=${g}.id AND policy.plan_revision_id=${g}.plan_revision_id
      AND policy.review#>>'{scope,epochId}'=${g}.epoch_id::text
      AND policy.review#>>'{scope,campaignId}'=${g}.campaign_id::text
      AND policy.review->'units'->permit.position @> jsonb_build_object(
        'unitId',${u}.id,'workId',${w}.id,'targetId',${w}.target_id,'alpha',${u}.aoa_deg,
        'recipeId',permit.recipe_id,'remainingSeconds',900)
      ${recipeId ? sql`AND permit.recipe_id=${recipeId}` : sql``}
      ${solverId ? sql`AND policy.solver_id=${solverId}` : sql``})`;
  return kind==="rho_tail" ? sql`(${singleList} OR ${rhoCohortBindingSql(token,u,w,g,recipeId,solverId)})` : singleList;
}

// Keep this separate from the source-pinned checkpoint authority. Replays
// consult the immutable claim, never the current switch or expiry.
export async function assertRhoTailExecutionOwner(
  db: DB, input: {request: PolarRequest; scope: unknown; remoteSolverId?: string},
) {
  const request = input.request;
  const selector = usesFastGasSelector(request);
  const finite = usesFastFiniteD(request);
  if (!selector && !finite && !usesFastRhoTail(request)) return;
  const version = finite ? (isFastFiniteDRequest(request) ? 1 : undefined) : selector ? gasSelectorRequestVersion(request) : rhoTailRequestVersion(request);
  const kind = finite ? "finite_d" : selector ? (version===2 ? "gas_selector_v2" : "gas_selector") : (version===2 ? "rho_tail_v2" : "rho_tail");
  const label = finite ? "FAST finite D" : selector ? "FAST gas selector" : "FAST rho tail";
  const scope = validateProgressiveExecutionScope(request,input.scope);
  if (!input.remoteSolverId || !version || (selector && usesFastRhoTail(request)) || !reviewedRhoAir(request.fluid?.gas) ||
      scope.stage!==2 || scope.units.length!==1 || scope.continuation || scope.units[0].activeBudgetSeconds!==900)
    throw new RhoTailAuthorityError(`${label} requires one registered cold 900-second attempt`);
  const owner = scope.units[0];
  const [row] = await db.execute(sql`
    SELECT unit.id FROM progressive_cfd_units unit
    JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN progressive_generation_targets sealed ON sealed.generation_id=generation.id AND sealed.target_id=work.target_id
    JOIN polar_analysis_targets target ON target.id=sealed.target_id
    JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id AND attempt.token=${owner.token}::uuid
    JOIN progressive_cfd_execution_recipes executed ON executed.id=attempt.execution_recipe_id
    JOIN simulation_preset_revisions revision ON revision.id=executed.execution_revision_id
    WHERE unit.id=${owner.unitId}::uuid AND unit.aoa_deg=${owner.alpha}
      AND (attempt.sim_job_id IS NULL OR attempt.sim_job_id=${scope.executionId}::uuid)
      AND generation.id=${scope.generationId}::uuid AND generation.epoch_id=${scope.epochId}::uuid
      AND work.target_id=${scope.targetId} AND target.mach>0 AND target.mach<0.5
      AND target.physical->'geometry'=${JSON.stringify(request.airfoil.points)}::jsonb
      AND target.physical#>'{flow,speedMps}'=to_jsonb(${request.speeds![0]}::float8)
      AND target.physical#>'{reference,referenceLengthM}'=to_jsonb(${request.chord_lengths![0]}::float8)
      AND target.physical#>'{flow,density}'=to_jsonb(${request.fluid!.density ?? null}::float8)
      AND target.physical#>'{flow,kinematicViscosity}'=to_jsonb(${request.fluid!.kinematic_viscosity ?? null}::float8)
      AND target.physical->'boundary'=jsonb_build_object(
        'sandGrainHeight',${request.roughness?.sand_grain_height ?? null}::float8,
        'roughnessConstant',${request.roughness?.roughness_constant ?? null}::float8,
        'turbulenceIntensity',${request.solver?.turbulence?.intensity ?? null}::float8,
        'viscosityRatio',${request.solver?.turbulence?.viscosity_ratio ?? null}::float8)
      AND executed.id=${scope.recipeId} AND executed.source_revision_id=sealed.revision_id
      AND executed.recipe=${rhoTailRecipeSql(sql`unit.recipe`,kind)}
      AND ${finite ? sql`revision.snapshot#>'{solver,fastFiniteDVersion}'='1'::jsonb
        AND NOT (revision.snapshot->'solver' ?| ARRAY['fastGasSelectorVersion','fastRhoTailVersion'])
        AND unit.aoa_deg=0` : selector ? sql`revision.snapshot#>'{solver,fastGasSelectorVersion}'=to_jsonb(${version ?? null}::int)
        AND NOT (revision.snapshot->'solver' ? 'fastRhoTailVersion')
        AND ${closedFastGasTipSql(sql`target.physical->'geometry'`)}`
        : sql`revision.snapshot#>'{solver,fastRhoTailVersion}'=to_jsonb(${version}::int)
        AND NOT (revision.snapshot->'solver' ? 'fastGasSelectorVersion')`}
      ${finite || kind==="rho_tail_v2" ? sql`AND target.physical#>'{flow,speedMps}'=to_jsonb(${finite ? 166 : 90}::int)
        AND revision.snapshot#>'{mesh,targetYPlus}'='40'::jsonb
        AND revision.snapshot#>>'{mesh,mesher}'='blockmesh-cgrid'
        AND polar_geometry_requires_preservation(target.physical->'geometry')` : sql``}
      AND revision.snapshot#>'{solver,nIterations}'='2300'::jsonb
      AND revision.snapshot#>'{mesh,targetYPlus}'=to_jsonb(${request.mesh!.target_y_plus!}::float8)
      AND revision.snapshot#>'{material,gasThermodynamics}'=${JSON.stringify(request.fluid!.gas)}::jsonb
      AND ${rhoTailBindingSql(sql`attempt.token`,sql`unit`,sql`work`,sql`generation`,sql`executed.id`,sql`${input.remoteSolverId}::uuid`,kind)}
  `);
  if (!row) throw new RhoTailAuthorityError(`${label} execution differs from the exact reviewed owner`);
}
