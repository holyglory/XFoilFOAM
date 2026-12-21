import { createHash } from "node:crypto";
import { sql, type SQL, type SQLWrapper } from "drizzle-orm";
import type { GasThermodynamicModel } from "@aerodb/core";
import {
  FAST_RHO_TAIL_RECIPE, isFastRhoTailRequestV1, usesFastRhoTail,
} from "../../engine-client/src/fast-rho-tail";
import { validateProgressiveExecutionScope } from "../../engine-client/src/progressive-execution";
import type { PolarRequest } from "../../engine-client/src/types";
import type { DB } from "./client";

export { FAST_RHO_TAIL_RECIPE };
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

export function rhoTailRecipeSql(original: SQL) {
  return sql`jsonb_set(jsonb_set(${original},'{recipe_id}',to_jsonb(${FAST_RHO_TAIL_RECIPE}::text),false),
    '{solver,nIterations}','2300'::jsonb,false)`;
}

// The bounded grant set drives this query. Exclude live reservations even
// from local, short-window and same-target fills. Disable/expiry restores
// ordinary admission of unspent units without touching already leased work.
export function rhoTailOffersSql(solverId?: string) {
  return sql`SELECT permit.unit_id FROM progressive_fast_rho_tail_policies policy
    JOIN progressive_fast_rho_tail_grants permit USING(review_sha256)
    LEFT JOIN progressive_fast_rho_tail_claims spent USING(unit_id)
    WHERE spent.unit_id IS NULL AND policy.expires_at>statement_timestamp()
      ${solverId ? sql`AND policy.solver_id=${solverId}::uuid` : sql``}
      AND NOT EXISTS (SELECT FROM progressive_fast_rho_tail_disables closed
        WHERE closed.review_sha256=policy.review_sha256)`;
}

export function rhoTailBindingSql(token: SQL, u: SQLWrapper, w: SQLWrapper, g: SQLWrapper,
                                  recipeId?: SQL, solverId?: SQL) {
  return sql`EXISTS (SELECT FROM progressive_fast_rho_tail_claims spent
    JOIN progressive_fast_rho_tail_grants permit USING(unit_id)
    JOIN progressive_fast_rho_tail_policies policy USING(review_sha256)
    WHERE spent.unit_id=${u}.id AND spent.attempt_token=${token}
      AND ${w}.stage=2 AND ${u}.work_id=${w}.id AND ${w}.generation_id=${g}.id
      AND policy.generation_id=${g}.id AND policy.plan_revision_id=${g}.plan_revision_id
      AND policy.review#>>'{scope,epochId}'=${g}.epoch_id::text
      AND policy.review#>>'{scope,campaignId}'=${g}.campaign_id::text
      AND policy.review->'units'->permit.position @> jsonb_build_object(
        'unitId',${u}.id,'workId',${w}.id,'targetId',${w}.target_id,'alpha',${u}.aoa_deg,
        'recipeId',permit.recipe_id,'remainingSeconds',900)
      ${recipeId ? sql`AND permit.recipe_id=${recipeId}` : sql``}
      ${solverId ? sql`AND policy.solver_id=${solverId}` : sql``})`;
}

// Keep this separate from the source-pinned checkpoint authority. Replays
// consult the immutable claim, never the current switch or expiry.
export async function assertRhoTailExecutionOwner(
  db: DB, input: {request: PolarRequest; scope: unknown; remoteSolverId?: string},
) {
  const request = input.request;
  if (!usesFastRhoTail(request)) return;
  const scope = validateProgressiveExecutionScope(request,input.scope);
  if (!input.remoteSolverId || !isFastRhoTailRequestV1(request) || !reviewedRhoAir(request.fluid?.gas) ||
      scope.stage!==2 || scope.units.length!==1 || scope.continuation || scope.units[0].activeBudgetSeconds!==900)
    throw new RhoTailAuthorityError("FAST rho tail requires one registered cold 900-second attempt");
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
      AND executed.recipe=${rhoTailRecipeSql(sql`unit.recipe`)}
      AND revision.snapshot#>'{solver,fastRhoTailVersion}'='1'::jsonb
      AND revision.snapshot#>'{solver,nIterations}'='2300'::jsonb
      AND revision.snapshot#>'{mesh,targetYPlus}'=to_jsonb(${request.mesh!.target_y_plus!}::float8)
      AND revision.snapshot#>'{material,gasThermodynamics}'=${JSON.stringify(request.fluid!.gas)}::jsonb
      AND ${rhoTailBindingSql(sql`attempt.token`,sql`unit`,sql`work`,sql`generation`,sql`executed.id`,sql`${input.remoteSolverId}::uuid`)}
  `);
  if (!row) throw new RhoTailAuthorityError("FAST rho tail execution differs from the exact reviewed owner");
}
