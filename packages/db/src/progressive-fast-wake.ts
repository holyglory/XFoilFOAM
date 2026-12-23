import { sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { paidWakeBindingSql, paidWakePolicySql, PAID_WAKE_SUCCESSOR_LIMIT } from "./progressive-fast-wake-history";
import type { DB } from "./client";
import { validateProgressiveExecutionScope } from "../../engine-client/src/progressive-execution";
import type { PolarRequest } from "../../engine-client/src/types";
import { FAST_WAKE_MESHER_V1 as FAST_WAKE_MESHER, isFastWakeRequestV1 } from "../../engine-client/src/fast-wake";
import { FastWakeAuthorityError } from "./progressive-fast-wake-identity";
import { firstWakeBindingSql } from "./progressive-first-wake";

export { FAST_WAKE_MESHER, FastWakeAuthorityError };
export const FAST_WAKE_REVIEW_LIMIT = 8;

// Probe the grant ledger first, after the campaign mutex. The empty path
// never joins the ready population. Each ID must still win a locked, exact
// ordinary admission at the current pass before the review can be spent.
export function fastWakeHeadsSql(campaignId: string, planRevisionId: string, epochId: string, solverId: string,
                                 reviewSha256?: string | null) {
  return sql`SELECT permit.unit_id FROM progressive_fast_wake_policies policy
    JOIN progressive_fast_wake_grants permit USING(review_sha256)
    WHERE policy.solver_id=${solverId}::uuid AND policy.expires_at>statement_timestamp()
      ${reviewSha256 ? sql`AND policy.review_sha256=${reviewSha256}` : sql`AND NOT (policy.review->'scope' ? 'history')`}
      AND policy.generation_id IN (SELECT id FROM progressive_generations
        WHERE campaign_id=${campaignId}::uuid AND plan_revision_id=${planRevisionId}::uuid
          AND epoch_id=${epochId}::uuid AND status='active' AND NOT benchmark_only)
      AND NOT EXISTS (SELECT FROM progressive_fast_wake_disables closed WHERE closed.review_sha256=policy.review_sha256)
      AND NOT EXISTS (SELECT FROM progressive_fast_wake_claims spent WHERE spent.unit_id=permit.unit_id)
    ORDER BY policy.expires_at,permit.unit_id LIMIT ${reviewSha256 ? PAID_WAKE_SUCCESSOR_LIMIT : FAST_WAKE_REVIEW_LIMIT}`;
}

export function fastWakeRecipeSql(recipe: SQL) {
  return sql`jsonb_set(${recipe},'{mesh,mesher}',to_jsonb(${FAST_WAKE_MESHER}::text),false)`;
}

// Index by the nominated unit only. No parent history or report reads on the
// page scan. A closed or wrong-owner grant cannot fall through as a normal
// retry on a stale ready_ids page.
export function fastWakeOfferSql(solverId?: string) {
  return sql`(SELECT (policy.generation_id=generation.id
    AND policy.review#>>'{scope,epochId}'=generation.epoch_id::text
    AND policy.review#>>'{scope,campaignId}'=generation.campaign_id::text
    AND policy.review#>>'{scope,planRevisionId}'=generation.plan_revision_id::text
    AND NOT (policy.review->'scope' ? 'history')
    AND policy.expires_at>clock_timestamp()
    ${solverId === undefined ? sql`` : solverId ? sql`AND policy.solver_id=${solverId}::uuid` : sql`AND false`}
    AND NOT EXISTS (SELECT FROM progressive_fast_wake_disables closed WHERE closed.review_sha256=policy.review_sha256)
    AND NOT EXISTS (SELECT FROM progressive_fast_wake_claims spent WHERE spent.unit_id=unit.id)
    AND NOT EXISTS (SELECT FROM progressive_publication_recoveries recovery WHERE recovery.unit_id=unit.id)
    AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=unit.id)) IS TRUE
    FROM progressive_fast_wake_grants permit JOIN progressive_fast_wake_policies policy USING(review_sha256)
    WHERE permit.unit_id=unit.id)`;
}

export function fastWakeCandidateSql(solverId: string) {
  return sql`(CASE WHEN unit.attempts=1 AND unit.state IN ('gap','pending')
    THEN coalesce(${fastWakeOfferSql(solverId)},unit.state='pending')
    ELSE unit.state='pending' END)`;
}

// After a successful claim the immutable token, not an operator's current
// switch or expiry, owns the exact recipe for replay, settlement and credit.
export function fastWakeBindingSql(
  token: SQL, unit: SQLWrapper, work: SQLWrapper, generation: SQLWrapper, recipeId?: SQL, solverId?: SQL,
) {
  return sql`(${firstWakeBindingSql(token,unit,work,generation,recipeId,solverId)} OR EXISTS (SELECT FROM progressive_fast_wake_claims spent
    JOIN progressive_fast_wake_grants permit USING(unit_id)
    JOIN progressive_fast_wake_policies policy USING(review_sha256)
    JOIN progressive_cfd_attempts parent ON parent.token=permit.parent_token AND parent.unit_id=permit.unit_id
    JOIN progressive_cfd_execution_recipes original ON original.id=parent.execution_recipe_id
    WHERE spent.unit_id=${unit}.id AND spent.attempt_token=${token}
      AND (NOT (policy.review->'scope' ? 'history') OR
        (${paidWakePolicySql(sql`policy`)} AND ${paidWakeBindingSql()}))
      AND parent.outcome='failed' AND parent.finished_at IS NOT NULL AND original.recipe=${unit}.recipe
      AND ${work}.stage=2 AND ${unit}.work_id=${work}.id AND ${work}.generation_id=${generation}.id
      AND policy.generation_id=${generation}.id
      AND policy.review#>>'{scope,epochId}'=${generation}.epoch_id::text
      AND policy.review#>>'{scope,campaignId}'=${generation}.campaign_id::text
      AND policy.review#>>'{scope,planRevisionId}'=${generation}.plan_revision_id::text
      ${recipeId ? sql`AND permit.recipe_id=${recipeId}` : sql``}
      ${solverId ? sql`AND policy.solver_id=${solverId}` : sql``}
      AND NOT EXISTS (SELECT FROM progressive_first_wake_claims first_spent WHERE first_spent.unit_id=${unit}.id)))`;
}

export async function assertFastWakeExecutionOwner(
  db: DB, input: { request: PolarRequest; scope: unknown; remoteSolverId?: string },
) {
  const request = input.request;
  const scope = validateProgressiveExecutionScope(request, input.scope);
  if (!input.remoteSolverId || scope.stage!==2 || scope.units.length!==1 || scope.continuation ||
      !isFastWakeRequestV1(request) || request.solver?.urans_fidelity!==undefined ||
      request.solver?.urans_quality_recovery!==undefined || request.solver?.rans_failure_policy!=="continue")
    throw new FastWakeAuthorityError("FAST wake execution requires a single steady registered attempt");
  const owner = scope.units[0];
  const [first] = await db.execute(sql`
    SELECT unit.id FROM progressive_cfd_units unit
    JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id AND attempt.token=${owner.token}::uuid
    JOIN progressive_cfd_execution_recipes executed ON executed.id=attempt.execution_recipe_id
    JOIN progressive_generation_targets sealed ON sealed.generation_id=generation.id AND sealed.target_id=work.target_id
    JOIN polar_analysis_targets target ON target.id=work.target_id
    JOIN simulation_preset_revisions revision ON revision.id=executed.execution_revision_id
    WHERE unit.id=${owner.unitId}::uuid AND unit.aoa_deg=${owner.alpha} AND unit.aoa_deg=0
      AND (attempt.sim_job_id IS NULL OR attempt.sim_job_id=${scope.executionId}::uuid)
      AND generation.id=${scope.generationId}::uuid AND generation.epoch_id=${scope.epochId}::uuid
      AND work.target_id=${scope.targetId} AND executed.id=${scope.recipeId}
      AND executed.source_revision_id=sealed.revision_id
      AND target.physical->'geometry'=${JSON.stringify(request.airfoil?.points)}::jsonb
      AND ${JSON.stringify(request.chord_lengths)}::jsonb=jsonb_build_array(target.physical#>'{reference,referenceLengthM}')
      AND ${JSON.stringify(request.speeds)}::jsonb='[30]'::jsonb
      AND ${JSON.stringify(request.aoa?.angles)}::jsonb='[0]'::jsonb
      AND ${JSON.stringify(request.mesh)}::jsonb='{"mesher":"blockmesh-cgrid-fast-wake-v1","n_surface":84,"n_radial":52,
        "n_wake":40,"target_y_plus":40,"farfield_radius_chords":15,"wake_length_chords":12,"span_chords":0.1}'::jsonb
      AND ${JSON.stringify(request.fluid)}::jsonb=jsonb_build_object('density',target.physical#>'{flow,density}',
        'kinematic_viscosity',target.physical#>'{flow,kinematicViscosity}')
      AND ${JSON.stringify(request.roughness)}::jsonb='{"sand_grain_height":0,"roughness_constant":0.5}'::jsonb
      AND ${JSON.stringify(request.solver)}::jsonb @> '{"flow_solver_family":"simpleFoam","n_iterations":1500,
        "force_transient":false,"transient_fallback":false,"rans_failure_policy":"continue",
        "momentum_scheme":"linearUpwind","convergence_tolerance":0.0001,"turbulence":{"model":"kOmegaSST"}}'::jsonb
      AND ${owner.activeBudgetSeconds}=900 AND ${request.resources?.case_solver_budget_seconds ?? null}=900
      AND ${firstWakeBindingSql(sql`attempt.token`,sql`unit`,sql`work`,sql`generation`,sql`executed.id`,sql`${input.remoteSolverId}::uuid`)}
  `);
  if (first) return;
  const [owned] = await db.execute(sql`
    SELECT unit.id FROM progressive_cfd_units unit
    JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id AND attempt.token=${owner.token}::uuid
    JOIN progressive_fast_wake_grants permit ON permit.unit_id=unit.id
    JOIN progressive_cfd_attempts parent ON parent.token=permit.parent_token
    JOIN progressive_remote_dispatches prior ON prior.sim_job_id=parent.sim_job_id
    JOIN progressive_cfd_execution_recipes executed ON executed.id=attempt.execution_recipe_id
    JOIN simulation_preset_revisions revision ON revision.id=executed.execution_revision_id
    JOIN progressive_generation_targets sealed ON sealed.generation_id=generation.id AND sealed.target_id=work.target_id
    JOIN polar_analysis_targets target ON target.id=sealed.target_id
    WHERE unit.id=${owner.unitId}::uuid AND unit.aoa_deg=${owner.alpha}
      AND (attempt.sim_job_id IS NULL OR attempt.sim_job_id=${scope.executionId}::uuid)
      AND generation.id=${scope.generationId}::uuid AND generation.epoch_id=${scope.epochId}::uuid
      AND work.target_id=${scope.targetId} AND target.mach>=0 AND target.mach<1
      AND target.physical->'geometry'=${JSON.stringify(request.airfoil?.points)}::jsonb
      AND ${JSON.stringify(request.mesh)}::jsonb=jsonb_set(prior.envelope#>'{request,mesh}',
        '{mesher}',to_jsonb(${FAST_WAKE_MESHER}::text),false)
      AND ${JSON.stringify(request.solver)}::jsonb - 'rans_failure_policy'
        = (prior.envelope#>'{request,solver}') - 'rans_failure_policy'
      AND executed.id=${scope.recipeId} AND executed.source_revision_id=sealed.revision_id
      AND executed.recipe=${fastWakeRecipeSql(sql`unit.recipe`)}
      AND revision.snapshot#>>'{mesh,mesher}'=${FAST_WAKE_MESHER}
      AND ${fastWakeBindingSql(sql`attempt.token`,sql`unit`,sql`work`,sql`generation`,sql`executed.id`,sql`${input.remoteSolverId}::uuid`)}
  `);
  if (!owned) throw new FastWakeAuthorityError("FAST wake execution changed its reviewed owner or recipe");
}
