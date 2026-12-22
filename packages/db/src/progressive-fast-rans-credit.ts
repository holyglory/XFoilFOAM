import { NON_PHYSICAL_COEFFICIENT_LIMIT } from "@aerodb/core/polar-fit";
import { sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { requestedOrderEligibleSql } from "./steady-scheme";
import { archivedAttemptApplicationSha256Sql } from "./attempt-receipt-source";
import { localStepRecipeSql } from "./campaign-local-step-policy";
import { PROGRESSIVE_BENCHMARK_PUBLICATION } from "./progressive-recipe-policy";
import { FAST_GAS_SELECTOR_RECIPE, FAST_GAS_SELECTOR_RECIPE_V2, FAST_RHO_TAIL_RECIPE, type RhoPilotKind, closedFastGasTipSql, rhoTailBindingSql, rhoTailRecipeSql } from "./progressive-fast-rho-tail";
import { FAST_FINITE_D_RECIPE, FAST_RHO_TAIL_RECIPE_V2 } from "../../engine-client/src/fast-rho-tail";
import { rhoRolloutRuntimeSql } from "./progressive-fast-rho-rollout-binding";
import { fastWakeBindingSql, fastWakeRecipeSql, FAST_WAKE_MESHER } from "./progressive-fast-wake";
import { fastFiniteDArchivedHoldSql, fastGasSelectorArchivedHoldSql, fastRhoTailArchivedHoldSql, fastWakeArchivedHoldSql } from "./progressive-fast-wake-hold";

// Same newest-segment rule as hasAmbiguousRansForceGeneration in polar-fit.
// Retained paths survive history shortening. Bound both mantissa and exponent
// before casting an untrusted segment name to a double.
function unambiguousForces(): SQL {
  return sql`NOT EXISTS (
    WITH paths AS (
      SELECT coalesce(m[1], '') AS prefix, m[2] AS spelling, m[5] AS dialect, m[6] AS suffix,
        CASE WHEN length(m[2]) <= 64 AND
          CASE WHEN m[3] IS NULL THEN true WHEN length(m[3]) <= 4 THEN abs(m[3]::int) <= 230 ELSE false END
          THEN m[2]::double precision END AS start_t
      FROM jsonb_array_elements(
        (CASE WHEN jsonb_typeof(meta.evidence_artifacts)='array' THEN meta.evidence_artifacts ELSE '[]'::jsonb END) ||
        (CASE WHEN jsonb_typeof(meta."evidenceArtifacts")='array' THEN meta."evidenceArtifacts" ELSE '[]'::jsonb END)
      ) artifact
      CROSS JOIN LATERAL regexp_match(CASE WHEN length(artifact->>'path') <= 4096
        AND artifact->>'path' NOT LIKE '/%' AND artifact->>'path' NOT LIKE '%//%' THEN artifact->>'path' END,
        '^(.*[/])?postProcessing/forceCoeffs1/((?:[0-9]+(?:[.][0-9]*)?|[.][0-9]+)(?:[eE]([+-]?[0-9]+))?)/((coefficient|forceCoeffs)(?:_([0-9]+))?[.]dat)$') m
      WHERE (artifact->>'kind'='force_coefficients' OR artifact->>'role'='force_coefficients')
        AND length(m[4]) <= 128
    )
    SELECT FROM (SELECT *, max(start_t) OVER (PARTITION BY prefix) AS latest FROM paths) segments
    WHERE start_t=latest GROUP BY prefix
    HAVING min(spelling) <> max(spelling) OR min(dialect) <> max(dialect)
      OR bool_or(suffix IS NULL) <> bool_and(suffix IS NULL)
      OR count(DISTINCT suffix) > count(DISTINCT ltrim(suffix, '0'))
  )`;
}

// The archive owns the exact manifest member, not just another artifact on
// this result. The storage registration already verified the physical bytes.
function currentArchive(): SQL {
  return sql`EXISTS (
    SELECT FROM solver_evidence_archives ar
    JOIN solver_evidence_blobs blob ON blob.id=ar.blob_id AND blob."verifiedAt" IS NOT NULL
    JOIN solver_evidence_artifact_members member ON member.archive_id=ar.id
      AND member.member_path='evidence_manifest.json'
    JOIN solver_evidence_artifacts manifest ON manifest.id=member.artifact_id AND manifest.kind='manifest'
      AND manifest.result_id=ar.result_id AND manifest.result_attempt_id=ar.result_attempt_id
      AND manifest.sha256 ~ '^[0-9a-f]{64}$' AND manifest.byte_size>0
    WHERE ar.result_attempt_id=fr_raw.id AND ar.result_id=fr_raw.result_id AND ar.state='current'
  )`;
}

/** One indexed witness per eligible stage-2 unit. The caller owns campaign,
 * epoch, plan, speed cohort and requested-angle admission. A generation may
 * have advanced to precise while the original FAST attempt remains accepted.
 *
 * Settlement (or adoption) authenticates the inline application digest and
 * physical stop before completing the unit. Rebind the immutable receipts
 * here. Shortened history also needs its verified original application hash.
 * PostgreSQL's jsonb::text digest is not the application digest. */
export function fastRansCreditSql(unit = "unit", work = "work", generation = "generation"): SQL {
  const u = sql.identifier(unit);
  const w = sql.identifier(work);
  const g = sql.identifier(generation);
  return sql`EXISTS (
    SELECT 1 FROM (
      SELECT direct.token, direct.sim_job_id, direct.execution_recipe_id, direct.unit_id, ${g}.id AS generation_id,
        ${u}.recipe AS source_recipe, ${g}.plan_revision_id AS source_plan, NULL::uuid AS source_revision,
        NULL::uuid AS pinned_result, NULL::text AS pinned_signature
      FROM progressive_cfd_attempts direct
      WHERE direct.unit_id=${u}.id AND direct.outcome='complete' AND direct.finished_at IS NOT NULL
      UNION ALL
      SELECT adopted.token, adopted.sim_job_id, adopted.execution_recipe_id, adopted.unit_id, reuse.source_generation_id,
        prior.recipe, prior_gen.plan_revision_id, prior_scope.revision_id, reuse.source_result_attempt_id, reuse.source_evidence_signature
      FROM progressive_cfd_evidence_reuses reuse
      JOIN progressive_cfd_attempts adopted ON adopted.token=reuse.source_attempt_token
        AND adopted.execution_recipe_id=reuse.source_execution_recipe_id
        AND adopted.outcome<>'running' AND adopted.finished_at IS NOT NULL
      JOIN progressive_cfd_units prior ON prior.id=adopted.unit_id AND prior.aoa_deg=${u}.aoa_deg
        AND prior.lease_token IS NULL AND prior.lease_owner IS NULL AND prior.lease_until IS NULL
      JOIN progressive_work prior_work ON prior_work.id=prior.work_id AND prior_work.stage=2
        AND prior_work.generation_id=reuse.source_generation_id AND prior_work.target_id=${w}.target_id
      JOIN progressive_generations prior_gen ON prior_gen.id=prior_work.generation_id
        AND prior_gen.id<>${g}.id AND prior_gen.epoch_id=${g}.epoch_id
        AND prior_gen.campaign_id=${g}.campaign_id AND NOT prior_gen.benchmark_only
        AND prior_gen.status IN ('complete','cancelled','attention')
      JOIN progressive_generation_targets prior_scope ON prior_scope.generation_id=prior_gen.id
        AND prior_scope.target_id=prior_work.target_id AND prior.aoa_deg=ANY(prior_scope.angles)
        AND prior.recipe - 'selection' - 'turbulentPrandtl'=prior_scope.recipes->'fast'
      WHERE reuse.successor_unit_id=${u}.id
        AND NOT EXISTS (SELECT FROM progressive_cfd_attempts live WHERE live.unit_id=prior.id AND live.outcome='running')
    ) fr_owner
    JOIN progressive_cfd_evidence fr_ev ON fr_ev.attempt_token=fr_owner.token
      AND (fr_owner.pinned_result IS NULL OR (fr_ev.result_attempt_id=fr_owner.pinned_result
        AND fr_ev.evidence_signature=fr_owner.pinned_signature))
    JOIN progressive_generation_targets fr_scope ON fr_scope.generation_id=${g}.id
      AND fr_scope.target_id=${w}.target_id
    JOIN polar_analysis_targets fr_target ON fr_target.id=fr_scope.target_id
    JOIN progressive_cfd_execution_recipes fr_recipe ON fr_recipe.id=fr_owner.execution_recipe_id
      AND fr_recipe.source_revision_id=fr_scope.revision_id
      AND (fr_owner.pinned_result IS NULL OR (fr_recipe.source_revision_id=fr_owner.source_revision AND fr_recipe.recipe=${u}.recipe))
    LEFT JOIN progressive_cfd_local_step_claims fr_step ON fr_step.attempt_token=fr_owner.token
    JOIN simulation_preset_revisions fr_rev ON fr_rev.id=fr_recipe.execution_revision_id
    JOIN result_attempts fr_raw ON fr_raw.id=fr_ev.result_attempt_id AND fr_raw.sim_job_id=fr_owner.sim_job_id
      AND fr_raw.simulation_preset_revision_id=fr_rev.id AND fr_raw.airfoil_id=fr_target.airfoil_id
      AND fr_raw.aoa_deg=${u}.aoa_deg AND fr_raw.solver_implementation_id=fr_rev.solver_implementation_id
    JOIN result_classifications fr_class ON fr_class.result_attempt_id=fr_raw.id
      AND fr_class.airfoil_id=fr_raw.airfoil_id AND fr_class.simulation_preset_revision_id=fr_rev.id
      AND fr_class.aoa_deg=fr_raw.aoa_deg AND fr_class.state='accepted' AND fr_class.superseded_by_result_id IS NULL
      AND (fr_class.regime IS NULL OR fr_class.regime='rans')
    JOIN sim_jobs fr_job ON fr_job.id=fr_owner.sim_job_id AND fr_job.engine_job_id=fr_raw.engine_job_id
      AND fr_job.engine_job_id=fr_job.id::text AND fr_job.campaign_id=${g}.campaign_id
      AND fr_job.airfoil_id=fr_target.airfoil_id AND fr_job.simulation_preset_revision_id=fr_rev.id
      AND fr_job.solver_implementation_id=fr_rev.solver_implementation_id AND fr_job.bc_ids @> jsonb_build_array(fr_raw.bc_id)
    JOIN progressive_cfd_execution_stops fr_stop ON fr_stop.sim_job_id=fr_job.id
      AND fr_stop.engine_job_id=fr_job.engine_job_id AND fr_stop.epoch_id=${g}.epoch_id
    LEFT JOIN progressive_remote_dispatches fr_dispatch ON fr_dispatch.sim_job_id=fr_job.id
    LEFT JOIN progressive_remote_evidence_receipts fr_remote ON fr_remote.result_attempt_id=fr_raw.id
    CROSS JOIN LATERAL jsonb_to_record(CASE WHEN jsonb_typeof(fr_job.request_payload)='object'
      THEN fr_job.request_payload END) issued("engineRequest" jsonb, progressive jsonb)
    CROSS JOIN LATERAL jsonb_to_record(CASE WHEN jsonb_typeof(fr_raw.evidence_payload)='object'
      THEN fr_raw.evidence_payload END) meta(fidelity text, mesh_recovery_version jsonb,
        aoa_deg jsonb, cl jsonb, cd jsonb, cm jsonb, converged jsonb, unsteady jsonb, stalled jsonb,
        error jsonb, failure_disposition text, method_key text,
        evidence_artifacts jsonb, "evidenceArtifacts" jsonb, solver_active_seconds jsonb, fast_wake_hold_guard jsonb)
    WHERE ${u}.work_id=${w}.id AND ${w}.generation_id=${g}.id AND ${w}.stage=2 AND NOT ${g}.benchmark_only
      AND ${u}.state='complete' AND ${u}.purpose IN ('initial','adaptive')
      AND ${u}.lease_token IS NULL AND ${u}.lease_owner IS NULL AND ${u}.lease_until IS NULL
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts live WHERE live.unit_id=${u}.id AND live.outcome='running')
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts live WHERE live.sim_job_id=fr_job.id AND live.outcome='running')
      AND fr_raw.status='done' AND fr_raw.source='solved' AND fr_raw.regime='rans' AND fr_raw.method_key='openfoam.rans'
      AND fr_raw.valid_for_polar AND fr_raw.converged AND NOT fr_raw.stalled AND NOT fr_raw.unsteady AND fr_raw.error IS NULL
      AND abs(fr_raw.cl)<=${NON_PHYSICAL_COEFFICIENT_LIMIT} AND abs(fr_raw.cm)<=${NON_PHYSICAL_COEFFICIENT_LIMIT}
      AND fr_raw.cd>0 AND fr_raw.cd<'Infinity'
      AND coalesce(meta.fidelity,'rans')='rans' AND meta.solver_active_seconds=to_jsonb(fr_ev.solver_active_seconds)
      AND (meta.aoa_deg IS NULL OR meta.aoa_deg=to_jsonb(fr_raw.aoa_deg))
      AND meta.cl=to_jsonb(fr_raw.cl) AND meta.cd=to_jsonb(fr_raw.cd) AND meta.cm=to_jsonb(fr_raw.cm)
      AND meta.converged='true'::jsonb AND meta.unsteady='false'::jsonb AND coalesce(meta.stalled,'false'::jsonb)='false'::jsonb
      AND meta.error IS NULL AND coalesce(meta.failure_disposition,'none')='none'
      AND coalesce(meta.method_key,'openfoam.rans')='openfoam.rans'
      AND (progressive_preserves_source_geometry(jsonb_build_object('mesh_recovery_version',meta.mesh_recovery_version))
        OR NOT polar_geometry_requires_preservation(fr_target.physical->'geometry'))
      AND ${unambiguousForces()}
      AND ${requestedOrderEligibleSql(sql`fr_raw.id`)}
      AND ${currentArchive()}
      AND (fr_raw.evidence_archive_id IS NULL OR
        ${archivedAttemptApplicationSha256Sql(sql`fr_raw`)}=fr_ev.evidence_signature)
      AND EXISTS (
        SELECT FROM results cell WHERE cell.id=fr_raw.result_id AND cell.airfoil_id=fr_raw.airfoil_id AND cell.bc_id=fr_raw.bc_id
          AND cell.simulation_preset_revision_id=fr_rev.id AND cell.aoa_deg=fr_raw.aoa_deg
          AND (cell.current_result_attempt_id IS DISTINCT FROM fr_raw.id OR cell.status='done')
          AND NOT EXISTS (SELECT FROM result_classifications veto WHERE veto.result_id=cell.id
            AND cell.current_result_attempt_id=fr_raw.id
            AND (veto.state<>'accepted' OR veto.superseded_by_result_id IS NOT NULL OR veto.regime<>'rans'))
        -- Keep this primary-key lookup correlated to the proven attempt.
        -- Pulling results into the outer join can repeat every dispatch,
        -- manifest and hold proof once per unrelated result.
        OFFSET 0
      )
      AND NOT EXISTS (SELECT FROM result_review_verdicts review WHERE review.result_id=fr_raw.result_id
        AND review."revokedAt" IS NULL AND review.verdict IN ('exclude','defer'))
      AND fr_job.status IN ('done','failed','cancelled') AND fr_job."ingestedAt" IS NOT NULL
      AND (fr_job.engine_state IS NULL OR fr_job.engine_state IN ('completed','failed','cancelled'))
      AND (fr_job.ingest_lease_token IS NULL OR fr_job.ingest_lease_expires_at IS NOT NULL)
      AND (fr_job.ingest_lease_expires_at IS NULL OR fr_job.ingest_lease_expires_at<=statement_timestamp())
      AND fr_stop.proof @> jsonb_build_object('version',1,'job_id',fr_job.engine_job_id,'execution_stopped',true,
        'producer_stopped',true,'namespace_verified',true,'error',NULL)
      AND fr_stop.proof->'remaining'='[]'::jsonb AND fr_stop.proof->>'fence' IN ('terminal_result','cancel_marker')
      AND coalesce(fr_stop.proof->>'ownership_basis','recorded_execution_namespace')='recorded_execution_namespace'
      AND ${u}.recipe - 'selection' - 'turbulentPrandtl'=fr_scope.recipes->'fast'
      AND ${u}.recipe->>'publication' IS DISTINCT FROM ${PROGRESSIVE_BENCHMARK_PUBLICATION}
      AND CASE WHEN fr_recipe.recipe->>'recipe_id'=${FAST_FINITE_D_RECIPE} THEN ${rhoTailCreditSql(u,w,g,"finite_d")}
        WHEN fr_raw.evidence_payload ? 'fast_finite_d_hold_guard'
          OR issued."engineRequest"->'solver' ? 'fast_finite_d_version'
          OR fr_dispatch.envelope ? 'fastFiniteD' OR fr_job.request_payload ? 'fastFiniteD'
          OR fr_rev.snapshot->'solver' ? 'fastFiniteDVersion' THEN false
        WHEN fr_recipe.recipe->>'recipe_id' IN (${FAST_GAS_SELECTOR_RECIPE},${FAST_GAS_SELECTOR_RECIPE_V2}) THEN ${rhoTailCreditSql(u,w,g,"gas_selector")}
        WHEN fr_raw.evidence_payload ? 'fast_gas_selector_hold_guard'
          OR issued."engineRequest"->'solver' ? 'fast_gas_selector_version'
          OR fr_rev.snapshot->'solver' ? 'fastGasSelectorVersion' THEN false
        WHEN fr_recipe.recipe->>'recipe_id' IN (${FAST_RHO_TAIL_RECIPE},${FAST_RHO_TAIL_RECIPE_V2}) THEN ${rhoTailCreditSql(u,w,g,"rho_tail")}
        WHEN fr_raw.evidence_payload ? 'fast_rho_tail_hold_guard'
          OR issued."engineRequest"->'solver' ? 'fast_rho_tail_version'
          OR fr_rev.snapshot->'solver' ? 'fastRhoTailVersion' THEN false
        WHEN fr_recipe.recipe#>>'{mesh,mesher}'=${FAST_WAKE_MESHER} THEN
          fr_step.policy_id IS NULL AND fr_owner.pinned_result IS NULL AND fr_owner.unit_id=${u}.id
          AND ${fastWakeArchivedHoldSql(sql`fr_raw`)}
          AND fr_recipe.recipe=${fastWakeRecipeSql(sql`fr_owner.source_recipe`)}
          AND fr_rev.snapshot#>>'{mesh,mesher}'=${FAST_WAKE_MESHER}
          AND issued."engineRequest"#>>'{mesh,mesher}'=${FAST_WAKE_MESHER}
          AND issued."engineRequest"#>>'{solver,flow_solver_family}'='simpleFoam'
          AND issued."engineRequest"#>'{solver,force_transient}'='false'::jsonb
          AND issued."engineRequest"->'expected_mesh_recovery_version'='3'::jsonb
          AND issued."engineRequest"#>'{solver,transient_fallback}'='false'::jsonb
          AND issued."engineRequest"->'expected_solver_budget_version'='2'::jsonb
          AND fr_dispatch.sim_job_id=fr_job.id AND CASE WHEN jsonb_typeof(issued.progressive->'units')='array'
            THEN jsonb_array_length(issued.progressive->'units')=1 ELSE false END
          AND ${fastWakeBindingSql(sql`fr_owner.token`,u,w,g,sql`fr_recipe.id`,sql`fr_dispatch.solver_id`)}
        WHEN meta.fast_wake_hold_guard IS NOT NULL THEN false
        WHEN fr_step.policy_id IS NULL THEN fr_recipe.recipe=fr_owner.source_recipe
        ELSE fr_owner.source_recipe->>'timeCoordinate'='local_pseudo_time_iterations'
          AND EXISTS (SELECT FROM campaign_local_step_policies policy WHERE policy.id=fr_step.policy_id
            AND policy.campaign_id=${g}.campaign_id AND policy.plan_revision_id=fr_owner.source_plan
            AND fr_recipe.recipe=${localStepRecipeSql(sql`fr_owner.source_recipe`, sql`policy.smoothing`)}) END
      AND fr_job.method_key='openfoam.rans' AND fr_job.wave=1
      AND fr_rev.snapshot#>>'{solver,flowSolverFamily}'=fr_recipe.recipe#>>'{selection,solver}'
      AND issued.progressive @> jsonb_build_object('executionContract','progressive-cfd-v1','executionId',fr_job.id,
          'epochId',${g}.epoch_id,'generationId',fr_owner.generation_id,'targetId',${w}.target_id,
          'stage',2,'recipeId',fr_recipe.id,'tokens',jsonb_build_array(fr_owner.token),
          'units',jsonb_build_array(jsonb_build_object('token',fr_owner.token,'unitId',fr_owner.unit_id,'alpha',fr_raw.aoa_deg)))
      AND issued."engineRequest" @> jsonb_build_object('execution_id',fr_job.id,
          'aoa',jsonb_build_object('angles',jsonb_build_array(fr_raw.aoa_deg)),
          'solver',jsonb_build_object('flow_solver_family',fr_recipe.recipe#>>'{selection,solver}'))
      AND issued."engineRequest"#>'{airfoil,points}'=fr_target.physical->'geometry'
      AND coalesce(issued."engineRequest"#>'{solver,force_transient}','false'::jsonb)='false'::jsonb
      AND ((fr_recipe.recipe#>>'{selection,solver}' IN ('simpleFoam','rhoSimpleFoam')
        AND fr_recipe.recipe->>'recipe_id' IN ('openfoam-fast-v1','openfoam-fast-wall-v2',${FAST_FINITE_D_RECIPE},${FAST_RHO_TAIL_RECIPE},${FAST_RHO_TAIL_RECIPE_V2},${FAST_GAS_SELECTOR_RECIPE},${FAST_GAS_SELECTOR_RECIPE_V2})
        AND fr_recipe.recipe->>'timeCoordinate' IS NULL AND fr_rev.snapshot#>>'{solver,timeCoordinate}' IS NULL)
        OR (fr_recipe.recipe#>>'{selection,solver}'='rhoCentralFoam'
          AND fr_recipe.recipe->>'recipe_id' IN ('openfoam-fast-density-local-v1','openfoam-fast-density-local-v2')
          AND fr_recipe.recipe->>'timeCoordinate'='local_pseudo_time_iterations'
          AND fr_rev.snapshot#>>'{solver,timeCoordinate}'='local_pseudo_time_iterations'
          AND issued."engineRequest"->'expected_local_time_step_version'='1'::jsonb
          AND issued."engineRequest"#>'{solver,local_time_step_smoothing}'=fr_rev.snapshot#>'{solver,localTimeStepSmoothing}'))
      AND ((fr_dispatch.sim_job_id IS NULL AND fr_remote.sim_job_id IS NULL) OR (
        fr_remote.sim_job_id=fr_job.id AND NOT fr_remote.storage_only
        AND fr_dispatch.envelope->'scope'=issued.progressive AND fr_dispatch.envelope->'request'=issued."engineRequest"
        AND EXISTS (SELECT FROM sync_sweep_promises promise WHERE promise.id=fr_dispatch.promise_id AND promise.status<>'active'
          AND promise.registered_solver_id=fr_dispatch.solver_id AND promise.airfoil_id=fr_raw.airfoil_id
          AND promise.simulation_preset_revision_id=fr_rev.id)
        AND NOT EXISTS (SELECT FROM progressive_remote_report_obligations pending WHERE pending.sim_job_id=fr_job.id)
        AND EXISTS (SELECT FROM progressive_remote_report_sources src
          JOIN progressive_remote_report_inventories inventory USING (sim_job_id,sequence)
          JOIN progressive_remote_reports report USING (sim_job_id,sequence)
          JOIN progressive_remote_progress_receipts applied USING (sim_job_id,sequence)
          WHERE src.sim_job_id=fr_job.id AND inventory.report_content_signature=report.content_signature
          AND applied.content_signature=report.content_signature
          AND src.sequence=fr_remote.sequence AND src.point_content_signature=fr_remote.point_content_signature
          AND src.aoa_deg=fr_raw.aoa_deg AND src.case_slug IS NOT DISTINCT FROM fr_raw.engine_case_slug)
      ))
  )`;
}

// A fresh rho pilot needs its own recipe, direct claim and current archive.
// A historical reuse, attempt-level approval or bare certificate is insufficient.
function rhoTailCreditSql(u: SQLWrapper,w: SQLWrapper,g: SQLWrapper,kind: "rho_tail" | "gas_selector" | "finite_d") {
  const finite = kind==="finite_d";
  const selector = kind==="gas_selector";
  const version = sql`CASE WHEN fr_recipe.recipe->>'recipe_id'=${selector ? FAST_GAS_SELECTOR_RECIPE_V2 : FAST_RHO_TAIL_RECIPE_V2}
    THEN '2'::jsonb ELSE '1'::jsonb END`;
  const binding = (family: RhoPilotKind) => sql`(fr_recipe.recipe=${rhoTailRecipeSql(sql`fr_owner.source_recipe`,family)}
    AND ${rhoTailBindingSql(sql`fr_owner.token`,u,w,g,sql`fr_recipe.id`,sql`fr_dispatch.solver_id`,family)})`;
  const archive = finite ? fastFiniteDArchivedHoldSql : selector ? fastGasSelectorArchivedHoldSql : fastRhoTailArchivedHoldSql;
  return sql`(fr_owner.pinned_result IS NULL AND fr_owner.unit_id=${u}.id AND fr_step.policy_id IS NULL
          AND ${finite ? sql`${binding("finite_d")}
            AND ${u}.aoa_deg=0 AND ${u}.attempts=1 AND ${u}.active_budget_seconds=900
            AND fr_job.status='done' AND fr_job.engine_state='completed' AND fr_stop.proof->>'fence'='terminal_result'
            AND fr_target.physical#>'{flow,speedMps}'='166'::jsonb
            AND fr_rev.snapshot#>'{flowState,speedMps}'='166'::jsonb
            AND fr_rev.snapshot#>'{mesh,targetYPlus}'='40'::jsonb
            AND issued."engineRequest"->'speeds'='[166]'::jsonb
            AND issued."engineRequest"#>'{aoa,angles}'='[0]'::jsonb
            AND issued."engineRequest"#>'{mesh,target_y_plus}'='40'::jsonb
            AND NOT EXISTS (SELECT FROM progressive_cfd_attempts other
              WHERE other.unit_id=${u}.id AND other.token<>fr_owner.token)`
            : selector ? sql`CASE WHEN ${version}='2'::jsonb THEN ${binding("gas_selector_v2")}
            ELSE ${binding("gas_selector")} END` : sql`CASE WHEN ${version}='2'::jsonb THEN
            ${binding("rho_tail_v2")}
            AND CASE WHEN fr_job.request_payload ? 'fastRhoRollout'
              THEN ${rhoRolloutRuntimeSql(sql`fr_owner.token`,sql`fr_raw`)}
              ELSE NOT (fr_dispatch.envelope ? 'fastRhoRollout') END
            AND fr_target.physical#>'{flow,speedMps}'='90'::jsonb
            AND fr_rev.snapshot#>'{flowState,speedMps}'='90'::jsonb
            AND fr_rev.snapshot#>'{mesh,targetYPlus}'='40'::jsonb
            AND issued."engineRequest"->'speeds'='[90]'::jsonb
            AND issued."engineRequest"#>'{mesh,target_y_plus}'='40'::jsonb
            AND fr_raw.evidence_payload#>'{fast_rho_tail_hold_guard,version}'='2'::jsonb
            AND NOT EXISTS (SELECT FROM progressive_cfd_attempts other
              WHERE other.unit_id=${u}.id AND other.token<>fr_owner.token)
            ELSE ${binding("rho_tail")} END`}
          AND fr_recipe.recipe#>>'{selection,solver}'='rhoSimpleFoam'
          AND ${finite ? sql`fr_rev.snapshot#>'{solver,fastFiniteDVersion}'='1'::jsonb
            AND NOT (fr_rev.snapshot->'solver' ?| ARRAY['fastRhoTailVersion','fastGasSelectorVersion'])
            AND issued."engineRequest"#>'{solver,fast_finite_d_version}'='1'::jsonb`
            : selector ? sql`fr_rev.snapshot#>'{solver,fastGasSelectorVersion}'=${version}
            AND NOT (fr_rev.snapshot->'solver' ? 'fastRhoTailVersion')
            AND issued."engineRequest"#>'{solver,fast_gas_selector_version}'=${version}
            AND NOT (issued."engineRequest"->'solver' ? 'fast_rho_tail_version')
            AND ${closedFastGasTipSql(sql`fr_target.physical->'geometry'`)}
            AND (${version}<>'2'::jsonb OR fr_target.physical#>'{geometry,4}' IS NOT NULL)`
            : sql`fr_rev.snapshot#>'{solver,fastRhoTailVersion}'=${version}
            AND issued."engineRequest"#>'{solver,fast_rho_tail_version}'=${version}`}
          AND fr_rev.snapshot#>'{solver,nIterations}'='2300'::jsonb
          AND issued."engineRequest" @> '{"expected_solver_budget_version":2,
            "resources":{"case_solver_budget_seconds":900},
            "solver":{"n_iterations":2300,"force_transient":false,"transient_fallback":false}}'::jsonb
          AND fr_dispatch.sim_job_id=fr_job.id AND CASE WHEN jsonb_typeof(issued.progressive->'units')='array'
            THEN jsonb_array_length(issued.progressive->'units')=1 ELSE false END
          AND fr_target.mach>0 AND fr_target.mach<0.5 AND NOT fr_raw.first_order_fallback
          AND fr_ev.solver_active_seconds>0 AND fr_ev.solver_active_seconds<900 AND NOT fr_ev.budget_guard_exhausted
          AND meta.fast_wake_hold_guard IS NULL
          AND issued."engineRequest"->'expected_mesh_recovery_version'='3'::jsonb
          AND meta.fidelity='rans' AND meta.method_key='openfoam.rans'
          AND ${archive(sql`fr_raw`)})`;
}
