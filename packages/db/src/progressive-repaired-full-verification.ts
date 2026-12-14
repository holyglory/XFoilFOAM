import {
  classifyPolarEvidence,
  gasThermodynamicsForMaterial,
  PROGRESSIVE_COMPUTE_POLICY,
} from "@aerodb/core";
import { sql } from "drizzle-orm";
import {
  validateProgressiveExecutionScope,
  type ProgressiveExecutionScope,
} from "../../engine-client/src/progressive-execution";
import type {
  EngineExecutionStopProof,
  PolarRequest,
} from "../../engine-client/src/types";
import {
  analysisContentHash,
  canonicalAnalysisJson,
  createAnalysisTarget,
  type AnalysisPhysical,
} from "./analysis-target";
import {
  attemptDigestColumns,
  matchesOriginalAttemptDigest,
} from "./attempt-evidence-digest";
import type { DB } from "./client";
import { exactValidSolverManifestSql } from "./evidence-manifest";
import { progressiveUnsteadyRecipe } from "./progressive-cfd-numerical-recovery";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";
import { readPolarAttemptEvidenceForConsumerProof } from "./polar-cache";
import {
  POLAR_COMPATIBILITY_VERSION,
  resolveRevisionMethodCompatibilityHash,
} from "./polar-compatibility-cache";
import { precalcCellLockKey } from "./precalc-cell-lock";
import { readProgressiveEvidenceCustodyReceipt } from "./progressive-evidence-custody";
import { assertProgressiveRemoteEvidenceAttempt } from "./progressive-remote-evidence-receipts";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import type { SimulationSetupSnapshot } from "./simulation-setup";

/** Re-prove the existing third-submission authorization. This grants no solve,
 * retry, recipe change, classification or pointer transition. The caller still
 * owns current scope, FULL custody/media, publication and exact unit completion.
 * Point-only diagnostic promotions remain outside this raw-trigger path. */
export async function verifyRepairedOriginalSweepFull(
  db: DB,
  scope: Record<string, unknown>,
  campaignId: string,
  epochId: string,
): Promise<boolean> {
  const [chain] = await db.execute(sql`
    SELECT full_plan.recipe AS full_recipe, full_plan.diagnostic_signature,
      preliminary_plan.recipe AS preliminary_recipe,
      preliminary_plan.parent_attempt_token AS base_token, preliminary_plan.parent_job_id AS base_job_id,
      preliminary_plan.diagnostic_attempt_id AS trigger_id, preliminary_plan.diagnostic_signature AS trigger_signature,
      parent.token, parent.execution_recipe_id, parent.active_seconds AS parent_seconds,
      parent_recipe.recipe AS parent_recipe, parent_recipe.source_revision_id,
      parent_recipe.execution_revision_id AS parent_revision_id, revision.snapshot AS parent_snapshot,
      parent_job.id AS parent_job_id, parent_job.engine_job_id, parent_job.request_payload,
      parent_job.parent_job_id AS original_job_id,
      full_job.request_payload AS full_request, full_job.parent_job_id AS full_parent_job_id,
      full_revision.snapshot AS full_snapshot,
      diagnostic.id AS diagnostic_id, diagnostic.result_id AS parent_result_id,
      diagnostic.engine_case_slug, ${attemptDigestColumns(sql`diagnostic`, true)}, evidence.evidence_signature,
      stopped.proof, stopped.proof_signature,
      unit.active_seconds AS charged_seconds, unit.active_budget_seconds, current_attempt.active_seconds AS full_seconds
    FROM progressive_cfd_recovery_claims full_claim
    JOIN progressive_cfd_recovery_plans full_plan ON full_plan.id=full_claim.recovery_plan_id
      AND full_plan.unit_id=${scope.unit_id}::uuid AND full_plan.ordinal=2
      AND full_plan.reason='accepted_precalc' AND full_plan.scope='original_sweep'
      AND full_plan.diagnostic_point_content_signature IS NULL
    JOIN progressive_cfd_attempts current_attempt ON current_attempt.token=full_claim.attempt_token
      AND current_attempt.unit_id=full_plan.unit_id AND current_attempt.sim_job_id=${scope.sim_job_id}::uuid
      AND current_attempt.outcome='failed' AND current_attempt.finished_at IS NOT NULL
    JOIN sim_jobs full_job ON full_job.id=current_attempt.sim_job_id
    JOIN progressive_cfd_execution_recipes full_recipe ON full_recipe.id=current_attempt.execution_recipe_id
      AND full_recipe.execution_revision_id=${scope.execution_revision_id}::uuid
    JOIN simulation_preset_revisions full_revision ON full_revision.id=full_recipe.execution_revision_id
    JOIN progressive_cfd_units unit ON unit.id=full_plan.unit_id
      AND unit.purpose='precise' AND unit.policy_version=${PROGRESSIVE_COMPUTE_POLICY.version}
      AND unit.attempts=3 AND unit.active_seconds<=unit.active_budget_seconds
    JOIN progressive_cfd_attempts parent ON parent.token=full_plan.parent_attempt_token
      AND parent.unit_id=unit.id AND parent.sim_job_id=full_plan.parent_job_id
      AND parent.token<>current_attempt.token AND parent.outcome IN ('complete','failed','cancelled')
      AND parent.finished_at IS NOT NULL AND (parent.started_at,parent.token)<(current_attempt.started_at,current_attempt.token)
    JOIN progressive_cfd_recovery_claims parent_claim ON parent_claim.attempt_token=parent.token
    JOIN progressive_cfd_recovery_plans preliminary_plan ON preliminary_plan.id=parent_claim.recovery_plan_id
      AND preliminary_plan.unit_id=unit.id AND preliminary_plan.ordinal=1
      AND preliminary_plan.reason='hard_solver' AND preliminary_plan.scope='original_sweep'
      AND preliminary_plan.diagnostic_point_content_signature IS NULL
    JOIN progressive_cfd_execution_recipes parent_recipe ON parent_recipe.id=parent.execution_recipe_id
    JOIN simulation_preset_revisions revision ON revision.id=parent_recipe.execution_revision_id
    JOIN sim_jobs parent_job ON parent_job.id=parent.sim_job_id
      AND parent_job.campaign_id=${campaignId}::uuid AND parent_job.airfoil_id=${scope.airfoil_id}::uuid
      AND parent_job.simulation_preset_revision_id=parent_recipe.execution_revision_id
      AND parent_job.status IN ('done','failed','cancelled') AND parent_job."ingestedAt" IS NOT NULL
      AND ((parent_job.ingest_lease_token IS NULL AND parent_job.ingest_lease_expires_at IS NULL)
        OR parent_job.ingest_lease_expires_at<=clock_timestamp())
    JOIN result_attempts diagnostic ON diagnostic.id=full_plan.diagnostic_attempt_id
      AND diagnostic.sim_job_id=parent_job.id AND diagnostic.engine_job_id=parent_job.engine_job_id
      AND diagnostic.airfoil_id=${scope.airfoil_id}::uuid AND diagnostic.aoa_deg=${scope.aoa_deg}
      AND diagnostic.simulation_preset_revision_id=parent_recipe.execution_revision_id
      AND diagnostic.status='done' AND diagnostic.source='solved' AND diagnostic.valid_for_polar
      AND diagnostic.regime='urans' AND diagnostic.unsteady AND diagnostic.evidence_payload->>'fidelity'='urans_precalc'
    JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=diagnostic.id AND evidence.attempt_token=parent.token
    JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=parent_job.id
      AND stopped.engine_job_id=parent_job.engine_job_id AND stopped.epoch_id=${epochId}::uuid
    WHERE full_claim.attempt_token=${scope.token}::uuid
      AND (SELECT count(*) FROM progressive_cfd_attempts history WHERE history.unit_id=unit.id)=3
      AND (SELECT count(*) FROM progressive_cfd_recovery_plans plan WHERE plan.unit_id=unit.id)=2
      AND (SELECT count(*) FROM progressive_cfd_recovery_claims claim JOIN progressive_cfd_attempts history
        ON history.token=claim.attempt_token WHERE history.unit_id=unit.id)=2
      AND NOT EXISTS(SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=unit.id)
      AND NOT EXISTS(SELECT FROM progressive_publication_recovery_claims correction WHERE correction.unit_id=unit.id)
    FOR SHARE OF full_claim, full_plan, current_attempt, full_job, full_recipe, full_revision, parent, parent_claim, preliminary_plan,
      parent_recipe, revision, parent_job, diagnostic, evidence, stopped SKIP LOCKED
  `);
  if (!chain) return false;
  const [base] = await db.execute(sql`
    SELECT base.token, base.execution_recipe_id, base.active_seconds,
      recipe.source_revision_id, recipe.recipe, revision.snapshot,
      job.id AS job_id, job.engine_job_id, job.request_payload,
      trigger.id, trigger.aoa_deg, trigger.regime, trigger.engine_case_slug, ${attemptDigestColumns(sql`trigger`, true)}, evidence.evidence_signature,
      stopped.proof, stopped.proof_signature
    FROM progressive_cfd_attempts base
    JOIN progressive_cfd_execution_recipes recipe ON recipe.id=base.execution_recipe_id
    JOIN simulation_preset_revisions revision ON revision.id=recipe.execution_revision_id
    JOIN sim_jobs job ON job.id=base.sim_job_id AND job.id=${chain.base_job_id}::uuid
      AND job.campaign_id=${campaignId}::uuid AND job.airfoil_id=${scope.airfoil_id}::uuid
      AND job.simulation_preset_revision_id=recipe.execution_revision_id
      AND job.status IN ('done','failed','cancelled') AND job."ingestedAt" IS NOT NULL
      AND ((job.ingest_lease_token IS NULL AND job.ingest_lease_expires_at IS NULL)
        OR job.ingest_lease_expires_at<=clock_timestamp())
    JOIN result_attempts trigger ON trigger.id=${chain.trigger_id}::uuid
      AND trigger.sim_job_id=job.id AND trigger.engine_job_id=job.engine_job_id
      AND trigger.airfoil_id=${scope.airfoil_id}::uuid AND trigger.simulation_preset_revision_id=recipe.execution_revision_id
      AND trigger.regime='rans' AND trigger.aoa_deg BETWEEN 0 AND 5
      AND trigger.status IN ('done','failed') AND trigger.evidence_payload->>'failure_disposition'='hard_solver'
    JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=trigger.id
    JOIN progressive_cfd_attempts trigger_attempt ON trigger_attempt.token=evidence.attempt_token
      AND trigger_attempt.sim_job_id=job.id AND trigger_attempt.execution_recipe_id=base.execution_recipe_id
    JOIN progressive_cfd_units trigger_unit ON trigger_unit.id=trigger_attempt.unit_id
      AND trigger_unit.work_id=${scope.work_id}::uuid AND trigger_unit.aoa_deg=trigger.aoa_deg
    JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=job.id
      AND stopped.engine_job_id=job.engine_job_id AND stopped.epoch_id=${epochId}::uuid
    WHERE base.token=${chain.base_token}::uuid AND base.unit_id=${scope.unit_id}::uuid
      AND base.outcome IN ('complete','failed','cancelled') AND base.finished_at IS NOT NULL
      AND (base.started_at,base.token)<(SELECT started_at,token FROM progressive_cfd_attempts WHERE token=${chain.token}::uuid)
      AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_claims claim WHERE claim.attempt_token=base.token)
    FOR SHARE OF base, recipe, revision, job, trigger, evidence, trigger_attempt, trigger_unit, stopped SKIP LOCKED
  `);
  if (!base) return false;
  try {
    const requireProof = (valid: unknown) => {
      if (!valid) throw new Error("Repaired FULL lineage is unproved");
    };
    const expectedPrecalc = progressiveUnsteadyRecipe(
      base.recipe as Record<string, unknown>,
      "hard_solver",
    );
    requireProof(expectedPrecalc);
    expectedPrecalc!.uransFidelity = "precalc";
    const expectedFull = { ...expectedPrecalc, uransFidelity: "full" };
    requireProof(
      chain.original_job_id === base.job_id &&
        canonicalAnalysisJson(chain.full_snapshot) ===
          canonicalAnalysisJson(scope.snapshot) &&
        chain.full_parent_job_id === chain.parent_job_id &&
        chain.source_revision_id === scope.source_revision_id &&
        base.source_revision_id === scope.source_revision_id &&
        canonicalAnalysisJson(base.recipe) ===
          canonicalAnalysisJson(scope.recipe) &&
        canonicalAnalysisJson(expectedPrecalc) ===
          canonicalAnalysisJson(chain.preliminary_recipe) &&
        canonicalAnalysisJson(chain.parent_recipe) ===
          canonicalAnalysisJson(chain.preliminary_recipe) &&
        canonicalAnalysisJson(expectedFull) ===
          canonicalAnalysisJson(chain.full_recipe) &&
        canonicalAnalysisJson(chain.full_recipe) ===
          canonicalAnalysisJson(scope.execution_recipe),
    );
    for (const [row, signature] of [
      [chain, chain.diagnostic_signature],
      [base, chain.trigger_signature],
    ] as const) {
      requireProof(
        matchesOriginalAttemptDigest(row, row.evidence_signature) &&
          row.evidence_signature === signature &&
          analysisContentHash({
            sourceRevisionId: row.source_revision_id,
            recipe: row === chain ? chain.parent_recipe : base.recipe,
          }) === row.execution_recipe_id &&
          analysisContentHash(row.proof) === row.proof_signature,
      );
      validateProgressiveExecutionStopProof(
        row.proof as EngineExecutionStopProof,
      );
      requireProof(
        (row.proof as EngineExecutionStopProof).job_id === row.engine_job_id &&
          (row.proof as EngineExecutionStopProof).ownership_basis !==
            "never_started_cancellation_fence",
      );
    }
    const executions = [
      {
        jobId: base.job_id,
        engineId: base.engine_job_id,
        payload: base.request_payload,
        recipeId: base.execution_recipe_id,
        token: base.token,
        snapshot: base.snapshot,
        recipe: base.recipe,
        fidelity: null,
      },
      {
        jobId: chain.parent_job_id,
        engineId: chain.engine_job_id,
        payload: chain.request_payload,
        recipeId: chain.execution_recipe_id,
        token: chain.token,
        snapshot: chain.parent_snapshot,
        recipe: chain.parent_recipe,
        fidelity: "precalc",
      },
      {
        jobId: scope.sim_job_id,
        engineId: scope.engine_job_id,
        payload: chain.full_request,
        recipeId: scope.execution_recipe_id,
        token: scope.token,
        snapshot: scope.snapshot,
        recipe: scope.execution_recipe,
        fidelity: "full",
      },
    ];
    const physical = scope.physical as AnalysisPhysical;
    const owned: Array<{
      metadata: ProgressiveExecutionScope;
      request: PolarRequest;
      budget: number;
    }> = [];
    for (const execution of executions) {
      assertProgressiveExecutionIdentity(
        String(execution.jobId),
        String(execution.engineId),
        execution.payload,
      );
      const payload = execution.payload as {
        progressive: unknown;
        engineRequest: PolarRequest;
      };
      const metadata = validateProgressiveExecutionScope(
        payload.engineRequest,
        payload.progressive,
      );
      const snapshot = execution.snapshot as SimulationSetupSnapshot;
      const recipe = execution.recipe as Record<string, unknown>;
      const selection = recipe.selection as { solver?: string };
      requireProof(
        !metadata.continuation &&
          metadata.epochId === epochId &&
          metadata.generationId === scope.generation_id &&
          metadata.targetId === scope.target_id &&
          metadata.stage === 3 &&
          metadata.recipeId === execution.recipeId &&
          snapshot.material &&
          snapshot.solver.flowSolverFamily === selection.solver &&
          payload.engineRequest.solver?.flow_solver_family ===
            selection.solver &&
          (execution.fidelity
            ? payload.engineRequest.solver?.force_transient === true &&
              payload.engineRequest.solver.urans_fidelity === execution.fidelity
            : payload.engineRequest.solver?.force_transient !== true) &&
          payload.engineRequest.chord_lengths?.[0] ===
            snapshot.referenceGeometry.referenceLengthM &&
          payload.engineRequest.speeds?.[0] === snapshot.flowState.speedMps &&
          canonicalAnalysisJson(payload.engineRequest.airfoil.points) ===
            canonicalAnalysisJson(physical.geometry),
      );
      requireProof(
        createAnalysisTarget({
          airfoilId: String(scope.airfoil_id),
          points: scope.points as Array<{ x: number; y: number }>,
          snapshot,
          material: {
            ...snapshot.material!,
            speedOfSound: snapshot.material!.speedOfSound ?? null,
          },
          transition: physical.transition,
          branch: physical.branch,
        }).signature === scope.target_id,
      );
      // Check the actual immutable request against each real execution profile,
      // including local predecessors which have no remote assignment envelope.
      const request = payload.engineRequest;
      const solver = request.solver!;
      for (const [sent, frozen] of [
        [solver.n_iterations, snapshot.solver.nIterations],
        [solver.convergence_tolerance, snapshot.solver.convergenceTolerance],
        [solver.momentum_scheme, snapshot.solver.momentumScheme],
        [solver.transient_cycles, snapshot.solver.transientCycles],
        [
          solver.transient_discard_fraction,
          snapshot.solver.transientDiscardFraction,
        ],
        [solver.transient_max_courant, snapshot.solver.transientMaxCourant],
        [solver.turbulence?.model, snapshot.solver.turbulenceModel],
        [solver.turbulence?.intensity, snapshot.boundary.turbulenceIntensity],
        [solver.turbulence?.viscosity_ratio, snapshot.boundary.viscosityRatio],
        [request.fluid?.density, snapshot.flowState.density],
        [
          request.fluid?.kinematic_viscosity,
          snapshot.flowState.kinematicViscosity,
        ],
        [
          request.roughness?.sand_grain_height,
          snapshot.boundary.sandGrainHeight,
        ],
        [
          request.roughness?.roughness_constant,
          snapshot.boundary.roughnessConstant,
        ],
      ])
        requireProof(sent === frozen);
      if (
        execution.fidelity &&
        snapshot.solver.uransInitializationIterations != null
      )
        requireProof(
          solver.urans_initialization_iterations ===
            snapshot.solver.uransInitializationIterations,
        );
      if (selection.solver?.startsWith("rho")) {
        const compressibleSolver = solver as typeof solver & {
          compressible_farfield_boundary?: SimulationSetupSnapshot["solver"]["compressibleFarfieldBoundary"];
        };
        requireProof(
          request.flow_state?.temperature_k ===
            snapshot.flowState.temperatureK &&
            request.flow_state?.pressure_pa === snapshot.flowState.pressurePa &&
            solver.turbulent_prandtl === snapshot.solver.turbulentPrandtl &&
            compressibleSolver.compressible_farfield_boundary ===
              snapshot.solver.compressibleFarfieldBoundary &&
            canonicalAnalysisJson(request.fluid?.gas) ===
              canonicalAnalysisJson(
                gasThermodynamicsForMaterial(snapshot.material!),
              ),
        );
      }
      const meshValues = (mesh: SimulationSetupSnapshot["mesh"]) => ({
        mesher: mesh.mesher,
        farfield_radius_chords: mesh.farfieldRadiusChords,
        wake_length_chords: mesh.wakeLengthChords,
        n_surface: mesh.nSurface,
        n_radial: mesh.nRadial,
        n_wake: mesh.nWake,
        target_y_plus: mesh.targetYPlus,
        span_chords: mesh.spanChords,
      });
      requireProof(
        canonicalAnalysisJson(request.mesh) ===
          canonicalAnalysisJson(meshValues(snapshot.mesh)) &&
          (!snapshot.uransMesh
            ? request.urans_mesh == null
            : canonicalAnalysisJson(request.urans_mesh) ===
              canonicalAnalysisJson(meshValues(snapshot.uransMesh))) &&
          (!snapshot.uransPrecalcMesh
            ? request.urans_precalc_mesh == null
            : canonicalAnalysisJson(request.urans_precalc_mesh) ===
              canonicalAnalysisJson(meshValues(snapshot.uransPrecalcMesh))),
      );
      for (const name of [
        "timeCoordinate",
        "turbulentPrandtl",
        "compressibleFarfieldBoundary",
      ] as const)
        if (recipe[name] != null)
          requireProof(snapshot.solver[name] === recipe[name]);
      for (const key of ["mesh", "solver"] as const) {
        const values = recipe[key] as Record<string, unknown>;
        requireProof(
          values &&
            Object.entries(values)
              .filter(
                ([name]) =>
                  key !== "solver" ||
                  ![
                    "flowSolverFamily",
                    "timeCoordinate",
                    "turbulentPrandtl",
                    "compressibleFarfieldBoundary",
                  ].includes(name),
              )
              .every(
                ([name, value]) =>
                  canonicalAnalysisJson(
                    (snapshot[key] as unknown as Record<string, unknown>)[name],
                  ) === canonicalAnalysisJson(value),
              ),
        );
      }
      const units =
        await db.execute(sql`SELECT attempt.token,unit.id,unit.aoa_deg,attempt.execution_recipe_id,attempt.outcome,attempt.finished_at,
        work.target_id,work.generation_id,work.stage FROM progressive_cfd_attempts attempt
        JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id JOIN progressive_work work ON work.id=unit.work_id
        WHERE attempt.sim_job_id=${execution.jobId}::uuid ORDER BY unit.ordinal,unit.id LIMIT 513`);
      requireProof(
        units.length === metadata.units.length &&
          units.every(
            (unit) =>
              ["complete", "failed", "cancelled"].includes(
                String(unit.outcome),
              ) &&
              unit.finished_at != null &&
              unit.generation_id === scope.generation_id &&
              unit.target_id === scope.target_id &&
              unit.stage === 3 &&
              unit.execution_recipe_id === execution.recipeId &&
              metadata.units.some(
                (item) =>
                  item.unitId === unit.id &&
                  item.token === unit.token &&
                  item.alpha === unit.aoa_deg,
              ),
          ),
      );
      const unit = metadata.units.find(
        (item) =>
          item.unitId === scope.unit_id &&
          item.token === execution.token &&
          item.alpha === scope.aoa_deg,
      );
      requireProof(unit);
      owned.push({
        metadata,
        request: payload.engineRequest,
        budget: unit!.activeBudgetSeconds,
      });
    }
    requireProof(
      owned[0].request.solver?.rans_failure_policy === "abort_for_precalc" &&
        owned[0].metadata.units.length >= 2 &&
        canonicalAnalysisJson(owned[0].request.aoa.angles) ===
          canonicalAnalysisJson(owned[1].request.aoa.angles) &&
        canonicalAnalysisJson(
          owned[0].metadata.units.map((u) => [u.unitId, u.alpha]).sort(),
        ) ===
          canonicalAnalysisJson(
            owned[1].metadata.units.map((u) => [u.unitId, u.alpha]).sort(),
          ) &&
        owned[2].metadata.units.every((unit) =>
          owned[1].metadata.units.some(
            (parent) =>
              parent.unitId === unit.unitId && parent.alpha === unit.alpha,
          ),
        ),
    );
    const charges = [
      base.active_seconds,
      chain.parent_seconds,
      chain.full_seconds,
    ].map(Number);
    // Runtime charges accumulate floating seconds incrementally. Recognize
    // sub-microsecond roundoff without changing any recorded request allowance.
    const roundoff = 1e-6;
    const total = charges.reduce((sum, value) => sum + value, 0);
    requireProof(
      charges.every((seconds) => Number.isFinite(seconds) && seconds >= 0) &&
        Math.abs(total - Number(chain.charged_seconds)) <= roundoff &&
        total <= Number(chain.active_budget_seconds) &&
        owned[0].budget === Number(chain.active_budget_seconds) &&
        owned[1].budget <= owned[0].budget - charges[0] + roundoff &&
        owned[2].budget <=
          owned[0].budget - charges[0] - charges[1] + roundoff &&
        charges.every((seconds, index) => seconds <= owned[index].budget),
    );
    // Take cache/evidence/review keys before observing selected PRECALC truth.
    // Try locks leave a busy publisher or reviewer untouched.
    for (const [revisionId, resultId] of [
      [scope.execution_revision_id, scope.result_id],
      [chain.parent_revision_id, chain.parent_result_id],
    ]) {
      const method = await resolveRevisionMethodCompatibilityHash(
        db,
        String(revisionId),
      );
      requireProof(method);
      for (const key of [
        precalcCellLockKey({
          airfoilId: String(scope.airfoil_id),
          revisionId: String(revisionId),
          aoaDeg: Number(scope.aoa_deg),
        }),
        `polar-compatibility:${POLAR_COMPATIBILITY_VERSION}:${scope.airfoil_id}:${method}`,
        `polar-revision:${scope.airfoil_id}:${revisionId}`,
        `result-evidence:${resultId}`,
        `result-review-verdict:${resultId}`,
      ]) {
        const [lock] = await db.execute(
          sql`SELECT pg_try_advisory_xact_lock(hashtextextended(${key},0)) AS acquired`,
        );
        requireProof(lock?.acquired === true);
      }
    }
    const [geometry] = await db.execute(
      sql`SELECT points FROM airfoils WHERE id=${scope.airfoil_id}::uuid FOR SHARE SKIP LOCKED`,
    );
    requireProof(
      geometry &&
        canonicalAnalysisJson(geometry.points) ===
          canonicalAnalysisJson(scope.points),
    );
    // Initial publication requires the selected, accepted PRECALC. Supersession
    // retires that pointer, so replay instead proves this exact selected FULL
    // and the existing receipt written atomically with its unit completion.
    const [accepted] =
      await db.execute(sql`SELECT raw.id FROM result_attempts raw
      JOIN result_attempts full_raw ON full_raw.id=${scope.result_attempt_id}::uuid AND full_raw.result_id=${scope.result_id}::uuid
      JOIN results cell ON cell.id=raw.result_id
        AND cell.sim_job_id=raw.sim_job_id AND cell.status='done'
      JOIN result_classifications quality ON quality.result_attempt_id=raw.id
      WHERE raw.id=${chain.diagnostic_id}::uuid
        AND ((cell.current_result_attempt_id=raw.id AND quality.state='accepted')
          OR (${scope.unit_state === "complete"} AND cell.current_result_attempt_id IS NULL
            AND quality.state='superseded_by_urans' AND quality.superseded_by_result_id=full_raw.result_id
            AND EXISTS(SELECT FROM results full_cell
              JOIN result_classifications full_quality ON full_quality.result_attempt_id=full_raw.id
                AND full_quality.airfoil_id=full_raw.airfoil_id
                AND full_quality.simulation_preset_revision_id=full_raw.simulation_preset_revision_id
                AND full_quality.aoa_deg=full_raw.aoa_deg AND full_quality.regime=full_raw.regime
                AND full_quality.state='accepted'
              JOIN progressive_cfd_evidence_reuses reuse ON reuse.successor_unit_id=${scope.unit_id}::uuid
                AND reuse.source_attempt_token=${scope.token}::uuid AND reuse.source_result_attempt_id=full_raw.id
                AND reuse.source_evidence_signature=${scope.payload_signature}
                AND reuse.source_generation_id=${scope.generation_id}::uuid
                AND reuse.source_execution_recipe_id=${scope.execution_recipe_id}
              WHERE full_cell.id=full_raw.result_id AND full_cell.current_result_attempt_id=full_raw.id
                AND full_cell.airfoil_id=full_raw.airfoil_id
                AND full_cell.simulation_preset_revision_id=full_raw.simulation_preset_revision_id
                AND full_cell.aoa_deg=full_raw.aoa_deg AND full_cell.sim_job_id=full_raw.sim_job_id
                AND full_cell.engine_job_id=full_raw.engine_job_id
                AND full_cell.engine_case_slug IS NOT DISTINCT FROM full_raw.engine_case_slug
                AND full_cell.status='done' AND full_cell.source='solved'
                AND full_cell.regime='urans' AND full_cell.fidelity='urans_full'
                AND full_raw.airfoil_id=raw.airfoil_id AND full_raw.aoa_deg=raw.aoa_deg
                AND full_raw.simulation_preset_revision_id=${scope.execution_revision_id}::uuid
                AND full_raw.sim_job_id=${scope.sim_job_id}::uuid AND full_raw.engine_job_id=${scope.engine_job_id}
                AND full_raw.status='done' AND full_raw.source='solved' AND full_raw.valid_for_polar
                AND full_raw.regime='urans' AND full_raw.evidence_payload->>'fidelity'='urans_full'
              FOR SHARE OF full_cell,full_quality,reuse SKIP LOCKED)))
        AND ${exactValidSolverManifestSql(sql`raw.result_id`, sql`raw.id`)}
        AND EXISTS(SELECT FROM solver_evidence_archives archive
          JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id AND blob."verifiedAt" IS NOT NULL
          JOIN solver_evidence_artifacts bundle ON bundle.id=archive.source_artifact_id
            AND bundle.result_id=raw.result_id AND bundle.result_attempt_id=raw.id
            AND bundle.engine_job_id=raw.engine_job_id AND bundle.engine_case_slug=raw.engine_case_slug
          JOIN solver_evidence_artifact_members member ON member.archive_id=archive.id AND member.member_path='evidence_manifest.json'
          JOIN solver_evidence_artifacts manifest ON manifest.id=member.artifact_id AND manifest.result_id=raw.result_id
            AND manifest.result_attempt_id=raw.id AND manifest.kind='manifest'
          WHERE archive.result_id=raw.result_id AND archive.result_attempt_id=raw.id AND archive.state='current')
        AND EXISTS(SELECT FROM solver_evidence_artifacts manifest JOIN result_media media
          ON media.result_id=manifest.result_id AND media.result_attempt_id=manifest.result_attempt_id
            AND media.evidence_sha256=manifest.sha256 AND media.kind='video' AND media.role='instantaneous'
            AND media.render_profile_key='default:v1:zoom2' AND media.mime_type LIKE 'video/%'
            AND media.sha256 ~ '^[0-9a-f]{64}$' AND media.byte_size>0 AND length(trim(media.storage_key))>0
          JOIN field_color_scales scale ON scale.id=media.color_scale_id
            AND scale.airfoil_id=raw.airfoil_id AND scale.simulation_preset_revision_id=raw.simulation_preset_revision_id
            AND scale.field=media.field AND scale.render_profile_key=media.render_profile_key
          WHERE manifest.result_attempt_id=raw.id AND manifest.result_id=raw.result_id AND manifest.kind='manifest')
        AND NOT EXISTS(SELECT FROM result_attempts newer WHERE newer.result_id=raw.result_id
          AND (newer."createdAt",newer.id)>(raw."createdAt",raw.id))
        AND NOT EXISTS(SELECT FROM result_attempts newer WHERE newer.result_id=full_raw.result_id
          AND (newer."createdAt",newer.id)>(full_raw."createdAt",full_raw.id))
        AND NOT EXISTS(SELECT FROM result_review_verdicts review WHERE review.result_id IN (raw.result_id,${scope.result_id}::uuid)
          AND review."revokedAt" IS NULL AND review.verdict IN ('exclude','defer'))
        AND NOT EXISTS(SELECT FROM sync_sweep_promise_points point JOIN sync_sweep_promises promise ON promise.id=point.promise_id
          WHERE point.airfoil_id=raw.airfoil_id AND point.aoa_deg=raw.aoa_deg
            AND point.simulation_preset_revision_id IN (raw.simulation_preset_revision_id,full_raw.simulation_preset_revision_id) AND point.status='active'
            AND promise.status='active' AND promise."expiresAt">clock_timestamp())
      FOR SHARE OF cell,quality,full_raw SKIP LOCKED`);
    requireProof(accepted);
    // Reclassify the predecessor from the normal read-only scientific source
    // projection; a stale accepted label or provisional point cannot authorize FULL.
    const evidence = await readPolarAttemptEvidenceForConsumerProof(
      db,
      String(scope.airfoil_id),
      String(chain.parent_revision_id),
      String(chain.parent_job_id),
    );
    const predecessor = evidence.find(
      (point) => point.resultAttemptId === chain.diagnostic_id,
    );
    requireProof(
      predecessor &&
        classifyPolarEvidence(evidence).classifications.some(
          (item) => item.evidence === predecessor && item.state === "accepted",
        ),
    );
    // Each remote predecessor authenticates independently of the FULL sender.
    for (const predecessor of [
      {
        jobId: chain.parent_job_id,
        rawId: chain.diagnostic_id,
        caseSlug: chain.engine_case_slug,
        alpha: scope.aoa_deg,
        payload: chain.request_payload,
      },
      {
        jobId: base.job_id,
        rawId: base.id,
        caseSlug: base.engine_case_slug,
        alpha: base.aoa_deg,
        payload: base.request_payload,
      },
    ]) {
      const [remote] =
        await db.execute(sql`SELECT dispatch.solver_id,dispatch.promise_id,dispatch.envelope,
      dispatch.content_signature,receipt.remote_result_id,receipt.remote_result_attempt_id,receipt.sequence,
      receipt.point_content_signature,report.content_signature AS report_signature
      FROM progressive_remote_dispatches dispatch JOIN registered_remote_solvers sender ON sender.id=dispatch.solver_id AND sender.revoked_at IS NULL
      JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id AND promise.registered_solver_id=sender.id AND promise.status<>'active'
      JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id=dispatch.sim_job_id
        AND receipt.result_attempt_id=${predecessor.rawId}::uuid AND NOT receipt.storage_only
      JOIN progressive_remote_reports report ON report.sim_job_id=receipt.sim_job_id AND report.sequence=receipt.sequence
        -- Predecessors have no prepared cross-execution archive context here.
        -- Refuse cold anchors rather than perform an object read under publication locks.
        AND report.archived_at IS NULL AND report.report ? 'result' AND report.report ? 'stopProof'
        AND jsonb_typeof(report.report#>'{result,polars}')='array'
      WHERE dispatch.sim_job_id=${predecessor.jobId}::uuid FOR SHARE OF dispatch,sender,promise SKIP LOCKED`);
      const [remoteOwner] =
        await db.execute(sql`SELECT EXISTS(SELECT FROM progressive_remote_dispatches WHERE sim_job_id=${predecessor.jobId}::uuid)
      OR EXISTS(SELECT FROM progressive_remote_evidence_receipts WHERE sim_job_id=${predecessor.jobId}::uuid) AS present`);
      if (
        remote ||
        remoteOwner.present ||
        (predecessor.payload as { remoteProgressiveExecution?: unknown })
          .remoteProgressiveExecution
      ) {
        requireProof(remote);
        const signed = verifyProgressiveRemoteExecution(remote.envelope, {
          executionId: String(predecessor.jobId),
          solverId: String(remote.solver_id),
          promiseId: String(remote.promise_id),
          contentSignature: String(remote.content_signature),
        });
        const request = predecessor.payload as {
          engineRequest: unknown;
          progressive: unknown;
        };
        requireProof(
          canonicalAnalysisJson(request.engineRequest) ===
            canonicalAnalysisJson(signed.request) &&
            canonicalAnalysisJson(request.progressive) ===
              canonicalAnalysisJson(signed.scope),
        );
        const delivery = {
          solverId: String(remote.solver_id),
          promiseId: String(remote.promise_id),
          engineJobId: String(predecessor.jobId),
          resultAttemptId: String(predecessor.rawId),
          remoteResultId: String(remote.remote_result_id),
          remoteResultAttemptId: String(remote.remote_result_attempt_id),
          aoaDeg: Number(predecessor.alpha),
          engineCaseSlug: predecessor.caseSlug as string | null,
          progressiveEvidence: {
            sequence: Number(remote.sequence),
            reportContentSignature: String(remote.report_signature),
            pointContentSignature: String(remote.point_content_signature),
          },
        };
        await assertProgressiveRemoteEvidenceAttempt(db, delivery, true);
        if (predecessor.rawId === chain.diagnostic_id) {
          const [upload] =
            await db.execute(sql`SELECT id FROM sync_brokered_evidence_uploads
            WHERE engine_job_id=${predecessor.jobId} AND solver_id=${delivery.solverId}::uuid AND promise_id=${delivery.promiseId}::uuid
              AND canonical_result_attempt_id=${predecessor.rawId}::uuid AND state='bound' ORDER BY bound_at DESC,id LIMIT 1`);
          requireProof(upload);
          await readProgressiveEvidenceCustodyReceipt(
            db,
            delivery,
            String(upload.id),
          );
        }
      }
    }
    return true;
  } catch (error) {
    const failure = error as { code?: unknown; cause?: { code?: unknown } };
    if (
      error instanceof Error &&
      ["Error", "ProgressiveRemoteEvidenceConflict"].includes(error.name) &&
      !failure.code &&
      !failure.cause?.code
    )
      return false;
    throw error;
  }
}
