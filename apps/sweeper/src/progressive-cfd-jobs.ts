import { randomUUID } from "node:crypto";
import { progressiveSolverIsTransient } from "@aerodb/core";
import { eq, inArray, sql } from "drizzle-orm";
import {
  airfoils,
  assertRhoTailExecutionOwner,
  gasSelectorRecipeVersion,
  gasSelectorRequestVersion,
  rhoTailRecipeVersion,
  rhoTailRequestVersion,
  canonicalAnalysisJson,
  lockProgressiveCfdExecution,
  materializeProgressiveCfdExecution,
  PROGRESSIVE_URANS_CONTINUATION_MAX_SECONDS,
  progressiveCfdAttempts,
  simJobs,
  type DB,
  type ProgressiveCfdLease,
} from "@aerodb/db";
import {
  FAST_WAKE_MESHER_V1,
  FAST_FINITE_D_RECIPE, usesFastFiniteD, isFastFiniteDRequest,
  usesFastRhoTail,
  usesFastGasSelector,
  isFastWakeMesher,
  isFastWakeRequestV1,
  usesFastWake,
  validateProgressiveExecutionScope,
  type PolarRequest,
} from "@aerodb/engine-client";
import {
  admissionCpuSlotsForRequest,
  buildPolarRequest,
  solverImplementationIdForSetup,
} from "./build-request";
import { claimAoas } from "./claim";
import { requireExecutionPoolForSetup } from "./engine-pool";
import { ProgressiveEvidenceCellOwned } from "./progressive-claim-deferral";
import { FastWakeCapabilityUnavailable } from "./progressive-remote-capabilities";
import { assertProgressiveCheckpointExecutionOwner } from "@aerodb/db/progressive-checkpoint-authority";

const DEFAULT_PROGRESSIVE_FAST_SOLVER_PROCESSES = 4;
const DEFAULT_PROGRESSIVE_PRECISE_SOLVER_PROCESSES = 4;
const MAX_PROGRESSIVE_FAST_SOLVER_PROCESSES = 8;

export function progressiveFastSolverProcesses(
  cpuSlots: number,
  raw = process.env.SWEEPER_PROGRESSIVE_FAST_SOLVER_PROCESSES,
): number {
  const availableCpuSlots = Math.max(1, Math.trunc(cpuSlots));
  if (raw == null || raw.trim() === "")
    return Math.min(
      DEFAULT_PROGRESSIVE_FAST_SOLVER_PROCESSES,
      availableCpuSlots,
    );
  const parsed = Number(raw);
  const requested =
    Number.isInteger(parsed) && parsed >= 1
      ? Math.min(parsed, MAX_PROGRESSIVE_FAST_SOLVER_PROCESSES)
      : DEFAULT_PROGRESSIVE_FAST_SOLVER_PROCESSES;
  return Math.min(requested, availableCpuSlots);
}

export function progressivePreciseSolverProcesses(
  cpuSlots: number,
  raw = process.env.SWEEPER_PROGRESSIVE_PRECISE_SOLVER_PROCESSES,
): number {
  const availableCpuSlots = Math.max(1, Math.trunc(cpuSlots));
  if (raw == null || raw.trim() === "")
    return Math.min(
      DEFAULT_PROGRESSIVE_PRECISE_SOLVER_PROCESSES,
      availableCpuSlots,
    );
  const parsed = Number(raw);
  const requested =
    Number.isInteger(parsed) && parsed >= 1
      ? Math.min(parsed, MAX_PROGRESSIVE_FAST_SOLVER_PROCESSES)
      : DEFAULT_PROGRESSIVE_PRECISE_SOLVER_PROCESSES;
  return Math.min(requested, availableCpuSlots);
}

export function progressiveSolverProcessesForStage(
  stage: number,
  transient: boolean,
  cpuSlots: number,
  configuredSolverProcesses: number | null | undefined,
  raw = process.env.SWEEPER_PROGRESSIVE_FAST_SOLVER_PROCESSES,
  preciseRaw = process.env.SWEEPER_PROGRESSIVE_PRECISE_SOLVER_PROCESSES,
): number | null {
  if (configuredSolverProcesses != null) return configuredSolverProcesses;
  if (!transient) return null;
  if (stage === 2) return progressiveFastSolverProcesses(cpuSlots, raw);
  return progressivePreciseSolverProcesses(cpuSlots, preciseRaw);
}

export async function composeProgressiveCfdJob(
  db: DB,
  leases: ProgressiveCfdLease[],
  input: {
    cpuSlots: number;
    meshRecoveryVersion: number;
    uransRecoveryVersion?: number | null;
    solverBudgetVersion?: number | null;
    localTimeStepVersion?: number | null;
    fastWakeVersion?: number | null;
    fastFiniteDVersion?: number | null;
    fastRhoTailVersion?: number | null;
    fastRhoTailV2Version?: number | null;
    fastRhoRolloutVersion?: number | null;
    fastGasSelectorVersion?: number | null;
    fastGasSelectorV2Version?: number | null;
    remoteSolverId?: string;
  },
): Promise<{ jobId: string; request: PolarRequest; replayed: boolean }> {
  if (
    !leases.length ||
    leases.length > 512 ||
    !Number.isInteger(input.cpuSlots) ||
    input.cpuSlots < 1 ||
    !Number.isInteger(input.meshRecoveryVersion) ||
    input.meshRecoveryVersion < 0
  )
    throw new Error("Invalid CFD batch composition");
  const first = leases[0];
  const continuation = first.budgetExtension ?? null;
  const mesher = (first.recipe.mesh as { mesher?: unknown } | undefined)?.mesher;
  const wake = isFastWakeMesher(mesher);
  if (wake && (mesher !== FAST_WAKE_MESHER_V1 || !input.remoteSolverId ||
      input.fastWakeVersion !== 1 || input.meshRecoveryVersion !== 3 ||
      leases.length !== 1 || first.stage !== 2 || continuation))
    throw new FastWakeCapabilityUnavailable("FAST wake requires one eligible registered v1 executor");
  const finite = first.recipe.recipe_id===FAST_FINITE_D_RECIPE;
  if (finite && (!first.fastPilot?.finiteD || !input.remoteSolverId || input.fastFiniteDVersion!==1 ||
      input.meshRecoveryVersion!==3 || input.solverBudgetVersion!==2 || leases.length!==1 ||
      first.stage!==2 || first.alpha!==0 || first.remainingActiveSeconds!==900 || continuation ||
      first.recoveryPlanId || first.recoveryParentJobId || first.localStepPolicyId || first.steadyMaintenanceWindowId ||
      mesher!=="blockmesh-cgrid" || first.fastRhoRollout))
    throw new FastWakeCapabilityUnavailable("FAST finite D requires one fresh 0° registered pilot attempt");
  const rho = rhoTailRecipeVersion(first.recipe.recipe_id);
  if (first.fastRhoRollout && (first.fastPilot || rho!==2 || input.fastRhoRolloutVersion!==1 ||
      first.owner!==`remote-progressive-${input.remoteSolverId}`))
    throw new FastWakeCapabilityUnavailable("Ordinary compact FAST requires its registered controller");
  if (rho && (!input.remoteSolverId || input.meshRecoveryVersion!==3 ||
      (rho===2 ? (!first.fastPilot && !first.fastRhoRollout) || input.fastRhoTailV2Version!==2 || input.solverBudgetVersion!==2 ||
        first.recoveryPlanId || first.recoveryParentJobId || first.localStepPolicyId || first.steadyMaintenanceWindowId ||
        mesher!=="blockmesh-cgrid" : input.fastRhoTailVersion!==1) ||
      leases.length!==1 || first.stage!==2 || continuation || first.remainingActiveSeconds!==900 || wake))
    throw new FastWakeCapabilityUnavailable(`FAST rho tail requires one eligible registered v${rho} executor`);
  const gas = gasSelectorRecipeVersion(first.recipe.recipe_id);
  if (gas && (!first.fastPilot || !input.remoteSolverId ||
      (gas===2 ? input.fastGasSelectorV2Version : input.fastGasSelectorVersion)!==gas ||
      input.meshRecoveryVersion!==3 || leases.length!==1 || first.stage!==2 || continuation ||
      first.remainingActiveSeconds!==900 || wake))
    throw new FastWakeCapabilityUnavailable(`FAST gas selector requires a dedicated registered v${gas} executor`);
  if (first.fastPilot && (!(finite || rho || gas || wake) || first.fastPilot.solverId!==input.remoteSolverId))
    throw new FastWakeCapabilityUnavailable("Dedicated FAST requires the exact registered pilot");
  function verifyPilotBinding(request: PolarRequest) {
    if (finite ? !isFastFiniteDRequest(request) : usesFastFiniteD(request))
      throw new FastWakeCapabilityUnavailable("FAST finite D request differs from the leased execution contract");
    if (gas ? gasSelectorRequestVersion(request)!==gas : usesFastGasSelector(request))
      throw new FastWakeCapabilityUnavailable("FAST gas selector request differs from the leased execution contract");
    if (rho ? rhoTailRequestVersion(request)!==rho : usesFastRhoTail(request))
      throw new FastWakeCapabilityUnavailable("FAST rho tail request differs from the leased execution contract");
    if (wake ? !isFastWakeRequestV1(request) : usesFastWake(request))
      throw new FastWakeCapabilityUnavailable("FAST wake request differs from the leased execution contract");
  }
  if (
    leases.some(
      (lease) => Boolean(lease.budgetExtension) !== Boolean(continuation),
    ) ||
    (continuation != null &&
      (leases.length !== 1 ||
        !Number.isSafeInteger(input.uransRecoveryVersion) ||
        (input.uransRecoveryVersion ?? -1) < 2))
  )
    throw new Error("Progressive continuation must be one exact capable case");
  if (
    leases.some(
      (lease) =>
        (lease.recipe.solver as Record<string, unknown> | undefined)
          ?.localTimeStepSmoothing != null,
    ) &&
    input.localTimeStepVersion !== 1
  )
    throw new Error(
      "Progressive CFD composition requires a known local-time-step capability",
    );
  if (input.solverBudgetVersion !== 2)
    throw new Error(
      "Progressive CFD composition requires a known solver-budget capability",
    );
  const mixedBudgets = leases.some(
    (lease) => lease.remainingActiveSeconds !== first.remainingActiveSeconds,
  );
  if (
    leases.some(
      (lease) =>
        !Number.isFinite(lease.remainingActiveSeconds) ||
        lease.remainingActiveSeconds <= 0 ||
        lease.remainingActiveSeconds > 43200,
    )
  )
    throw new Error("CFD batch requires finite positive case allocations");
  if (
    new Set(leases.map((lease) => lease.id)).size !== leases.length ||
    new Set(leases.map((lease) => lease.alpha)).size !== leases.length ||
    leases.some(
      (lease) =>
        lease.targetId !== first.targetId ||
        lease.generationId !== first.generationId ||
        lease.stage !== first.stage ||
        lease.revisionId !== first.revisionId ||
        (lease.recoveryParentJobId ?? null) !==
          (first.recoveryParentJobId ?? null) ||
        canonicalAnalysisJson(lease.recipe) !==
          canonicalAnalysisJson(first.recipe),
    )
  )
    throw new Error(
      "CFD batch must share one immutable physical target and numerical recipe",
    );
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
    );
    const [state] = await connection.execute(
      sql`SELECT enabled FROM sweeper_state WHERE id = 1`,
    );
    if (!state?.enabled) throw new Error("CFD admission is paused");
    const bindings = [];
    for (const lease of [...leases].sort((left, right) =>
      left.id.localeCompare(right.id),
    ))
      bindings.push(await lockProgressiveCfdExecution(connection, lease));
    const jobs = new Set(
      bindings.map((binding) => binding.sim_job_id).filter(Boolean),
    );
    if (jobs.size) {
      if (jobs.size !== 1 || bindings.some((binding) => !binding.sim_job_id))
        throw new Error("CFD batch contains competing execution ownership");
      const [job] = await connection
        .select()
        .from(simJobs)
        .where(eq(simJobs.id, String([...jobs][0])))
        .limit(1);
      const payload = job?.requestPayload as {
        engineRequest?: PolarRequest;
        progressive?: { tokens?: string[] };
        fastRhoRollout?: ProgressiveCfdLease["fastRhoRollout"];
      } | null;
      if (
        !job ||
        !payload?.engineRequest ||
        canonicalAnalysisJson(payload.fastRhoRollout ?? null)!==canonicalAnalysisJson(first.fastRhoRollout ?? null) ||
        canonicalAnalysisJson(
          [...(payload.progressive?.tokens ?? [])].sort(),
        ) !== canonicalAnalysisJson(leases.map((lease) => lease.token).sort())
      )
        throw new Error(
          "Stored CFD job scope does not match the requested lease batch",
        );
      verifyPilotBinding(payload.engineRequest);
      await assertRhoTailExecutionOwner(connection, {
        request: payload.engineRequest, scope: payload.progressive, remoteSolverId: input.remoteSolverId,
      });
      await assertProgressiveCheckpointExecutionOwner(connection, {
        request: payload.engineRequest, scope: payload.progressive, remoteSolverId: input.remoteSolverId,
      });
      return { jobId: job.id, request: payload.engineRequest, replayed: true };
    }
    const execution = await materializeProgressiveCfdExecution(
      connection,
      first,
    );
    const pool = await requireExecutionPoolForSetup(
      connection,
      execution.snapshot,
    );
    const [airfoil] = await connection
      .select()
      .from(airfoils)
      .where(eq(airfoils.id, first.physical.airfoilId))
      .limit(1);
    if (!airfoil || airfoil.archivedAt || airfoil.deletedAt)
      throw new Error("CFD profile is missing or inactive");
    const transient = progressiveSolverIsTransient(
      execution.snapshot.solver.flowSolverFamily!,
      execution.snapshot.solver.timeCoordinate,
    );
    const angles = leases
      .map((lease) => lease.alpha)
      .sort((left, right) => left - right);
    const fidelity =
      first.recipe.uransFidelity ?? (first.stage === 2 ? "precalc" : "full");
    if (fidelity !== "precalc" && fidelity !== "full")
      throw new Error("CFD recipe has an unsupported URANS fidelity");
    const { request, speed } = buildPolarRequest({
      airfoil: {
        ...airfoil,
        points: first.physical.geometry.map(([coordinateX, coordinateY]) => ({
          x: coordinateX,
          y: coordinateY,
        })),
      },
      setup: execution.snapshot,
      ...(gas ? { fastGasSelectorVersion: gas } : {}),
      ...(finite ? { fastFiniteDVersion: 1 as const } : {}),
      ...(rho ? { fastRhoTailVersion: rho } : {}),
      aoaList: angles,
      wave: transient ? 2 : 1,
      uransFidelity: fidelity,
      ransFailurePolicy:
        !transient && angles.length > 1 ? "abort_for_precalc" : "continue",
      cpuSlots: input.cpuSlots,
    });
    request.expected_execution_pool = pool.routingKey;
    request.expected_mesh_recovery_version = input.meshRecoveryVersion;
    request.solver = { ...request.solver, warm_start: true };
    if (execution.continuationRequest) {
      // A checkpoint resumes the original numerical request. A matching solver
      // name alone cannot authorize different material, mesh or time controls.
      for (const key of [
        "expected_engine", "airfoil", "fluid", "flow_state", "roughness",
        "mesh", "urans_mesh", "urans_precalc_mesh", "solver", "speeds",
        "chord_lengths",
      ] as const)
        if (canonicalAnalysisJson(request[key] ?? null) !==
            canonicalAnalysisJson(execution.continuationRequest[key] ?? null))
          throw new Error("Progressive continuation differs from its source request");
    }
    const configuredSolverProcesses =
      execution.snapshot.scheduling.solverProcesses;
    const solverProcesses = progressiveSolverProcessesForStage(
      first.stage,
      transient,
      input.cpuSlots,
      // D is a one-rank cold solve even when the remaining capacity has fallen
      // below 96. Preserve an explicit request so any incompatible rank fails.
      finite ? (configuredSolverProcesses ?? 1) : configuredSolverProcesses,
    );
    if (continuation) {
      if (!transient || fidelity !== (first.stage === 2 ? "precalc" : "full"))
        throw new Error("Progressive continuation requires matching URANS fidelity");
      if (
        !Number.isSafeInteger(continuation.extensionSeconds) ||
        continuation.extensionSeconds <= 0 ||
        continuation.extensionSeconds > PROGRESSIVE_URANS_CONTINUATION_MAX_SECONDS
      )
        throw new Error("Progressive continuation exceeds its bounded budget");
      request.continue_from = {
        engine_job_id: continuation.engineJobId,
        case_slug: continuation.engineCaseSlug,
      };
      request.budget_override_s = continuation.extensionSeconds;
      request.expected_urans_recovery_version = input.uransRecoveryVersion!;
    }
    request.resources = {
      ...request.resources,
      // progressive-cfd-v1 marches one shared mesh with warm starts. The
      // historical benchmark lane override is not part of this contract.
      case_concurrency: 1,
      ...(solverProcesses != null
        ? {
            solver_processes: solverProcesses,
            cpu_budget: solverProcesses,
          }
        : {}),
      ...(mixedBudgets
        ? {
            case_solver_allocations: leases
              .map((lease) => ({
                chord: execution.snapshot.referenceGeometry.referenceLengthM,
                speed,
                aoa_deg: lease.alpha,
                limit_seconds: lease.remainingActiveSeconds,
              }))
              .sort((left, right) => left.aoa_deg - right.aoa_deg),
          }
        : { case_solver_budget_seconds: first.remainingActiveSeconds }),
    };
    if (input.solverBudgetVersion === 2)
      request.expected_solver_budget_version = 2;
    const [admission] = await connection.execute(
      sql`SELECT enabled FROM sweeper_state WHERE id = 1`,
    );
    if (!admission?.enabled) throw new Error("CFD admission is paused");
    const jobId = randomUUID();
    request.execution_id = jobId;
    verifyPilotBinding(request);
    const progressive = validateProgressiveExecutionScope(request, {
      executionContract: "progressive-cfd-v1",
      executionId: jobId,
      epochId: first.epochId,
      generationId: first.generationId,
      targetId: first.targetId,
      stage: first.stage,
      recipeId: execution.recipeId,
      tokens: leases.map((lease) => lease.token),
      units: leases.map((lease) => ({
        unitId: lease.id,
        alpha: lease.alpha,
        token: lease.token,
        activeBudgetSeconds: lease.remainingActiveSeconds,
      })),
      ...(continuation
        ? {
            continuation: {
              extensionId: continuation.id,
              sourceResultAttemptId: continuation.sourceResultAttemptId,
              engineJobId: continuation.engineJobId,
              engineCaseSlug: continuation.engineCaseSlug,
              extensionSeconds: continuation.extensionSeconds,
            },
          }
        : {}),
    });
    await assertRhoTailExecutionOwner(connection, {
      request, scope: progressive, remoteSolverId: input.remoteSolverId,
    });
    await assertProgressiveCheckpointExecutionOwner(connection, {
      request, scope: progressive, remoteSolverId: input.remoteSolverId,
    });
    const boundaryId = execution.snapshot.preset.legacyBoundaryConditionId!;
    await connection.insert(simJobs).values({
      id: jobId,
      airfoilId: airfoil.id,
      bcIds: [boundaryId],
      simulationPresetRevisionId: execution.revision.id,
      solverImplementationId: solverImplementationIdForSetup(
        execution.snapshot,
      ),
      solverExecutionPoolId: pool.id,
      methodKey: transient ? "openfoam.urans" : "openfoam.rans",
      campaignId: first.campaignId,
      parentJobId:
        continuation?.engineJobId ?? first.recoveryParentJobId ?? null,
      jobKind: angles.length > 1 ? "sweep" : "targeted",
      referenceChordM: execution.snapshot.referenceGeometry.referenceLengthM,
      wave: transient ? 2 : 1,
      status: "pending",
      admissionCpuSlots: admissionCpuSlotsForRequest(request),
      totalCases: angles.length,
      requestPayload: {
        speedMap: [
          {
            speed,
            bcId: boundaryId,
            presetRevisionId: execution.revision.id,
            mach: execution.snapshot.flowState.mach,
          },
        ],
        aoas: angles,
        resources: request.resources,
        setupSnapshot: execution.snapshot,
        meshRecoveryVersion: input.meshRecoveryVersion,
        engineRequest: request,
        progressive,
        ...(finite ? {fastFiniteD:first.fastPilot!.finiteD} : {}),
        ...(first.fastPilot ? {fastPilotWindowId:first.fastPilot.windowId} : {}),
        ...(first.fastRhoRollout ? {fastRhoRollout:first.fastRhoRollout} : {}),
      },
    });
    const claimed = await claimAoas(
      connection,
      airfoil.id,
      boundaryId,
      execution.revision.id,
      angles,
      jobId,
      leases,
    );
    const unclaimedLeases = leases.filter(
      (lease) => !claimed.includes(lease.alpha),
    );
    if (unclaimedLeases.length)
      throw new ProgressiveEvidenceCellOwned(unclaimedLeases);
    await connection
      .update(progressiveCfdAttempts)
      .set({ executionRecipeId: execution.recipeId, simJobId: jobId })
      .where(
        inArray(
          progressiveCfdAttempts.token,
          leases.map((lease) => lease.token),
        ),
      );
    return { jobId, request, replayed: false };
  });
}
