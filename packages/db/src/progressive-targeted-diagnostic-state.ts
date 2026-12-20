import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { tryProgressiveAdmissionLock } from "./progressive-admission-lock";
import {
  progressiveCfdBoundedNoEvidenceRecoveryAvailableSql,
  progressiveCfdCompletionRetryAvailableSql,
  progressiveCfdOrdinaryAttemptCountSql,
  progressiveCfdOrdinaryRetryHistoryAvailableSql,
} from "./progressive-attempt-budget";
import {
  effectiveProgressiveStageSql,
  progressiveCfdAdmissionSql,
  progressiveFastTargetSettledSql,
} from "./progressive-execution-policy";

// The existing execution and retention limits also bound this explicit action.
export const TARGETED_DIAGNOSTIC_MAX_UNITS = 512;
export const TARGETED_DIAGNOSTIC_MAX_REPORTS = 4097;
export const TARGETED_DIAGNOSTIC_SHA = /^[a-f0-9]{64}$/;
export const TARGETED_DIAGNOSTIC_UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;

// Database JSON is private operation state, never a caller-supplied proof.
export type DiagnosticRow = Record<string, any>;
export const diagnosticJson = <T>(value: T): T => JSON.parse(JSON.stringify(value));
export const sameDiagnosticValue = (left: unknown, right: unknown) =>
  canonicalAnalysisJson(left) === canonicalAnalysisJson(right);

export class TargetedDiagnosticRecoveryRefused extends Error {}
// Contention is a deferral, never a permanent refusal or new authorization.
export class TargetedDiagnosticRecoveryBusy extends TargetedDiagnosticRecoveryRefused {}
export function requireTargetedDiagnostic(condition: unknown, reason: string): asserts condition {
  if (!condition) throw new TargetedDiagnosticRecoveryRefused(`Targeted diagnostic recovery: ${reason}`);
}

export interface TargetedDiagnosticState {
  simJobId: string;
  epoch: DiagnosticRow | null;
  campaign: DiagnosticRow | null;
  context: DiagnosticRow | null;
  units: DiagnosticRow[];
  attempts: DiagnosticRow[];
  recipes: DiagnosticRow[];
  jobs: DiagnosticRow[];
  stops: DiagnosticRow[];
  dispatches: DiagnosticRow[];
  diagnostics: DiagnosticRow[];
  plans: DiagnosticRow[];
  claims: DiagnosticRow[];
  reports: DiagnosticRow[];
}

const ids = (values: string[]) => sql.join(values.map(id => sql`${id}::uuid`), sql`, `);

/** No report body, archive read, evidence hydration or mutation occurs here.
 * On the final pass take the ordinary epoch -> admission -> campaign locks,
 * then pin the entire bounded unit group, its history and report publishers.
 * Report publishers take the dispatch lock, preventing a new tail during CAS. */
export async function readTargetedDiagnosticState(
  db: DB, simJobId: string, lock: boolean, signal?: AbortSignal,
): Promise<TargetedDiagnosticState> {
  const read = async <T extends Record<string,unknown> = DiagnosticRow>(query: Parameters<DB["execute"]>[0]) => {
    signal?.throwIfAborted();
    const rows = await db.execute<T>(query);
    signal?.throwIfAborted();
    return rows;
  };
  const [parent] = await read(sql`SELECT campaign_id FROM sim_jobs WHERE id=${simJobId}::uuid`);
  requireTargetedDiagnostic(parent?.campaign_id, "the exact parent execution is unavailable");
  const [epoch] = await read(sql`SELECT id FROM calculation_epochs WHERE current ${lock ? sql`FOR SHARE` : sql``}`);
  if (lock && !(await tryProgressiveAdmissionLock(db)))
    throw new TargetedDiagnosticRecoveryBusy("Targeted diagnostic recovery: CFD admission is busy; prepare again");
  const [campaign] = await read(sql`SELECT id,status,current_plan_revision_id FROM sim_campaigns
    WHERE id=${parent.campaign_id}::uuid ${lock ? sql`FOR UPDATE` : sql``}`);
  const units: DiagnosticRow[] = await read<DiagnosticRow>(sql`SELECT to_jsonb(unit) AS unit,attempt.token AS parent_attempt_token,
      work.generation_id,work.target_id,work.stage,
      concat_ws(':',unit.tableoid,unit.xmin,unit.ctid) AS unit_version,
      (unit.retry_after IS NULL OR unit.retry_after<=clock_timestamp()) AS retry_ready,
      (unit.attempts BETWEEN 1 AND 3 AND ${progressiveCfdOrdinaryRetryHistoryAvailableSql()}
        AND (unit.attempts<2 OR ${progressiveCfdOrdinaryAttemptCountSql()}<2
          OR ${progressiveCfdBoundedNoEvidenceRecoveryAvailableSql()} OR ${progressiveCfdCompletionRetryAvailableSql()})) AS retry_available,
      EXISTS (SELECT FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id=unit.id) AS extension,
      EXISTS (SELECT FROM results cell JOIN polar_analysis_targets target ON target.id=work.target_id
        WHERE cell.airfoil_id=target.airfoil_id AND cell.aoa_deg=unit.aoa_deg
          AND (cell.status IN ('queued','running','done') OR cell.current_result_attempt_id IS NOT NULL
            OR cell.current_canonical_selection_id IS NOT NULL)
          AND cell.simulation_preset_revision_id IN (
            SELECT revision_id FROM progressive_generation_targets scope WHERE scope.generation_id=generation.id AND scope.target_id=work.target_id
            UNION SELECT recipe.execution_revision_id FROM progressive_cfd_attempts history
              JOIN progressive_cfd_execution_recipes recipe ON recipe.id=history.execution_recipe_id WHERE history.unit_id=unit.id)) AS canonical_owner,
      EXISTS (SELECT FROM sync_sweep_promise_points point JOIN sync_sweep_promises promise ON promise.id=point.promise_id
        JOIN polar_analysis_targets target ON target.id=work.target_id
        WHERE point.airfoil_id=target.airfoil_id AND point.aoa_deg=unit.aoa_deg
          AND point.status='active' AND promise.status='active' AND promise."expiresAt">clock_timestamp()
          AND point.simulation_preset_revision_id IN (
            SELECT revision_id FROM progressive_generation_targets scope WHERE scope.generation_id=generation.id AND scope.target_id=work.target_id
            UNION SELECT recipe.execution_revision_id FROM progressive_cfd_attempts history
              JOIN progressive_cfd_execution_recipes recipe ON recipe.id=history.execution_recipe_id WHERE history.unit_id=unit.id)) AS reserved,
      EXISTS (SELECT FROM progressive_publication_recoveries recovery WHERE recovery.unit_id=unit.id) AS publication_recovery,
      EXISTS (SELECT FROM progressive_cfd_attempts history JOIN progressive_cfd_evidence receipt ON receipt.attempt_token=history.token
        WHERE history.unit_id=unit.id) AS physical_receipt,
      EXISTS (SELECT FROM progressive_cfd_attempts history JOIN result_attempts raw
        ON (raw.sim_job_id=history.sim_job_id OR raw.engine_job_id=history.sim_job_id::text) AND raw.aoa_deg=unit.aoa_deg
        WHERE history.unit_id=unit.id) AS raw_attempt,
      EXISTS (SELECT FROM progressive_cfd_attempts history JOIN solver_evidence_artifacts artifact
        ON (artifact.sim_job_id=history.sim_job_id OR artifact.engine_job_id=history.sim_job_id::text) AND artifact.aoa_deg=unit.aoa_deg
        WHERE history.unit_id=unit.id) AS artifact,
      EXISTS (SELECT FROM progressive_cfd_units sibling JOIN progressive_work sibling_work ON sibling_work.id=sibling.work_id
        WHERE sibling_work.target_id=work.target_id AND sibling.aoa_deg=unit.aoa_deg AND sibling.id<>unit.id
          AND (sibling.lease_token IS NOT NULL OR sibling.lease_owner IS NOT NULL OR sibling.lease_until IS NOT NULL
            OR EXISTS (SELECT FROM progressive_cfd_attempts running WHERE running.unit_id=sibling.id AND running.outcome='running')
            -- A completed fast predecessor in this generation is not precise
            -- evidence. Leases and running history above always remain owners.
            OR EXISTS (SELECT FROM progressive_cfd_attempts history JOIN progressive_cfd_evidence receipt ON receipt.attempt_token=history.token
              JOIN result_attempts raw ON raw.id=receipt.result_attempt_id WHERE history.unit_id=sibling.id AND raw.valid_for_polar
                AND NOT (work.stage=3 AND sibling_work.stage=2 AND sibling_work.generation_id=work.generation_id
                  AND sibling.state='complete')))) AS competing_owner
    FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
    JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    WHERE attempt.sim_job_id=${simJobId}::uuid ORDER BY unit.id LIMIT ${TARGETED_DIAGNOSTIC_MAX_UNITS + 1}
    ${lock ? sql`FOR UPDATE OF generation,work,unit,attempt` : sql``}`);
  requireTargetedDiagnostic(units.length>0 && units.length<=TARGETED_DIAGNOSTIC_MAX_UNITS,
    "the parent has no bounded exact unit group");
  const workId = units[0].unit.work_id;
  requireTargetedDiagnostic(units.every(row => row.unit.work_id===workId), "the execution mixes work or target ownership");
  const [context] = await read<DiagnosticRow>(sql`SELECT to_jsonb(work) AS work,to_jsonb(generation) AS generation,
      to_jsonb(scope) AS scope,to_jsonb(target) AS target,revision.snapshot AS source_snapshot,
      ${effectiveProgressiveStageSql()} AS effective_stage,${progressiveCfdAdmissionSql()} AS admitted,
      ${progressiveFastTargetSettledSql()} AS fast_target_settled,
      concat_ws(':',work.tableoid,work.xmin,work.ctid) AS work_version,
      concat_ws(':',generation.tableoid,generation.xmin,generation.ctid) AS generation_version,
      concat_ws(':',scope.tableoid,scope.xmin,scope.ctid) AS scope_version,
      concat_ws(':',target.tableoid,target.xmin,target.ctid) AS target_version,
      concat_ws(':',revision.tableoid,revision.xmin,revision.ctid) AS revision_version
    FROM progressive_work work JOIN progressive_generations generation ON generation.id=work.generation_id
    JOIN progressive_generation_targets scope ON scope.generation_id=generation.id AND scope.target_id=work.target_id
    JOIN polar_analysis_targets target ON target.id=work.target_id
    JOIN simulation_preset_revisions revision ON revision.id=scope.revision_id
    WHERE work.id=${workId}::uuid ${lock ? sql`FOR SHARE OF scope,target,revision` : sql``}`);
  const unitIds = units.map(row => String(row.unit.id));
  const attempts: DiagnosticRow[] = await read<DiagnosticRow>(sql`SELECT history.*,
      concat_ws(':',history.tableoid,history.xmin,history.ctid) AS tuple_version
    FROM progressive_cfd_attempts history WHERE history.unit_id IN (${ids(unitIds)})
    ORDER BY history.unit_id,history.started_at,history.token LIMIT ${TARGETED_DIAGNOSTIC_MAX_UNITS * 5 + 1}
    ${lock ? sql`FOR UPDATE OF history` : sql``}`);
  requireTargetedDiagnostic(attempts.length<=TARGETED_DIAGNOSTIC_MAX_UNITS * 5, "attempt history exceeds the existing unit ceiling");
  const jobIds: string[] = [...new Set<string>(attempts.filter(row => row.sim_job_id!==null).map(row => String(row.sim_job_id)))].sort();
  requireTargetedDiagnostic(jobIds.includes(simJobId), "the parent lost its original attempt ownership");
  const recipeIds: string[] = [...new Set<string>(attempts.filter(row => row.execution_recipe_id!==null).map(row => String(row.execution_recipe_id)))].sort();
  const recipes = recipeIds.length ? await read<DiagnosticRow>(sql`SELECT recipe.*,revision.snapshot,
      concat_ws(':',recipe.tableoid,recipe.xmin,recipe.ctid) AS tuple_version,
      concat_ws(':',revision.tableoid,revision.xmin,revision.ctid) AS revision_version
    FROM progressive_cfd_execution_recipes recipe JOIN simulation_preset_revisions revision ON revision.id=recipe.execution_revision_id
    WHERE recipe.id IN (${sql.join(recipeIds.map(id => sql`${id}`), sql`, `)}) ORDER BY recipe.id
    ${lock ? sql`FOR SHARE OF recipe,revision` : sql``}`) : [];
  const jobs = await read<DiagnosticRow>(sql`WITH conflict_owners AS MATERIALIZED (
      SELECT conflict.incoming_payload->>'engineJobId' AS engine_job_id,
        conflict.incoming_payload->>'executionId' AS execution_id,
        conflict.artifact_manifest->>'promiseId' AS promise_id
      FROM sync_import_conflicts conflict
      WHERE conflict.status='pending' AND conflict.data_type='polars'
    )
    SELECT job.id,job.campaign_id,job.airfoil_id,job.simulation_preset_revision_id,
      job.parent_job_id,job.engine_job_id,job.status,job.engine_state,job.reference_chord_m,job.request_payload,
      job.total_cases,job.completed_cases,job."ingestedAt" AS ingested_at,job.ingest_lease_token,job.ingest_lease_expires_at,
      concat_ws(':',job.tableoid,job.xmin,job.ctid) AS tuple_version,
      EXISTS (SELECT FROM progressive_cfd_attempts sibling WHERE sibling.sim_job_id=job.id
        AND (sibling.outcome='running' OR sibling.finished_at IS NULL)) AS unsettled_sibling,
      (SELECT jsonb_agg(owned ORDER BY owned.token) FROM (
        SELECT attempt.token,attempt.unit_id,attempt.execution_recipe_id,unit.aoa_deg,
          work.generation_id,work.target_id,work.stage
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        JOIN progressive_work work ON work.id=unit.work_id WHERE attempt.sim_job_id=job.id
        ORDER BY attempt.token LIMIT ${TARGETED_DIAGNOSTIC_MAX_UNITS + 1}) owned) AS owned_units,
      EXISTS (SELECT FROM progressive_report_archive_members member WHERE member.source_kind='remote'
        AND member.member_kind='report' AND member.sim_job_id=job.id
        AND NOT EXISTS (SELECT FROM progressive_remote_reports report WHERE report.sim_job_id=job.id
          AND report.sequence=member.sequence AND report.content_signature=member.content_signature)) AS archive_tail,
      (EXISTS (SELECT FROM result_attempts raw WHERE raw.sim_job_id=job.id OR raw.engine_job_id=job.id::text)
        OR EXISTS (SELECT FROM solver_evidence_artifacts artifact WHERE artifact.sim_job_id=job.id OR artifact.engine_job_id=job.id::text)
        OR EXISTS (SELECT FROM progressive_remote_evidence_receipts receipt WHERE receipt.sim_job_id=job.id)
        OR EXISTS (SELECT FROM progressive_cfd_runtime_progress runtime JOIN progressive_cfd_attempts attempt
          ON attempt.token=runtime.attempt_token WHERE attempt.sim_job_id=job.id AND (runtime.active_seconds>0 OR runtime.solver_running))) AS no_start_contradiction,
      EXISTS (SELECT FROM progressive_remote_report_obligations pending WHERE pending.sim_job_id=job.id) AS pending_report,
      EXISTS (SELECT FROM conflict_owners conflict
        WHERE conflict.engine_job_id=job.id::text
          OR conflict.execution_id=job.id::text
          OR conflict.promise_id=(SELECT promise_id::text FROM progressive_remote_dispatches WHERE sim_job_id=job.id)) AS conflict,
      EXISTS (SELECT FROM results cell WHERE cell.sim_job_id=job.id AND cell.status IN ('queued','running')) AS result_owner,
      EXISTS (SELECT FROM sim_jobs child WHERE child.parent_job_id=job.id) AS child,
      EXISTS (SELECT FROM progressive_cfd_runtime_progress runtime JOIN progressive_cfd_attempts attempt ON attempt.token=runtime.attempt_token
        WHERE attempt.sim_job_id=job.id AND runtime.active_seconds>attempt.active_seconds) AS runtime_owner,
      EXISTS (SELECT FROM progressive_cfd_attempts history JOIN progressive_cancelled_runtime_charges charge ON charge.attempt_token=history.token
        WHERE history.sim_job_id=job.id) AS runtime_charge
    FROM sim_jobs job WHERE job.id IN (${ids(jobIds)}) ORDER BY job.id ${lock ? sql`FOR UPDATE OF job` : sql``}`);
  const stops = await read<DiagnosticRow>(sql`SELECT * FROM progressive_cfd_execution_stops
    WHERE sim_job_id IN (${ids(jobIds)}) ORDER BY sim_job_id ${lock ? sql`FOR SHARE` : sql``}`);
  const dispatches = await read<DiagnosticRow>(sql`SELECT dispatch.*,
      jsonb_build_object('id',promise.id,'status',promise.status,'registered_solver_id',promise.registered_solver_id,
        'airfoil_id',promise.airfoil_id,'simulation_preset_revision_id',promise.simulation_preset_revision_id,'aoa_count',promise.aoa_count) AS promise,
      jsonb_build_object('id',solver.id,'instance_id',solver.instance_id,'credential_version',solver.credential_version,'revoked_at',solver.revoked_at) AS solver,
      EXISTS (SELECT FROM sync_sweep_promise_points point WHERE point.promise_id=promise.id AND point.status='active') AS active_point,
      EXISTS (SELECT FROM sync_remote_promise_cancellations cancellation WHERE cancellation.promise_id=promise.id AND cancellation.state<>'delivered') AS cancellation_pending
    FROM progressive_remote_dispatches dispatch JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id
    JOIN registered_remote_solvers solver ON solver.id=dispatch.solver_id
    WHERE dispatch.sim_job_id IN (${ids(jobIds)}) ORDER BY dispatch.sim_job_id
    ${lock ? sql`FOR SHARE OF dispatch,promise,solver` : sql``}`);
  const diagnostics = await read<DiagnosticRow>(sql`SELECT diagnostic.*,source.aoa_deg,source.case_slug
    FROM progressive_remote_diagnostic_receipts diagnostic JOIN progressive_remote_report_sources source
      ON source.sim_job_id=diagnostic.sim_job_id AND source.sequence=diagnostic.sequence
      AND source.point_content_signature=diagnostic.point_content_signature
    WHERE diagnostic.sim_job_id IN (${ids(jobIds)}) ORDER BY diagnostic.sim_job_id,diagnostic.point_content_signature
    LIMIT ${TARGETED_DIAGNOSTIC_MAX_UNITS * 5 + 1} ${lock ? sql`FOR SHARE OF diagnostic,source` : sql``}`);
  requireTargetedDiagnostic(diagnostics.length<=TARGETED_DIAGNOSTIC_MAX_UNITS * 5,
    "diagnostic receipts exceed the bounded history inventory");
  const plans = await read<DiagnosticRow>(sql`SELECT * FROM progressive_cfd_recovery_plans
    WHERE unit_id IN (${ids(unitIds)}) ORDER BY unit_id,ordinal ${lock ? sql`FOR SHARE` : sql``}`);
  const claims = await read<DiagnosticRow>(sql`SELECT claim.* FROM progressive_cfd_recovery_claims claim
    JOIN progressive_cfd_attempts attempt ON attempt.token=claim.attempt_token
    WHERE attempt.unit_id IN (${ids(unitIds)}) ORDER BY claim.attempt_token ${lock ? sql`FOR SHARE OF claim` : sql``}`);
  const reports = await read<DiagnosticRow>(sql`SELECT report.sim_job_id,report.sequence,report.content_signature,
      report.archive_bundle_id,report.archived_at,report.result_payload_hash,
      concat_ws(':',report.tableoid,report.xmin,report.ctid) AS tuple_version,
      to_jsonb(inventory) AS inventory,to_jsonb(applied) AS applied,
      (SELECT count(*)::integer FROM progressive_remote_report_sources source
        WHERE source.sim_job_id=report.sim_job_id AND source.sequence=report.sequence) AS source_count,
      (SELECT encode(sha256(convert_to(coalesce(jsonb_agg(to_jsonb(source) ORDER BY source.point_content_signature),'[]'::jsonb)::text,'UTF8')),'hex')
        FROM progressive_remote_report_sources source WHERE source.sim_job_id=report.sim_job_id AND source.sequence=report.sequence) AS sources_sha256,
      to_jsonb(bundle) AS bundle,to_jsonb(member) AS member
    FROM progressive_remote_reports report
    LEFT JOIN progressive_remote_report_inventories inventory USING(sim_job_id,sequence)
    LEFT JOIN progressive_remote_progress_receipts applied USING(sim_job_id,sequence)
    LEFT JOIN progressive_report_archive_bundles bundle ON bundle.id=report.archive_bundle_id
    LEFT JOIN progressive_report_archive_members member ON member.bundle_id=bundle.id AND member.source_kind='remote'
      AND member.member_kind='report' AND member.sim_job_id=report.sim_job_id AND member.sequence=report.sequence
      AND member.content_signature=report.content_signature
    WHERE report.sim_job_id IN (${ids(jobIds)}) ORDER BY report.sim_job_id,report.sequence
    LIMIT ${TARGETED_DIAGNOSTIC_MAX_REPORTS + 1} ${lock ? sql`FOR SHARE OF report` : sql``}`);
  requireTargetedDiagnostic(reports.length<=TARGETED_DIAGNOSTIC_MAX_REPORTS, "reports exceed the bounded retention inventory");
  return diagnosticJson({ simJobId,epoch:epoch ?? null,campaign:campaign ?? null,context:context ?? null,
    units,attempts,recipes,jobs,stops,dispatches,diagnostics,plans,claims,reports });
}

export async function targetedDiagnosticTransaction<T>(
  db: DB, action: (connection: DB) => Promise<T>, signal?: AbortSignal,
): Promise<T> {
  signal?.throwIfAborted();
  return db.transaction(async transaction => {
    const connection = transaction as unknown as DB;
    await connection.execute(signal ? sql`SET LOCAL lock_timeout='250ms'` : sql`SET LOCAL lock_timeout='3s'`);
    await connection.execute(signal ? sql`SET LOCAL statement_timeout='2s'` : sql`SET LOCAL statement_timeout='20s'`);
    signal?.throwIfAborted();
    const result = await action(connection);
    signal?.throwIfAborted();
    return result;
  });
}

export function targetedDiagnosticStateSignature(state: TargetedDiagnosticState) {
  return analysisContentHash(state);
}
