import { eq, sql } from "drizzle-orm";
import type { DiagnosticRow as Row } from "./progressive-targeted-diagnostic-state";
import type { EngineExecutionStopProof } from "../../engine-client/src/types";
import { isFastWakeRequestV1 } from "../../engine-client/src/fast-wake";
import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { exactValidSolverManifestSql } from "./evidence-manifest";
import { validateProgressiveExecutionStopProof } from "./progressive-execution-stop-proof";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { FIRST_WAKE_POLICY, firstWakeBindingSql } from "./progressive-first-wake";
import { FirstWakeRefused, requireFirstWake, type FirstWakeScope } from "./progressive-first-wake-policy";
import { readBoundProgressiveRawArchive } from "./progressive-evidence-custody";
import { archivedAttemptApplicationSha256Sql } from "./attempt-receipt-source";
import { fastRansCreditSql } from "./progressive-fast-rans-credit";
import { progressiveRemoteReportInventory } from "./progressive-remote-inventory";
import { verifyFirstWakeDiagnostic } from "./progressive-first-wake-diagnostic";
import { pilotDispatchesClosed } from "./registered-fast-pilot-drain";
import { registeredRemoteSolvers } from "./schema";
import { isFinalProgressiveRemoteReport, validateProgressiveRemoteReport } from "./progressive-remote-report";

export interface FirstWakePredecessor {
  reviewSha256: string;
  windowId: string;
  windowPlanSha256: string;
  disabledAt: string;
  closedAt: string;
  claimed: number;
  proofSha256: string;
}
type PreviousReview = {
  scope: FirstWakeScope;
  worker: unknown;
  units: readonly { unitId: string; workId: string; targetId: string; recipeId: string }[];
};

// Other active FAST authorizations on this registration must be withdrawn
// through their own operators. This reader cannot revoke or adopt any of them.
function noCompetingFastPolicy() {
  const policies = ["wake", "rho_tail", "gas_selector", "rho_cohort", "rho_rollout"] as const;
  return sql.join(
    policies.map((name) => {
      const prefix = "progressive_fast_" + name;
      const table = name === "rho_cohort" || name === "rho_rollout" ? prefix + "s" : prefix + "_policies";
      return sql`NOT EXISTS (SELECT FROM ${sql.identifier(table)} other
      WHERE other.solver_id=p.solver_id AND other.expires_at>clock_timestamp()
        AND NOT EXISTS (SELECT FROM ${sql.identifier(prefix + "_disables")} disabled
          WHERE disabled.review_sha256=other.review_sha256))`;
    }),
    sql` AND `,
  );
}

// A terminal one-point execution may have many running progress reports.
// Stream by assignment and sequence, keeping only signatures. Compacted
// bodies already carry immutable exact-byte archive member receipts.
async function verifyReports(
  db: DB,
  r: Row,
  execution: ReturnType<typeof verifyProgressiveRemoteExecution>,
  point?: Row,
) {
  let after = 0,
    sourceSignature: string | undefined;
  const pins: unknown[] = [];
  while (after < r.last_sequence) {
    const page = await db.execute<Row>(sql`
      SELECT report.sequence::float8 AS sequence,report.content_signature,
        resolve_progressive_report(report.report,report.result_payload_hash) AS report,report.archive_bundle_id,
        inventory.inventory_signature,inventory.source_count,applied.content_signature AS applied_signature,
        report.report->'stopProof'=stop.proof AS stopped,
        COALESCE((SELECT jsonb_agg(jsonb_build_object('point_content_signature',src.point_content_signature,
          'aoa_deg',src.aoa_deg,'case_slug',src.case_slug) ORDER BY src.point_content_signature)
          FROM progressive_remote_report_sources src WHERE src.sim_job_id=report.sim_job_id AND src.sequence=report.sequence),'[]'::jsonb) AS sources,
        EXISTS (SELECT FROM progressive_report_archive_members member JOIN progressive_report_archive_bundles bundle ON bundle.id=member.bundle_id
          WHERE member.source_kind='remote' AND member.sim_job_id=report.sim_job_id AND member.sequence=report.sequence
            AND member.member_kind='report' AND member.content_signature=report.content_signature
            AND member.bundle_id=report.archive_bundle_id AND bundle.source_kind='remote' AND bundle.sim_job_id=report.sim_job_id
            AND report.archived_at IS NOT NULL AND report.report->'archivedReport'='true'::jsonb
            AND report.result_payload_hash IS NULL AND bundle.verified_at IS NOT NULL AND member.report_sha256 ~ '^[0-9a-f]{64}$' AND member.report_byte_size>0) AS archived
      FROM progressive_remote_reports report
      JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=report.sim_job_id
      LEFT JOIN progressive_remote_report_inventories inventory
        ON inventory.sim_job_id=report.sim_job_id AND inventory.sequence=report.sequence
          AND inventory.report_content_signature=report.content_signature
      LEFT JOIN progressive_remote_progress_receipts applied ON applied.sim_job_id=report.sim_job_id AND applied.sequence=report.sequence
      WHERE report.sim_job_id=${r.sim_job_id}::uuid AND report.sequence>${after} AND report.sequence<=${r.last_sequence}
      ORDER BY report.sequence LIMIT 32`);
    requireFirstWake(page.length > 0, "predecessor report history changed");
    for (const report of page) {
      const sources = report.sources as Row[];
      requireFirstWake(
        report.sequence === after + 1 &&
          report.report.executionId === r.sim_job_id &&
          report.report.solverId === execution.solverId &&
          report.report.promiseId === r.promise_id &&
          report.report.assignmentSignature === r.content_signature &&
          report.report.sequence === report.sequence &&
          report.applied_signature === report.content_signature &&
          report.source_count === sources.length &&
          analysisContentHash({
            kind: "progressive-remote-report-inventory-v1",
            executionId: r.sim_job_id,
            sequence: Number(report.sequence),
            reportContentSignature: report.content_signature,
            sources,
          }) === report.inventory_signature,
        "predecessor report inventory is unsigned or incomplete",
      );
      if (report.archive_bundle_id !== null)
        requireFirstWake(report.archived === true, "predecessor report archive is unverified");
      else {
        let validated: ReturnType<typeof validateProgressiveRemoteReport>;
        try {
          validated = validateProgressiveRemoteReport(report.report, execution);
        } catch {
          throw new FirstWakeRefused("First-attempt FAST wake: predecessor report is invalid");
        }
        requireFirstWake(
          validated.contentSignature === report.content_signature &&
            progressiveRemoteReportInventory(validated.report, validated.contentSignature).inventorySignature ===
              report.inventory_signature,
          "predecessor report or source signature changed",
        );
      }
      if (report.sequence === r.last_sequence) {
        requireFirstWake(
          report.stopped === true &&
            report.report.status?.state === r.engine_state &&
            isFinalProgressiveRemoteReport(report.report),
          "predecessor terminal report or stop differs",
        );
      }
      requireFirstWake(
        sources.every(
          (source) =>
            point &&
            source.point_content_signature === point.point_content_signature &&
            source.aoa_deg === 0 &&
            source.case_slug === point.engine_case_slug,
        ),
        "unsettled predecessor report source",
      );
      if (report.sequence === point?.sequence && sources.length === 1)
        sourceSignature = String(report.content_signature);
      pins.push([report.sequence, report.content_signature, report.inventory_signature]);
      after = report.sequence;
    }
  }
  return { sourceSignature, sha256: analysisContentHash(pins) };
}

// Start with the one reviewed list. Preserve missing joins for explicit
// refusal, and retrieve at most two physical witnesses to detect ambiguity.
function predecessorGrants(db: DB, digest: string) {
  return db.execute<Row>(sql`SELECT g.unit_id,g.work_id,g.target_id,g.recipe_id,g.receipt_sha256,
    c.attempt_token,c.window_id,a.outcome,a.active_seconds,a.execution_recipe_id,a.sim_job_id,
    extract(epoch FROM c.claimed_at)::text AS claimed_at,extract(epoch FROM a.started_at)::text AS started_at,
    extract(epoch FROM a.finished_at)::text AS finished_at, a.owner, unit.state AS unit_state,
    ${fastRansCreditSql()} AS credited,
    unit.attempts,unit.active_seconds AS charged,unit.lease_token,unit.lease_owner,unit.lease_until,
    job.status AS job_status,job.engine_state,job.engine_job_id,job.total_cases,job.completed_cases,job."ingestedAt" AS ingested_at,
    job.ingest_lease_token,job.ingest_lease_expires_at,job.ingest_lease_claimed_at,job.ingest_lease_previous_status,
    job.request_payload,job.campaign_id,
    job.simulation_preset_revision_id AS job_revision_id,job.airfoil_id AS job_airfoil_id,
    dispatch.envelope,dispatch.promise_id,dispatch.content_signature,
    promise.status AS promise_status,stop.proof,stop.proof_signature,
    ${firstWakeBindingSql(sql`a.token`, sql`unit`, sql`work`, sql`generation`, sql`a.execution_recipe_id`, sql`policy.solver_id`)} AS bound,
    EXISTS (SELECT FROM progressive_remote_report_obligations pending WHERE pending.sim_job_id=a.sim_job_id)
      OR EXISTS (SELECT FROM sync_sweep_promise_points point WHERE point.promise_id=dispatch.promise_id AND point.status='active')
      OR EXISTS (SELECT FROM progressive_worker_reports pending WHERE pending.sim_job_id=a.sim_job_id AND pending.acknowledged_at IS NULL)
      OR EXISTS (SELECT FROM progressive_worker_report_conflicts pending WHERE pending.sim_job_id=a.sim_job_id)
      OR EXISTS (SELECT FROM progressive_worker_delivery_points pending WHERE pending.sim_job_id=a.sim_job_id AND NOT pending.received)
      OR EXISTS (SELECT FROM progressive_worker_delivery_failures pending WHERE pending.sim_job_id=a.sim_job_id)
      OR EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims pending WHERE pending.sim_job_id=a.sim_job_id)
      OR EXISTS (SELECT FROM progressive_worker_archive_deliveries pending
        WHERE pending.sim_job_id=a.sim_job_id AND (pending.claim_token IS NOT NULL OR NOT EXISTS (
          SELECT FROM progressive_worker_archive_receipts receipt WHERE receipt.sim_job_id=pending.sim_job_id
            AND receipt.point_content_signature=pending.point_content_signature)))
      OR EXISTS (SELECT FROM progressive_worker_archive_reclaims pending WHERE pending.sim_job_id=a.sim_job_id AND pending.completed_at IS NULL)
      OR EXISTS (SELECT FROM sync_brokered_evidence_uploads pending WHERE pending.promise_id=dispatch.promise_id
        AND (pending.claim_token IS NOT NULL OR pending.state NOT IN ('bound','revoked','expired')))
      OR EXISTS (SELECT FROM sync_remote_promise_cancellations pending WHERE pending.promise_id=dispatch.promise_id AND pending.state<>'delivered')
      AS pending_delivery,
    (SELECT max(report.sequence)::float8 FROM progressive_remote_reports report WHERE report.sim_job_id=a.sim_job_id) AS last_sequence,
    COALESCE((SELECT jsonb_agg(to_jsonb(e) ORDER BY e.result_attempt_id) FROM (
      SELECT evidence.result_attempt_id,evidence.evidence_signature,evidence.solver_active_seconds,
        raw.result_id,raw.source,raw.regime,raw.unsteady,raw.status,raw.aoa_deg,
        raw.airfoil_id,raw.simulation_preset_revision_id,raw.sim_job_id,raw.engine_job_id,raw.engine_case_slug,
        raw.solver_runtime_build_id,runtime.build_id,runtime.application_source_sha256,
        CASE WHEN raw.evidence_archive_id IS NULL THEN raw.evidence_payload END AS inline_payload,
        ${archivedAttemptApplicationSha256Sql(sql`raw`)} AS archived_signature,
        extract(epoch FROM receipt.received_at)::text AS received_at,upload.id AS upload_id,
        receipt.sequence,receipt.point_content_signature,receipt.remote_result_id,receipt.remote_result_attempt_id,receipt.storage_only,
        archive.id AS archive_id,archive.blob_id,blob.generation,blob.sha256,blob.byte_size,blob.backend,blob.compression,extract(epoch FROM blob."verifiedAt")::text AS verified_at,
        ${exactValidSolverManifestSql(sql`raw.result_id`, sql`raw.id`)} AS manifest
      FROM progressive_cfd_evidence evidence JOIN result_attempts raw ON raw.id=evidence.result_attempt_id
      LEFT JOIN solver_runtime_builds runtime ON runtime.id=raw.solver_runtime_build_id
      LEFT JOIN progressive_remote_evidence_receipts receipt ON receipt.result_attempt_id=raw.id AND receipt.sim_job_id=a.sim_job_id
      LEFT JOIN solver_evidence_archives archive ON archive.result_attempt_id=raw.id AND archive.result_id=raw.result_id AND archive.state='current'
      LEFT JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id
      LEFT JOIN sync_brokered_evidence_uploads upload ON upload.canonical_result_attempt_id=raw.id
        AND upload.canonical_artifact_id=archive.source_artifact_id AND upload.state='bound'
        AND upload.promise_id=dispatch.promise_id AND upload.solver_id=policy.solver_id
      WHERE evidence.attempt_token=a.token ORDER BY evidence.result_attempt_id LIMIT 2) e),'[]'::jsonb) AS evidence
    FROM progressive_first_wake_grants g JOIN progressive_first_wake_policies policy USING(review_sha256)
    JOIN progressive_cfd_units unit ON unit.id=g.unit_id JOIN progressive_work work ON work.id=unit.work_id
    JOIN progressive_generations generation ON generation.id=work.generation_id
    LEFT JOIN progressive_first_wake_claims c USING(unit_id)
    LEFT JOIN progressive_cfd_attempts a ON a.token=c.attempt_token AND a.unit_id=g.unit_id
    LEFT JOIN sim_jobs job ON job.id=a.sim_job_id
    LEFT JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=job.id AND dispatch.solver_id=policy.solver_id
    LEFT JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id AND promise.registered_solver_id=policy.solver_id
      AND promise.airfoil_id=job.airfoil_id AND promise.simulation_preset_revision_id=job.simulation_preset_revision_id
    LEFT JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=job.id AND stop.engine_job_id=job.engine_job_id AND stop.epoch_id=generation.epoch_id
    WHERE g.review_sha256=${digest} AND g.work_id=work.id AND g.target_id=work.target_id
      AND work.generation_id=policy.generation_id AND work.stage=2 AND unit.aoa_deg=0
    ORDER BY g.position LIMIT 49`);
}

// A stopped, uncredited failure earns no credit. A signed cancellation
// without a physical start must have zero cost and no report source.
async function settledClaim(db: DB, scope: FirstWakeScope, window: Row, r: Row) {
  requireFirstWake(
    r.window_id === window.id &&
      r.bound === true &&
      ["complete", "failed", "cancelled"].includes(r.outcome) &&
      r.owner === "remote-progressive-" + scope.solverId &&
      r.finished_at !== null &&
      Number(r.finished_at) >= Number(r.started_at) &&
      Number(r.finished_at) <= Number(window.ended_at) &&
      Number(r.claimed_at) <= Number(window.disabled_at) &&
      r.attempts === 1 &&
      r.lease_token === null &&
      r.lease_owner === null &&
      r.lease_until === null &&
      Number.isFinite(Number(r.active_seconds)) &&
      Number(r.active_seconds) >= 0 &&
      Number(r.active_seconds) <= 900 &&
      Number(r.charged) === Number(r.active_seconds) &&
      r.pending_delivery === false,
    "predecessor claim, charge, lease or delivery is not settled",
  );
  const evidence = r.evidence as Row[];
  requireFirstWake(
    r.sim_job_id &&
      r.envelope &&
      r.proof &&
      ["done", "failed", "cancelled"].includes(r.job_status) &&
      r.campaign_id === scope.campaignId &&
      r.request_payload?.fastPilotWindowId === window.id &&
      r.ingested_at !== null &&
      r.ingest_lease_token === null &&
      r.ingest_lease_expires_at === null &&
      r.ingest_lease_claimed_at === null &&
      r.ingest_lease_previous_status === null &&
      ["fulfilled", "cancelled", "expired"].includes(r.promise_status) &&
      r.engine_job_id === r.sim_job_id &&
      Number.isSafeInteger(r.last_sequence) &&
      r.last_sequence > 0,
    "predecessor assignment, ingestion, report or promise is not settled",
  );
  let execution: ReturnType<typeof verifyProgressiveRemoteExecution>;
  const stop = r.proof as EngineExecutionStopProof;
  try {
    validateProgressiveExecutionStopProof(stop);
    execution = verifyProgressiveRemoteExecution(r.envelope, {
      executionId: r.sim_job_id,
      solverId: scope.solverId,
      promiseId: r.promise_id,
      contentSignature: r.content_signature,
    });
  } catch {
    throw new FirstWakeRefused("First-attempt FAST wake: predecessor signed assignment or stop changed");
  }
  const [issued] = execution.scope.units;
  requireFirstWake(
    stop.job_id === r.sim_job_id &&
      analysisContentHash(stop) === r.proof_signature &&
      execution.scope.units.length === 1 &&
      issued.unitId === r.unit_id &&
      issued.token === r.attempt_token &&
      issued.alpha === 0 &&
      issued.activeBudgetSeconds === 900 &&
      execution.scope.recipeId === r.recipe_id &&
      execution.scope.generationId === scope.generationId &&
      execution.scope.epochId === scope.epochId &&
      execution.scope.targetId === r.target_id &&
      execution.scope.stage === 2 &&
      !execution.scope.continuation &&
      isFastWakeRequestV1(execution.request) &&
      analysisContentHash(execution.request) === analysisContentHash(r.request_payload.engineRequest) &&
      analysisContentHash(execution.scope) === analysisContentHash(r.request_payload.progressive),
    "predecessor execution, immutable request or stop identity differs",
  );
  const diagnostic = r.outcome === "failed" && evidence.length === 0
    ? await verifyFirstWakeDiagnostic(db, r, execution)
    : undefined;
  const reports = await verifyReports(db, r, execution, diagnostic?.point ?? evidence[0]);
  const noStart =
    stop.fence === "cancel_marker" &&
    stop.ownership_basis === "never_started_cancellation_fence" &&
    r.outcome === "cancelled" &&
    Number(r.active_seconds) === 0 &&
    r.completed_cases === 0 &&
    evidence.length === 0 &&
    !r.request_payload.remoteStartAuthorization &&
    !reports.sourceSignature;
  const auth = r.request_payload.remoteStartAuthorization;
  let retained: unknown = diagnostic?.retained ?? null;
  if (!noStart) {
    requireFirstWake(
      stop.fence === "terminal_result" &&
        stop.ownership_basis === "recorded_execution_namespace" &&
        auth?.kind === "authorized" &&
        auth.executionId === r.sim_job_id &&
        auth.contentSignature === r.content_signature &&
        Date.parse(auth.authorizedAt) >= Math.floor(Number(r.started_at) * 1000) &&
        Date.parse(auth.authorizedAt) < Date.parse(auth.expiresAt) &&
        Date.parse(auth.expiresAt) <= Date.parse(window.plan.expiresAt) &&
        Date.parse(auth.authorizedAt) <= Number(window.disabled_at) * 1000 &&
        r.completed_cases === 1 &&
        r.total_cases === 1 &&
        (diagnostic ? reports.sourceSignature === diagnostic.reportSignature : evidence.length === 1),
      "predecessor physical attempt needs an exact authorized, stopped, archived source",
    );
  }
  if (!noStart && !diagnostic) {
    const { inline_payload, archived_signature, ...point } = evidence[0];

    requireFirstWake(
      point.source === "solved" &&
        point.regime === "rans" &&
        point.unsteady === false &&
        point.status === "done" &&
        point.aoa_deg === 0 &&
        point.sim_job_id === r.sim_job_id &&
        point.engine_job_id === r.sim_job_id &&
        point.simulation_preset_revision_id === r.job_revision_id &&
        point.airfoil_id === r.job_airfoil_id &&
        point.manifest === true &&
        point.storage_only === false &&
        point.archive_id &&
        point.upload_id &&
        point.build_id?.trim() &&
        /^[0-9a-f]{64}$/.test(point.application_source_sha256) &&
        point.solver_active_seconds === r.active_seconds &&
        (inline_payload === null ? archived_signature : analysisContentHash(inline_payload)) ===
          point.evidence_signature &&
        reports.sourceSignature,
      "predecessor physical archive, receipt or report source differs",
    );
    try {
      const custody = await readBoundProgressiveRawArchive(
        db,
        {
          solverId: scope.solverId,
          promiseId: r.promise_id,
          engineJobId: r.sim_job_id,
          aoaDeg: 0,
          engineCaseSlug: point.engine_case_slug,
          remoteResultId: point.remote_result_id,
          remoteResultAttemptId: point.remote_result_attempt_id,
          progressiveEvidence: {
            sequence: point.sequence,
            reportContentSignature: reports.sourceSignature,
            pointContentSignature: point.point_content_signature,
          },
        },
        { resultId: point.result_id, resultAttemptId: point.result_attempt_id },
        point.upload_id,
        async (_, archiveId) => {
          requireFirstWake(archiveId === point.archive_id, "predecessor archive identity changed");
        },
      );
      retained = { point, custodySha256: analysisContentHash(custody) };
    } catch (error) {
      if ((error as { code?: unknown })?.code) throw error;
      throw new FirstWakeRefused("First-attempt FAST wake: predecessor archive custody is incomplete");
    }
  }
  requireFirstWake(
    r.credited === (r.outcome === "complete") &&
      (r.credited ? r.unit_state === "complete" : r.unit_state !== "complete"),
    "predecessor terminal outcome and strict credit disagree",
  );
  return {
    attemptToken: r.attempt_token,
    claimedAt: r.claimed_at,
    startedAt: r.started_at,
    finishedAt: r.finished_at,
    outcome: r.outcome,
    credited: r.credited,
    activeSeconds: r.active_seconds,
    jobId: r.sim_job_id,
    jobStatus: r.job_status,
    promiseId: r.promise_id,
    promiseStatus: r.promise_status,
    assignmentSha256: r.content_signature,
    authorization: auth ?? null,
    stopSha256: r.proof_signature,
    reportsSha256: reports.sha256,
    retained,
  };
}

/** Cold operator proof only. Never called by scheduling, claims or heartbeat
 * polling. A predecessor contributes no credit, attempt allowance or budget.
 * Its stable signed identities survive report-body storage compaction. */
export async function verifyFirstWakePredecessor(
  db: DB,
  scope: FirstWakeScope,
  digest: string,
  previous: PreviousReview,
  currentWorker: unknown,
  linked?: { digest: string; mode: "replay" | "open" },
): Promise<FirstWakePredecessor> {
  const ownReview = linked?.digest;
  const identity = ["campaignId", "epochId", "generationId", "planRevisionId", "scopeSignature", "solverId"] as const;
  requireFirstWake(
    identity.every((key) => scope[key] === previous.scope[key]) &&
      analysisContentHash(currentWorker) === analysisContentHash(previous.worker),
    "predecessor scope, registered worker, build or capabilities changed",
  );
  const windows = await db.execute<Row>(sql`SELECT w.id,w.plan,w.plan_sha256,
    extract(epoch FROM w.opened_at)::text AS opened_at,extract(epoch FROM p.activated_at)::text AS activated_at,
    extract(epoch FROM d.disabled_at)::text AS disabled_at,extract(epoch FROM w.ended_at)::text AS ended_at,
    NOT EXISTS (SELECT FROM registered_short_work_only_windows other
      WHERE other.solver_id=w.solver_id AND (other.ended_at IS NULL OR
        (other.id<>w.id AND other.plan->>'firstWakeReviewSha256'=p.review_sha256))) AS no_open_window,
    EXISTS (SELECT FROM registered_remote_solvers s WHERE s.id=w.solver_id AND s.status='idle'
      AND s.last_heartbeat_at>=d.disabled_at AND s.active_promise_count=0 AND s.active_aoa_count=0
      -- Heartbeats merge top-level metadata. After closure a gateway-only
      -- update retains the last drain, while an active probe replaces it
      -- with this health timestamp or an explicit null on failure.
      AND (s.metadata->>'fastPilotDrainedAt')::timestamptz BETWEEN d.disabled_at
        AND (s.metadata#>>'{health,sampledAt}')::timestamptz
      AND (s.metadata->>'fastPilotDrainedAt'=s.metadata#>>'{health,sampledAt}'
        OR NOT ((s.metadata->'progressiveExecution') ?| ARRAY['fastWakeVersion','fastFiniteDVersion',
          'fastRhoTailVersion','fastRhoTailV2Version','fastGasSelectorVersion','fastGasSelectorV2Version']))
      AND s.metadata#>'{health,execution}' @> '{"activeJobs":0,"reservedCpuSlots":0,"activeAoaCount":0}'::jsonb
      AND (s.metadata#>>'{health,sampledAt}')::timestamptz>=d.disabled_at
      AND (s.metadata#>>'{health,sampledAt}')::timestamptz>clock_timestamp()-interval '60 seconds'
      AND (s.metadata#>>'{health,sampledAt}')::timestamptz<=clock_timestamp()+interval '30 seconds'
      AND NOT EXISTS (SELECT FROM sync_sweep_promises p2 WHERE p2.status='active'
        AND (p2.registered_solver_id=s.id OR (p2.registered_solver_id IS NULL AND p2.request_payload->>'solverId'=s.id::text))))
      AS current_idle,
    NOT EXISTS (SELECT FROM progressive_first_wake_policies child
      WHERE child.predecessor_review_sha256=p.review_sha256
        ${ownReview ? sql`AND child.review_sha256<>${ownReview}` : sql``}) AS no_successor,
    NOT EXISTS (SELECT FROM progressive_first_wake_policies competing
      WHERE competing.solver_id=p.solver_id AND competing.expires_at>clock_timestamp()
        AND NOT EXISTS (SELECT FROM progressive_first_wake_disables off WHERE off.review_sha256=competing.review_sha256)
        ${ownReview ? sql`AND competing.review_sha256<>${ownReview}` : sql``}) AND ${noCompetingFastPolicy()} AS no_competing_authority
    FROM progressive_first_wake_policies p
    JOIN progressive_first_wake_disables d USING(review_sha256)
    JOIN registered_short_work_only_windows w ON w.solver_id=p.solver_id
      AND w.plan->>'firstWakeReviewSha256'=p.review_sha256
    JOIN progressive_generations gen ON gen.id=p.generation_id AND gen.status='active' AND gen.stage>=2
      AND gen.scope_signature=${scope.scopeSignature} AND gen.epoch_id=${scope.epochId}::uuid
      AND gen.plan_revision_id=${scope.planRevisionId}::uuid AND NOT gen.benchmark_only
      AND gen.retained_benchmark_campaign_id IS NULL
    JOIN calculation_epochs epoch ON epoch.id=gen.epoch_id AND epoch.current
    JOIN sim_campaigns campaign ON campaign.id=gen.campaign_id AND campaign.id=${scope.campaignId}::uuid
      AND campaign.current_plan_revision_id=gen.plan_revision_id AND campaign.status='paused'
    WHERE p.review_sha256=${digest} AND p.generation_id=${scope.generationId}::uuid AND p.solver_id=${scope.solverId}::uuid
      AND w.opened_at>=p.activated_at AND w.expires_at<=p.expires_at
      AND d.disabled_at>=w.opened_at AND w.ended_at>=d.disabled_at AND w.ended_at<=clock_timestamp()
      AND w.plan @> (p.review->'worker') AND w.plan->>'policy'=${FIRST_WAKE_POLICY} AND w.plan->'version'='7'::jsonb
      AND w.plan->'wakeUnitIds'=p.review#>'{scope,unitIds}' AND w.plan->'capacity'=p.review#>'{scope,capacity}'
      AND w.plan->>'scopeSignature'=gen.scope_signature
      AND w.plan->>'expiresAt'=to_char(w.expires_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
    ORDER BY w.id LIMIT 2`);
  requireFirstWake(windows.length === 1, "predecessor needs exactly one explicitly disabled and closed V7 window");
  const window = windows[0];
  requireFirstWake(
    window.no_successor === true &&
      analysisContentHash(window.plan) === window.plan_sha256 &&
      (linked?.mode === "replay" || (window.no_open_window === true && window.no_competing_authority === true)),
    "predecessor window, successor or competing authorization is unresolved",
  );
  const [worker] = await db
    .select()
    .from(registeredRemoteSolvers)
    .where(eq(registeredRemoteSolvers.id, scope.solverId));
  // The explicit V7 close already required a disabled, measured drain. A
  // closed list stops requesting that transient probe. Check idle telemetry
  // and closed dispatches now, then require the full probe again at opening.
  const { fastPilotDrainProbes } = await import("./registered-fast-pilot");
  const probes = worker && (await fastPilotDrainProbes(db, window.plan, worker, worker.metadata));
  requireFirstWake(
    probes?.wake &&
      (linked?.mode === "replay" ||
        (window.current_idle === true && (await pilotDispatchesClosed(db, scope.solverId)))),
    "predecessor assignments or current worker state are unresolved",
  );

  const rows = await predecessorGrants(db, digest);
  requireFirstWake(rows.length === previous.units.length, "predecessor immutable grants are incomplete");
  const pins: unknown[] = [];
  let claimed = 0;
  for (const r of rows) {
    const member = previous.units[pins.length];
    requireFirstWake(
      member.unitId === r.unit_id &&
        member.targetId === r.target_id &&
        member.workId === r.work_id &&
        member.recipeId === r.recipe_id,
      "predecessor grant identity changed",
    );
    const grant = { unitId: r.unit_id, receiptSha256: r.receipt_sha256 };
    if (r.attempt_token === null) {
      requireFirstWake(
        r.attempts === 0 && r.charged === 0 && !r.credited && !r.lease_owner && !r.lease_token && !r.lease_until,
        "an unused predecessor grant has conflicting work",
      );
      pins.push(grant);
      continue;
    }
    claimed++;
    pins.push({ ...grant, ...(await settledClaim(db, scope, window, r)) });
  }
  return {
    reviewSha256: digest,
    windowId: String(window.id),
    windowPlanSha256: String(window.plan_sha256),
    disabledAt: String(window.disabled_at),
    closedAt: String(window.ended_at),
    claimed,
    proofSha256: analysisContentHash([
      digest,
      window.id,
      window.plan_sha256,
      window.activated_at,
      window.opened_at,
      window.disabled_at,
      window.ended_at,
      pins,
    ]),
  };
}
