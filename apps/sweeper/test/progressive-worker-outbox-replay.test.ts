import { installDeliveryIndexFixture } from "../../../packages/db/test-support/progressive-worker-delivery-index";
import { periodicPoint } from "../../../packages/db/test-support/periodic-urans-point";
import { ownerLeaseJourneys, verifyHzAttemptTransition } from "../test-support/hz-attempt-transition";
import {
  analysisContentHash,
  createClient,
  progressiveRemotePointProjection,
  resolveProgressiveReportedPoint,
  sealProgressiveRemoteExecution,
  settleProgressiveWorkerExpiredFinalReport,
  solverInFlightSql,
  validateProgressiveRemoteReport,
  type DB,
  type ProgressiveRemoteReport,
} from "@aerodb/db";
import {
  ENGINE_IDENTITY_MISMATCH_CODE,
  EngineClient,
  OPENCFD_2606_ENGINE,
  type EngineExecutionStopProof,
  type JobStatus,
  type ProgressiveExecutionScope,
} from "@aerodb/engine-client";
import { sql } from "drizzle-orm";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { gzipSync } from "node:zlib";
import { crc32c } from "@aerodb/core/result-history-storage";
import { Storage } from "@google-cloud/storage";
import { HistoryOperationError } from "@aerodb/core/point-history-protocol";
import { reportTextIdentity } from "@aerodb/db/progressive-report-archive";
import { readStoredAttemptEvidenceText } from "../../api/src/attempt-evidence-reader";
import { storeWorkerReportVolume } from "../src/worker-report-volume";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { progressiveDeliverySelectionSql } from "../src/progressive-delivery-selection";
import {
  installProgressiveReportArchiveReader,
  readProgressiveReport,
  withWorkerReportDeliveryConnection,
  withWorkerReportDeliveryReads,
  workerReportArchiveTimeout,
  workerReportDeliveryReadDatabase,
  workerReportDeliverySignal,
  type ProgressiveReportArchiveIdentity,
} from "@aerodb/db/progressive-report-reader";
import { archiveReportFixture } from "../../../packages/db/test-support/progressive-report-archive-fixture";
import * as workerArchiveOwner from "@aerodb/db/registered-worker-archive-owner";
import { fixtureStagingCandidateView } from "../../../packages/db/test-support/staging-candidate-view";
import { progressiveStoppedStorageEligible } from "../src/progressive-stopped-storage";
import { requeueExpiredProgressiveDeliveries } from "../src/progressive-expired-evidence-retry";
import { reconcileProgressiveRemoteWorker } from "../src/progressive-remote-reconciliation";
import { sendRemoteSolverFleetHeartbeat } from "../src/remote-solver";
import { recordFastWakeProbeRequest, refreshProgressiveWorkerCapabilities } from "../src/progressive-worker-capabilities";
import { wakeFixture } from "./fast-wake-capability-fixture";
import { observeProgressiveRemoteJob } from "../src/progressive-remote-observation";
import { publishProgressiveWorkerReport } from "../src/progressive-remote-publication";
import { claimJobForIngest, releaseIngestLeaseToRunning } from "../src/ingest-lease";
import { hzAttemptRpcFailure } from "../src/hz-attempt-transfer-fence";
import { deliverNextProgressiveWorkerEvidence } from "../src/progressive-worker-evidence-delivery";
import {
  ProgressiveWorkerOutboxReplayRefused,
  replayProgressiveWorkerOutbox,
  type ProgressiveWorkerOutboxReplayInput,
} from "../src/progressive-worker-outbox-replay";
import {
  progressiveWorkerOutboxReplayCliError,
  replayProgressiveWorkerOutboxFromCli,
} from "../src/progressive-worker-outbox-replay-bootstrap";
import {
  LATE_STOP_STORAGE_REFUSAL,
  parseProgressiveWorkerLateStopRecoveryInput,
  ProgressiveWorkerLateStopRecoveryRefused,
  recoverProgressiveWorkerLateStopStorage,
  type ProgressiveWorkerLateStopRecoveryInput,
} from "../src/progressive-worker-late-stop-recovery";
import {
  progressiveWorkerLateStopRecoveryCliError,
  recoverProgressiveWorkerLateStopStorageFromCli,
} from "../src/progressive-worker-late-stop-recovery-bootstrap";

const client = createClient({ max: 1 });
afterAll(() => client.sql.end());
beforeEach(() => vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver"));
afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
  installProgressiveReportArchiveReader(null);
});

const TABLES = [
  "sync_api_settings",
  "registered_remote_solvers",
  "sim_jobs",
  "sync_sweep_promises",
  "progressive_worker_submission_intents",
  "progressive_worker_reports",
  "progressive_worker_report_conflicts",
  "progressive_worker_evidence_receipts",
  "progressive_worker_evidence_attempts",
  "result_attempts",
  "results",
  "progressive_worker_evidence_delivery_claims",
  "progressive_worker_hub_receipts",
  "progressive_worker_delivery_failures",
] as const;

async function snapshot(connection: DB, tables: readonly string[] = TABLES) {
  const values: Record<string, unknown> = {};
  for (const table of tables) {
    values[table] =
      table === "sim_jobs"
        ? await connection.execute(sql`SELECT to_jsonb(retained) AS row FROM sim_jobs retained
          WHERE retained.id = (SELECT id FROM replay_target)
          ORDER BY to_jsonb(retained)::text`)
        : await connection.execute(sql`SELECT to_jsonb(retained) AS row FROM ${sql.identifier(table)} retained
          ORDER BY to_jsonb(retained)::text`);
  }
  return values;
}

async function withFixture(
  run: (fixture: {
    connection: DB;
    input: ProgressiveWorkerOutboxReplayInput;
    envelope: ReturnType<typeof sealProgressiveRemoteExecution>;
    stopProof: NonNullable<ProgressiveRemoteReport["stopProof"]>;
    receipt: (
      point: ProgressiveWorkerOutboxReplayInput["points"][number],
    ) => Record<string, unknown>;
  }) => Promise<void>,
  {
    pendingCount = 2,
    cancelledAfter,
    runningDiagnostics = false,
    diagnosticFailureKind = "hard_solver",
    failedPoints = false,
    unconvergedMeasured = false,
    includeManifest = false,
    includeHistory = false,
    periodicHistory = false,
    periodicCycles = 6,
    anchorPeriodicCycles = periodicCycles,
    tinyHistory = false,
    steadySamples = 1100,
    singleUncertifiedPeriod = false,
    storeProjectedRegime = false,
    unsubmitted = false,
  }: {
    pendingCount?: number;
    cancelledAfter?: number;
    runningDiagnostics?: boolean;
    diagnosticFailureKind?: "infrastructure" | "hard_solver";
    failedPoints?: boolean;
    unconvergedMeasured?: boolean;
    includeManifest?: boolean;
    includeHistory?: boolean;
    periodicHistory?: boolean;
    periodicCycles?: number;
    anchorPeriodicCycles?: number;
    tinyHistory?: boolean;
    steadySamples?: number;
    singleUncertifiedPeriod?: boolean;
    storeProjectedRegime?: boolean;
    unsubmitted?: boolean;
  } = {},
) {
  await client.db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    await connection.execute(sql`CREATE TEMP TABLE sync_api_settings (
      id integer PRIMARY KEY, instance_id uuid, instance_name text, remote_solver_registered_id uuid,
      remote_solver_enabled boolean, remote_solver_transfer_paused boolean, remote_solver_auth_token text,
      upstream_base_url text) ON COMMIT DROP`);
    await connection.execute(sql`CREATE TEMP TABLE registered_remote_solvers (
      id uuid PRIMARY KEY, instance_id text, revoked_at timestamptz) ON COMMIT DROP`);
    await connection.execute(
      sql`CREATE TEMP TABLE replay_target (id uuid PRIMARY KEY) ON COMMIT DROP`,
    );
    await connection.execute(sql`CREATE TEMP TABLE sync_sweep_promises (
      id uuid PRIMARY KEY, registered_solver_id uuid, source_base_url text, airfoil_id uuid,
      simulation_preset_revision_id uuid, status text, "expiresAt" timestamptz, response_payload jsonb) ON COMMIT DROP`);
    await connection.execute(sql`CREATE TEMP TABLE progressive_worker_submission_intents (
      sim_job_id uuid PRIMARY KEY, assignment_signature text, "authorization" jsonb,
      created_at timestamptz DEFAULT clock_timestamp()) ON COMMIT DROP`);
    await connection.execute(sql`CREATE TEMP TABLE progressive_worker_reports (
      sim_job_id uuid, sequence bigint, content_signature text, report jsonb, acknowledged_at timestamptz,
      archived_at timestamptz, archive_bundle_id uuid,
      created_at timestamptz DEFAULT clock_timestamp(),
      assignment_signature text GENERATED ALWAYS AS (report->>'assignmentSignature') STORED,
      stopped_engine_job_id text GENERATED ALWAYS AS (CASE WHEN report#>>'{stopProof,execution_stopped}'='true'
        THEN report#>>'{stopProof,job_id}' END) STORED,
      PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
    await connection.execute(fixtureStagingCandidateView);
    await connection.execute(sql`CREATE TEMP TABLE progressive_worker_report_conflicts (
      sim_job_id uuid, sequence bigint, PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
    await connection.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_receipts (
      sim_job_id uuid, sequence bigint, content_signature text, PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
    await connection.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_attempts (
      sim_job_id uuid, sequence bigint, result_attempt_id uuid, point_content_signature text,
      PRIMARY KEY(sim_job_id,sequence,result_attempt_id)) ON COMMIT DROP`);
    await connection.execute(sql`CREATE TEMP TABLE result_attempts
      (LIKE public.result_attempts INCLUDING DEFAULTS) ON COMMIT DROP`);
    await connection.execute(sql`CREATE TEMP TABLE results
      (LIKE public.results INCLUDING DEFAULTS) ON COMMIT DROP`);
    await connection.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_delivery_claims (
      sim_job_id uuid, sequence bigint, result_attempt_id uuid, point_content_signature text, claim_token uuid,
      claim_expires_at timestamptz, PRIMARY KEY(sim_job_id,point_content_signature),
      FOREIGN KEY(sim_job_id,sequence,result_attempt_id)
        REFERENCES progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id)) ON COMMIT DROP`);
    await connection.execute(sql`CREATE TEMP TABLE progressive_worker_hub_receipts (
      sim_job_id uuid, sequence bigint, result_attempt_id uuid, point_content_signature text, receipt jsonb,
      PRIMARY KEY(sim_job_id,point_content_signature)) ON COMMIT DROP`);
    await connection.execute(sql`CREATE TEMP TABLE progressive_worker_delivery_failures (
      sim_job_id uuid, sequence bigint, result_attempt_id uuid, point_content_signature text, state text,
      attempt_count integer, retry_after timestamptz, last_http_status integer, last_error text,
      remote_conflict_ids jsonb, updated_at timestamptz DEFAULT clock_timestamp(),
      PRIMARY KEY(sim_job_id,point_content_signature)) ON COMMIT DROP`);

    const executionId = randomUUID();
    const instanceId = randomUUID();
    const solverId = randomUUID();
    const promiseId = randomUUID();
    const flowId = randomUUID();
    const geometryId = randomUUID();
    const bcId = randomUUID();
    const presetId = randomUUID();
    const revisionId = randomUUID();
    const sweepId = randomUUID();
    const [airfoil] = await connection.execute(
      sql`SELECT id FROM airfoils ORDER BY id LIMIT 1`,
    );
    const [medium] = await connection.execute(
      sql`SELECT id FROM mediums ORDER BY id LIMIT 1`,
    );
    const [profiles] = await connection.execute(sql`
      SELECT boundary_profiles.id AS boundary_profile_id,
        mesh_profiles.id AS mesh_profile_id,
        solver_profiles.id AS solver_profile_id,
        scheduling_profiles.id AS scheduling_profile_id,
        output_profiles.id AS output_profile_id,
        solver_profiles.solver_implementation_id
      FROM boundary_profiles
      CROSS JOIN mesh_profiles
      CROSS JOIN solver_profiles
      CROSS JOIN scheduling_profiles
      CROSS JOIN output_profiles
      WHERE boundary_profiles.slug = 'standard-airfoil-boundary'
        AND mesh_profiles.slug = 'standard-airfoil-cgrid'
        AND solver_profiles.slug = 'standard-airfoil-komega-sst'
        AND scheduling_profiles.slug = 'campaign-auto'
        AND output_profiles.slug = 'standard-airfoil-fields'
      LIMIT 1
    `);
    if (!airfoil || !medium || !profiles)
      throw new Error(
        "migrated fixture database is missing seeded setup prerequisites",
      );
    const airfoilId = String(airfoil.id);
    await connection.execute(sql`INSERT INTO flow_conditions
      (id,slug,name,medium_id,speed_mps,density,dynamic_viscosity,kinematic_viscosity)
      VALUES (${flowId}::uuid,${`worker-replay-flow-${executionId}`},'worker replay flow',${medium.id}::uuid,30,1.225,0.00001789,0.000014604)`);
    await connection.execute(sql`INSERT INTO reference_geometry_profiles
      (id,slug,name,reference_length_m)
      VALUES (${geometryId}::uuid,${`worker-replay-geometry-${executionId}`},'worker replay geometry',1)`);
    await connection.execute(sql`INSERT INTO boundary_conditions
      (id,slug,name,medium_id,reynolds,reference_chord_m,speed_mps,density,dynamic_viscosity,kinematic_viscosity)
      VALUES (${bcId}::uuid,${`worker-replay-boundary-${executionId}`},'worker replay boundary',${medium.id}::uuid,2000000,1,30,1.225,0.00001789,0.000014604)`);
    await connection.execute(sql`INSERT INTO sweep_definitions
      (id,slug,name,aoa_list)
      VALUES (${sweepId}::uuid,${`worker-replay-sweep-${executionId}`},'worker replay sweep','[0,1,2,3,4,5,6]'::jsonb)`);
    await connection.execute(sql`INSERT INTO simulation_presets
      (id,slug,name,flow_condition_id,reference_geometry_profile_id,boundary_profile_id,mesh_profile_id,
       solver_profile_id,scheduling_profile_id,output_profile_id,sweep_definition_id,legacy_boundary_condition_id)
      VALUES (${presetId}::uuid,${`worker-replay-preset-${executionId}`},'worker replay preset',${flowId}::uuid,${geometryId}::uuid,
        ${profiles.boundary_profile_id}::uuid,${profiles.mesh_profile_id}::uuid,${profiles.solver_profile_id}::uuid,
        ${profiles.scheduling_profile_id}::uuid,${profiles.output_profile_id}::uuid,${sweepId}::uuid,${bcId}::uuid)`);
    await connection.execute(sql`INSERT INTO simulation_preset_revisions
      (id,preset_id,revision_number,signature_hash,reynolds,reference_length_m,solver_implementation_id,snapshot)
      VALUES (${revisionId}::uuid,${presetId}::uuid,1,${`worker-replay-revision-${executionId}`},2000000,1,
        ${profiles.solver_implementation_id}::uuid,'{}'::jsonb)`);
    await connection.execute(
      sql`INSERT INTO replay_target VALUES (${executionId}::uuid)`,
    );
    const upstream = "https://worker-replay.invalid/api/sync/v1";
    const angles = [
      0,
      1,
      2,
      3,
      4,
      5,
      6,
      ...Array.from(
        { length: pendingCount },
        (_value, index) => 10 + index / 10,
      ),
    ];
    const units = angles.map((alpha) => ({
      unitId: randomUUID(),
      token: randomUUID(),
      alpha,
      activeBudgetSeconds: 900,
    }));
    const scope: ProgressiveExecutionScope = {
      executionContract: "progressive-cfd-v1",
      executionId,
      epochId: randomUUID(),
      generationId: randomUUID(),
      targetId: "a".repeat(64),
      recipeId: "b".repeat(64),
      stage: 2,
      units,
      tokens: units.map((unit) => unit.token),
    };
    const envelope = sealProgressiveRemoteExecution({
      solverId,
      promiseId,
      scope,
      request: {
        execution_id: executionId,
        expected_engine: { ...OPENCFD_2606_ENGINE },
        expected_execution_pool: "replay-test-pool",
        expected_solver_budget_version: 2,
        expected_mesh_recovery_version: 1,
        airfoil: { name: "isolated-replay-fixture" },
        chord_lengths: [1],
        speeds: [30],
        aoa: { angles },
        solver: {
          warm_start: true,
          ...(periodicHistory || tinyHistory
            ? { force_transient: true, urans_fidelity: "precalc" as const }
            : {}),
        },
        resources: { case_concurrency: 1, case_solver_budget_seconds: 900 },
      },
    });
    const runtime = {
      ...OPENCFD_2606_ENGINE,
      build_id: "replay-fixture",
      application_source_sha256: "c".repeat(64),
    };
    const report: ProgressiveRemoteReport = {
      version: 1,
      solverId,
      promiseId,
      executionId,
      assignmentSignature: envelope.contentSignature,
      sequence: 3,
      status: {
        job_id: executionId,
        state: "completed",
        total_cases: angles.length,
        completed_cases: angles.length,
        engine: runtime,
      },
      result: {
        job_id: executionId,
        state: "completed",
        engine: runtime,
        ...(includeHistory ? { mesh_recovery_version: 3 } : {}),
        execution_pool: "replay-test-pool",
        polars: [
          {
            chord: 1,
            speed: 30,
            reynolds: 2_000_000.4,
            mach: null,
            points: angles.map((alpha) => ({
              aoa_deg: alpha,
              case_slug: `fixture-${alpha}`,
              cl: alpha / 10,
              cd: 0.03,
              cm: -0.01,
              converged: !((failedPoints || unconvergedMeasured) && alpha >= 7),
              unsteady: false,
              first_order_fallback: false,
              ...(periodicHistory
                ? {
                    ...periodicPoint(
                      alpha,
                      singleUncertifiedPeriod ? 1 : alpha < 7 ? anchorPeriodicCycles : periodicCycles,
                      !singleUncertifiedPeriod,
                    ),
                    case_slug: `fixture-${alpha}`,
                    converged: !((failedPoints || unconvergedMeasured) && alpha >= 7),
                  }
                : {}),
              ...(tinyHistory ? {
                unsteady: true,
                force_history: { t: [0,0.01,0.02], cl: [0.12,0.13,0.11],
                  cd: [0.03,0.031,0.029], cm: [-0.01,-0.011,-0.009] },
              } : {}),
              ...(includeHistory && !periodicHistory && !tinyHistory
                ? {
                    steady_history: {
                      iterations: Array.from({ length: steadySamples }, (_, i) => i + 1),
                      cl: Array.from({ length: steadySamples }, (_, i) =>
                        i === 0 ? 0.12 : Math.sin(i / 7),
                      ),
                      cd: Array.from(
                        { length: steadySamples },
                        (_, i) => 0.03 + Math.sin(i) / 1000,
                      ),
                      cm: Array.from(
                        { length: steadySamples },
                        (_, i) => Math.cos(i / 3) / 50,
                      ),
                      window: { start_iter: 1, end_iter: 2 },
                      mean_stable: false,
                      note: "",
                    },
                  }
                : {}),
              ...(failedPoints && alpha >= 7
                ? {
                    error: "Fixture solver failed after retaining evidence",
                    failure_disposition: "hard_solver" as const,
                  }
                : {}),
              images: {},
              engine: runtime,
              solver_active_seconds: 48,
              evidence_artifacts: [
                {
                  kind: "log",
                  path: "fixture/log.txt",
                  mime_type: "text/plain",
                  sha256: "d".repeat(64),
                  byte_size: 24,
                },
                ...(includeManifest || (failedPoints && alpha >= 7)
                  ? [
                      {
                        kind: "manifest" as const,
                        path: "fixture/evidence-manifest.json",
                        mime_type: "application/json",
                        sha256: "e".repeat(64),
                        byte_size: 128,
                      },
                    ]
                  : []),
              ],
            })),
          },
        ],
      },
      stopProof: {
        version: 1,
        job_id: executionId,
        execution_stopped: true,
        producer_stopped: true,
        namespace_verified: true,
        remaining: [],
        observed_at: "2026-09-09T00:00:00Z",
        error: null,
        fence: "terminal_result",
        ownership_basis: "recorded_execution_namespace",
      },
    };
    const stopProof = report.stopProof!;
    const reportedAngles = unsubmitted ? [] : angles.slice(0, runningDiagnostics ? 4 : cancelledAfter);
    if (cancelledAfter !== undefined) {
      report.status.state = "cancelled";
      report.status.completed_cases = reportedAngles.length;
      report.result!.state = "cancelled";
      report.result!.polars[0]!.points = report.result!.polars[0]!.points.slice(0, cancelledAfter);
      stopProof.fence = "cancel_marker";
    }
    if (runningDiagnostics) {
      report.status.state = "running";
      report.status.completed_cases = reportedAngles.length;
      report.result!.state = "running";
      report.stopProof = null;
      const polar = report.result!.polars[0]!;
      polar.attempts = polar.points.slice(0, 3).map((point, index): typeof point => ({
        ...point, cl: null, cd: null, cm: null, converged: false,
        fidelity: index === 0 ? "rans" : "urans_precalc",
        error: "Solver failed without physical evidence",
        failure_disposition: diagnosticFailureKind, evidence_artifacts: [],
      }));
      polar.points = polar.points.slice(3, 4);
    }
    await connection.execute(sql`INSERT INTO sync_api_settings VALUES
      (1,${instanceId}::uuid,'fixture',${solverId}::uuid,true,false,'fixture-credential',${upstream})`);
    await connection.execute(
      sql`INSERT INTO registered_remote_solvers VALUES (${solverId}::uuid,${instanceId},NULL)`,
    );
    await connection.execute(sql`INSERT INTO sim_jobs
      (id,engine_job_id,airfoil_id,bc_ids,simulation_preset_revision_id,job_kind,reference_chord_m,status,
       request_payload,total_cases,completed_cases,ingest_lease_token,ingest_lease_expires_at)
      VALUES (${executionId}::uuid,${unsubmitted ? null : executionId},${airfoilId}::uuid,jsonb_build_array(${bcId}::uuid),
      ${revisionId}::uuid,'sweep',1,${unsubmitted ? "pending" : runningDiagnostics ? "running" : "done"},${JSON.stringify({
        remoteSolver: true,
        syncPromiseId: promiseId,
        upstreamBaseUrl: upstream,
        remoteProgressiveExecution: envelope,
        engineRequest: envelope.request,
      })}::jsonb,
      ${runningDiagnostics ? angles.length : 0},${runningDiagnostics ? reportedAngles.length : 0},NULL,NULL)`);
    await connection.execute(sql`INSERT INTO sync_sweep_promises VALUES
      (${promiseId}::uuid,${solverId}::uuid,${upstream},${airfoilId}::uuid,${revisionId}::uuid,
        'active',clock_timestamp()+interval '1 day','{}'::jsonb)`);
    await connection.execute(sql`INSERT INTO progressive_worker_submission_intents VALUES (${executionId}::uuid,
      ${envelope.contentSignature},${JSON.stringify({ kind: "authorized", executionId, contentSignature: envelope.contentSignature })}::jsonb)`);
    if (!unsubmitted) {
      await connection.execute(sql`INSERT INTO progressive_worker_reports (sim_job_id,sequence,content_signature,report,acknowledged_at)
        VALUES (${executionId}::uuid,${report.sequence},${analysisContentHash(report)},${JSON.stringify(report)}::jsonb,clock_timestamp())`);
      await connection.execute(sql`INSERT INTO progressive_worker_evidence_receipts VALUES
        (${executionId}::uuid,${report.sequence},${analysisContentHash(report)})`);
    }
    const points: ProgressiveWorkerOutboxReplayInput["points"] = [];
    const resultIds = new Map<string, string>();
    const receipt = (
      point: ProgressiveWorkerOutboxReplayInput["points"][number],
    ) => ({
      version: 1,
      kind: "retained-progressive-attempt",
      executionId,
      sequence: point.sequence,
      pointContentSignature: point.pointContentSignature,
      remoteResultId: resultIds.get(point.resultAttemptId),
      remoteResultAttemptId: point.resultAttemptId,
      resultId: randomUUID(),
      resultAttemptId: randomUUID(),
      storageOnly: false,
      receivedAt: "2026-09-09T00:01:00Z",
    });
    for (const [index, alpha] of reportedAngles.entries()) {
      const reported = resolveProgressiveReportedPoint(report.result!, {
        alpha,
        speed: 30,
        chord: 1,
        caseSlug: `fixture-${alpha}`,
      });
      const projection = progressiveRemotePointProjection({
        ...reported,
        envelope,
        report,
      });
      const resultId = randomUUID();
      const resultAttemptId = randomUUID();
      resultIds.set(resultAttemptId, resultId);
      const point = {
        pointContentSignature: reported.contentSignature,
        resultAttemptId,
        sequence: report.sequence,
      };
      await connection.execute(sql`INSERT INTO result_attempts
        (id,sim_job_id,engine_job_id,result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
         engine_case_slug,evidence_payload,cl,cd,cm,converged,unsteady,status,source,regime,valid_for_polar)
        VALUES (${resultAttemptId}::uuid,${executionId}::uuid,
        ${executionId},${resultId}::uuid,${airfoilId}::uuid,${bcId}::uuid,${revisionId}::uuid,${alpha},
        ${reported.point.case_slug!},${JSON.stringify(projection.evidencePayload)}::jsonb,
        ${projection.cl},${projection.cd},${projection.cm},${projection.converged},${projection.unsteady},
        ${projection.status},${projection.source},${runningDiagnostics || storeProjectedRegime ? projection.regime : unconvergedMeasured ? (projection.unsteady ? "urans" : "rans") : null},
        ${projection.status === "done" && !(unconvergedMeasured && alpha >= 7)})`);
      await connection.execute(sql`INSERT INTO results
        (id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,reynolds,speed,chord,mach,status,source,converged)
        VALUES (${resultId}::uuid,${airfoilId}::uuid,${bcId}::uuid,
        ${revisionId}::uuid,${alpha},2000000,30,1,0.09,${projection.status},${projection.source},${projection.converged})`);
      await connection.execute(sql`INSERT INTO progressive_worker_evidence_attempts VALUES
        (${executionId}::uuid,${point.sequence},${resultAttemptId}::uuid,${point.pointContentSignature})`);
      if (runningDiagnostics) {
        points.push(point);
      } else if (index < reportedAngles.length - pendingCount) {
        await connection.execute(sql`INSERT INTO progressive_worker_hub_receipts VALUES
          (${executionId}::uuid,${point.sequence},${resultAttemptId}::uuid,${point.pointContentSignature},${JSON.stringify(receipt(point))}::jsonb)`);
      } else {
        points.push(point);
        await connection.execute(sql`INSERT INTO progressive_worker_delivery_failures
          (sim_job_id,sequence,result_attempt_id,point_content_signature,state,attempt_count,retry_after,last_http_status,last_error,remote_conflict_ids)
          VALUES (${executionId}::uuid,${point.sequence},${resultAttemptId}::uuid,${point.pointContentSignature},'conflict',5,NULL,
            409,'Progressive evidence delivery failed (409): progressive_scope_closed Original ingestion scope is closed','[]'::jsonb)`);
      }
    }
    await connection.execute(sql`ALTER TABLE result_attempts ADD PRIMARY KEY(id)`);
    await installDeliveryIndexFixture(connection, true);
    try {
      await run({
        connection,
        input: { executionId, points, expectedCount: points.length },
        envelope,
        stopProof,
        receipt,
      });
    } finally {
      await connection.execute(
        sql`DELETE FROM sim_jobs WHERE id=${executionId}::uuid`,
      );
      await connection.execute(
        sql`DELETE FROM simulation_preset_revisions WHERE id=${revisionId}::uuid`,
      );
      await connection.execute(
        sql`DELETE FROM simulation_presets WHERE id=${presetId}::uuid`,
      );
      await connection.execute(
        sql`DELETE FROM sweep_definitions WHERE id=${sweepId}::uuid`,
      );
      await connection.execute(
        sql`DELETE FROM boundary_conditions WHERE id=${bcId}::uuid`,
      );
      await connection.execute(
        sql`DELETE FROM flow_conditions WHERE id=${flowId}::uuid`,
      );
      await connection.execute(
        sql`DELETE FROM reference_geometry_profiles WHERE id=${geometryId}::uuid`,
      );
    }
  });
}

it("dry-runs by default, then requeues exactly one selected source without altering evidence, leases, or attempts", async () => {
  await withFixture(async ({ connection, input }) => {
    input.points = input.points.slice(0, 1);
    input.expectedCount = 1;
    const before = await snapshot(connection);
    const preview = await replayProgressiveWorkerOutbox(connection, input);
    expect(preview).toMatchObject({
      mode: "dry-run",
      selectedCount: 1,
      requeuedCount: 0,
    });
    expect(preview.points[0].outcome).toBe("would_requeue");
    expect(await snapshot(connection)).toEqual(before);
    const applied = await replayProgressiveWorkerOutbox(
      connection,
      {
        ...input,
        expectedCount: undefined,
        manifestSignature: preview.manifestSignature,
      },
      { apply: true },
    );
    expect(applied.requeuedCount).toBe(1);
    expect(
      await snapshot(
        connection,
        TABLES.filter(
          (table) => table !== "progressive_worker_delivery_failures",
        ),
      ),
    ).toEqual(
      Object.fromEntries(
        Object.entries(before).filter(
          ([table]) => table !== "progressive_worker_delivery_failures",
        ),
      ),
    );
    const failures = await connection.execute(
      sql`SELECT to_jsonb(failure) AS row FROM progressive_worker_delivery_failures failure ORDER BY point_content_signature`,
    );
    for (const { row } of failures) {
      const failure = row as Record<string, unknown>;
      const original = (
        before.progressive_worker_delivery_failures as {
          row: Record<string, unknown>;
        }[]
      ).find(
        ({ row }) =>
          row.point_content_signature === failure.point_content_signature,
      )!.row;
      expect({
        ...failure,
        state: original.state,
        retry_after: original.retry_after,
      }).toEqual(original);
      expect(failure.state).toBe(
        failure.point_content_signature ===
          input.points[0].pointContentSignature
          ? "retry"
          : "conflict",
      );
    }
    await expect(
      replayProgressiveWorkerOutbox(connection, input, { apply: true }),
    ).rejects.toThrow("exact 409");
  });
});

it("bootstraps CLI replay with the actual worker archive reader and keeps cloud, ownership and byte checks intact", async () => {
  const root = await mkdtemp(join(tmpdir(), "worker-replay-bootstrap-"));
  vi.stubEnv("AIRFOILFOAM_REPORT_VOLUME_DIR", root);
  // A bucket may be present on a worker; it must not select the hub/GCS reader.
  vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET", "worker-replay-bootstrap-test");
  const network = vi.spyOn(globalThis, "fetch").mockRejectedValue(new Error("Unexpected archive network read"));
  const cloud = vi.spyOn(Storage.prototype, "bucket").mockImplementation(() => {
    throw new Error("Worker replay must not read GCS directly");
  });
  try {
    await withFixture(async ({ connection, input }) => {
      input.points = input.points.slice(0, 1);
      input.expectedCount = 1;
      const point = input.points[0];
      const rollback = new Error("rollback immutable CLI archive fixture");
      try {
        await connection.transaction(async (transaction) => {
          const db = transaction as unknown as DB;
          const [original] = await db.execute(sql`SELECT report::text AS text,content_signature
            FROM progressive_worker_reports WHERE sim_job_id=${input.executionId}::uuid AND sequence=${point.sequence}`);
          const text = String(original.text);
          const proof = reportTextIdentity(text);
          const head = { sourceKind: "worker", kind: "report", executionId: input.executionId,
            sequence: point.sequence, contentSignature: original.content_signature,
            reportSha256: proof.sha256, reportByteSize: proof.byteSize };
          const bytes = gzipSync(JSON.stringify(head).slice(0, -1) + ',"report":' + text + "}\n");
          const sha = createHash("sha256").update(bytes).digest("hex");
          const bundleId = randomUUID();
          const bucket = "worker-replay-bootstrap-test";
          const key = `progressive-reports/v1/worker/${input.executionId}/${sha}.jsonl.gz`;
          await db.execute(sql`INSERT INTO public.progressive_report_archive_bundles
            (id,source_kind,sim_job_id,bucket,object_key,generation,stored_sha256,stored_byte_size,crc32c,
              member_count,first_sequence,last_sequence,verified_at)
            VALUES (${bundleId}::uuid,'worker',${input.executionId}::uuid,${bucket},${key},'17',${sha},${bytes.length},
              ${crc32c(bytes)},1,${point.sequence},${point.sequence},clock_timestamp())`);
          await db.execute(sql`INSERT INTO public.progressive_report_archive_members
            (bundle_id,source_kind,sim_job_id,sequence,member_kind,content_signature,report_sha256,report_byte_size)
            VALUES (${bundleId}::uuid,'worker',${input.executionId}::uuid,${point.sequence},'report',
              ${original.content_signature},${proof.sha256},${proof.byteSize})`);
          await db.execute(sql`ALTER TABLE progressive_worker_reports
            ADD COLUMN IF NOT EXISTS archive_bundle_id uuid,
            ADD COLUMN IF NOT EXISTS archived_at timestamptz`);
          await db.execute(sql`UPDATE progressive_worker_reports SET report=public.progressive_report_compact_header(report),
            archive_bundle_id=${bundleId}::uuid,archived_at=clock_timestamp()
            WHERE sim_job_id=${input.executionId}::uuid AND sequence=${point.sequence}`);
          await storeWorkerReportVolume(Readable.from([bytes]), { storedSha256: sha, storedByteSize: bytes.length });
          const path = join(root, sha.slice(0, 2), sha + ".jsonl.gz");
          const before = await snapshot(db);

          installProgressiveReportArchiveReader(null);
          const missingReader = await replayProgressiveWorkerOutbox(db, input).catch((error: unknown) => error);
          expect(missingReader).toBeInstanceOf(Error);
          expect(missingReader).toHaveProperty("message", "Archived progressive full report reader is not installed");
          expect(progressiveWorkerOutboxReplayCliError(missingReader)).toMatch(/^worker_archive_reader_unavailable:/);
          expect(await snapshot(db)).toEqual(before);

          const preview = await replayProgressiveWorkerOutboxFromCli(db, input);
          expect(preview).toMatchObject({ mode: "dry-run", selectedCount: 1, requeuedCount: 0 });
          expect(preview.points[0].outcome).toBe("would_requeue");
          expect(await snapshot(db)).toEqual(before);
          expect(network).not.toHaveBeenCalled();
          expect(cloud).not.toHaveBeenCalled();

          // A valid object cannot authorize a different dispatch/upstream.
          const [owner] = await db.execute(sql`SELECT source_base_url FROM sync_sweep_promises`);
          await db.execute(sql`UPDATE sync_sweep_promises SET source_base_url='https://foreign-replay.invalid/api/sync/v1'`);
          const foreign = await snapshot(db);
          await expect(replayProgressiveWorkerOutboxFromCli(db, input, { apply: true }))
            .rejects.toThrow("matching authenticated upstream");
          expect(await snapshot(db)).toEqual(foreign);
          expect(network).not.toHaveBeenCalled();
          await db.execute(sql`UPDATE sync_sweep_promises SET source_base_url=${String(owner.source_base_url)}`);

          // Keep the corrupt local bytes visible and refuse; do not mask them
          // with an upstream fallback, even when the catalog is unchanged.
          const corrupt = Buffer.from(bytes);
          corrupt[corrupt.length - 1] ^= 1;
          await writeFile(path, corrupt);
          await expect(replayProgressiveWorkerOutboxFromCli(db, input, { apply: true })).rejects.toThrow();
          expect(await readFile(path)).toEqual(corrupt);
          expect(await snapshot(db)).toEqual(before);
          expect(network).not.toHaveBeenCalled();

          await rm(path);
          network.mockImplementationOnce(async (url, options) => {
            const query = new URLSearchParams({ byteSize: String(bytes.length), generation: "17", crc32c: crc32c(bytes) });
            expect(String(url)).toBe(`${owner.source_base_url}/progressive-executions/${input.executionId}/report-archives/${sha}?${query}`);
            expect(options).toMatchObject({ redirect: "error", headers: { "x-xfoilfoam-solver-token": "fixture-credential" } });
            expect(options?.signal).toBeInstanceOf(AbortSignal);
            return new Response(bytes, { headers: {
              "content-type": "application/gzip", "content-length": String(bytes.length),
              "x-content-sha256": sha, "x-content-crc32c": crc32c(bytes), "x-gcs-generation": "17",
              "x-report-archive-bucket": bucket, "x-report-archive-object-key": key,
            } });
          });
          const applied = await replayProgressiveWorkerOutboxFromCli(db, {
            ...input, expectedCount: undefined, manifestSignature: preview.manifestSignature,
          }, { apply: true });
          expect(applied.requeuedCount).toBe(1);
          expect(applied.points[0].outcome).toBe("requeued");
          expect(await snapshot(db, TABLES.filter((table) => table !== "progressive_worker_delivery_failures")))
            .toEqual(Object.fromEntries(Object.entries(before).filter(([table]) => table !== "progressive_worker_delivery_failures")));
          expect(network).toHaveBeenCalledTimes(1);
          expect(cloud).not.toHaveBeenCalled();
          throw rollback;
        });
      } catch (error) {
        if (error !== rollback) throw error;
      }
    }, { includeHistory: true, pendingCount: 1 });
  } finally {
    network.mockRestore();
    cloud.mockRestore();
    await rm(root, { recursive: true, force: true });
  }
}, 120000);

it.each(["exact custody", "missing member", "different member bytes"] as const)(
  "replays a large archived closed-scope source only with exact custody (%s)",
  async (kind) => {
    await withFixture(async ({ connection, input }) => {
      input.points = input.points.slice(0, 1);
      input.expectedCount = 1;
      const source = await readStoredAttemptEvidenceText(connection, input.points[0].resultAttemptId);
      expect(Buffer.byteLength(source)).toBeGreaterThan(262144);
      expect(JSON.parse(source).force_history.t).toHaveLength(60 * 80);
      expect(JSON.parse(source).frame_track.frames).toHaveLength(60 * 24);
      const rollback = new Error("rollback immutable archived replay catalog");
      try {
        await connection.transaction(async (transaction) => {
          const scoped = transaction as unknown as DB;
          const archived = await archiveReportFixture(scoped, "worker", input.executionId, input.points[0].sequence,
            kind === "missing member" ? { omitMember: true }
              : kind === "different member bytes" ? { memberText: (text) => text + "\n" } : {});
          expect(Buffer.byteLength(archived.text)).toBeGreaterThan(262144);
          // Substitute only exact-text transport; the production reader still
          // verifies public catalog custody, member bytes and report signatures.
          const read = vi.fn(async (identity: ProgressiveReportArchiveIdentity) => {
            expect(identity).toMatchObject({
              sourceKind: "worker", executionId: input.executionId, sequence: input.points[0].sequence,
              signature: archived.contentSignature, reportSha256: archived.proof.sha256,
              reportByteSize: archived.proof.byteSize,
            });
            return archived.text;
          });
          installProgressiveReportArchiveReader({ read });
          try {
            const before = await snapshot(scoped);
            if (kind === "exact custody") {
              const preview = await replayProgressiveWorkerOutbox(scoped, input);
              expect(preview.points[0].outcome).toBe("would_requeue");
              expect(await snapshot(scoped)).toEqual(before);
              await scoped.execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()},
                ingest_lease_expires_at=clock_timestamp()+interval '2 minutes'
                WHERE id=${input.executionId}::uuid`);
              const owned = await snapshot(scoped);
              for (const apply of [false, true]) {
                await expect(replayProgressiveWorkerOutbox(scoped, input, { apply }))
                  .rejects.toThrow("active ingest claim");
                expect(await snapshot(scoped)).toEqual(owned);
              }
              await scoped.execute(sql`UPDATE sim_jobs SET ingest_lease_token=NULL,ingest_lease_expires_at=NULL
                WHERE id=${input.executionId}::uuid`);
              const released = await snapshot(scoped);
              const applied = await replayProgressiveWorkerOutbox(scoped, {
                ...input, expectedCount: undefined, manifestSignature: preview.manifestSignature,
              }, { apply: true });
              expect(applied.requeuedCount).toBe(1);
              expect(await snapshot(scoped, TABLES.filter((table) => table !== "progressive_worker_delivery_failures")))
                .toEqual(Object.fromEntries(Object.entries(released).filter(([table]) => table !== "progressive_worker_delivery_failures")));
              expect(read.mock.calls.length).toBeGreaterThanOrEqual(4);
            } else {
              for (const apply of [false, true]) {
                await expect(replayProgressiveWorkerOutbox(scoped, input, { apply })).rejects.toThrow(
                  kind === "missing member"
                    ? "Archived progressive report lacks exact verified member custody"
                    : "Archived progressive full report member bytes changed",
                );
                expect(await snapshot(scoped)).toEqual(before);
              }
              expect(read).toHaveBeenCalledTimes(kind === "missing member" ? 0 : 2);
            }
          } finally {
            installProgressiveReportArchiveReader(null);
          }
          throw rollback;
        });
      } catch (error) {
        if (error !== rollback) throw error;
      }
    }, { includeHistory: true, periodicHistory: true, periodicCycles: 60, failedPoints: true, pendingCount: 1 });
  },
  120000,
);

it("retargets one stale closed-scope failure to the newer final report", async () => {
  await withFixture(async ({ connection, input }) => {
    input.points = input.points.slice(0, 1);
    input.expectedCount = 1;
    const point = input.points[0];
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures
      SET sequence = 2
      WHERE sim_job_id = ${input.executionId}::uuid
        AND point_content_signature = ${point.pointContentSignature}`);
    const beforeEvidence = await snapshot(
      connection,
      TABLES.filter(
        (table) => table !== "progressive_worker_delivery_failures",
      ),
    );
    const preview = await replayProgressiveWorkerOutbox(connection, input);
    expect(preview.points[0].outcome).toBe("would_requeue");
    const applied = await replayProgressiveWorkerOutbox(
      connection,
      {
        ...input,
        expectedCount: undefined,
        manifestSignature: preview.manifestSignature,
      },
      { apply: true },
    );
    expect(applied.requeuedCount).toBe(1);
    const [failure] = await connection.execute(sql`
      SELECT sequence, result_attempt_id, state
      FROM progressive_worker_delivery_failures
      WHERE sim_job_id = ${input.executionId}::uuid
        AND point_content_signature = ${point.pointContentSignature}`);
    expect(failure).toEqual({
      sequence: String(point.sequence),
      result_attempt_id: point.resultAttemptId,
      state: "retry",
    });
    expect(await snapshot(connection, Object.keys(beforeEvidence))).toEqual(
      beforeEvidence,
    );
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures
      SET sequence = 999, result_attempt_id = md5('future-reported-attempt')::uuid, state = 'conflict'
      WHERE sim_job_id = ${input.executionId}::uuid
        AND point_content_signature = ${point.pointContentSignature}`);
    await expect(
      replayProgressiveWorkerOutbox(connection, input),
    ).rejects.toThrow("exact 409");
  });
});

it("uses the migrated sim_jobs boundary array and rejects a foreign boundary", async () => {
  await withFixture(async ({ connection, input }) => {
    const columns = await connection.execute(sql`SELECT column_name
      FROM information_schema.columns
      WHERE table_schema = current_schema() AND table_name = 'sim_jobs'`);
    expect(columns.map((column) => column.column_name)).toContain("bc_ids");
    expect(columns.map((column) => column.column_name)).not.toContain("bc_id");
    const [job] = await connection.execute(sql`SELECT bc_ids FROM sim_jobs
      WHERE id=${input.executionId}::uuid`);
    expect(job.bc_ids).toHaveLength(1);
    expect(
      await replayProgressiveWorkerOutbox(connection, input),
    ).toMatchObject({
      selectedCount: input.points.length,
      mode: "dry-run",
    });
    await connection.execute(sql`UPDATE sim_jobs
      SET bc_ids=jsonb_build_array(md5('foreign-boundary')::uuid)
      WHERE id=${input.executionId}::uuid`);
    await expect(
      replayProgressiveWorkerOutbox(connection, input, { apply: true }),
    ).rejects.toThrow("local attempt or physical source");
  });
});

it("delivers a replay through the unchanged normal loop and removes only its failure after an exact hub receipt", async () => {
  await withFixture(async ({ connection, input, receipt }) => {
    input.points = input.points.slice(0, 1);
    input.expectedCount = 1;
    expect(
      await connection.execute(progressiveDeliverySelectionSql(false)),
    ).toHaveLength(0);
    const before = await snapshot(
      connection,
      TABLES.filter(
        (table) =>
          ![
            "progressive_worker_delivery_failures",
            "progressive_worker_hub_receipts",
            "progressive_worker_evidence_delivery_claims",
          ].includes(table),
      ),
    );
    const originalReceipts = await snapshot(connection, [
      "progressive_worker_hub_receipts",
    ]);
    await replayProgressiveWorkerOutbox(connection, input, { apply: true });
    const selected = await connection.execute(
      progressiveDeliverySelectionSql(false),
    );
    expect(selected).toHaveLength(1);
    expect(selected[0].result_attempt_id).toBe(input.points[0].resultAttemptId);
    const fetcher = vi.fn<typeof fetch>(async (_url, request) => {
      const body = JSON.parse(String(request?.body));
      expect(body.results[0].remoteResultAttemptId).toBe(
        input.points[0].resultAttemptId,
      );
      expect(body.results[0].progressiveEvidence.pointContentSignature).toBe(
        input.points[0].pointContentSignature,
      );
      return Response.json({
        progressiveEvidenceReceipts: [receipt(input.points[0])],
      });
    });
    expect(
      await deliverNextProgressiveWorkerEvidence(connection, fetcher),
    ).toBe(true);
    expect(fetcher).toHaveBeenCalledOnce();
    expect(
      await connection.execute(sql`SELECT * FROM progressive_worker_delivery_failures
      WHERE result_attempt_id=${input.points[0].resultAttemptId}::uuid`),
    ).toHaveLength(0);
    expect(
      (await replayProgressiveWorkerOutbox(connection, input, { apply: true }))
        .points[0].outcome,
    ).toBe("already_delivered");
    expect(await snapshot(connection, Object.keys(before))).toEqual(before);
    const currentReceipts = await snapshot(connection, [
      "progressive_worker_hub_receipts",
    ]);
    expect(currentReceipts.progressive_worker_hub_receipts).toHaveLength(8);
    expect(currentReceipts.progressive_worker_hub_receipts).toEqual(
      expect.arrayContaining(
        originalReceipts.progressive_worker_hub_receipts as unknown[],
      ),
    );
    expect(
      await connection.execute(progressiveDeliverySelectionSql(false)),
    ).toHaveLength(0);
  });
});

it.each([
  "success", "lost-custody", "bad-bytes", "stale-signature",
  "foreign-owner", "owner-during-restore", "changed-receipt",
] as const)(
  "prepares one archived worker member through delivery and receipt while preserving current proofs (%s)", async kind => {
    await withFixture(async ({ connection, input, receipt, envelope }) => {
      input.points = input.points.slice(0, 1);
      input.expectedCount = 1;
      const rollback = new Error("rollback archived delivery preparation fixture");
      try {
        await connection.transaction(async tx => {
          const db = tx as unknown as DB;
          await replayProgressiveWorkerOutbox(db, input, { apply: true });
          // Exercise the real SQL/Node credential hash comparison with UTF-8
          // bytes while nullable registration/link fields remain in the binding.
          await db.execute(sql`UPDATE sync_api_settings SET remote_solver_auth_token=${"fixture-credential-é"}`);
          const point = input.points[0]!;
          const archived = await archiveReportFixture(db, "worker", input.executionId, point.sequence);
          const owner = vi.spyOn(workerArchiveOwner, "registeredWorkerArchiveOwner");
          const read = vi.fn(async (identity: ProgressiveReportArchiveIdentity, connection: DB,
            delivery?: { deadlineAtMs: number }) => {
            expect(connection === workerReportDeliveryReadDatabase(db)).toBe(true);
            expect(Object.getPrototypeOf(connection) === db).toBe(true);
            expect(identity).toMatchObject({
              sourceKind: "worker", executionId: input.executionId, sequence: point.sequence,
              signature: archived.contentSignature,
              reportSha256: archived.proof.sha256, reportByteSize: archived.proof.byteSize,
            });
            expect(delivery?.deadlineAtMs).toBeGreaterThan(Date.now());
            if (identity.generation !== "7") throw new Error("Pinned fixture report generation is unavailable");
            if (kind === "owner-during-restore")
              await db.execute(sql`UPDATE sync_api_settings SET remote_solver_auth_token='changed-fixture-owner' WHERE id=1`);
            return kind === "bad-bytes" ? archived.text + " " : archived.text;
          });
          installProgressiveReportArchiveReader({ read });
          const originalReceipt = receipt(point);
          let ownersAtPost = 0;
          const fetcher = vi.fn<typeof fetch>(async () => {
            ownersAtPost = owner.mock.calls.length;
            // The receipt must reselect catalog custody even though the same
            // report was independently checked earlier in this operation.
            if (kind === "lost-custody")
              await db.execute(sql`UPDATE progressive_worker_reports SET archive_bundle_id=${randomUUID()}::uuid
                WHERE sim_job_id=${input.executionId}::uuid AND sequence=${point.sequence}`);
            if (kind === "stale-signature")
              await db.execute(sql`UPDATE progressive_worker_reports SET content_signature=${"0".repeat(64)}
                WHERE sim_job_id=${input.executionId}::uuid AND sequence=${point.sequence}`);
            if (kind === "foreign-owner")
              await db.execute(sql`UPDATE sync_sweep_promises SET registered_solver_id=${randomUUID()}::uuid
                WHERE id=${envelope.promiseId}::uuid`);
            if (kind === "changed-receipt")
              await db.execute(sql`INSERT INTO progressive_worker_hub_receipts
                (sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
                VALUES (${input.executionId}::uuid,${point.sequence},${point.resultAttemptId}::uuid,
                  ${point.pointContentSignature},${JSON.stringify(originalReceipt)}::jsonb)`);
            return Response.json({ progressiveEvidenceReceipts: [kind === "changed-receipt"
              ? { ...originalReceipt, resultAttemptId: randomUUID() } : originalReceipt] });
          });
          try {
            const evidenceTables = ["result_attempts", "results", "progressive_worker_evidence_receipts",
              "progressive_worker_evidence_attempts", "progressive_worker_submission_intents", "sim_jobs"];
            const evidence = await snapshot(db, evidenceTables);
            if (kind === "success") {
              expect(await deliverNextProgressiveWorkerEvidence(db, fetcher)).toBe(true);
              expect(await db.execute(sql`SELECT 1 FROM progressive_worker_hub_receipts
                WHERE sim_job_id=${input.executionId}::uuid AND result_attempt_id=${point.resultAttemptId}::uuid`)).toHaveLength(1);
              expect(fetcher).toHaveBeenCalledOnce();
              expect(owner.mock.calls.length).toBeGreaterThan(ownersAtPost);
              expect(owner.mock.calls.length).toBeGreaterThanOrEqual(4);
              const retained = await snapshot(db, ["progressive_worker_hub_receipts"]);
              expect(await deliverNextProgressiveWorkerEvidence(db, fetcher)).toBe(false);
              expect(await snapshot(db, ["progressive_worker_hub_receipts"])).toEqual(retained);
              expect(fetcher).toHaveBeenCalledOnce();
            } else {
              const expectedError = kind === "lost-custody" || kind === "stale-signature" ? "verified member custody"
                : kind === "bad-bytes" ? "member bytes changed"
                : kind === "foreign-owner" ? "does not own the report execution"
                : kind === "owner-during-restore" ? "owner changed during preparation"
                : "changed its immutable progressive attempt receipt";
              await expect(deliverNextProgressiveWorkerEvidence(db, fetcher)).rejects.toThrow(
                expectedError);
              expect(await db.execute(sql`SELECT 1 FROM progressive_worker_hub_receipts
                WHERE sim_job_id=${input.executionId}::uuid AND result_attempt_id=${point.resultAttemptId}::uuid`))
                .toHaveLength(kind === "changed-receipt" ? 1 : 0);
              if (kind === "changed-receipt") {
                const [retained] = await db.execute(sql`SELECT receipt FROM progressive_worker_hub_receipts
                  WHERE sim_job_id=${input.executionId}::uuid AND result_attempt_id=${point.resultAttemptId}::uuid`);
                expect(retained.receipt).toEqual(originalReceipt);
              }
              expect(await db.execute(sql`SELECT 1 FROM progressive_worker_delivery_failures
                WHERE sim_job_id=${input.executionId}::uuid AND result_attempt_id=${point.resultAttemptId}::uuid`)).toHaveLength(1);
              expect(fetcher).toHaveBeenCalledTimes(kind === "bad-bytes" || kind === "owner-during-restore" ? 0 : 1);
            }
            expect(read).toHaveBeenCalledOnce();
            expect(await snapshot(db, evidenceTables)).toEqual(evidence);
            expect(await db.execute(sql`SELECT 1 FROM progressive_worker_evidence_delivery_claims
              WHERE sim_job_id=${input.executionId}::uuid`)).toHaveLength(0);
          } finally { installProgressiveReportArchiveReader(null); owner.mockRestore(); }
          throw rollback;
        });
      } catch (error) { if (error !== rollback) throw error; }
    }, { pendingCount: 1, includeHistory: true });
  }, 120000,
);

it.each(["root", "child"] as const)(
  "cancels supervised adapter SQL at its member deadline and recovers the scoped %s transaction", async scope => {
    await withFixture(async ({ connection, input }) => {
      const rollback = new Error("rollback adapter SQL deadline fixture");
      try {
        await connection.transaction(async transaction => {
          const db = transaction as unknown as DB;
          const point = input.points[0]!;
          const archived = await archiveReportFixture(db, "worker", input.executionId, point.sequence);
          const evidenceTables = ["result_attempts", "results", "progressive_worker_evidence_receipts",
            "progressive_worker_evidence_attempts", "progressive_worker_reports", "sim_jobs"];
          const before = await snapshot(db, evidenceTables);
          const limits = sql`SELECT current_setting('statement_timeout') AS statement,
            current_setting('lock_timeout') AS lock`;
          const callerLimits = await db.execute(limits);
          let selected = db;
          let signal: AbortSignal | undefined;
          let sqlJoined = false;
          const reads = new Map<AbortSignal, Promise<unknown>>();
          const read = vi.fn(async (identity: ProgressiveReportArchiveIdentity, connection: DB) => {
            expect(connection === workerReportDeliveryReadDatabase(selected)).toBe(true);
            expect(Object.getPrototypeOf(connection) === selected).toBe(true);
            signal = identity.signal;
            // Deliberately omit the adapter's optional explicit SQL deadline.
            // The member context must cancel this actual PostgreSQL statement.
            const reading = Promise.resolve(connection.execute(sql`SELECT pg_sleep(10) /* worker_member_deadline */`));
            reads.set(identity.signal, reading);
            await reading;
            return archived.text;
          });
          const join = vi.fn(async (signal: AbortSignal) => {
            const reading = reads.get(signal);
            if (reading) {
              await Promise.allSettled([reading]);
              sqlJoined = true;
            }
          });
          installProgressiveReportArchiveReader({ read, join }, { timeoutMs: 1_500 });
          try {
            await withWorkerReportDeliveryReads(db, async () => {
              const check = async (target: DB) => {
                selected = target;
                const scoped = workerReportDeliveryReadDatabase(target);
                const reference = { sourceKind: "worker" as const, executionId: input.executionId,
                  sequence: point.sequence, contentSignature: archived.contentSignature };
                const started = performance.now();
                const failure = await readProgressiveReport(scoped, reference).then(
                  () => { throw new Error("Slow adapter SQL escaped its member deadline"); },
                  (error: unknown) => error,
                );
                expect(workerReportArchiveTimeout(failure)).toMatchObject({
                  sourceKind: "worker", executionId: input.executionId, sequence: point.sequence,
                });
                expect(performance.now() - started).toBeLessThan(5_000);
                expect(read).toHaveBeenCalledOnce();
                expect(signal?.aborted).toBe(true);
                expect(join).toHaveBeenCalledWith(signal);
                expect(sqlJoined).toBe(true);
                expect(workerReportDeliverySignal()?.aborted).toBe(false);
                // Cancellation must roll back only its SQL savepoint, leaving
                // the selecting transaction and its statement limits usable.
                expect(await target.execute(limits)).toEqual(callerLimits);
                expect(await target.execute(sql`SELECT 1 AS recovered`)).toEqual([{ recovered: 1 }]);
                read.mockResolvedValue(archived.text);
                await expect(readProgressiveReport(scoped, reference)).resolves.toMatchObject({
                  executionId: input.executionId, sequence: point.sequence,
                });
                expect(read).toHaveBeenCalledTimes(2);
              };
              if (scope === "root") await check(db);
              else await db.transaction(async child => {
                const target = child as unknown as DB;
                await withWorkerReportDeliveryConnection(db, target, () => check(target));
              });
            });
            expect(await snapshot(db, evidenceTables)).toEqual(before);
          } finally { installProgressiveReportArchiveReader(null); }
          throw rollback;
        });
      } catch (error) { if (error !== rollback) throw error; }
    }, { pendingCount: 1, includeHistory: true });
  }, 120000,
);

it("keeps a cancelled archived evidence delivery claimed until restoration cleanup joins, then retries cold", async () => {
  await withFixture(async ({ connection, input, receipt }) => {
    input.points = input.points.slice(0, 1);
    input.expectedCount = 1;
    const rollback = new Error("rollback cancelled archive delivery fixture");
    try {
      await connection.transaction(async transaction => {
        const db = transaction as unknown as DB;
        await replayProgressiveWorkerOutbox(db, input, { apply: true });
        const point = input.points[0]!;
        const archived = await archiveReportFixture(db, "worker", input.executionId, point.sequence);
        const evidenceTables = ["result_attempts", "results", "progressive_worker_evidence_receipts",
          "progressive_worker_evidence_attempts", "progressive_worker_reports", "sim_jobs"];
        const evidence = await snapshot(db, evidenceTables);
        const controller = new AbortController();
        let opened!: () => void;
        const started = new Promise<void>(resolve => { opened = resolve; });
        let reap!: () => void;
        const reaped = new Promise<void>(resolve => { reap = resolve; });
        let firstSignal: AbortSignal | undefined;
        let settled = false;
        let active = 0;
        let maximumActive = 0;
        const read = vi.fn(async (identity: ProgressiveReportArchiveIdentity) => {
          active++;
          maximumActive = Math.max(maximumActive, active);
          try {
            if (!firstSignal) {
              firstSignal = identity.signal;
              opened();
              await new Promise<void>(resolve => {
                identity.signal.addEventListener("abort", () => resolve(), { once: true });
              });
              // A reader may finish with bytes after cancellation. Its join
              // must finish before those bytes or its delivery slot can escape.
              await reaped;
            }
            return archived.text;
          } finally { active--; }
        });
        const join = vi.fn(async (signal: AbortSignal) => {
          if (signal === firstSignal) await reaped;
        });
        installProgressiveReportArchiveReader({ read, join });
        const fetcher = vi.fn<typeof fetch>(async () => Response.json({ progressiveEvidenceReceipts: [receipt(point)] }));
        const pending = deliverNextProgressiveWorkerEvidence(db, fetcher, { signal: controller.signal })
          .then(value => ({ value, error: null }), (error: unknown) => ({ value: null, error }))
          .finally(() => { settled = true; });
        try {
          await Promise.race([started, pending.then(result => {
            throw result.error ?? new Error("Delivery ended before its cold restoration started");
          })]);
          controller.abort(new DOMException("fixture delivery cancelled", "AbortError"));
          await expect.poll(() => firstSignal?.aborted).toBe(true);
          expect(settled).toBe(false);
          expect(active).toBe(1);
          expect(join).toHaveBeenCalled();
          expect(await db.execute(sql`SELECT 1 FROM progressive_worker_evidence_delivery_claims
            WHERE sim_job_id=${input.executionId}::uuid AND claim_expires_at>clock_timestamp()`)).toHaveLength(1);
          expect(await deliverNextProgressiveWorkerEvidence(db, fetcher)).toBe(false);
          expect(read).toHaveBeenCalledOnce();
          expect(fetcher).not.toHaveBeenCalled();
          reap();
          const cancelled = await pending;
          expect(cancelled.error).toBe(controller.signal.reason);
          expect(cancelled.value).toBeNull();
          expect(active).toBe(0);
          expect(await db.execute(sql`SELECT 1 FROM progressive_worker_evidence_delivery_claims
            WHERE sim_job_id=${input.executionId}::uuid`)).toHaveLength(0);
          expect(await db.execute(sql`SELECT 1 FROM progressive_worker_hub_receipts
            WHERE sim_job_id=${input.executionId}::uuid AND result_attempt_id=${point.resultAttemptId}::uuid`)).toHaveLength(0);
          expect(await snapshot(db, evidenceTables)).toEqual(evidence);
          await db.execute(sql`UPDATE progressive_worker_delivery_failures SET retry_after=clock_timestamp()
            WHERE sim_job_id=${input.executionId}::uuid AND result_attempt_id=${point.resultAttemptId}::uuid`);
          expect(await deliverNextProgressiveWorkerEvidence(db, fetcher)).toBe(true);
          expect(read).toHaveBeenCalledTimes(2);
          expect(fetcher).toHaveBeenCalledOnce();
          expect(maximumActive).toBe(1);
          expect(await snapshot(db, evidenceTables)).toEqual(evidence);
          expect(await db.execute(sql`SELECT 1 FROM progressive_worker_hub_receipts
            WHERE sim_job_id=${input.executionId}::uuid AND result_attempt_id=${point.resultAttemptId}::uuid`)).toHaveLength(1);
          expect(await deliverNextProgressiveWorkerEvidence(db, fetcher)).toBe(false);
          expect(read).toHaveBeenCalledTimes(2);
          expect(fetcher).toHaveBeenCalledOnce();
        } finally {
          controller.abort();
          reap();
          await pending;
          installProgressiveReportArchiveReader(null);
        }
        throw rollback;
      });
    } catch (error) { if (error !== rollback) throw error; }
  }, { pendingCount: 1, includeHistory: true });
}, 120000);

it.each(["stopped", "active", "different-archive", "generic-error"] as const)(
  "cools only repeated real timeouts on the identical stopped archived member (%s)", async kind => {
    await withFixture(async ({ connection, input }) => {
      input.points = input.points.slice(0, 1);
      input.expectedCount = 1;
      const rollback = new Error("rollback stopped archive timeout fixture");
      try {
        await connection.transaction(async tx => {
          const db = tx as unknown as DB;
          const point = input.points[0]!;
          await replayProgressiveWorkerOutbox(db, input, { apply: true });
          const archived = await archiveReportFixture(db, "worker", input.executionId, point.sequence);
          await db.execute(sql`UPDATE sim_jobs SET status=${kind === "active" ? "running" : "cancelled"},
            engine_state=${kind === "active" ? "running" : "cancelled"} WHERE id=${input.executionId}::uuid`);
          await db.execute(sql`UPDATE sync_sweep_promises SET status=${kind === "active" ? "active" : "cancelled"},
            "expiresAt"=clock_timestamp()+interval '1 hour'`);
          const read = vi.fn(async (identity: ProgressiveReportArchiveIdentity) => {
            if (kind === "generic-error") return archived.text;
            return new Promise<string>((_, reject) => {
              identity.signal.addEventListener("abort", () => reject(new Error("fixture transport aborted")), { once: true });
            });
          });
          // Only the three deliberately stalled readers need a forced deadline.
          // In the lookalike case the normal read (including both owner queries)
          // must finish so the transport itself supplies the identically worded error.
          installProgressiveReportArchiveReader({ read }, kind === "generic-error" ? {} : { timeoutMs: 100 });
          const transportError = new Error("Archived progressive full report read timed out");
          const fetcher = vi.fn<typeof fetch>(async () => { throw transportError; });
          try {
            let previousError = "";
            for (let attempt = 0; attempt < 2; attempt++) {
              await db.execute(sql`UPDATE progressive_worker_delivery_failures SET retry_after=clock_timestamp()
                WHERE sim_job_id=${input.executionId}::uuid AND result_attempt_id=${point.resultAttemptId}::uuid`);
              if (attempt === 1 && kind === "different-archive")
                await db.execute(sql`UPDATE progressive_worker_delivery_failures SET last_error=${previousError + " different identity"}
                  WHERE sim_job_id=${input.executionId}::uuid AND result_attempt_id=${point.resultAttemptId}::uuid`);
              const delivery = deliverNextProgressiveWorkerEvidence(db, fetcher);
              await expect(delivery).rejects.toThrow("timed out");
              if (kind === "generic-error") {
                await expect(delivery).rejects.toBe(transportError);
                expect(fetcher).toHaveBeenCalledTimes(attempt + 1);
              }
              const [failure] = await db.execute(sql`SELECT state,last_error,last_http_status,
                extract(epoch FROM retry_after-clock_timestamp())::float AS delay
                FROM progressive_worker_delivery_failures WHERE sim_job_id=${input.executionId}::uuid
                  AND result_attempt_id=${point.resultAttemptId}::uuid`);
              expect(failure.state).toBe("retry");
              expect(failure.last_http_status).toBeNull();
              previousError = String(failure.last_error);
              if (kind === "generic-error") {
                expect(previousError).toBe(transportError.message);
              } else {
                expect(previousError).toMatch(/\[bundle=[a-f0-9-]+; archive=[a-f0-9]{64}; format=jsonl; storedBytes=23; memberBytes=\d+\]$/);
                expect(fetcher).not.toHaveBeenCalled();
              }
              if (attempt === 1 && kind === "stopped") {
                expect(Number(failure.delay)).toBeGreaterThan(100);
                expect(Number(failure.delay)).toBeLessThanOrEqual(120);
              } else expect(Number(failure.delay)).toBeLessThanOrEqual(32);
            }
            expect(await db.execute(sql`SELECT 1 FROM progressive_worker_hub_receipts
              WHERE sim_job_id=${input.executionId}::uuid AND result_attempt_id=${point.resultAttemptId}::uuid`)).toHaveLength(0);
          } finally { installProgressiveReportArchiveReader(null); }
          throw rollback;
        });
      } catch (error) { if (error !== rollback) throw error; }
    }, { pendingCount: 1 });
  }, 120000,
);

it("retries only an authorized live ingest owner and replays after its lease expires or releases", async () => {
  await withFixture(async ({ connection, input }) => {
    await connection.execute(sql`UPDATE sim_jobs SET status='running' WHERE id=${input.executionId}::uuid`);
    const lease = await claimJobForIngest(connection, input.executionId);
    expect(lease).not.toBeNull();
    const before = await snapshot(connection);
    for (const apply of [false, true]) {
      const error = await replayProgressiveWorkerOutbox(connection, input, { apply }).then(
        () => null, (error: unknown) => error,
      );
      expect(error).toBeInstanceOf(HistoryOperationError);
      expect(error).toMatchObject({
        operation: "attempt_replay_ingest_active", category: "database_busy", retryable: true,
      });
      expect(hzAttemptRpcFailure("attempt_replay", error)).toEqual({
        operation: "attempt_replay_ingest_active", category: "transport", retryable: true,
      });
      expect(await snapshot(connection)).toEqual(before);
    }
    await connection.execute(sql`UPDATE sim_jobs SET ingest_lease_expires_at=clock_timestamp()-interval '1 second'
      WHERE id=${input.executionId}::uuid`);
    const expired = await snapshot(connection);
    expect((await replayProgressiveWorkerOutbox(connection, input)).points[0].outcome).toBe("would_requeue");
    expect(await snapshot(connection)).toEqual(expired);
    expect(await releaseIngestLeaseToRunning(connection, lease!)).toBe(true);
    const released = await snapshot(connection);
    expect((await replayProgressiveWorkerOutbox(connection, input)).points[0].outcome).toBe("would_requeue");
    expect(await snapshot(connection)).toEqual(released);
  }, { pendingCount: 1 });
});

// Each owner/lease mutation checks dry-run and apply in a real DB transaction;
// allow the same contention budget as the other multi-transaction DB proofs.
it("keeps missing or mismatched replay owners and unproven ingest leases permanent during ingestion", async () => {
  await withFixture(async ({ connection, input }) => {
    await connection.execute(sql`UPDATE sim_jobs SET status='running' WHERE id=${input.executionId}::uuid`);
    expect(await claimJobForIngest(connection, input.executionId)).not.toBeNull();
    const mutations = [
      ["missing submission owner", sql`DELETE FROM progressive_worker_submission_intents`],
      ["wrong job engine", sql`UPDATE sim_jobs SET engine_job_id='foreign-engine' WHERE id=${input.executionId}::uuid`],
      ["wrong attempt execution", sql`UPDATE result_attempts SET sim_job_id=gen_random_uuid()`],
      ["wrong attempt engine", sql`UPDATE result_attempts SET engine_job_id='foreign-engine'`],
      ["wrong selected point", sql`UPDATE progressive_worker_evidence_attempts SET point_content_signature=repeat('d',64)`],
      ["unacknowledged source", sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL`],
      ["changed staging receipt", sql`UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('d',64)`],
      ["report conflict", sql`INSERT INTO progressive_worker_report_conflicts SELECT sim_job_id,sequence FROM progressive_worker_reports`],
      ["wrong promise owner", sql`UPDATE sync_sweep_promises SET registered_solver_id=gen_random_uuid()`],
      ["revoked solver", sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()`],
      ["wrong solver instance", sql`UPDATE registered_remote_solvers SET instance_id='foreign-instance'`],
      ["wrong upstream", sql`UPDATE sync_api_settings SET upstream_base_url='https://foreign.invalid/api/sync/v1'`],
      ["invalid boundary", sql`UPDATE sim_jobs SET bc_ids='["not-a-uuid"]'::jsonb WHERE id=${input.executionId}::uuid`],
      ["multiple boundaries", sql`UPDATE sim_jobs SET bc_ids=bc_ids||bc_ids WHERE id=${input.executionId}::uuid`],
      ["changed boundary owner", sql`UPDATE sim_jobs SET bc_ids=jsonb_build_array(gen_random_uuid()) WHERE id=${input.executionId}::uuid`],
      ["wrong attempt boundary", sql`UPDATE result_attempts SET bc_id=gen_random_uuid()`],
      ["wrong result boundary", sql`UPDATE results SET bc_id=gen_random_uuid()`],
      ["wrong result revision", sql`UPDATE results SET simulation_preset_revision_id=gen_random_uuid()`],
      ["changed engine request", sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{engineRequest,chord_lengths}','[2]'::jsonb)
        WHERE id=${input.executionId}::uuid`],
      ["changed authorization", sql`UPDATE progressive_worker_submission_intents SET "authorization"='{}'::jsonb`],
      ["changed assignment", sql`UPDATE progressive_worker_submission_intents SET assignment_signature=repeat('d',64)`],
      ["disabled solver", sql`UPDATE sync_api_settings SET remote_solver_enabled=false`],
      ["missing credential", sql`UPDATE sync_api_settings SET remote_solver_auth_token=''`],
      ["unknown transfer state", sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=NULL`],
      ["unknown lease expiry", sql`UPDATE sim_jobs SET ingest_lease_expires_at=NULL WHERE id=${input.executionId}::uuid`],
      ["token outside ingestion", sql`UPDATE sim_jobs SET status='done' WHERE id=${input.executionId}::uuid`],
    ] as const;
    for (const [label, mutation] of mutations) {
      const rollback = new Error(label);
      try {
        await connection.transaction(async tx => {
          const scoped = tx as unknown as DB;
          await scoped.execute(mutation);
          const before = await snapshot(scoped);
          for (const apply of [false, true]) {
            const error = await replayProgressiveWorkerOutbox(scoped, input, { apply }).then(
              () => null, (error: unknown) => error,
            );
            expect(error, label).toBeInstanceOf(Error);
            expect(hzAttemptRpcFailure("attempt_replay", error), label).toEqual({
              operation: "attempt_replay", category: "integrity", retryable: false,
            });
            expect(await snapshot(scoped), label).toEqual(before);
          }
          throw rollback;
        });
      } catch (error) { if (error !== rollback) throw error; }
    }
  }, { pendingCount: 1 });
}, 120000);

it.each([
  [
    "wrong execution",
    sql`UPDATE result_attempts SET sim_job_id=md5('foreign-job')::uuid`,
  ],
  [
    "wrong engine",
    sql`UPDATE result_attempts SET engine_job_id='foreign-engine'`,
  ],
  [
    "wrong attempt signature",
    sql`UPDATE progressive_worker_evidence_attempts SET point_content_signature=repeat('d',64)`,
  ],
  [
    "wrong owner",
    sql`UPDATE sync_sweep_promises SET registered_solver_id=md5('foreign-owner')::uuid`,
  ],
  [
    "revoked owner",
    sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()`,
  ],
  [
    "wrong instance",
    sql`UPDATE registered_remote_solvers SET instance_id='foreign-instance'`,
  ],
  [
    "wrong upstream",
    sql`UPDATE sync_api_settings SET upstream_base_url='https://foreign.invalid/api/sync/v1'`,
  ],
  [
    "multiple job boundaries",
    sql`UPDATE sim_jobs SET bc_ids=jsonb_build_array(bc_ids->>0,md5('foreign-boundary')::uuid)
      WHERE id=(SELECT id FROM replay_target)`,
  ],
  [
    "foreign attempt boundary",
    sql`UPDATE result_attempts SET bc_id=md5('foreign-boundary')::uuid`,
  ],
  [
    "foreign result boundary",
    sql`UPDATE results SET bc_id=md5('foreign-boundary')::uuid`,
  ],
  [
    "wrong original upstream",
    sql`UPDATE sync_sweep_promises SET source_base_url='https://foreign.invalid/api/sync/v1'`,
  ],
  [
    "changed request",
    sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{engineRequest,chord_lengths}','[2]'::jsonb)
      WHERE id=(SELECT id FROM replay_target)`,
  ],
  [
    "changed authorization",
    sql`UPDATE progressive_worker_submission_intents SET "authorization"='{}'::jsonb`,
  ],
  [
    "disabled worker",
    sql`UPDATE sync_api_settings SET remote_solver_enabled=false`,
  ],
  [
    "paused transfers",
    sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`,
  ],
  [
    "missing credential",
    sql`UPDATE sync_api_settings SET remote_solver_auth_token=''`,
  ],
  [
    "null credential",
    sql`UPDATE sync_api_settings SET remote_solver_auth_token=NULL`,
  ],
  [
    "wrong failure sequence",
    sql`UPDATE progressive_worker_delivery_failures SET sequence=999`,
  ],
  [
    "wrong failure attempt",
    sql`UPDATE progressive_worker_delivery_failures SET result_attempt_id=md5('foreign-attempt')::uuid`,
  ],
  [
    "wrong conflict class",
    sql`UPDATE progressive_worker_delivery_failures SET last_error='Progressive evidence delivery failed (409): promise_inactive progressive_scope_closed'`,
  ],
  [
    "code prefix only",
    sql`UPDATE progressive_worker_delivery_failures SET last_error='Progressive evidence delivery failed (409): progressive_scope_closed_other'`,
  ],
  [
    "wrong HTTP status",
    sql`UPDATE progressive_worker_delivery_failures SET last_http_status=403`,
  ],
  [
    "already queued",
    sql`UPDATE progressive_worker_delivery_failures SET state='retry',retry_after=clock_timestamp()`,
  ],
  [
    "import conflict",
    sql`UPDATE progressive_worker_delivery_failures SET remote_conflict_ids=jsonb_build_array(md5('import-conflict')::uuid)`,
  ],
  [
    "unacknowledged report",
    sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL`,
  ],
  [
    "changed report signature",
    sql`UPDATE progressive_worker_reports SET content_signature=repeat('d',64)`,
  ],
  [
    "changed stage receipt",
    sql`UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('d',64)`,
  ],
  [
    "changed evidence",
    sql`UPDATE result_attempts SET evidence_payload='{}'::jsonb`,
  ],
  ["wrong physical source", sql`UPDATE results SET chord=2`],
  ["wrong local coefficient", sql`UPDATE result_attempts SET cl=100`],
  [
    "foreign result identity",
    sql`UPDATE results SET simulation_preset_revision_id=md5('foreign-revision')::uuid`,
  ],
  [
    "active ingest claim",
    sql`UPDATE sim_jobs SET ingest_lease_token=md5('claim'),ingest_lease_expires_at=clock_timestamp()+interval '1 day'
      WHERE id=(SELECT id FROM replay_target)`,
  ],
  [
    "unknown ingest expiry",
    sql`UPDATE sim_jobs SET ingest_lease_token=md5('claim'),ingest_lease_expires_at=NULL
      WHERE id=(SELECT id FROM replay_target)`,
  ],
  [
    "report conflict",
    sql`INSERT INTO progressive_worker_report_conflicts SELECT sim_job_id,sequence FROM progressive_worker_reports`,
  ],
  [
    "active delivery claim",
    sql`INSERT INTO progressive_worker_evidence_delivery_claims
    SELECT sim_job_id,sequence,result_attempt_id,point_content_signature,md5('claim')::uuid,clock_timestamp()+interval '1 day'
    FROM progressive_worker_evidence_attempts`,
  ],
  [
    "unknown delivery expiry",
    sql`INSERT INTO progressive_worker_evidence_delivery_claims
    SELECT sim_job_id,sequence,result_attempt_id,point_content_signature,md5('claim')::uuid,NULL
    FROM progressive_worker_evidence_attempts`,
  ],
] as const)(
  "refuses %s without changing any retained row",
  async (_name, mutation) => {
    await withFixture(async ({ connection, input }) => {
      await connection.execute(mutation);
      const before = await snapshot(connection);
      await expect(
        replayProgressiveWorkerOutbox(connection, input, { apply: true }),
      ).rejects.toThrow();
      expect(await snapshot(connection)).toEqual(before);
    });
  },
);

it("refuses the whole selection if only one point has drifted", async () => {
  await withFixture(async ({ connection, input }) => {
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures SET last_http_status=500
      WHERE result_attempt_id=${input.points[1].resultAttemptId}::uuid`);
    const before = await snapshot(connection);
    await expect(
      replayProgressiveWorkerOutbox(connection, input, { apply: true }),
    ).rejects.toThrow("exact 409");
    expect(await snapshot(connection)).toEqual(before);
  });
});

it("requires a final stopped report even when its running bytes have a matching staging signature", async () => {
  await withFixture(async ({ connection, input }) => {
    const [stored] = await connection.execute(
      sql`SELECT report FROM progressive_worker_reports`,
    );
    const report = structuredClone(
      stored.report,
    ) as unknown as ProgressiveRemoteReport;
    report.status.state = "running";
    report.result!.state = "running";
    report.stopProof = null;
    const signature = analysisContentHash(report);
    await connection.execute(
      sql`UPDATE progressive_worker_reports SET report=${JSON.stringify(report)}::jsonb,content_signature=${signature}`,
    );
    await connection.execute(
      sql`UPDATE progressive_worker_evidence_receipts SET content_signature=${signature}`,
    );
    const before = await snapshot(connection);
    await expect(
      replayProgressiveWorkerOutbox(connection, input, { apply: true }),
    ).rejects.toThrow("final report");
    expect(await snapshot(connection)).toEqual(before);
  });
});

const stopPending = {
  code: "progressive_diagnostic_scope_pending",
  error: "Diagnostic receipt awaits the exact terminal stop acknowledgement",
};
const stopPendingError = `Progressive evidence delivery failed (503): ${stopPending.code} ${stopPending.error}`;

const duplicateDiagnosticError = "Progressive evidence delivery failed (409): progressive_diagnostic_scope_closed Diagnostic receipt replay changed its exact retained source identity";
const diagnosticReplayHistories = [
  { failureKind: "infrastructure", sequences: [3, 5, 9, 11], receiptSequence: 9, omittedSequence: 4 },
  { failureKind: "hard_solver", sequences: [1, 2, 3, 4, 6, 7], receiptSequence: 6, omittedSequence: 5 },
] as const;
type DiagnosticReplayInput = ProgressiveWorkerOutboxReplayInput & {
  diagnosticReplay: NonNullable<ProgressiveWorkerOutboxReplayInput["diagnosticReplay"]>;
};

async function storeDiagnosticReplayReport(connection: DB, report: ProgressiveRemoteReport) {
  const signature = analysisContentHash(report);
  await connection.execute(sql`INSERT INTO progressive_worker_reports
    (sim_job_id,sequence,content_signature,report,acknowledged_at,created_at)
    VALUES (${report.executionId}::uuid,${report.sequence},${signature},${JSON.stringify(report)}::jsonb,
      clock_timestamp(),'2026-12-16T00:00:00Z'::timestamptz+${report.sequence}*interval '1 second')
    ON CONFLICT (sim_job_id,sequence) DO UPDATE SET content_signature=excluded.content_signature,
      report=excluded.report,acknowledged_at=excluded.acknowledged_at,created_at=excluded.created_at`);
  await connection.execute(sql`INSERT INTO progressive_worker_evidence_receipts
    VALUES (${report.executionId}::uuid,${report.sequence},${signature})
    ON CONFLICT (sim_job_id,sequence) DO UPDATE SET content_signature=excluded.content_signature`);
  return { sequence: report.sequence, reportContentSignature: signature };
}

async function diagnosticReplaySnapshot(connection: DB): Promise<Record<string, unknown>> {
  return {
    ...await snapshot(connection, [...TABLES, "sync_import_conflicts", "progressive_worker_delivery_points",
      "progressive_worker_delivery_order", "progressive_worker_delivery_diagnostics"]),
    // Custody of a metadata-only failure must never become physical credit or
    // a hub diagnostic acknowledgement just because the operator requeues it.
    progressive_cfd_evidence: await connection.execute(sql`SELECT to_jsonb(e) AS row
      FROM progressive_cfd_evidence e WHERE result_attempt_id IN (SELECT id FROM result_attempts)
      ORDER BY to_jsonb(e)::text`),
    progressive_remote_diagnostic_receipts: await connection.execute(sql`SELECT to_jsonb(r) AS row
      FROM progressive_remote_diagnostic_receipts r WHERE sim_job_id=(SELECT id FROM replay_target)
      ORDER BY to_jsonb(r)::text`),
  };
}

async function withDiagnosticReplayFixture(
  history: (typeof diagnosticReplayHistories)[number],
  run: (fixture: {
    connection: DB;
    input: DiagnosticReplayInput;
    reports: ProgressiveRemoteReport[];
    omitted: ProgressiveRemoteReport;
    physical: ProgressiveWorkerOutboxReplayInput["points"][number];
    otherDiagnostic: ProgressiveWorkerOutboxReplayInput["points"][number];
    importConflictId: string;
  }) => Promise<void>,
) {
  await withFixture(async ({ connection, input: staged, stopProof, receipt }) => {
    const [row] = await connection.execute(sql`SELECT report FROM progressive_worker_reports`);
    const running = row.report as unknown as ProgressiveRemoteReport;
    const selected = staged.points[0]!;
    const physical = staged.points[3]!;
    const reports: ProgressiveRemoteReport[] = [];
    const pins: DiagnosticReplayInput["diagnosticReplay"]["reports"] = [];
    // The original receipt was issued for a stopped report. Later stopped
    // aliases keep exactly those bytes; earlier observations may be running.
    for (const sequence of history.sequences) {
      const report = structuredClone(running);
      report.sequence = sequence;
      if (sequence >= history.receiptSequence) {
        report.status.state = "cancelled";
        report.result!.state = "cancelled";
        report.stopProof = stopProof;
      }
      reports.push(report);
      pins.push(await storeDiagnosticReplayReport(connection, report));
      await connection.execute(sql`INSERT INTO progressive_worker_evidence_attempts VALUES
        (${staged.executionId}::uuid,${sequence},${selected.resultAttemptId}::uuid,${selected.pointContentSignature})
        ON CONFLICT (sim_job_id,sequence,result_attempt_id) DO NOTHING`);
    }
    // A real intermediate publication need not repeat every angle. It is not
    // an association for this point and must not be fabricated into one.
    const omitted = structuredClone(running);
    omitted.sequence = history.omittedSequence;
    omitted.result!.polars[0]!.attempts = omitted.result!.polars[0]!.attempts!
      .filter(point => point.aoa_deg !== 0);
    await storeDiagnosticReplayReport(connection, omitted);

    const importConflictId = randomUUID();
    await connection.execute(sql`CREATE TEMP TABLE sync_import_conflicts
      (LIKE public.sync_import_conflicts INCLUDING DEFAULTS) ON COMMIT DROP`);
    await connection.execute(sql`INSERT INTO sync_import_conflicts
      (id,data_type,natural_key,status,incoming_payload,local_snapshot)
      VALUES (${importConflictId}::uuid,'polars',${`unrelated-replay-${staged.executionId}`},'pending',
        '{"source":"conflicting-import"}'::jsonb,'{"source":"local-canonical"}'::jsonb)`);
    await connection.execute(sql`INSERT INTO progressive_worker_hub_receipts VALUES
      (${staged.executionId}::uuid,${physical.sequence},${physical.resultAttemptId}::uuid,
        ${physical.pointContentSignature},${JSON.stringify(receipt(physical))}::jsonb)`);
    for (const point of staged.points.slice(0, 3)) {
      await connection.execute(sql`INSERT INTO progressive_worker_delivery_failures
        (sim_job_id,sequence,result_attempt_id,point_content_signature,state,attempt_count,retry_after,
          last_http_status,last_error,remote_conflict_ids)
        VALUES (${staged.executionId}::uuid,${point === selected ? reports.at(-1)!.sequence : point.sequence},
          ${point.resultAttemptId}::uuid,${point.pointContentSignature},'conflict',5,NULL,409,
          ${duplicateDiagnosticError},${JSON.stringify(point === selected ? [] : [importConflictId])}::jsonb)`);
    }
    await connection.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${staged.executionId}::uuid`);
    const original = pins.find(pin => pin.sequence === history.receiptSequence)!;
    const input: DiagnosticReplayInput = {
      executionId: staged.executionId,
      points: [{ ...selected, sequence: reports.at(-1)!.sequence }],
      expectedCount: 1,
      diagnosticReplay: {
        failedSequence: reports.at(-1)!.sequence,
        reports: pins,
        receipt: {
          version: 2, kind: "retained-progressive-diagnostic", failureKind: history.failureKind,
          executionId: staged.executionId, ...original, pointContentSignature: selected.pointContentSignature,
          receivedAt: "2026-12-16T00:01:00Z",
        },
      },
    };
    await run({ connection, input, reports, omitted, physical, otherDiagnostic: staged.points[1]!, importConflictId });
  }, { runningDiagnostics: true, pendingCount: 1, diagnosticFailureKind: history.failureKind });
}

// Real database replay matrices need time for every refusal and rollback.
const DIAGNOSTIC_REPLAY_TEST_TIMEOUT_MS = 30_000;

it.each(diagnosticReplayHistories)(
  "previews and signature-fences one exact stopped v2 $failureKind diagnostic without minting custody or credit",
  async history => {
    await withDiagnosticReplayFixture(history, async ({ connection, input, reports, omitted }) => {
      const point = input.points[0]!;
      expect(reports.filter(report => report.status.state === "running").length).toBeGreaterThan(0);
      expect(reports.find(report => report.sequence === input.diagnosticReplay.receipt.sequence)!.stopProof)
        .toMatchObject({ execution_stopped: true });
      expect(omitted.result!.polars[0]!.attempts!.some(point => point.aoa_deg === 0)).toBe(false);
      expect(await connection.execute(sql`SELECT FROM progressive_worker_evidence_attempts
        WHERE sequence=${omitted.sequence} AND point_content_signature=${point.pointContentSignature}`)).toHaveLength(0);
      expect(await connection.execute(progressiveDeliverySelectionSql(false))).toHaveLength(0);
      const before = await diagnosticReplaySnapshot(connection);
      const ordinary: ProgressiveWorkerOutboxReplayInput = {
        executionId: input.executionId, points: input.points, expectedCount: 1,
      };
      for (const apply of [false, true]) {
        await expect(replayProgressiveWorkerOutbox(connection, ordinary, { apply })).rejects.toThrow("exact 409");
        expect(await diagnosticReplaySnapshot(connection)).toEqual(before);
      }
      await expect(replayProgressiveWorkerOutbox(connection, input, { apply: true }))
        .rejects.toThrow("manifest signature");
      const preview = await replayProgressiveWorkerOutbox(connection, input);
      expect(preview).toMatchObject({ mode: "dry-run", selectedCount: 1, requeuedCount: 0,
        points: [{ ...point, outcome: "would_requeue" }] });
      expect(await diagnosticReplaySnapshot(connection)).toEqual(before);
      await expect(replayProgressiveWorkerOutbox(connection, { ...input, manifestSignature: "f".repeat(64) }, { apply: true }))
        .rejects.toThrow("manifest signature differs");
      expect(await diagnosticReplaySnapshot(connection)).toEqual(before);
      expect(await replayProgressiveWorkerOutbox(connection, {
        ...input, expectedCount: undefined, manifestSignature: preview.manifestSignature,
      }, { apply: true })).toMatchObject({ mode: "apply", selectedCount: 1, requeuedCount: 1,
        points: [{ ...point, outcome: "requeued" }] });
      const after = await diagnosticReplaySnapshot(connection);
      expect({ ...after, progressive_worker_delivery_failures: before.progressive_worker_delivery_failures }).toEqual(before);
      const originalFailures = before.progressive_worker_delivery_failures as { row: Record<string, unknown> }[];
      const failures = after.progressive_worker_delivery_failures as { row: Record<string, unknown> }[];
      expect(failures).toHaveLength(originalFailures.length);
      for (const { row } of failures) {
        const original = originalFailures.find(({ row: prior }) => prior.point_content_signature === row.point_content_signature)!.row;
        if (row.point_content_signature !== point.pointContentSignature) expect(row).toEqual(original);
        else {
          expect({ ...row, state: original.state, retry_after: original.retry_after }).toEqual(original);
          expect(row.state).toBe("retry");
          expect(row.retry_after).not.toBeNull();
        }
      }
      expect(await connection.execute(sql`SELECT cl,cd,cm,status,valid_for_polar FROM result_attempts
        WHERE id=${point.resultAttemptId}::uuid`)).toEqual([{ cl: null, cd: null, cm: null, status: "failed", valid_for_polar: false }]);
      expect(after.progressive_cfd_evidence).toHaveLength(0);
      expect(after.progressive_remote_diagnostic_receipts).toHaveLength(0);
      expect(await connection.execute(progressiveDeliverySelectionSql(false)))
        .toMatchObject([{ result_attempt_id: point.resultAttemptId, point_content_signature: point.pointContentSignature }]);
    });
  },
  DIAGNOSTIC_REPLAY_TEST_TIMEOUT_MS,
);

it.each(diagnosticReplayHistories)(
  "recovers the original v2 $failureKind acknowledgement through normal delivery and accepts a different worker alias idempotently",
  async history => {
    await withDiagnosticReplayFixture(history, async ({ connection, input }) => {
      const point = input.points[0]!;
      const preview = await replayProgressiveWorkerOutbox(connection, input);
      const approved = { ...input, manifestSignature: preview.manifestSignature };
      await replayProgressiveWorkerOutbox(connection, approved, { apply: true });
      const custody = await snapshot(connection, TABLES.filter(table => ![
        "progressive_worker_delivery_failures", "progressive_worker_hub_receipts", "progressive_worker_evidence_delivery_claims",
      ].includes(table)));
      const [unrelated] = await connection.execute(sql`SELECT jsonb_agg(to_jsonb(f) ORDER BY point_content_signature) AS rows
        FROM progressive_worker_delivery_failures f WHERE point_content_signature<>${point.pointContentSignature}`);
      const imports = await snapshot(connection, ["sync_import_conflicts"]);
      const fetcher = vi.fn<typeof fetch>(async (url, init) => {
        expect(String(url)).toBe(`https://worker-replay.invalid/api/sync/v1/progressive-executions/${input.executionId}/reports`);
        const body = JSON.parse(String(init?.body));
        expect(body.diagnostic).toMatchObject({ remoteResultAttemptId: point.resultAttemptId,
          pointContentSignature: point.pointContentSignature });
        expect(body.results).toBeUndefined();
        expect(body.report.sequence).not.toBe(input.diagnosticReplay.receipt.sequence);
        return Response.json({ received: true, receipt: { executionId: input.executionId,
          sequence: body.report.sequence, contentSignature: analysisContentHash(body.report) },
          diagnosticReceipt: input.diagnosticReplay.receipt });
      });
      expect(await deliverNextProgressiveWorkerEvidence(connection, fetcher)).toBe(true);
      expect(fetcher).toHaveBeenCalledOnce();
      expect(await snapshot(connection, Object.keys(custody))).toEqual(custody);
      expect(await snapshot(connection, ["sync_import_conflicts"])).toEqual(imports);
      expect(await connection.execute(sql`SELECT jsonb_agg(to_jsonb(f) ORDER BY point_content_signature) AS rows
        FROM progressive_worker_delivery_failures f WHERE point_content_signature<>${point.pointContentSignature}`)).toEqual([unrelated]);
      expect(await connection.execute(sql`SELECT FROM progressive_worker_delivery_failures
        WHERE point_content_signature=${point.pointContentSignature}`)).toHaveLength(0);
      expect(await connection.execute(sql`SELECT receipt FROM progressive_worker_hub_receipts
        WHERE point_content_signature=${point.pointContentSignature}`)).toEqual([{ receipt: input.diagnosticReplay.receipt }]);
      // The original receipt stays valid when its worker row names a different
      // delivery alias. Its immutable bytes own the acknowledgement.
      await connection.execute(sql`UPDATE progressive_worker_hub_receipts SET sequence=${history.sequences[0]}
        WHERE point_content_signature=${point.pointContentSignature}`);
      const delivered = await diagnosticReplaySnapshot(connection);
      expect(delivered.progressive_cfd_evidence).toHaveLength(0);
      expect(delivered.progressive_remote_diagnostic_receipts).toHaveLength(0);
      for (const apply of [false, true]) {
        expect(await replayProgressiveWorkerOutbox(connection, approved, { apply })).toMatchObject({
          selectedCount: 1, requeuedCount: 0, points: [{ ...point, outcome: "already_delivered" }],
        });
        expect(await diagnosticReplaySnapshot(connection)).toEqual(delivered);
      }
      expect(await deliverNextProgressiveWorkerEvidence(connection, fetcher)).toBe(false);
      expect(fetcher).toHaveBeenCalledOnce();
    });
  },
  DIAGNOSTIC_REPLAY_TEST_TIMEOUT_MS,
);

it("refuses untrusted diagnostic replay selections and receipt pins before changing any retained row", async () => {
  await withDiagnosticReplayFixture(diagnosticReplayHistories[0], async ({ connection, input, physical }) => {
    const preview = await replayProgressiveWorkerOutbox(connection, input);
    const diagnostic = input.diagnosticReplay;
    const invalid: Array<[string, unknown]> = [
      ["foreign execution", { ...input, executionId: randomUUID() }],
      ["mixed physical selection", { ...input, points: [...input.points, physical], expectedCount: 2 }],
      ["duplicate selection", { ...input, points: [...input.points, ...input.points], expectedCount: 2 }],
      ["physical source disguised as a diagnostic", { ...input, points: [{ ...physical, sequence: input.points[0]!.sequence }],
        diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, pointContentSignature: physical.pointContentSignature } } }],
      ["v1 receipt", { ...input, diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, version: 1 } } }],
      ["v3 custody receipt", { ...input, diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, version: 3,
        custody: "terminal_history", attemptToken: randomUUID() } } }],
      ["physical receipt kind", { ...input, diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, kind: "retained-progressive-attempt" } } }],
      ["physical receipt identity", { ...input, diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, resultId: randomUUID() } } }],
      ["material diagnostic", { ...input, diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, failureKind: "material_domain" } } }],
      ["wrong failure kind", { ...input, diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, failureKind: "hard_solver" } } }],
      ["foreign receipt execution", { ...input, diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, executionId: randomUUID() } } }],
      ["foreign receipt point", { ...input, diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, pointContentSignature: "f".repeat(64) } } }],
      ["non-object receipt", { ...input, diagnosticReplay: { ...diagnostic, receipt: null } }],
      ["untrusted receipt timestamp", { ...input, diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, receivedAt: "not-a-date" } } }],
      ["string receipt sequence", { ...input, diagnosticReplay: { ...diagnostic,
        receipt: { ...diagnostic.receipt, sequence: String(diagnostic.receipt.sequence) } } }],
      ["unsafe receipt sequence", { ...input, diagnosticReplay: { ...diagnostic,
        receipt: { ...diagnostic.receipt, sequence: Number.MAX_SAFE_INTEGER + 1 } } }],
      ["unbound receipt sequence", { ...input, diagnosticReplay: { ...diagnostic, receipt: { ...diagnostic.receipt, sequence: 999 } } }],
      ["untrusted receipt report signature", { ...input, diagnosticReplay: { ...diagnostic,
        receipt: { ...diagnostic.receipt, reportContentSignature: "f".repeat(64) } } }],
      ["untrusted but well-formed source pin", { ...input, diagnosticReplay: { ...diagnostic,
        reports: diagnostic.reports.map((pin, i) => i ? pin : { ...pin, reportContentSignature: "f".repeat(64) }) } }],
      ["missing source alias", { ...input, diagnosticReplay: { ...diagnostic, reports: diagnostic.reports.slice(1) } }],
      ["no report history", { ...input, diagnosticReplay: { ...diagnostic, reports: [] } }],
      ["duplicate report source", { ...input, diagnosticReplay: { ...diagnostic, reports: [diagnostic.reports[0], ...diagnostic.reports] } }],
      ["reversed report history", { ...input, diagnosticReplay: { ...diagnostic, reports: [...diagnostic.reports].reverse() } }],
      ["unsafe source sequence", { ...input, diagnosticReplay: { ...diagnostic, reports: [
        { ...diagnostic.reports[0], sequence: Number.MAX_SAFE_INTEGER + 1 }, ...diagnostic.reports.slice(1),
      ] } }],
      ["source limit exceeded", { ...input, diagnosticReplay: { ...diagnostic,
        reports: Array.from({ length: 17 }, (_, i) => ({ sequence: i + 1, reportContentSignature: "f".repeat(64) })) } }],
      ["failed source predates the original receipt", { ...input, diagnosticReplay: { ...diagnostic, failedSequence: diagnostic.reports[0]!.sequence } }],
      ["unbound failed source", { ...input, diagnosticReplay: { ...diagnostic, failedSequence: 999 } }],
      ["selected source is stale", { ...input, points: [{ ...input.points[0]!, sequence: diagnostic.receipt.sequence }] }],
      ["untrusted mode option", { ...input, diagnosticReplay: { ...diagnostic, allowChangedIdentity: true } }],
    ];
    const before = await diagnosticReplaySnapshot(connection);
    for (const [label, candidate] of invalid) {
      for (const apply of [false, true]) {
        await expect(replayProgressiveWorkerOutbox(connection, {
          ...(candidate as ProgressiveWorkerOutboxReplayInput),
          ...(apply ? { manifestSignature: preview.manifestSignature } : {}),
        }, { apply }), label).rejects.toThrow();
        expect(await diagnosticReplaySnapshot(connection), label).toEqual(before);
      }
    }
  });
}, DIAGNOSTIC_REPLAY_TEST_TIMEOUT_MS);

it("refuses diagnostic owner, alias, attempt, signature and import-conflict drift without changing any retained row", async () => {
  await withDiagnosticReplayFixture(diagnosticReplayHistories[0], async ({ connection, input, otherDiagnostic, importConflictId }) => {
    const point = input.points[0]!;
    const preview = await replayProgressiveWorkerOutbox(connection, input);
    const approved = { ...input, manifestSignature: preview.manifestSignature };
    const guards = [
      ["revoked owner", sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()`],
      ["foreign instance", sql`UPDATE registered_remote_solvers SET instance_id='foreign-instance'`],
      ["changed authority", sql`UPDATE progressive_worker_submission_intents SET "authorization"='{}'::jsonb`],
      ["changed immutable assignment", sql`UPDATE progressive_worker_submission_intents SET assignment_signature=repeat('f',64)`],
      ["changed promise owner", sql`UPDATE sync_sweep_promises SET registered_solver_id=gen_random_uuid()`],
      ["foreign upstream", sql`UPDATE sync_api_settings SET upstream_base_url='https://foreign.invalid/api/sync/v1'`],
      ["paused transfers", sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`],
      ["active ingest owner", sql`UPDATE sim_jobs SET ingest_lease_token=md5('active-ingest'),ingest_lease_expires_at=NULL
        WHERE id=${input.executionId}::uuid`],
      ["foreign physical boundary", sql`UPDATE result_attempts SET bc_id=gen_random_uuid() WHERE id=${point.resultAttemptId}::uuid`],
      ["changed physical geometry", sql`UPDATE results SET chord=2 WHERE id=(SELECT result_id FROM result_attempts
        WHERE id=${point.resultAttemptId}::uuid)`],
      ["physical coefficient in local diagnostic", sql`UPDATE result_attempts SET cl=0.25 WHERE id=${point.resultAttemptId}::uuid`],
      ["changed local evidence", sql`UPDATE result_attempts SET evidence_payload='{}'::jsonb WHERE id=${point.resultAttemptId}::uuid`],
      ["missing bound alias", sql`DELETE FROM progressive_worker_evidence_attempts
        WHERE point_content_signature=${point.pointContentSignature} AND sequence=${input.diagnosticReplay.reports[0]!.sequence}`],
      ["competing bound attempt", sql`INSERT INTO progressive_worker_evidence_attempts VALUES
        (${input.executionId}::uuid,${point.sequence},${otherDiagnostic.resultAttemptId}::uuid,${point.pointContentSignature})`],
      ["unacknowledged original source", sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL
        WHERE sequence=${input.diagnosticReplay.receipt.sequence}`],
      ["changed source signature", sql`UPDATE progressive_worker_reports SET content_signature=repeat('f',64)
        WHERE sequence=${input.diagnosticReplay.reports[0]!.sequence}`],
      ["changed staging signature", sql`UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('f',64)
        WHERE sequence=${input.diagnosticReplay.reports[0]!.sequence}`],
      ["source report conflict", sql`INSERT INTO progressive_worker_report_conflicts VALUES
        (${input.executionId}::uuid,${input.diagnosticReplay.receipt.sequence})`],
      ["wrong parked attempt", sql`UPDATE progressive_worker_delivery_failures SET result_attempt_id=${otherDiagnostic.resultAttemptId}::uuid
        WHERE point_content_signature=${point.pointContentSignature}`],
      ["stale parked source", sql`UPDATE progressive_worker_delivery_failures SET sequence=${input.diagnosticReplay.receipt.sequence}
        WHERE point_content_signature=${point.pointContentSignature}`],
      ["future parked source", sql`UPDATE progressive_worker_delivery_failures SET sequence=999
        WHERE point_content_signature=${point.pointContentSignature}`],
      ["wrong conflict message", sql`UPDATE progressive_worker_delivery_failures SET last_error=${duplicateDiagnosticError + " changed"}
        WHERE point_content_signature=${point.pointContentSignature}`],
      ["wrong HTTP status", sql`UPDATE progressive_worker_delivery_failures SET last_http_status=503
        WHERE point_content_signature=${point.pointContentSignature}`],
      ["already queued source", sql`UPDATE progressive_worker_delivery_failures SET state='retry'
        WHERE point_content_signature=${point.pointContentSignature}`],
      ["unresolved import conflict", sql`UPDATE progressive_worker_delivery_failures SET remote_conflict_ids=jsonb_build_array(${importConflictId}::uuid)
        WHERE point_content_signature=${point.pointContentSignature}`],
      ["active delivery claim", sql`INSERT INTO progressive_worker_evidence_delivery_claims VALUES
        (${input.executionId}::uuid,${point.sequence},${point.resultAttemptId}::uuid,${point.pointContentSignature},gen_random_uuid(),NULL)`],
    ] as const;
    for (const [label, mutation] of guards) {
      const rollback = new Error(`rollback ${label}`);
      try {
        await connection.transaction(async tx => {
          const scoped = tx as unknown as DB;
          await scoped.execute(mutation);
          const before = await diagnosticReplaySnapshot(scoped);
          for (const apply of [false, true]) {
            await expect(replayProgressiveWorkerOutbox(scoped, approved, { apply }), label).rejects.toThrow();
            expect(await diagnosticReplaySnapshot(scoped), label).toEqual(before);
          }
          throw rollback;
        });
      } catch (error) {
        if (error !== rollback) throw error;
      }
    }
  });
}, DIAGNOSTIC_REPLAY_TEST_TIMEOUT_MS);

it.each(["status engine", "result engine", "mesh version", "associated omission", "physical speed", "running final"] as const)(
  "rejects a correctly signed diagnostic history with changed %s instead of trusting the operator's pins",
  async kind => {
    await withDiagnosticReplayFixture(diagnosticReplayHistories[0], async ({ connection, input, reports }) => {
      const preview = await replayProgressiveWorkerOutbox(connection, input);
      const report = structuredClone(kind === "running final" ? reports.at(-1)! : reports[0]!);
      if (kind === "status engine") report.status.engine = { ...report.status.engine!, application_source_sha256: "f".repeat(64) };
      if (kind === "result engine") report.result!.engine = { ...report.result!.engine!, application_source_sha256: "f".repeat(64) };
      if (kind === "mesh version") report.result!.mesh_recovery_version = 3;
      if (kind === "associated omission") report.result!.polars[0]!.attempts = report.result!.polars[0]!.attempts!.filter(point => point.aoa_deg !== 0);
      if (kind === "physical speed") report.result!.polars[0]!.speed = 31;
      if (kind === "running final") {
        report.status.state = "running";
        report.result!.state = "running";
        report.stopProof = null;
      }
      const pin = await storeDiagnosticReplayReport(connection, report);
      const candidate = { ...input, diagnosticReplay: { ...input.diagnosticReplay,
        reports: input.diagnosticReplay.reports.map(original => original.sequence === pin.sequence ? pin : original),
      } };
      const before = await diagnosticReplaySnapshot(connection);
      await expect(replayProgressiveWorkerOutbox(connection, candidate)).rejects.toThrow();
      await expect(replayProgressiveWorkerOutbox(connection, {
        ...candidate, manifestSignature: preview.manifestSignature,
      }, { apply: true })).rejects.toThrow("manifest signature differs");
      expect(await diagnosticReplaySnapshot(connection)).toEqual(before);
    });
  },
  DIAGNOSTIC_REPLAY_TEST_TIMEOUT_MS,
);

it("refuses a newly associated final alias after inspection and any changed retained original receipt", async () => {
  await withDiagnosticReplayFixture(diagnosticReplayHistories[0], async ({ connection, input, reports, otherDiagnostic }) => {
    const point = input.points[0]!;
    const preview = await replayProgressiveWorkerOutbox(connection, input);
    const approved = { ...input, manifestSignature: preview.manifestSignature };
    const rollback = new Error("rollback new final association");
    try {
      await connection.transaction(async tx => {
        const scoped = tx as unknown as DB;
        const newer = { ...reports.at(-1)!, sequence: point.sequence + 1 };
        await storeDiagnosticReplayReport(scoped, newer);
        await scoped.execute(sql`INSERT INTO progressive_worker_evidence_attempts VALUES
          (${input.executionId}::uuid,${newer.sequence},${point.resultAttemptId}::uuid,${point.pointContentSignature})`);
        const before = await diagnosticReplaySnapshot(scoped);
        await expect(replayProgressiveWorkerOutbox(scoped, approved, { apply: true })).rejects.toThrow("associations changed");
        expect(await diagnosticReplaySnapshot(scoped)).toEqual(before);
        throw rollback;
      });
    } catch (error) {
      if (error !== rollback) throw error;
    }
    await connection.execute(sql`INSERT INTO progressive_worker_hub_receipts VALUES
      (${input.executionId}::uuid,${point.sequence},${point.resultAttemptId}::uuid,${point.pointContentSignature},
        ${JSON.stringify(input.diagnosticReplay.receipt)}::jsonb)`);
    // An already-retained receipt is a read-only outcome even if an import
    // conflict remains. Replaying it must never resolve that conflict.
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures
      SET remote_conflict_ids=(SELECT jsonb_agg(id) FROM sync_import_conflicts)
      WHERE point_content_signature=${point.pointContentSignature}`);
    const delivered = await diagnosticReplaySnapshot(connection);
    expect(await replayProgressiveWorkerOutbox(connection, approved, { apply: true }))
      .toMatchObject({ requeuedCount: 0, points: [{ ...point, outcome: "already_delivered" }] });
    expect(await diagnosticReplaySnapshot(connection)).toEqual(delivered);
    for (const mutation of [
      sql`sequence=999`,
      sql`result_attempt_id=${otherDiagnostic.resultAttemptId}::uuid`,
      sql`receipt=jsonb_set(receipt,'{receivedAt}','"2026-12-16T00:02:00Z"'::jsonb)`,
      sql`receipt=jsonb_set(receipt,'{reportContentSignature}',to_jsonb(repeat('f',64)))`,
      sql`receipt=receipt||jsonb_build_object('resultId',gen_random_uuid())`,
    ]) {
      const revert = new Error("rollback changed diagnostic acknowledgement");
      try {
        await connection.transaction(async tx => {
          const scoped = tx as unknown as DB;
          await scoped.execute(sql`UPDATE progressive_worker_hub_receipts SET ${mutation}
            WHERE point_content_signature=${point.pointContentSignature}`);
          const before = await diagnosticReplaySnapshot(scoped);
          for (const apply of [false, true]) {
            await expect(replayProgressiveWorkerOutbox(scoped, approved, { apply })).rejects.toThrow("original diagnostic receipt");
            expect(await diagnosticReplaySnapshot(scoped)).toEqual(before);
          }
          throw revert;
        });
      } catch (error) {
        if (error !== revert) throw error;
      }
    }
  });
}, DIAGNOSTIC_REPLAY_TEST_TIMEOUT_MS);

it("defers pending diagnostic delivery until stop acknowledgement without blocking physical points", async () => {
  await withFixture(async ({ connection, input, receipt, stopProof }) => {
    const { executionId, points } = input;
    const physical = points[3]!;
    const [row] = await connection.execute(sql`SELECT report,content_signature FROM progressive_worker_reports`);
    const running = row.report as unknown as ProgressiveRemoteReport;
    expect(running.status).toMatchObject({ state: "running", completed_cases: 4, total_cases: 8 });
    const rejected = vi.fn<typeof fetch>(async (url, init) => {
      expect(String(url).endsWith(`/progressive-executions/${executionId}/reports`)).toBe(true);
      const body = JSON.parse(String(init?.body));
      expect(body.report).toEqual(running);
      expect(body.diagnostic.pointContentSignature).toBe(points[body.diagnostic.aoaDeg]!.pointContentSignature);
      return Response.json(stopPending, { status: 503, headers: { "retry-after": "0" } });
    });
    for (const point of points.slice(0, 3)) {
      await expect(deliverNextProgressiveWorkerEvidence(connection, rejected, { preferActive: true }))
        .rejects.toThrow(stopPendingError);
      // Make each failure due immediately. It must not starve the next angle.
      expect(await connection.execute(sql`UPDATE progressive_worker_delivery_failures
        SET retry_after=clock_timestamp()-interval '1 second'
        WHERE point_content_signature=${point.pointContentSignature}
        RETURNING sequence::int, result_attempt_id, state, last_http_status, last_error, attempt_count`))
        .toEqual([{ sequence: running.sequence, result_attempt_id: point.resultAttemptId, state: "retry",
          last_http_status: 503, last_error: stopPendingError, attempt_count: 1 }]);
    }
    const measured = vi.fn<typeof fetch>(async (url, init) => {
      expect(String(url).endsWith("/polars")).toBe(true);
      expect(JSON.parse(String(init?.body)).results[0].remoteResultAttemptId).toBe(physical.resultAttemptId);
      return Response.json({ progressiveEvidenceReceipts: [receipt(physical)] });
    });
    expect(await deliverNextProgressiveWorkerEvidence(connection, measured)).toBe(true);
    expect(measured).toHaveBeenCalledOnce();
    const before = await snapshot(connection, ["progressive_worker_delivery_failures", "result_attempts",
      "progressive_worker_evidence_delivery_claims"]);
    const stopped: ProgressiveRemoteReport = {
      ...running, sequence: running.sequence + 1, stopProof,
      status: { ...running.status, state: "cancelled" },
      result: { ...running.result!, state: "cancelled" },
    };
    const contentSignature = analysisContentHash(stopped);
    await connection.execute(sql`INSERT INTO progressive_worker_reports (sim_job_id,sequence,content_signature,report)
      VALUES (${executionId}::uuid,${stopped.sequence},${contentSignature},${JSON.stringify(stopped)}::jsonb)`);
    const calls = rejected.mock.calls.length;
    for (const preferActive of [false, true])
      expect(await deliverNextProgressiveWorkerEvidence(connection, rejected, { preferActive })).toBe(false);
    expect(rejected).toHaveBeenCalledTimes(calls);
    expect(await snapshot(connection, Object.keys(before))).toEqual(before);

    // The independent report outbox can still publish the cancellation. Its
    // stop unlocks the original attempts without staging a new point alias.
    const published = await publishProgressiveWorkerReport(connection, executionId, async (_url, init) => {
      const body = JSON.parse(String(init?.body));
      expect(body.report).toEqual(stopped);
      expect(body.diagnostic).toBeUndefined();
      return Response.json({ received: true, receipt: {
        executionId, sequence: stopped.sequence, contentSignature, replayed: false,
      } });
    });
    expect(published).toEqual({ kind: "published", sequence: stopped.sequence });
    for (const point of points.slice(0, 3)) {
      expect(await deliverNextProgressiveWorkerEvidence(connection, async (_url, init) => {
        const body = JSON.parse(String(init?.body));
        expect(body.report.sequence).toBe(running.sequence);
        expect(body.diagnostic.remoteResultAttemptId).toBe(point.resultAttemptId);
        return Response.json({
          received: true, receipt: { executionId, sequence: running.sequence, contentSignature: row.content_signature },
          diagnosticReceipt: {
            version: 2, kind: "retained-progressive-diagnostic", failureKind: "hard_solver",
            executionId, sequence: running.sequence, reportContentSignature: row.content_signature,
            pointContentSignature: point.pointContentSignature, receivedAt: new Date().toISOString(),
          },
        });
      })).toBe(true);
    }
    expect(await connection.execute(sql`SELECT count(*)::int AS n FROM progressive_worker_hub_receipts`)).toEqual([{ n: 4 }]);
    expect(await connection.execute(sql`SELECT FROM progressive_worker_delivery_failures`)).toHaveLength(0);
    expect(await connection.execute(sql`SELECT FROM progressive_worker_evidence_delivery_claims`)).toHaveLength(0);
  }, { pendingCount: 1, runningDiagnostics: true });
});

it("checks a pending diagnostic once per binding across outbox aliases and ignores unrelated stops", async () => {
  await withFixture(async ({ connection, input, stopProof }) => {
    const { executionId, points } = input;
    const point = points[0]!;
    const [row] = await connection.execute(sql`SELECT report FROM progressive_worker_reports`);
    const running = row.report as unknown as ProgressiveRemoteReport;
    const pick = () => connection.execute(progressiveDeliverySelectionSql(false));
    await connection.execute(sql`INSERT INTO progressive_worker_evidence_delivery_claims
      SELECT sim_job_id,sequence,result_attempt_id,point_content_signature,gen_random_uuid(),clock_timestamp()+interval '1 hour'
      FROM progressive_worker_evidence_attempts WHERE result_attempt_id<>${point.resultAttemptId}::uuid`);
    await connection.execute(sql`INSERT INTO progressive_worker_delivery_failures
      (sim_job_id,sequence,result_attempt_id,point_content_signature,state,attempt_count,retry_after,last_http_status,last_error,remote_conflict_ids)
      VALUES (${executionId}::uuid,${point.sequence},${point.resultAttemptId}::uuid,${point.pointContentSignature},
        'retry',100,clock_timestamp()-interval '1 second',503,${stopPendingError},'[]'::jsonb)`);

    // Mirror the production stop index and stage repeated reports of the same
    // signed point. The wait decision must precede the alias walk.
    await connection.execute(sql`CREATE INDEX fixture_stop_identity ON progressive_worker_reports
      (sim_job_id,assignment_signature,stopped_engine_job_id) WHERE stopped_engine_job_id IS NOT NULL`);
    const aliases = Array.from({ length: 256 }, (_, i) => {
      const report = { ...running, sequence: running.sequence + i + 1 };
      return { sequence: report.sequence, signature: analysisContentHash(report) };
    });
    await connection.execute(sql`INSERT INTO progressive_worker_reports (sim_job_id,sequence,content_signature,report,acknowledged_at)
      SELECT sim_job_id,a.sequence,a.signature,jsonb_set(report,'{sequence}',to_jsonb(a.sequence)),clock_timestamp()
      FROM progressive_worker_reports r CROSS JOIN jsonb_to_recordset(${JSON.stringify(aliases)}::jsonb) a(sequence bigint,signature text)`);
    await connection.execute(sql`INSERT INTO progressive_worker_evidence_receipts
      SELECT sim_job_id,sequence,content_signature FROM progressive_worker_reports WHERE sequence>${point.sequence}`);
    await connection.execute(sql`INSERT INTO progressive_worker_evidence_attempts
      SELECT sim_job_id,sequence,${point.resultAttemptId}::uuid,${point.pointContentSignature}
      FROM progressive_worker_reports WHERE sequence>${point.sequence}`);
    await connection.execute(sql`ANALYZE pg_temp.progressive_worker_reports`);
    await connection.execute(sql`ANALYZE pg_temp.progressive_worker_evidence_attempts`);
    const [plan] = await connection.execute(sql`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
      ${progressiveDeliverySelectionSql(true, randomUUID())}`);
    const nodes: Record<string, unknown>[] = [];
    function visit(node: Record<string, unknown>) {
      nodes.push(node);
      for (const child of (node.Plans ?? []) as Record<string, unknown>[]) visit(child);
    }
    visit((plan["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan);
    const reads = (table: string) => nodes.filter(n => n["Relation Name"] === table)
      .reduce((sum, n) => sum + Number(n["Actual Loops"]) *
        (Number(n["Actual Rows"]) + Number(n["Rows Removed by Filter"] ?? 0)), 0);
    expect(reads("progressive_worker_delivery_order")).toBe(0);
    expect(reads("progressive_worker_evidence_attempts")).toBe(1);
    expect(reads("progressive_worker_reports")).toBeLessThan(8);
    expect(await pick()).toHaveLength(0);

    for (const changed of [
      sql`last_http_status=NULL,last_error='network timeout'`,
      sql`last_http_status=502,last_error=${stopPendingError}`,
      sql`last_http_status=503,last_error=${stopPendingError.replace("diagnostic", "cfd_evidence")}`,
      sql`last_http_status=503,last_error=${stopPendingError + " timeout"}`,
      sql`last_http_status=503,last_error=${stopPendingError},sequence=1`,
    ]) {
      await connection.execute(sql`UPDATE progressive_worker_delivery_failures SET ${changed}`);
      expect((await pick())[0]?.result_attempt_id).toBe(point.resultAttemptId);
    }
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures SET sequence=${point.sequence}`);
    const otherAttempt = randomUUID();
    await connection.execute(sql`INSERT INTO result_attempts
      SELECT (jsonb_populate_record(NULL::result_attempts,to_jsonb(a)||jsonb_build_object('id',${otherAttempt}::uuid))).*
      FROM result_attempts a WHERE id=${point.resultAttemptId}::uuid`);
    await connection.execute(sql`INSERT INTO progressive_worker_evidence_attempts VALUES
      (${executionId}::uuid,${point.sequence + 1},${otherAttempt}::uuid,${point.pointContentSignature})`);
    expect((await pick())[0]?.result_attempt_id).toBe(otherAttempt);
    await connection.execute(sql`DELETE FROM progressive_worker_evidence_attempts WHERE result_attempt_id=${otherAttempt}::uuid`);

    const stopped = { ...running, status: { ...running.status, state: "failed" },
      result: { ...running.result!, state: "failed" }, stopProof };
    const next = point.sequence + aliases.length + 1;
    for (const report of [
      { ...stopped, sequence: point.sequence - 1 },
      { ...stopped, sequence: next, assignmentSignature: "b".repeat(64) },
      { ...stopped, sequence: next + 1, stopProof: { ...stopProof, job_id: randomUUID() } },
      { ...stopped, sequence: next + 2 },
    ]) {
      await connection.execute(sql`INSERT INTO progressive_worker_reports (sim_job_id,sequence,content_signature,report,acknowledged_at)
        VALUES (${executionId}::uuid,${report.sequence},${analysisContentHash(report)},${JSON.stringify(report)}::jsonb,clock_timestamp())`);
    }
    await connection.execute(sql`INSERT INTO progressive_worker_report_conflicts VALUES (${executionId}::uuid,${next + 2})`);
    expect(await pick()).toHaveLength(0);
    await connection.execute(sql`DELETE FROM progressive_worker_report_conflicts`);
    expect((await pick())[0]).toMatchObject({ sequence: String(point.sequence), result_attempt_id: point.resultAttemptId });
    // The failed source can itself be the acknowledged stop. The earlier
    // delivery alias remains first in the original order in either case.
    await connection.execute(sql`INSERT INTO progressive_worker_evidence_receipts
      SELECT sim_job_id,sequence,content_signature FROM progressive_worker_reports WHERE sequence=${next + 2}`);
    await connection.execute(sql`INSERT INTO progressive_worker_evidence_attempts VALUES
      (${executionId}::uuid,${next + 2},${point.resultAttemptId}::uuid,${point.pointContentSignature})`);
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures SET sequence=${next + 2}`);
    expect((await pick())[0]).toMatchObject({ sequence: String(point.sequence), result_attempt_id: point.resultAttemptId });
  }, { pendingCount: 1, runningDiagnostics: true });
});

it("leaves another scope-closed rejection terminal after one explicit replay", async () => {
  await withFixture(async ({ connection, input }) => {
    input.points = input.points.slice(0, 1);
    input.expectedCount = 1;
    await replayProgressiveWorkerOutbox(connection, input, { apply: true });
    const fetcher = vi.fn<typeof fetch>(async () =>
      Response.json(
        {
          code: "progressive_scope_closed",
          error: "Original ingestion scope is closed",
        },
        { status: 409 },
      ),
    );
    await expect(
      deliverNextProgressiveWorkerEvidence(connection, fetcher),
    ).rejects.toThrow("progressive_scope_closed");
    const [failure] =
      await connection.execute(sql`SELECT state,attempt_count,retry_after
      FROM progressive_worker_delivery_failures WHERE result_attempt_id=${input.points[0].resultAttemptId}::uuid`);
    expect(failure).toEqual({
      state: "conflict",
      attempt_count: 6,
      retry_after: null,
    });
    expect(
      await deliverNextProgressiveWorkerEvidence(connection, fetcher),
    ).toBe(false);
    expect(fetcher).toHaveBeenCalledOnce();
  });
});

it.each([
  [true, false], [false, false], [true, true], [false, true],
])("requires an exact storage-only receipt for an expired measured point (receipt=%s, unconverged=%s)", async (storageOnly, unconvergedMeasured) => {
  await withFixture(async ({connection,input,receipt}) => {
    const point=input.points[0]!;
    input.points=[point];input.expectedCount=1;
    // A still-active promise never qualifies for the expired-source route.
    await connection.execute(sql`UPDATE sync_sweep_promises SET status='active'`);
    expect(await progressiveStoppedStorageEligible(connection,input.executionId,point,"expired-measured")).toBe(false);
    await connection.execute(sql`UPDATE sync_sweep_promises SET status='expired',"expiresAt"=clock_timestamp()-interval '1 hour'`);
    expect(await progressiveStoppedStorageEligible(connection,input.executionId)).toBe(false);
    expect(await progressiveStoppedStorageEligible(connection,input.executionId,point,"failed")).toBe(false);
    expect(await progressiveStoppedStorageEligible(connection,input.executionId,point,"expired-measured")).toBe(true);
    expect(await progressiveStoppedStorageEligible(connection,input.executionId,{...point,pointContentSignature:"0".repeat(64)},"expired-measured")).toBe(false);
    const [originalAttempt]=await connection.execute(sql`SELECT evidence_payload::text original FROM result_attempts WHERE id=${point.resultAttemptId}::uuid`);
    await connection.execute(sql`UPDATE result_attempts SET evidence_payload=evidence_payload-'evidence_artifacts' WHERE id=${point.resultAttemptId}::uuid`);
    expect(await progressiveStoppedStorageEligible(connection,input.executionId,point,"expired-measured")).toBe(false);
    await connection.execute(sql`UPDATE result_attempts SET evidence_payload=${originalAttempt.original}::jsonb WHERE id=${point.resultAttemptId}::uuid`);
    const original=await snapshot(connection,["sync_sweep_promises","sim_jobs","results","result_attempts"]);
    // The sender stored the scope code in its 409 message. A real content
    // conflict remains terminal even when that particular source is eligible.
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures SET attempt_count=1,
      last_error='Progressive evidence delivery failed (409): progressive_scope_closed Obsolete or settled progressive CFD execution scope',
      remote_conflict_ids=${JSON.stringify([randomUUID()])}::jsonb WHERE result_attempt_id=${point.resultAttemptId}::uuid`);
    expect(await requeueExpiredProgressiveDeliveries(connection)).toBe(0);
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures SET remote_conflict_ids='[]'::jsonb
      WHERE result_attempt_id=${point.resultAttemptId}::uuid`);
    if (unconvergedMeasured) {
      await connection.execute(sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{solver_active_seconds}','0'::jsonb)
        WHERE id=${point.resultAttemptId}::uuid`);
      expect(await progressiveStoppedStorageEligible(connection,input.executionId,point,"expired-measured")).toBe(false);
      expect(await requeueExpiredProgressiveDeliveries(connection)).toBe(0);
      await connection.execute(sql`UPDATE result_attempts SET evidence_payload=${String(originalAttempt.original)}::jsonb
        WHERE id=${point.resultAttemptId}::uuid`);
    }
    expect(await requeueExpiredProgressiveDeliveries(connection)).toBe(1);
    expect(await requeueExpiredProgressiveDeliveries(connection)).toBe(0);
    const calls:string[]=[];
    const fetcher: typeof fetch = async (url,opts) => {
      calls.push(String(url));
      const request=JSON.parse(String(opts?.body));
      expect(request.results[0].progressiveEvidence.pointContentSignature).toBe(point.pointContentSignature);
      return String(url).endsWith("/polars")
        ? Response.json({code:"progressive_scope_closed",error:"Obsolete or settled progressive CFD execution scope"},{status:409})
        : Response.json({progressiveEvidenceReceipts:[{...receipt(point),storageOnly}]});
    };
    if (storageOnly) expect(await deliverNextProgressiveWorkerEvidence(connection,fetcher)).toBe(true);
    else await expect(deliverNextProgressiveWorkerEvidence(connection,fetcher)).rejects.toThrow(/storage-only receipt/);
    expect(calls.map(x=>x.split("/").at(-1))).toEqual(["polars","retained-progressive-evidence"]);
    expect(await snapshot(connection,["sync_sweep_promises","sim_jobs","results","result_attempts"])).toEqual(original);
    const [saved]=await connection.execute(sql`SELECT receipt FROM progressive_worker_hub_receipts WHERE result_attempt_id=${point.resultAttemptId}::uuid`);
    if (storageOnly) expect(saved.receipt).toMatchObject({storageOnly:true,pointContentSignature:point.pointContentSignature});
    else expect(saved).toBeUndefined();
  },{includeManifest:true,periodicHistory:!unconvergedMeasured,includeHistory:unconvergedMeasured,unconvergedMeasured});
});

it("keeps a failed attempt eligible for stopped storage beneath an accepted canonical cell", async () => {
  await withFixture(
    async ({ connection, input }) => {
      const point = input.points[0];
      const [accepted] =
        await connection.execute(sql`INSERT INTO result_attempts
      (result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,status,source,
       valid_for_polar,converged,cl,cd,cm)
      SELECT result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,'done','solved',
        true,true,cl,cd,cm FROM result_attempts WHERE id=${point.resultAttemptId}::uuid
      RETURNING id`);
      await connection.execute(sql`UPDATE results
      SET status='done',source='solved',converged=true,current_result_attempt_id=${accepted.id}::uuid
      WHERE id=(SELECT result_id FROM result_attempts WHERE id=${point.resultAttemptId}::uuid)`);
      const before = await snapshot(connection);
      expect(
        await progressiveStoppedStorageEligible(
          connection,
          input.executionId,
          point,
        ),
      ).toBe(true);
      expect(await snapshot(connection)).toEqual(before);
    },
    { failedPoints: true },
  );
});

it.each([
  ["accepted", "done", true, true],
  ["completed but nonconverged", "done", false, false],
  ["valid for polar", "failed", true, false],
  ["converged", "failed", false, true],
] as const)(
  "refuses a %s attempt beneath a failed canonical cell",
  async (_name, status, validForPolar, converged) => {
    await withFixture(
      async ({ connection, input }) => {
        const point = input.points[0];
        await connection.execute(sql`UPDATE result_attempts
        SET status=${status},valid_for_polar=${validForPolar},converged=${converged}
        WHERE id=${point.resultAttemptId}::uuid`);
        const before = await snapshot(connection);
        expect(
          await progressiveStoppedStorageEligible(
            connection,
            input.executionId,
            point,
          ),
        ).toBe(false);
        expect(await snapshot(connection)).toEqual(before);
      },
      { failedPoints: true },
    );
  },
);

it("does not fall back to a cancelled scope when an exact failed source does not match", async () => {
  await withFixture(
    async ({ connection, input }) => {
      const point = input.points[0];
      await connection.execute(sql`UPDATE sync_sweep_promises SET status='cancelled',
      response_payload='{"authoritativeLeaseLoss":true}'::jsonb`);
      expect(
        await progressiveStoppedStorageEligible(connection, input.executionId),
      ).toBe(true);
      expect(
        await progressiveStoppedStorageEligible(
          connection,
          input.executionId,
          point,
        ),
      ).toBe(true);
      const before = await snapshot(connection);
      for (const changed of [
        { ...point, resultAttemptId: randomUUID() },
        { ...point, pointContentSignature: "0".repeat(64) },
        { ...point, sequence: point.sequence + 1 },
      ]) {
        expect(
          await progressiveStoppedStorageEligible(
            connection,
            input.executionId,
            changed,
          ),
        ).toBe(false);
      }
      expect(await snapshot(connection)).toEqual(before);
      await connection.execute(sql`UPDATE pg_temp.progressive_worker_reports SET acknowledged_at=NULL
        WHERE sim_job_id=${input.executionId}::uuid`);
      expect(await progressiveStoppedStorageEligible(connection, input.executionId)).toBe(false);
      expect(await progressiveStoppedStorageEligible(connection, input.executionId, point)).toBe(false);
    },
    { failedPoints: true },
  );
});

it.each([
  "remote solver does not own this exact promise payload",
  "remote solver does not own this execution",
])("quarantines stale remote-owner rejection %s instead of retrying forever", async (errorMessage) => {
  await withFixture(async ({ connection, input }) => {
    input.points = input.points.slice(0, 1);
    input.expectedCount = 1;
    await replayProgressiveWorkerOutbox(connection, input, { apply: true });
    const fetcher = vi.fn<typeof fetch>(async () =>
      Response.json(
        { error: errorMessage },
        { status: 403 },
      ),
    );
    await expect(
      deliverNextProgressiveWorkerEvidence(connection, fetcher),
    ).rejects.toThrow(errorMessage);
    const [failure] = await connection.execute(sql`
      SELECT state, attempt_count, retry_after
      FROM progressive_worker_delivery_failures
      WHERE result_attempt_id=${input.points[0].resultAttemptId}::uuid`);
    expect(failure).toEqual({
      state: "conflict",
      attempt_count: 6,
      retry_after: null,
    });
    expect(
      await deliverNextProgressiveWorkerEvidence(connection, fetcher),
    ).toBe(false);
    expect(fetcher).toHaveBeenCalledOnce();
  });
});

it("releases an expired terminal worker scope only after every evidence point is accounted for", async () => {
  await withFixture(async ({ connection, input }) => {
    await connection.execute(sql`UPDATE sync_sweep_promises
      SET status='expired', "expiresAt"=clock_timestamp()-interval '1 second'`);
    await connection.execute(sql`UPDATE sim_jobs SET status='ingesting', engine_state='failed'
      WHERE id=${input.executionId}::uuid`);
    expect(await settleProgressiveWorkerExpiredFinalReport(connection, input.executionId)).toBe(true);
    const [job] = await connection.execute(sql`SELECT status,"ingestedAt",ingest_lease_token,error
      FROM sim_jobs WHERE id=${input.executionId}::uuid`);
    expect(job.status).toBe("cancelled");
    expect(job.error).toBe("Remote scope closed with recorded evidence conflicts");
    expect(job.ingestedAt).not.toBeNull();
    expect(job.ingest_lease_token).toBeNull();
    expect(await settleProgressiveWorkerExpiredFinalReport(connection, input.executionId)).toBe(false);
  });
});

function neverStartedObservation(envelope: ReturnType<typeof sealProgressiveRemoteExecution>) {
  const status: JobStatus = {
    job_id: envelope.scope.executionId,
    state: "cancelled",
    total_cases: 0,
    completed_cases: 0,
    requested_engine: envelope.request.expected_engine,
    engine: null,
    started_at: null,
    updated_at: "2026-09-09T00:00:00Z",
  };
  const proof: EngineExecutionStopProof = {
    version: 1,
    job_id: envelope.scope.executionId,
    execution_stopped: true,
    producer_stopped: true,
    namespace_verified: true,
    remaining: [],
    observed_at: "2026-09-09T00:00:00Z",
    error: null,
    fence: "cancel_marker",
    ownership_basis: "never_started_cancellation_fence",
  };
  return { status, proof };
}

it.each([false, true])("recovers an interrupted unregistered cancellation through real EngineClient validation without stopping again (pool acknowledged: %s)", async (poolAcknowledged) => {
  await withFixture(async ({ connection, input, envelope }) => {
    const { status, proof } = neverStartedObservation(envelope);
    if (poolAcknowledged) {
      status.requested_execution_pool = envelope.request.expected_execution_pool;
      status.execution_pool = envelope.request.expected_execution_pool;
    }
    const jobPath = `/jobs/${input.executionId}`;
    const calls: string[] = [];
    let fenced = false;
    let interrupted = false;
    let cancellations = 0;
    const fetcher = vi.fn<typeof fetch>(async (url, init) => {
      const path = new URL(String(url)).pathname;
      calls.push(`${init?.method ?? "GET"} ${path}`);
      if (path === `${jobPath}/execution-stop-proof` && init?.method === "POST")
        return Response.json(fenced ? proof : { detail: "Job not found" }, { status: fenced ? 200 : 404 });
      if (path === `${jobPath}/cancel` && init?.method === "POST") {
        expect(JSON.parse(String(init.body))).toEqual({
          expected_engine: envelope.request.expected_engine,
          expected_execution_pool: envelope.request.expected_execution_pool,
        });
        cancellations += 1;
        fenced = true;
        return Response.json({ job_id: input.executionId, cancelled: true });
      }
      if (path === jobPath && !init?.method) {
        if (!interrupted) {
          interrupted = true;
          return Response.json({ detail: "Collector interrupted before reading status" }, { status: 503 });
        }
        return Response.json(status);
      }
      throw new Error(`Unexpected engine call: ${path}`);
    });
    vi.stubGlobal("fetch", fetcher);
    const engine = new EngineClient("http://observation.invalid");
    const before = await snapshot(connection);
    await expect(observeProgressiveRemoteJob(connection, engine, input.executionId, { stop: true }))
      .rejects.toMatchObject({ status: 503 });
    expect(await snapshot(connection)).toEqual(before);
    await expect(engine.getJob(input.executionId, {
      expectedEngine: envelope.request.expected_engine,
      expectedExecutionPool: envelope.request.expected_execution_pool,
    })).rejects.toMatchObject({
      code: ENGINE_IDENTITY_MISMATCH_CODE,
      message: expect.stringContaining(poolAcknowledged
        ? "did not acknowledge runtime"
        : "did not acknowledge requested execution pool"),
    });
    calls.length = 0;

    const recovered = await observeProgressiveRemoteJob(connection, engine, input.executionId);
    expect(recovered).toMatchObject({ sequence: 1, replayed: false, stopped: true, completedCases: 0 });
    expect(calls).toEqual([`GET ${jobPath}`, `POST ${jobPath}/execution-stop-proof`, `GET ${jobPath}`]);
    const [stored] = await connection.execute(sql`SELECT report,content_signature,acknowledged_at
      FROM progressive_worker_reports WHERE sim_job_id=${input.executionId}::uuid`);
    expect(stored.report).toEqual({
      version: 1, executionId: input.executionId, solverId: envelope.solverId,
      promiseId: envelope.promiseId, assignmentSignature: envelope.contentSignature,
      sequence: 1, status, result: null, stopProof: proof,
    });
    expect(stored.content_signature).toBe(analysisContentHash(stored.report));
    expect(stored.acknowledged_at).toBeNull();
    const [job] = await connection.execute(sql`SELECT status,engine_state,engine_job_id,completed_cases
      FROM sim_jobs WHERE id=${input.executionId}::uuid`);
    expect(job).toEqual({ status: "cancelled", engine_state: "cancelled", engine_job_id: null, completed_cases: 0 });
    const after = await snapshot(connection);
    for (const table of TABLES.filter((name) => name !== "sim_jobs" && name !== "progressive_worker_reports"))
      expect(after[table]).toEqual(before[table]);

    expect(await observeProgressiveRemoteJob(connection, engine, input.executionId))
      .toEqual({ ...recovered, replayed: true });
    expect(await snapshot(connection, TABLES.filter((name) => name !== "sim_jobs")))
      .toEqual(Object.fromEntries(Object.entries(after).filter(([name]) => name !== "sim_jobs")));
    const [replayedJob] = await connection.execute(sql`SELECT status,engine_state,engine_job_id,completed_cases
      FROM sim_jobs WHERE id=${input.executionId}::uuid`);
    expect(replayedJob).toEqual(job);
    expect(cancellations).toBe(1);
  }, { unsubmitted: true });
}, 120000);

it("refuses identity recovery without an exact never-started proof and zero-work cancelled status", async () => {
  await withFixture(async ({ connection, input, envelope }) => {
    const { status, proof } = neverStartedObservation(envelope);
    const runtime = { ...envelope.request.expected_engine!, build_id: "observation-fixture" };
    const scenarios: Array<{
      name: string;
      status?: Partial<JobStatus>;
      proof?: Partial<EngineExecutionStopProof>;
      proofHttpStatus?: number;
      statusHttpStatus?: number;
      bound?: boolean;
      calls: number;
    }> = [
      { name: "registered job", bound: true, calls: 1 },
      { name: "missing proof", proofHttpStatus: 404, calls: 2 },
      { name: "proof endpoint unavailable", proofHttpStatus: 503, calls: 2 },
      { name: "not stopped", proof: { execution_stopped: false }, calls: 2 },
      { name: "recorded runtime namespace", proof: { ownership_basis: "recorded_execution_namespace" }, calls: 2 },
      { name: "missing ownership basis", proof: { ownership_basis: null }, calls: 2 },
      { name: "partial proof", proof: { producer_stopped: undefined, namespace_verified: undefined }, calls: 2 },
      { name: "foreign proof", proof: { job_id: randomUUID() }, calls: 2 },
      { name: "producer still active", proof: { producer_stopped: false }, calls: 2 },
      { name: "unverified namespace", proof: { namespace_verified: false }, calls: 2 },
      { name: "remaining process", proof: { remaining: [123] }, calls: 2 },
      { name: "missing process inventory", proof: { remaining: null }, calls: 2 },
      { name: "proof error", proof: { error: "Cannot verify namespace" }, calls: 2 },
      { name: "wrong fence", proof: { fence: "terminal_result" }, calls: 2 },
      { name: "invalid proof timestamp", proof: { observed_at: "invalid" }, calls: 2 },
      { name: "foreign status", status: { job_id: randomUUID() }, calls: 3 },
      { name: "missing engine acknowledgement", status: { requested_engine: null }, calls: 3 },
      { name: "foreign engine", status: { requested_engine: { ...runtime, version: "other" } }, calls: 3 },
      { name: "foreign numerics", status: { requested_engine: { ...runtime, numerics_revision: "other" } }, calls: 3 },
      { name: "foreign adapter", status: { requested_engine: { ...runtime, adapter_contract_version: runtime.adapter_contract_version + 1 } }, calls: 3 },
      { name: "conflicting requested pool", status: { requested_execution_pool: "other-pool" }, calls: 3 },
      { name: "conflicting execution pool", status: { execution_pool: "other-pool" }, calls: 3 },
      { name: "runtime already present", status: { engine: runtime }, calls: 3 },
      { name: "execution already started", status: { started_at: status.updated_at }, calls: 3 },
      { name: "completed case", status: { completed_cases: 1 }, calls: 3 },
      { name: "missing case count", status: { completed_cases: undefined }, calls: 3 },
      { name: "pending status", status: { state: "pending" }, calls: 3 },
      { name: "running status", status: { state: "running" }, calls: 3 },
      { name: "failed status", status: { state: "failed" }, calls: 3 },
      { name: "completed status", status: { state: "completed" }, calls: 3 },
      { name: "unavailable job", statusHttpStatus: 503, calls: 1 },
      { name: "missing job", statusHttpStatus: 404, calls: 1 },
    ];
    for (const scenario of scenarios) {
      await connection.execute(sql`UPDATE sim_jobs SET engine_job_id=${scenario.bound ? input.executionId : null}
        WHERE id=${input.executionId}::uuid`);
      const before = await snapshot(connection);
      const jobPath = `/jobs/${input.executionId}`;
      const fetcher = vi.fn<typeof fetch>(async (url, init) => {
        const path = new URL(String(url)).pathname;
        if (path === jobPath && !init?.method)
          return Response.json({ ...status, ...scenario.status }, { status: scenario.statusHttpStatus ?? 200 });
        if (path === `${jobPath}/execution-stop-proof` && init?.method === "POST")
          return Response.json({ ...proof, ...scenario.proof }, { status: scenario.proofHttpStatus ?? 200 });
        throw new Error(`Unexpected engine call: ${path}`);
      });
      vi.stubGlobal("fetch", fetcher);
      await expect(observeProgressiveRemoteJob(connection, new EngineClient("http://observation.invalid"), input.executionId), scenario.name)
        .rejects.toThrow();
      expect(fetcher.mock.calls.map(([url, init]) => `${init?.method ?? "GET"} ${new URL(String(url)).pathname}`), scenario.name)
        .toEqual([`GET ${jobPath}`, `POST ${jobPath}/execution-stop-proof`, `GET ${jobPath}`].slice(0, scenario.calls));
      expect(await snapshot(connection), scenario.name).toEqual(before);
    }
  }, { unsubmitted: true });
}, 120000);

it.each(["missing intent", "changed assignment", "changed request", "foreign engine binding"] as const)("refuses never-started recovery with %s before contacting the engine", async (kind) => {
  await withFixture(async ({ connection, input }) => {
    if (kind === "missing intent")
      await connection.execute(sql`DELETE FROM progressive_worker_submission_intents WHERE sim_job_id=${input.executionId}::uuid`);
    else if (kind === "changed assignment")
      await connection.execute(sql`UPDATE progressive_worker_submission_intents SET assignment_signature=${"0".repeat(64)}
        WHERE sim_job_id=${input.executionId}::uuid`);
    else if (kind === "changed request")
      await connection.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
        '{engineRequest,expected_execution_pool}', '"other-pool"'::jsonb) WHERE id=${input.executionId}::uuid`);
    else
      await connection.execute(sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${input.executionId}::uuid`);
    const before = await snapshot(connection);
    const fetcher = vi.fn<typeof fetch>(async () => { throw new Error("Engine must not be contacted"); });
    vi.stubGlobal("fetch", fetcher);
    await expect(observeProgressiveRemoteJob(connection, new EngineClient("http://observation.invalid"), input.executionId))
      .rejects.toThrow();
    expect(fetcher).not.toHaveBeenCalled();
    expect(await snapshot(connection)).toEqual(before);
  }, { unsubmitted: true });
});

it("keeps normal running observations on the validated route without extra proof requests", async () => {
  await withFixture(async ({ connection, input, envelope }) => {
    await connection.execute(sql`UPDATE sim_jobs SET engine_job_id=${input.executionId},status='running',engine_state='running'
      WHERE id=${input.executionId}::uuid`);
    const status: JobStatus = {
      job_id: input.executionId, state: "running", completed_cases: 0,
      total_cases: envelope.scope.units.length,
      requested_engine: envelope.request.expected_engine,
      requested_execution_pool: envelope.request.expected_execution_pool,
      execution_pool: envelope.request.expected_execution_pool,
      engine: {
        ...envelope.request.expected_engine!,
        build_id: "observation-fixture",
        application_source_sha256: "c".repeat(64),
      },
    };
    const calls: string[] = [];
    vi.stubGlobal("fetch", vi.fn<typeof fetch>(async (url, init) => {
      const path = new URL(String(url)).pathname;
      calls.push(`${init?.method ?? "GET"} ${path}`);
      if (path === `/jobs/${input.executionId}` && !init?.method) return Response.json(status);
      if (path === `/jobs/${input.executionId}/result` && !init?.method)
        return Response.json({ detail: "No cases completed yet" }, { status: 404 });
      throw new Error(`Unexpected engine call: ${path}`);
    }));
    expect(await observeProgressiveRemoteJob(connection, new EngineClient("http://observation.invalid"), input.executionId))
      .toMatchObject({ sequence: 1, stopped: false, completedCases: 0 });
    expect(calls).toEqual([`GET /jobs/${input.executionId}`, `GET /jobs/${input.executionId}/result`]);
    const [stored] = await connection.execute(sql`SELECT report FROM progressive_worker_reports
      WHERE sim_job_id=${input.executionId}::uuid`);
    expect(stored.report).toMatchObject({ status, result: null, stopProof: null });
  }, { unsubmitted: true });
});

it("reconciliation reaches terminal worker mirrors after final projection", async () => {
  await withFixture(async ({ connection, input }) => {
    await connection.execute(sql`UPDATE sync_sweep_promises
      SET status='expired', "expiresAt"=clock_timestamp()-interval '1 second'`);
    await connection.execute(sql`UPDATE sim_jobs SET status='failed', engine_state='failed',error='original engine failure',
      "ingestedAt"=NULL, "finishedAt"=clock_timestamp() WHERE id=${input.executionId}::uuid`);
    const engine = {
      getJob: vi.fn(),
      getResult: vi.fn(),
      cancelJob: vi.fn(),
      getExecutionStopProof: vi.fn(),
    };
    const result = await reconcileProgressiveRemoteWorker(
      connection,
      engine as never,
      {jobIds:[input.executionId]},
    );
    expect(result).toMatchObject({inspected:1, stopped:1, errors:[]});
    const [job] = await connection.execute(sql`SELECT status,"ingestedAt",error
      FROM sim_jobs WHERE id=${input.executionId}::uuid`);
    expect(job.status).toBe("cancelled");
    expect(job.error).toBe("original engine failure");
    expect(job.ingestedAt).not.toBeNull();
    for (const operation of Object.values(engine)) expect(operation).not.toHaveBeenCalled();
  });
});

it("skips an already-ingested terminal mirror during a live historical staging lease", async () => {
  await withFixture(async ({ connection, input }) => {
    const lease = randomUUID();
    const archiveBundle = randomUUID();
    await connection.execute(sql`UPDATE sync_sweep_promises
      SET status='fulfilled', "expiresAt"=clock_timestamp()-interval '1 second'
      WHERE id=(SELECT request_payload->>'syncPromiseId' FROM sim_jobs WHERE id=${input.executionId}::uuid)::uuid`);
    await connection.execute(sql`UPDATE progressive_worker_reports
      SET archived_at=clock_timestamp(), archive_bundle_id=${archiveBundle}::uuid
      WHERE sim_job_id=${input.executionId}::uuid`);
    await connection.execute(sql`UPDATE sim_jobs SET status='ingesting', engine_state='completed',
      "ingestedAt"=clock_timestamp()-interval '1 hour', "finishedAt"=clock_timestamp()-interval '2 hours',
      ingest_lease_token=${lease}, ingest_lease_previous_status='done',
      ingest_lease_claimed_at=clock_timestamp()-interval '1 minute',
      ingest_lease_expires_at=clock_timestamp()+interval '1 hour'
      WHERE id=${input.executionId}::uuid`);
    const engine = {
      getJob: vi.fn(),
      getResult: vi.fn(),
      cancelJob: vi.fn(),
      getExecutionStopProof: vi.fn(),
    };
    const before = await connection.execute(sql`SELECT status,engine_state,"ingestedAt","finishedAt",
      ingest_lease_token,ingest_lease_previous_status,ingest_lease_expires_at
      FROM sim_jobs WHERE id=${input.executionId}::uuid`);
    expect(await reconcileProgressiveRemoteWorker(
      connection,
      engine as never,
      { jobIds: [input.executionId] },
    )).toMatchObject({ inspected: 0, reported: 0, stopped: 0, errors: [] });
    expect(await connection.execute(sql`SELECT status,engine_state,"ingestedAt","finishedAt",
      ingest_lease_token,ingest_lease_previous_status,ingest_lease_expires_at
      FROM sim_jobs WHERE id=${input.executionId}::uuid`)).toEqual(before);
    for (const operation of Object.values(engine)) expect(operation).not.toHaveBeenCalled();
  });
});

it.each(["completed", "cancelled"] as const)(
  "reports a drained worker only for positively closed historical staging, independently of CPU holds (%s)", async state => {
  await withFixture(async ({ connection, input, envelope, receipt }) => {
    const rollback = new Error("restore archived worker catalog");
    try {
      await connection.transaction(async transaction => {
        const db = transaction as unknown as DB;
        const [last] = input.points;
        const archive = await archiveReportFixture(db, "worker", input.executionId, last.sequence);
        const { report, contentSignature } = validateProgressiveRemoteReport(JSON.parse(archive.text), envelope);
        expect(contentSignature).toBe(archive.contentSignature);
        expect(report.status).toMatchObject({ state, total_cases: 8, completed_cases: state === "cancelled" ? 4 : 8 });
        // Isolate both the complete worker roster and its scheduler. The real
        // heartbeat reads every settings column and rechecks even unowned jobs.
        await db.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
          SELECT * FROM public.sim_jobs WHERE id=${input.executionId}::uuid`);
        await db.execute(sql`
          CREATE TEMP TABLE progressive_cfd_attempts (sim_job_id uuid) ON COMMIT DROP;
          CREATE TEMP TABLE sweeper_state ON COMMIT DROP AS TABLE public.sweeper_state WITH NO DATA;
          INSERT INTO sweeper_state(id,enabled,admission_fence_active) VALUES (1,false,false);
          ALTER TABLE sync_api_settings RENAME TO replay_settings;
          CREATE TEMP TABLE sync_api_settings (LIKE public.sync_api_settings INCLUDING DEFAULTS) ON COMMIT DROP;
          INSERT INTO sync_api_settings (id,instance_id,instance_name,remote_solver_registered_id,
            remote_solver_enabled,remote_solver_transfer_paused,remote_solver_auth_token,upstream_base_url)
          SELECT * FROM replay_settings;
          ALTER TABLE sync_sweep_promises ADD COLUMN request_payload jsonb;
          UPDATE sync_sweep_promises SET status='expired',"expiresAt"=clock_timestamp()-interval '1 hour';
        `);
        await db.execute(sql`
          UPDATE sim_jobs SET status='ingesting',engine_state=${state},total_cases=8,completed_cases=${report.status.completed_cases},
            "finishedAt"=clock_timestamp()-interval '2 hours',"ingestedAt"=clock_timestamp()-interval '1 hour',
            ingest_lease_token=gen_random_uuid()::text,ingest_lease_previous_status=${state === "completed" ? "done" : state},
            ingest_lease_claimed_at=clock_timestamp()-interval '1 minute',
            ingest_lease_expires_at=clock_timestamp()+interval '1 minute'
        `);
        vi.stubEnv("ENGINE_CONTROL_PLANE_TOKEN", "isolated-history-lease-fixture-only");
        vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET", "");
        vi.stubEnv("AIRFOILFOAM_EVIDENCE_REMOTE_ONLY", "false");
        const { health, inventory, workers } = wakeFixture();
        recordFastWakeProbeRequest(db, envelope.solverId, true);
        await refreshProgressiveWorkerCapabilities(db, {
          healthDetails: async () => health, capabilities: async () => inventory, fastWakeWorkers: async () => workers,
        } as unknown as EngineClient, envelope.solverId);
        const http = vi.fn(async (_url: string, _init: RequestInit) =>
          Response.json({}, { headers: { "x-xfoilfoam-fast-wake-probe": "1" } }));
        vi.stubGlobal("fetch", http);
        async function sample(active: 0 | 1, reserved = 0, drained = active === 0) {
          const [count] = await db.execute(sql`SELECT count(*)::int AS n FROM sim_jobs WHERE ${solverInFlightSql()}`);
          expect(count.n).toBe(active);
          http.mockClear();
          await sendRemoteSolverFleetHeartbeat(db);
          expect(http).toHaveBeenCalledOnce();
          expect(http.mock.calls[0][0]).toBe(`https://worker-replay.invalid/api/sync/v1/solvers/${envelope.solverId}/heartbeat`);
          const body = JSON.parse(String(http.mock.calls[0][1].body));
          expect(body).toMatchObject({
            status: active ? "solving" : "idle", activePromiseCount: active, activeAoaCount: active * 8,
            health: { execution: { activeJobs: active, activeAoaCount: active * 8, reservedCpuSlots: reserved } },
            metadata: { fastPilotDrainedAt: drained ? body.health.sampledAt : null },
          });
        }
        await sample(1); // A durable delivery conflict is not a receipt.
        await db.execute(sql`DELETE FROM progressive_worker_delivery_failures`);
        await sample(1); // Missing delivery, even with no failures or CPU owner.
        await db.execute(sql`INSERT INTO progressive_worker_hub_receipts VALUES
          (${input.executionId}::uuid,${last.sequence},${last.resultAttemptId}::uuid,
            ${last.pointContentSignature},${JSON.stringify(receipt(last))}::jsonb)`);
        const before = await snapshot(db);
        await sample(0);
        expect(await snapshot(db)).toEqual(before);

        // A newer acknowledged publication invalidates the older proof until
        // its own archive and staging identities are available.
        const next = validateProgressiveRemoteReport({ ...report, sequence: report.sequence + 1 }, envelope);
        // Each counterexample starts with the same exact archived receipt.
        for (const [change, cpu] of [
          [sql`INSERT INTO progressive_worker_reports (sim_job_id,sequence,content_signature,report,acknowledged_at)
            VALUES (${input.executionId}::uuid,${next.report.sequence},${next.contentSignature},
              ${JSON.stringify(next.report)}::jsonb,clock_timestamp())`, 0],
          [sql`UPDATE sim_jobs SET ingest_lease_previous_status=${state === "completed" ? "cancelled" : "done"}`, 0],
          [sql`UPDATE sim_jobs SET ingest_lease_previous_status='failed'`, 0],
          [sql`UPDATE sim_jobs SET "ingestedAt"=NULL`, 0],
          [sql`UPDATE sim_jobs SET ingest_lease_expires_at=NULL`, 0],
          [sql`UPDATE sim_jobs SET ingest_lease_token=NULL`, 0],
          [sql`UPDATE sim_jobs SET ingest_lease_claimed_at=clock_timestamp()+interval '30 seconds'`, 0],
          [sql`UPDATE sim_jobs SET engine_state='cancelling'`, 0],
          [sql`UPDATE sim_jobs SET engine_job_id=gen_random_uuid()::text`, 1],
          [sql`UPDATE sync_sweep_promises SET status='active'`, 0],
          [sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL`, 0],
          [sql`UPDATE progressive_worker_reports SET archive_bundle_id=gen_random_uuid()`, 0],
          [sql`UPDATE progressive_worker_reports SET report=jsonb_set(report,'{stopProof,fence}',
            to_jsonb(${state === "completed" ? "cancel_marker" : "terminal_result"}::text))`, 0],
          [sql`UPDATE progressive_worker_reports SET report=jsonb_set(report,'{stopProof,ownership_basis}',
            '"never_started_cancellation_fence"')`, 0],
          [sql`UPDATE progressive_worker_reports SET report=report#-'{stopProof,observed_at}'`, 0],
          [sql`UPDATE progressive_worker_reports SET report=jsonb_set(report,'{stopProof,remaining}','[1]')`, 0],
          [sql`UPDATE progressive_worker_reports SET report=jsonb_set(report,'{status,state}','"running"')`, 0],
          [sql`UPDATE progressive_worker_reports SET report=report-'result'`, 0],
          [sql`UPDATE progressive_worker_submission_intents SET assignment_signature=repeat('0',64)`, 1],
          [sql`DELETE FROM progressive_worker_evidence_attempts`, 0],
          [sql`UPDATE progressive_worker_reports SET report=report-'stopProof'`, 1],
          [sql`UPDATE progressive_worker_evidence_receipts SET content_signature=repeat('0',64)`, 0],
          [sql`UPDATE progressive_worker_hub_receipts SET receipt=receipt-'remoteResultAttemptId'`, 0],
          [sql`INSERT INTO progressive_worker_evidence_delivery_claims
            SELECT sim_job_id,sequence,result_attempt_id,point_content_signature,gen_random_uuid(),
              clock_timestamp()+interval '1 minute' FROM progressive_worker_evidence_attempts LIMIT 1`, 0],
          [sql`INSERT INTO progressive_cfd_attempts SELECT id FROM sim_jobs`, 1],
        ] as const) {
          const reset = new Error("restore closed mirror");
          try {
            await db.transaction(async () => {
              await db.execute(change);
              await sample(1, cpu);
              throw reset;
            });
          } catch (error) { if (error !== reset) throw error; }
        }
        // A pending job outside the heartbeat registration still vetoes drain.
        await db.execute(sql`INSERT INTO sim_jobs(id,status) VALUES(gen_random_uuid(),'pending')`);
        await sample(0, 0, false);
        await db.execute(sql`DELETE FROM sim_jobs WHERE status='pending'`);
        await sample(0);
        await db.execute(sql`UPDATE sim_jobs SET ingest_lease_expires_at=clock_timestamp()-interval '1 second'`);
        await sample(1);
        expect(await claimJobForIngest(db, input.executionId)).not.toBeNull();
        await sample(1); // A real direct reclaim cleared finishedAt.
        throw rollback;
      });
    } catch (error) { if (error !== rollback) throw error; }
  }, { pendingCount: 1, cancelledAfter: state === "cancelled" ? 4 : undefined });
}, 30_000);

it.each(["nullable lease", "mismatched status", "mismatched assignment"] as const)(
  "keeps %s terminal mirror on normal inspection",
  async kind => {
    await withFixture(async ({ connection, input }) => {
      const lease = randomUUID();
      const archiveBundle = randomUUID();
      await connection.execute(sql`UPDATE sync_sweep_promises
        SET status='fulfilled', "expiresAt"=clock_timestamp()-interval '1 second'
        WHERE id=(SELECT request_payload->>'syncPromiseId' FROM sim_jobs WHERE id=${input.executionId}::uuid)::uuid`);
      await connection.execute(sql`UPDATE progressive_worker_reports
        SET archived_at=clock_timestamp(), archive_bundle_id=${archiveBundle}::uuid
        WHERE sim_job_id=${input.executionId}::uuid`);
      await connection.execute(sql`UPDATE sim_jobs SET status='ingesting', engine_state='completed',
        "ingestedAt"=clock_timestamp()-interval '1 hour', "finishedAt"=clock_timestamp()-interval '2 hours',
        ingest_lease_token=${lease}, ingest_lease_previous_status='done',
        ingest_lease_claimed_at=clock_timestamp()-interval '1 minute',
        ingest_lease_expires_at=clock_timestamp()+interval '1 hour'
        WHERE id=${input.executionId}::uuid`);
      if (kind === "nullable lease")
        await connection.execute(sql`UPDATE sim_jobs SET ingest_lease_token=NULL,ingest_lease_expires_at=NULL
          WHERE id=${input.executionId}::uuid`);
      if (kind === "mismatched status")
        await connection.execute(sql`UPDATE sim_jobs SET engine_state='failed',ingest_lease_previous_status='failed'
          WHERE id=${input.executionId}::uuid`);
      if (kind === "mismatched assignment")
        await connection.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(
          request_payload,'{remoteProgressiveExecution,contentSignature}',to_jsonb(${"0".repeat(64)}::text))
          WHERE id=${input.executionId}::uuid`);
      const engine = { getJob: vi.fn(), getResult: vi.fn(), cancelJob: vi.fn(), getExecutionStopProof: vi.fn() };
      const result = await reconcileProgressiveRemoteWorker(connection, engine as never, { jobIds: [input.executionId] });
      if (kind === "mismatched assignment") {
        expect(result.inspected).toBe(0);
        expect(result.errors).toHaveLength(1);
      } else {
        expect(result).toMatchObject({ inspected: 1, stopped: 1, errors: [] });
      }
      for (const operation of Object.values(engine)) expect(operation).not.toHaveBeenCalled();
    });
  },
);

it("refuses selection/count/manifest drift and the hub role before any mutation", async () => {
  await withFixture(async ({ connection, input }) => {
    const before = await snapshot(connection);
    const invalid: ProgressiveWorkerOutboxReplayInput[] = [
      { ...input, executionId: randomUUID() },
      {
        ...input,
        points: input.points.map((point) => ({
          ...point,
          sequence: point.sequence + 1,
        })),
      },
      {
        ...input,
        points: input.points.map((point) => ({
          ...point,
          resultAttemptId: randomUUID(),
        })),
      },
      {
        ...input,
        points: input.points.map((point, index) => ({
          ...point,
          pointContentSignature: String(index).repeat(64),
        })),
      },
      { ...input, expectedCount: undefined },
      { ...input, expectedCount: 1 },
      { ...input, manifestSignature: "f".repeat(64) },
      { ...input, points: [], expectedCount: 0 },
      {
        ...input,
        points: Array.from({ length: 65 }, () => input.points[0]),
        expectedCount: 65,
      },
      { ...input, points: [input.points[0], input.points[0]] },
    ];
    for (const candidate of invalid)
      await expect(
        replayProgressiveWorkerOutbox(connection, candidate, { apply: true }),
      ).rejects.toThrow();
    for (const candidate of invalid)
      await expect(
        replayProgressiveWorkerOutboxFromCli(connection, candidate, { apply: true }),
      ).rejects.toThrow();
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
    await expect(
      replayProgressiveWorkerOutbox(connection, input, { apply: true }),
    ).rejects.toThrow("remote-solver");
    await expect(
      replayProgressiveWorkerOutboxFromCli(connection, input, { apply: true }),
    ).rejects.toThrow("remote-solver");
    expect(await snapshot(connection)).toEqual(before);
  });
});

it("allows an expired claim without changing it and rejects a changed hub receipt", async () => {
  await withFixture(async ({ connection, input, receipt }) => {
    await connection.execute(sql`INSERT INTO progressive_worker_evidence_delivery_claims
      SELECT sim_job_id,sequence,result_attempt_id,point_content_signature,md5('expired-claim')::uuid,clock_timestamp()-interval '1 day'
      FROM progressive_worker_evidence_attempts`);
    const before = await snapshot(connection, [
      "progressive_worker_evidence_delivery_claims",
    ]);
    expect(
      (await replayProgressiveWorkerOutbox(connection, input)).selectedCount,
    ).toBe(2);
    expect(
      await snapshot(connection, [
        "progressive_worker_evidence_delivery_claims",
      ]),
    ).toEqual(before);
    const point = input.points[0];
    await connection.execute(sql`INSERT INTO progressive_worker_hub_receipts VALUES
      (${input.executionId}::uuid,${point.sequence},${point.resultAttemptId}::uuid,${point.pointContentSignature},
        ${JSON.stringify({ ...receipt(point), remoteResultAttemptId: randomUUID() })}::jsonb)`);
    const changed = await snapshot(connection);
    await expect(
      replayProgressiveWorkerOutbox(connection, input, { apply: true }),
    ).rejects.toThrow("hub receipt differs");
    expect(await snapshot(connection)).toEqual(changed);
  });
});

it("accepts the maximum 64 exact points in one finite operation", async () => {
  await withFixture(
    async ({ connection, input }) => {
      expect(input.points).toHaveLength(64);
      const before = await snapshot(
        connection,
        TABLES.filter(
          (table) => table !== "progressive_worker_delivery_failures",
        ),
      );
      expect(
        (
          await replayProgressiveWorkerOutbox(connection, input, {
            apply: true,
          })
        ).requeuedCount,
      ).toBe(64);
      expect(await snapshot(connection, Object.keys(before))).toEqual(before);
      const [counts] =
        await connection.execute(sql`SELECT count(*)::int AS total, min(attempt_count) AS min_attempts,
      max(attempt_count) AS max_attempts FROM progressive_worker_delivery_failures WHERE state='retry' AND retry_after IS NOT NULL`);
      expect(counts).toEqual({ total: 64, min_attempts: 5, max_attempts: 5 });
    },
    { pendingCount: 64 },
  );
});

type LateStopPoint = ProgressiveWorkerLateStopRecoveryInput["points"][number];
type LateStopInspection = {
  version: 1;
  executionId: string;
  promiseId: string;
  assignmentSignature: string;
  closedOwner: true;
  stop: {
    proof: NonNullable<ProgressiveRemoteReport["stopProof"]>;
    proofSignature: string;
    acknowledgedAt: string;
  };
  finalReport: ProgressiveWorkerLateStopRecoveryInput["finalReport"];
  reports: ProgressiveWorkerLateStopRecoveryInput["finalReport"][];
};
type LateStopFixture = {
  connection: DB;
  input: ProgressiveWorkerLateStopRecoveryInput;
  earlier: ProgressiveRemoteReport;
  final: ProgressiveRemoteReport;
  hub: LateStopInspection;
  receipt: (point: LateStopPoint) => Record<string, unknown>;
  fetcher: ReturnType<typeof vi.fn<typeof fetch>>;
};

// These real-DB cases authenticate complete reports and repeatedly snapshot
// retained evidence. Let each fixture finish before Vitest restores its env stubs.
const LATE_STOP_TEST_TIMEOUT_MS = 120_000;

const LATE_STOP_TABLES = [
  ...TABLES,
  "sync_sweep_promise_points",
  "sync_import_conflicts",
  "progressive_worker_archive_deliveries",
  "progressive_worker_archive_reclaims",
  "progressive_worker_delivery_points",
  "progressive_worker_delivery_order",
  "progressive_worker_delivery_diagnostics",
] as const;

async function lateStopSnapshot(connection: DB): Promise<Record<string, unknown>> {
  return {
    ...await snapshot(connection, LATE_STOP_TABLES),
    progressive_cfd_evidence: await connection.execute(sql`SELECT to_jsonb(e) AS row
      FROM progressive_cfd_evidence e WHERE result_attempt_id IN (SELECT id FROM result_attempts)
      ORDER BY to_jsonb(e)::text`),
  };
}

async function withLateStopRecoveryFixture(
  run: (fixture: LateStopFixture) => Promise<void>,
  { count = 2, sameReport = false }: { count?: number; sameReport?: boolean } = {},
) {
  await withFixture(async ({ connection, input: staged, receipt }) => {
    // Keep the existing real-DB fixture and its delivery-index triggers. Only
    // worker-local outboxes and unrelated conflict/claim registries are shadowed.
    for (const table of ["sync_sweep_promise_points", "sync_import_conflicts",
      "progressive_worker_archive_deliveries", "progressive_worker_archive_reclaims"])
      await connection.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)}
        (LIKE public.${sql.identifier(table)} INCLUDING DEFAULTS) ON COMMIT DROP`);
    const [row] = await connection.execute(sql`SELECT report FROM progressive_worker_reports WHERE sequence=3`);
    const earlier = structuredClone(row.report) as ProgressiveRemoteReport;
    const final = structuredClone(earlier);
    earlier.status.state = "running";
    earlier.result!.state = "running";
    earlier.stopProof = null;
    final.sequence = 7;
    final.status.state = "cancelled";
    final.result!.state = "cancelled";
    const originalPin = await storeDiagnosticReplayReport(connection, earlier);
    const finalPin = await storeDiagnosticReplayReport(connection, final);
    const points: LateStopPoint[] = [];
    const sources = new Map<string, { aoaDeg: number; engineCaseSlug: string }>();
    for (const point of staged.points) {
      const [attempt] = await connection.execute(sql`SELECT result_id,aoa_deg,engine_case_slug FROM result_attempts
        WHERE id=${point.resultAttemptId}::uuid`);
      sources.set(point.pointContentSignature, { aoaDeg: Number(attempt.aoa_deg), engineCaseSlug: String(attempt.engine_case_slug) });
      await connection.execute(sql`INSERT INTO progressive_worker_evidence_attempts VALUES
        (${staged.executionId}::uuid,${final.sequence},${point.resultAttemptId}::uuid,${point.pointContentSignature})`);
      await connection.execute(sql`UPDATE results SET current_result_attempt_id=${point.resultAttemptId}::uuid
        WHERE id=${attempt.result_id}::uuid`);
      points.push({ resultId: String(attempt.result_id), resultAttemptId: point.resultAttemptId,
        pointContentSignature: point.pointContentSignature, failedReport: sameReport ? finalPin : originalPin });
    }
    const input = parseProgressiveWorkerLateStopRecoveryInput({
      version: 1, executionId: staged.executionId, promiseId: final.promiseId,
      assignmentSignature: final.assignmentSignature, finalReport: finalPin, points,
    });
    for (const [index, point] of input.points.entries())
      await connection.execute(sql`UPDATE progressive_worker_delivery_failures SET
        sequence=${point.failedReport.sequence},attempt_count=2,last_error=${LATE_STOP_STORAGE_REFUSAL},
        updated_at='2026-12-16T00:00:00.123450Z'::timestamptz+${index}*interval '1 microsecond'
        WHERE point_content_signature=${point.pointContentSignature}`);
    await connection.execute(sql`UPDATE sync_sweep_promises SET status='cancelled'`);
    await connection.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${input.executionId}::uuid`);
    const hub: LateStopInspection = {
      version: 1, executionId: input.executionId, promiseId: input.promiseId,
      assignmentSignature: input.assignmentSignature, closedOwner: true,
      stop: { proof: final.stopProof!, proofSignature: analysisContentHash(final.stopProof),
        acknowledgedAt: "2026-12-16T00:00:00.123460Z" },
      finalReport: finalPin, reports: sameReport ? [finalPin] : [originalPin, finalPin],
    };
    // One immutable hub receipt per exact source, including repeated responses.
    const receipts = new Map(input.points.map(point => [point.pointContentSignature, {
      ...receipt({ sequence: final.sequence, resultAttemptId: point.resultAttemptId,
        pointContentSignature: point.pointContentSignature }), storageOnly: true,
    }]));
    const retainedReceipt = (point: LateStopPoint) => receipts.get(point.pointContentSignature)!;
    const [instance] = await connection.execute(sql`SELECT instance_id,instance_name FROM sync_api_settings WHERE id=1`);
    const fetcher = vi.fn<typeof fetch>(async (url, init) => {
      const target = new URL(String(url));
      expect(init?.redirect).toBe("error");
      expect(init?.signal).toBeInstanceOf(AbortSignal);
      expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe("fixture-credential");
      if (target.pathname.endsWith(`/progressive-executions/${input.executionId}`)) {
        expect(init?.method ?? "GET").toBe("GET");
        expect(target.href).toBe(`https://worker-replay.invalid/api/sync/v1/progressive-executions/${input.executionId}` +
          `?lateStopStorageSequences=${sameReport ? final.sequence : earlier.sequence}`);
        return Response.json({ lateStopStorage: hub });
      }
      expect(target.href).toBe("https://worker-replay.invalid/api/sync/v1/retained-progressive-evidence");
      expect(init?.method).toBe("POST");
      const body = JSON.parse(String(init?.body));
      expect(body.promiseId).toBe(input.promiseId);
      expect(body.results).toHaveLength(1);
      const sent = body.results[0];
      const point = input.points.find(point => point.pointContentSignature === sent.progressiveEvidence.pointContentSignature)!;
      expect(point).toBeDefined();
      expect(body).toEqual({ promiseId: input.promiseId, sourceInstanceId: instance.instance_id,
        sourceInstanceName: instance.instance_name, results: [sent] });
      expect(sent).toEqual({ ...sources.get(point.pointContentSignature)!, engineJobId: input.executionId, remoteResultId: point.resultId,
        remoteResultAttemptId: point.resultAttemptId,
        progressiveEvidence: { ...input.finalReport, pointContentSignature: point.pointContentSignature } });
      return Response.json({ conflictIds: [], progressiveEvidenceReceipts: [retainedReceipt(point)] });
    });
    await run({ connection, input, earlier, final, hub, receipt: retainedReceipt, fetcher });
  }, { pendingCount: count, periodicHistory: true, includeManifest: true, storeProjectedRegime: true });
}

// Every refusal case rolls back only its own intentional fixture mutation.
async function isolatedLateStopCase(connection: DB, run: (connection: DB) => Promise<void>) {
  const rollback = new Error("rollback isolated late-stop fixture case");
  try {
    await connection.transaction(async transaction => {
      await run(transaction as unknown as DB);
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw error;
  }
}

async function expectLateStopRefused(
  connection: DB,
  input: ProgressiveWorkerLateStopRecoveryInput,
  fetcher: typeof fetch,
  { apply = false, reason }: { apply?: boolean; reason?: string | RegExp } = {},
) {
  const before = await lateStopSnapshot(connection);
  await expect(Promise.resolve().then(() => recoverProgressiveWorkerLateStopStorage(connection, input, { apply, fetcher })))
    .rejects.toThrow(reason);
  expect(await lateStopSnapshot(connection)).toEqual(before);
}

it.each([false, true])("previews and directly retains exact signed late-stop URANS originals (same report=%s)", async sameReport => {
  await withLateStopRecoveryFixture(async ({ connection, input, earlier, final, fetcher, receipt }) => {
    expect(earlier.stopProof).toBeNull();
    expect(final.stopProof).toMatchObject({ execution_stopped: true, producer_stopped: true });
    expect(await connection.execute(progressiveDeliverySelectionSql(false))).toHaveLength(0);
    const before = await lateStopSnapshot(connection);
    const preview = await recoverProgressiveWorkerLateStopStorageFromCli(connection, input, { fetcher });
    expect(preview).toMatchObject({ mode: "dry-run", selectedCount: 2, storedCount: 0,
      points: input.points.map(point => ({ ...point, outcome: "would_store" })) });
    expect(preview.manifest).toMatchObject(input);
    expect(preview.manifest.dryRun).toEqual({ inspectedAt: expect.any(String), manifestSignature: expect.stringMatching(/^[a-f0-9]{64}$/) });
    expect(fetcher).toHaveBeenCalledOnce();
    expect(await lateStopSnapshot(connection)).toEqual(before);
    // A strict subset leaves the other refused source, canonical selection and
    // all report/evidence bytes intact. A new preview binds that exact subset.
    const selected = { ...input, points: input.points.slice(0, 1) };
    const subset = await recoverProgressiveWorkerLateStopStorage(connection, selected, { fetcher });
    const applied = await recoverProgressiveWorkerLateStopStorage(connection, subset.manifest, { apply: true, fetcher });
    expect(applied).toMatchObject({ mode: "apply", selectedCount: 1, storedCount: 1,
      points: [{ pointContentSignature: selected.points[0].pointContentSignature, outcome: "stored" }] });
    const after = await lateStopSnapshot(connection);
    for (const table of Object.keys(before).filter(table => ![
      "progressive_worker_delivery_failures", "progressive_worker_hub_receipts", "progressive_worker_delivery_points",
      "progressive_worker_delivery_order", "progressive_worker_delivery_diagnostics",
    ].includes(table))) expect(after[table as keyof typeof after]).toEqual(before[table as keyof typeof before]);
    expect(await connection.execute(sql`SELECT receipt FROM progressive_worker_hub_receipts
      WHERE point_content_signature=${selected.points[0].pointContentSignature}`))
      .toEqual([{ receipt: receipt(selected.points[0]) }]);
    expect(await connection.execute(sql`SELECT to_jsonb(f) AS row FROM progressive_worker_delivery_failures f`))
      .toEqual((before.progressive_worker_delivery_failures as { row: Record<string, unknown> }[])
        .filter(({ row }) => row.point_content_signature !== selected.points[0].pointContentSignature));
    expect(await connection.execute(sql`SELECT received FROM progressive_worker_delivery_points
      WHERE point_content_signature=${selected.points[0].pointContentSignature}`)).toEqual([{ received: true }]);
    expect(await connection.execute(progressiveDeliverySelectionSql(false))).toHaveLength(0);
    expect(fetcher.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(1);
    expect(fetcher.mock.calls.some(([url]) => new URL(String(url)).pathname.endsWith("/polars"))).toBe(false);
    const delivered = await lateStopSnapshot(connection);
    await expectLateStopRefused(connection, subset.manifest, fetcher, { apply: true });
    expect(await lateStopSnapshot(connection)).toEqual(delivered);
    expect(fetcher.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(1);
  }, { sameReport });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("keeps the late-stop limit at eight originals and allows only the fifth final storage attempt", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher }) => {
    expect(input.points).toHaveLength(8);
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures SET attempt_count=4`);
    const before = await lateStopSnapshot(connection);
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    const applied = await recoverProgressiveWorkerLateStopStorage(connection, preview.manifest, { apply: true, fetcher });
    expect(applied).toMatchObject({ selectedCount: 8, storedCount: 8 });
    expect(applied.points.every(point => point.outcome === "stored")).toBe(true);
    expect(fetcher.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(8);
    expect(await connection.execute(sql`SELECT FROM progressive_worker_delivery_failures`)).toHaveLength(0);
    expect(await snapshot(connection, ["results", "result_attempts", "sim_jobs", "sync_sweep_promises"]))
      .toEqual(Object.fromEntries(["results", "result_attempts", "sim_jobs", "sync_sweep_promises"].map(table => [table, before[table as keyof typeof before]])));
    expect(await connection.execute(sql`SELECT receipt->>'storageOnly' AS storage_only
      FROM progressive_worker_hub_receipts WHERE sequence=${input.finalReport.sequence}`))
      .toEqual(Array.from({ length: 8 }, () => ({ storage_only: "true" })));
    expect(fetcher.mock.calls.some(([url]) => new URL(String(url)).pathname.endsWith("/polars"))).toBe(false);
  }, { count: 8 });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("keeps unrelated conflicts, expired ownership and a different canonical attempt eligible and unchanged", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher }) => {
    const point = input.points[0];
    const currentAttemptId = randomUUID();
    await connection.execute(sql`INSERT INTO result_attempts
      (id,sim_job_id,engine_job_id,result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
        engine_case_slug,evidence_payload,cl,cd,cm,converged,unsteady,status,source,regime,valid_for_polar)
      SELECT ${currentAttemptId}::uuid,sim_job_id,engine_job_id,result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
        engine_case_slug,evidence_payload,cl,cd,cm,converged,unsteady,status,source,regime,valid_for_polar
      FROM result_attempts WHERE id=${point.resultAttemptId}::uuid`);
    await connection.execute(sql`UPDATE results SET current_result_attempt_id=${currentAttemptId}::uuid
      WHERE id=${point.resultId}::uuid`);
    await connection.execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,
      ingest_lease_expires_at=clock_timestamp()-interval '1 hour' WHERE id=${input.executionId}::uuid`);
    await connection.execute(sql`INSERT INTO sync_import_conflicts
      (id,data_type,natural_key,status,incoming_payload,local_snapshot)
      VALUES (${randomUUID()}::uuid,'polars','unrelated-late-stop-import','pending',
        ${JSON.stringify({ engineJobId: randomUUID(), promiseId: randomUUID() })}::jsonb,'{}'::jsonb)`);
    await connection.execute(sql`INSERT INTO progressive_worker_evidence_delivery_claims
      SELECT sim_job_id,sequence,result_attempt_id,point_content_signature,${randomUUID()}::uuid,
        clock_timestamp()-interval '1 hour' FROM progressive_worker_evidence_attempts
      WHERE result_attempt_id NOT IN (${sql.join(input.points.map(point => sql`${point.resultAttemptId}::uuid`), sql`,`)}) LIMIT 1`);
    for (const table of ["progressive_worker_archive_deliveries", "progressive_worker_archive_reclaims"])
      await connection.execute(sql`INSERT INTO ${sql.identifier(table)} (sim_job_id,point_content_signature,claim_token,claim_expires_at)
        VALUES (${input.executionId}::uuid,${point.pointContentSignature},${randomUUID()}::uuid,clock_timestamp()-interval '1 hour')`);
    const before = await lateStopSnapshot(connection);
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    expect(await lateStopSnapshot(connection)).toEqual(before);
    expect(await recoverProgressiveWorkerLateStopStorage(connection, preview.manifest, { apply: true, fetcher }))
      .toMatchObject({ storedCount: 2 });
    for (const table of ["sim_jobs", "sync_import_conflicts", "results", "result_attempts",
      "progressive_worker_evidence_delivery_claims", "progressive_worker_archive_deliveries", "progressive_worker_archive_reclaims"])
      expect((await snapshot(connection, [table]))[table]).toEqual(before[table]);
    expect(await connection.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${point.resultId}::uuid`))
      .toEqual([{ current_result_attempt_id: currentAttemptId }]);
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("refuses unpinned late-stop selections and requires a fresh exact dry run before apply", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher }) => {
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    fetcher.mockClear();
    const point = input.points[0];
    const invalid = [
      { ...input, version: 2 },
      { ...input, executionId: randomUUID() },
      { ...input, promiseId: randomUUID() },
      { ...input, assignmentSignature: "0".repeat(64) },
      { ...input, finalReport: { ...input.finalReport, reportContentSignature: "0".repeat(64) } },
      { ...input, points: [{ ...point, failedReport: { ...point.failedReport, reportContentSignature: "0".repeat(64) } }] },
      { ...input, points: [{ ...point, failedReport: { ...point.failedReport, sequence: input.finalReport.sequence + 1 } }] },
      { ...input, points: [{ ...point, resultId: randomUUID() }] },
      { ...input, points: [{ ...point, resultAttemptId: randomUUID() }] },
      { ...input, points: [{ ...point, pointContentSignature: "0".repeat(64) }] },
      { ...input, points: [] },
      { ...input, points: Array.from({ length: 9 }, (_, index) => ({ ...point,
        resultId: randomUUID(), resultAttemptId: randomUUID(), pointContentSignature: analysisContentHash(index) })) },
      { ...input, points: [point, point] },
      ...["resultId", "resultAttemptId", "pointContentSignature"].map(key => ({ ...input,
        points: [point, { ...input.points[1], [key]: point[key as keyof LateStopPoint] }] })),
      { ...input, expectedCount: 2 },
      { ...input, points: [{ ...point, resultId: undefined }] },
      { ...input, finalReport: { ...input.finalReport, extra: true } },
    ];
    for (const candidate of invalid)
      await expectLateStopRefused(connection, candidate as ProgressiveWorkerLateStopRecoveryInput, fetcher);
    expect(fetcher).not.toHaveBeenCalled();
    await expectLateStopRefused(connection, input, fetcher, { apply: true, reason: "fresh exact dry-run" });
    for (const inspectedAt of [new Date(Date.now() - 6 * 60_000).toISOString(), new Date(Date.now() + 60_000).toISOString()])
      await expectLateStopRefused(connection, { ...preview.manifest,
        dryRun: { ...preview.manifest.dryRun, inspectedAt } }, fetcher, { apply: true, reason: "stale" });
    expect(fetcher).not.toHaveBeenCalled();
    await expectLateStopRefused(connection, { ...preview.manifest,
      dryRun: { ...preview.manifest.dryRun, manifestSignature: "0".repeat(64) } }, fetcher,
    { apply: true, reason: "dry-run state changed" });
    await expectLateStopRefused(connection, { ...preview.manifest, points: input.points.slice(0, 1) }, fetcher,
      { apply: true, reason: "dry-run state changed" });
    expect(fetcher.mock.calls.every(([, init]) => init?.method !== "POST")).toBe(true);
    fetcher.mockClear();
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
    await expectLateStopRefused(connection, input, fetcher, { reason: "remote-solver" });
    expect(fetcher).not.toHaveBeenCalled();
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("compares the hub acknowledgement to every actual refused worker timestamp at microsecond precision", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher, hub }) => {
    const [first, second] = input.points;
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures SET
      updated_at=CASE WHEN point_content_signature=${first.pointContentSignature}
        THEN '2026-12-16T00:00:00.123455Z'::timestamptz ELSE '2026-12-16T00:00:00.123457Z'::timestamptz END`);
    // The local report acknowledgement is old. Only the authenticated hub's
    // acknowledgement is evidence that the formerly missing stop arrived.
    await connection.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at='2026-12-15T00:00:00Z'`);
    for (const acknowledgedAt of ["2026-12-16T00:00:00.123454Z", "2026-12-16T00:00:00.123456Z",
      "2026-12-16T00:00:00.123457Z"]) {
      hub.stop.acknowledgedAt = acknowledgedAt;
      await expectLateStopRefused(connection, input, fetcher, { reason: "strictly later than every selected last failure" });
    }
    hub.stop.acknowledgedAt = "2026-12-16T00:00:00.123458Z";
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    expect(preview.selectedCount).toBe(2);
    expect(fetcher.mock.calls.every(([, init]) => init?.method !== "POST")).toBe(true);
    // A later refusal for only the second point invalidates the whole apply.
    await connection.execute(sql`UPDATE progressive_worker_delivery_failures
      SET updated_at='2026-12-16T00:00:00.123459Z' WHERE point_content_signature=${second.pointContentSignature}`);
    await expectLateStopRefused(connection, preview.manifest, fetcher, { apply: true, reason: "strictly later" });
    expect(fetcher.mock.calls.every(([, init]) => init?.method !== "POST")).toBe(true);
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("refuses changed hub owner, exact report pins, physical proof and inspection availability", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher, hub }) => {
    await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    const original = structuredClone(hub);
    const changes: Array<(hub: LateStopInspection) => void> = [
      hub => { hub.executionId = randomUUID(); },
      hub => { hub.promiseId = randomUUID(); },
      hub => { hub.assignmentSignature = "0".repeat(64); },
      hub => { (hub as { closedOwner: boolean }).closedOwner = false; },
      hub => { hub.finalReport.reportContentSignature = "0".repeat(64); },
      hub => { hub.finalReport.sequence++; },
      hub => { hub.reports[0].reportContentSignature = "0".repeat(64); },
      hub => { hub.reports.pop(); },
      hub => { hub.reports.reverse(); },
      hub => { hub.reports.push({ ...hub.reports[0] }); },
      hub => { hub.stop.proofSignature = "0".repeat(64); },
      hub => { hub.stop.proof.job_id = randomUUID(); },
      hub => { hub.stop.proof.remaining = [12345]; },
      hub => { hub.stop.acknowledgedAt = "not-a-date"; },
    ];
    for (const change of changes) {
      Object.assign(hub, structuredClone(original));
      change(hub);
      await expectLateStopRefused(connection, input, fetcher);
    }
    Object.assign(hub, structuredClone(original));
    for (const status of [401, 403, 409, 503]) {
      const refused = vi.fn<typeof fetch>(async () => Response.json({ error: "inspection unavailable" }, { status }));
      await expectLateStopRefused(connection, input, refused, { reason: "inspection refused or is unavailable" });
      expect(refused).toHaveBeenCalledOnce();
    }
    const missing = vi.fn<typeof fetch>(async () => Response.json({ executionId: input.executionId }));
    await expectLateStopRefused(connection, input, missing, { reason: "stop acknowledgement is missing" });
    expect(fetcher.mock.calls.every(([, init]) => init?.method !== "POST")).toBe(true);
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("requires unchanged cancelled ownership with no active ingest, delivery, archive, reclaim or import work", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher, hub }) => {
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    const point = input.points[0];
    const mutations = [
      sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`,
      sql`UPDATE sync_api_settings SET remote_solver_enabled=false`,
      sql`UPDATE sync_api_settings SET remote_solver_auth_token='changed-fixture-credential'`,
      sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()`,
      sql`UPDATE sync_sweep_promises SET status='active'`,
      sql`UPDATE sim_jobs SET status='running' WHERE id=${input.executionId}::uuid`,
      sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,
        ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${input.executionId}::uuid`,
      sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,
        ingest_lease_expires_at=NULL WHERE id=${input.executionId}::uuid`,
      sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{engineRequest,speeds}','[31]'::jsonb)
        WHERE id=${input.executionId}::uuid`,
      sql`UPDATE progressive_worker_submission_intents SET "authorization"='{"kind":"denied"}'::jsonb`,
      sql`INSERT INTO sync_sweep_promise_points (promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
        SELECT id,airfoil_id,simulation_preset_revision_id,10,'active' FROM sync_sweep_promises
        WHERE id=${input.promiseId}::uuid`,
      sql`INSERT INTO progressive_worker_evidence_delivery_claims VALUES
        (${input.executionId}::uuid,${point.failedReport.sequence},${point.resultAttemptId}::uuid,${point.pointContentSignature},
          ${randomUUID()}::uuid,clock_timestamp()+interval '1 hour')`,
      sql`INSERT INTO progressive_worker_evidence_delivery_claims
        SELECT sim_job_id,sequence,result_attempt_id,point_content_signature,${randomUUID()}::uuid,
          clock_timestamp()+interval '1 hour' FROM progressive_worker_evidence_attempts
        WHERE result_attempt_id NOT IN (${sql.join(input.points.map(point => sql`${point.resultAttemptId}::uuid`), sql`,`)}) LIMIT 1`,
      // Even an expired selected claim remains someone else's exact retained
      // path; recovery is never permission to replace or delete it.
      sql`INSERT INTO progressive_worker_evidence_delivery_claims VALUES
        (${input.executionId}::uuid,${point.failedReport.sequence},${point.resultAttemptId}::uuid,${point.pointContentSignature},
          ${randomUUID()}::uuid,clock_timestamp()-interval '1 hour')`,
      ...["progressive_worker_archive_deliveries", "progressive_worker_archive_reclaims"].map(table =>
        sql`INSERT INTO ${sql.identifier(table)} (sim_job_id,point_content_signature,claim_token,claim_expires_at)
          VALUES (${input.executionId}::uuid,${point.pointContentSignature},${randomUUID()}::uuid,clock_timestamp()+interval '1 hour')`),
      sql`INSERT INTO progressive_worker_report_conflicts VALUES (${input.executionId}::uuid,${input.finalReport.sequence})`,
      sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sequence=${input.finalReport.sequence}`,
      ...["engineJobId", "promiseId"].map(key => sql`INSERT INTO sync_import_conflicts
        (id,data_type,natural_key,status,incoming_payload,local_snapshot)
        VALUES (${randomUUID()}::uuid,'polars',${`late-stop-${key}`},'pending',
          ${JSON.stringify({ [key]: key === "engineJobId" ? input.executionId : input.promiseId })}::jsonb,'{}'::jsonb)`),
      sql`INSERT INTO sync_import_conflicts (id,data_type,natural_key,status,incoming_payload,local_snapshot,artifact_manifest)
        VALUES (${randomUUID()}::uuid,'polars','late-stop-artifact','pending','{}'::jsonb,'{}'::jsonb,
          ${JSON.stringify({ promiseId: input.promiseId })}::jsonb)`,
    ];
    for (const mutation of mutations) {
      await isolatedLateStopCase(connection, async connection => {
        await connection.execute(mutation);
        const posts: string[] = [];
        const inspect: typeof fetch = async (url, init) => {
          if (init?.method === "POST") posts.push(String(url));
          // A changed credential must still fail the preview's signature even
          // when the newly authenticated hub inspection would otherwise pass.
          return new URL(String(url)).pathname.endsWith(`/progressive-executions/${input.executionId}`)
            ? Response.json({ lateStopStorage: hub })
            : Response.json({ conflictIds: [] });
        };
        await expectLateStopRefused(connection, preview.manifest, inspect, { apply: true });
        expect(posts).toHaveLength(0);
      });
    }
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("refuses mismatched original/final aliases, changed evidence and exhausted or different refusal histories", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher }) => {
    await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    fetcher.mockClear();
    const [point, other] = input.points;
    const mutations = [
      sql`DELETE FROM progressive_worker_evidence_attempts WHERE sequence=${input.finalReport.sequence}
        AND result_attempt_id=${point.resultAttemptId}::uuid`,
      sql`DELETE FROM progressive_worker_evidence_attempts WHERE sequence=${point.failedReport.sequence}
        AND result_attempt_id=${point.resultAttemptId}::uuid`,
      sql`UPDATE progressive_worker_evidence_attempts SET point_content_signature=${other.pointContentSignature}
        WHERE sequence=${input.finalReport.sequence} AND result_attempt_id=${point.resultAttemptId}::uuid`,
      sql`UPDATE progressive_worker_evidence_receipts SET content_signature=${"0".repeat(64)}
        WHERE sequence=${point.failedReport.sequence}`,
      sql`UPDATE progressive_worker_reports SET content_signature=${"0".repeat(64)} WHERE sequence=${input.finalReport.sequence}`,
      sql`UPDATE result_attempts SET valid_for_polar=false WHERE id=${point.resultAttemptId}::uuid`,
      sql`UPDATE result_attempts SET converged=false WHERE id=${point.resultAttemptId}::uuid`,
      sql`UPDATE result_attempts SET status='failed' WHERE id=${point.resultAttemptId}::uuid`,
      sql`UPDATE result_attempts SET regime='rans' WHERE id=${point.resultAttemptId}::uuid`,
      sql`UPDATE result_attempts SET source='queued' WHERE id=${point.resultAttemptId}::uuid`,
      sql`UPDATE result_attempts SET unsteady=false WHERE id=${point.resultAttemptId}::uuid`,
      sql`UPDATE result_attempts SET cl=cl+0.01 WHERE id=${point.resultAttemptId}::uuid`,
      sql`UPDATE result_attempts SET engine_job_id=${randomUUID()} WHERE id=${point.resultAttemptId}::uuid`,
      sql`UPDATE result_attempts SET result_id=${other.resultId}::uuid WHERE id=${point.resultAttemptId}::uuid`,
      sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{solver_active_seconds}','0'::jsonb)
        WHERE id=${point.resultAttemptId}::uuid`,
      sql`UPDATE results SET aoa_deg=aoa_deg+1
        WHERE id=${point.resultId}::uuid`,
      sql`UPDATE results SET reynolds=reynolds+1 WHERE id=${point.resultId}::uuid`,
      sql`UPDATE results SET speed=speed+1 WHERE id=${point.resultId}::uuid`,
      sql`UPDATE progressive_worker_delivery_failures SET sequence=${input.finalReport.sequence}
        WHERE point_content_signature=${point.pointContentSignature}`,
      sql`UPDATE progressive_worker_delivery_failures SET result_attempt_id=${other.resultAttemptId}::uuid
        WHERE point_content_signature=${point.pointContentSignature}`,
      ...[0, 5, 6].map(count => sql`UPDATE progressive_worker_delivery_failures SET attempt_count=${count}
        WHERE point_content_signature=${point.pointContentSignature}`),
      sql`UPDATE progressive_worker_delivery_failures SET last_error='Progressive evidence delivery failed (409): progressive_scope_closed unrelated'
        WHERE point_content_signature=${point.pointContentSignature}`,
      sql`UPDATE progressive_worker_delivery_failures SET last_http_status=503
        WHERE point_content_signature=${point.pointContentSignature}`,
      sql`UPDATE progressive_worker_delivery_failures SET state='retry'
        WHERE point_content_signature=${point.pointContentSignature}`,
      sql`UPDATE progressive_worker_delivery_failures SET remote_conflict_ids=${JSON.stringify([randomUUID()])}::jsonb
        WHERE point_content_signature=${point.pointContentSignature}`,
    ];
    for (const mutation of mutations)
      await isolatedLateStopCase(connection, async connection => {
        await connection.execute(mutation);
        await expectLateStopRefused(connection, input, fetcher);
      });
    expect(fetcher).not.toHaveBeenCalled();
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("authenticates both signed report bodies instead of trusting their staging signatures", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, earlier, final, fetcher }) => {
    await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    fetcher.mockClear();
    const changes: Array<(report: ProgressiveRemoteReport) => void> = [
      report => { report.result!.polars[0]!.points.find(point => point.aoa_deg === 10)!.cl! += 0.1; },
      report => { report.result!.polars[0]!.points.find(point => point.aoa_deg === 10)!.force_history!.cl[0] += 0.1; },
      report => { report.result!.engine!.build_id = "different-signed-engine"; },
      report => { report.result!.polars[0]!.speed = 31; },
      report => { report.result!.polars[0]!.points = report.result!.polars[0]!.points.filter(point => point.aoa_deg !== 10); },
    ];
    for (const source of [earlier, final])
      for (const change of changes)
        await isolatedLateStopCase(connection, async connection => {
          const report = structuredClone(source);
          change(report);
          const pin = await storeDiagnosticReplayReport(connection, report);
          const candidate = { ...input,
            finalReport: source === final ? pin : input.finalReport,
            points: input.points.map(point => ({ ...point, failedReport: source === earlier ? pin : point.failedReport })),
          };
          await expectLateStopRefused(connection, candidate, fetcher);
        });
    await isolatedLateStopCase(connection, async connection => {
      const report = structuredClone(final);
      report.stopProof = null;
      report.status.state = "running";
      report.result!.state = "running";
      const pin = await storeDiagnosticReplayReport(connection, report);
      await expectLateStopRefused(connection, { ...input, finalReport: pin }, fetcher);
    });
    await isolatedLateStopCase(connection, async connection => {
      const newer = structuredClone(final);
      newer.sequence++;
      await storeDiagnosticReplayReport(connection, newer);
      await expectLateStopRefused(connection, input, fetcher, { reason: "no longer the latest" });
    });
    expect(fetcher).not.toHaveBeenCalled();
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("rechecks the authenticated hub immediately before storage and leaves a changed inspection unspent", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, hub, fetcher }) => {
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    const before = await lateStopSnapshot(connection);
    let inspections = 0;
    const changed = vi.fn<typeof fetch>(async (url, init) => {
      expect(init?.method ?? "GET").toBe("GET");
      inspections++;
      const inspection = structuredClone(hub);
      if (inspections === 2) inspection.stop.acknowledgedAt = "2026-12-16T00:00:00.123461Z";
      return Response.json({ lateStopStorage: inspection });
    });
    const result = await recoverProgressiveWorkerLateStopStorage(connection, preview.manifest, { apply: true, fetcher: changed });
    expect(result).toMatchObject({ storedCount: 0, points: [
      { pointContentSignature: input.points[0].pointContentSignature, outcome: "blocked", reason: expect.stringContaining("changed before direct storage") },
      { pointContentSignature: input.points[1].pointContentSignature, outcome: "not_sent" },
    ] });
    expect(inspections).toBe(2);
    expect(await lateStopSnapshot(connection)).toEqual(before);
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("restores a definite pre-send refusal after a sibling claim and permits the exact retry", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher, receipt }) => {
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    const point = input.points[0];
    const [originalFailure] = await connection.execute(sql`SELECT sequence,result_attempt_id,state,attempt_count,retry_after,
      last_http_status,last_error,remote_conflict_ids,
      to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at
      FROM progressive_worker_delivery_failures WHERE point_content_signature=${point.pointContentSignature}`);
    // Fire after the reservation UPDATE. The sibling claim is therefore
    // committed before the second revalidation, while every active-claim guard
    // remains in force.
    await connection.execute(sql.raw(`CREATE FUNCTION pg_temp.inject_late_stop_sibling_archive_claim() RETURNS trigger
      LANGUAGE plpgsql AS $body$
      BEGIN
        IF OLD.last_error = 'Stopped progressive storage delivery failed (409): Stopped storage requires closed ownership and its exact stop acknowledgement'
          AND NEW.last_error = 'Operator late-stop retained storage blocked' THEN
          INSERT INTO progressive_worker_archive_deliveries(sim_job_id,point_content_signature,claim_token,claim_expires_at)
          SELECT NEW.sim_job_id,source.point_content_signature,'11111111-1111-1111-1111-111111111111'::uuid,
            clock_timestamp()+interval '1 hour'
          FROM progressive_worker_evidence_attempts source
          WHERE source.sim_job_id=NEW.sim_job_id AND source.point_content_signature<>NEW.point_content_signature
          LIMIT 1;
        END IF;
        RETURN NEW;
      END $body$`));
    await connection.execute(sql`CREATE TRIGGER inject_late_stop_sibling_archive_claim
      AFTER UPDATE OF last_error ON progressive_worker_delivery_failures
      FOR EACH ROW EXECUTE FUNCTION pg_temp.inject_late_stop_sibling_archive_claim()`);
    fetcher.mockClear();
    const blocked = await recoverProgressiveWorkerLateStopStorage(connection, preview.manifest, { apply: true, fetcher });
    expect(blocked).toMatchObject({ storedCount: 0, points: [
      { pointContentSignature: point.pointContentSignature, outcome: "blocked", reason: expect.stringContaining("active delivery") },
      { pointContentSignature: input.points[1].pointContentSignature, outcome: "not_sent" },
    ] });
    expect(fetcher.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(0);
    expect(await connection.execute(sql`SELECT sequence,result_attempt_id,state,attempt_count,retry_after,
      last_http_status,last_error,remote_conflict_ids,
      to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at
      FROM progressive_worker_delivery_failures WHERE point_content_signature=${point.pointContentSignature}`))
      .toEqual([originalFailure]);
    expect(await connection.execute(sql`SELECT claim_token FROM progressive_worker_archive_deliveries
      WHERE sim_job_id=${input.executionId}::uuid AND point_content_signature<>${point.pointContentSignature}`))
      .toEqual([{ claim_token: "11111111-1111-1111-1111-111111111111" }]);

    await connection.execute(sql`DROP TRIGGER inject_late_stop_sibling_archive_claim ON progressive_worker_delivery_failures`);
    await connection.execute(sql`DROP FUNCTION pg_temp.inject_late_stop_sibling_archive_claim()`);
    await connection.execute(sql`DELETE FROM progressive_worker_archive_deliveries
      WHERE sim_job_id=${input.executionId}::uuid`);
    const retried = await recoverProgressiveWorkerLateStopStorage(connection, preview.manifest, { apply: true, fetcher });
    expect(retried).toMatchObject({ storedCount: 2, points: input.points.map(point => ({
      pointContentSignature: point.pointContentSignature, outcome: "stored",
    })) });
    expect(fetcher.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(2);
    expect(await connection.execute(sql`SELECT receipt FROM progressive_worker_hub_receipts
      WHERE sim_job_id=${input.executionId}::uuid
        AND point_content_signature IN (${sql.join(input.points.map(point => sql`${point.pointContentSignature}`), sql`,`)})
      ORDER BY point_content_signature`))
      .toEqual(input.points.map(point => ({ receipt: receipt(point) })).sort((a,b) =>
        String(a.receipt.pointContentSignature).localeCompare(String(b.receipt.pointContentSignature))));
    expect(await connection.execute(sql`SELECT FROM progressive_worker_delivery_failures`)).toHaveLength(0);
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("accepts storage-only acknowledgements only from the retained path and refuses changed receipt identities or import conflicts", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher, receipt }) => {
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    const point = input.points[0];
    const exact = receipt(point);
    const conflictId = randomUUID();
    const changes: Array<{ name: string; receipt?: Record<string, unknown>; body?: unknown; status?: number }> = [
      { name: "ordinary publication receipt", receipt: { ...exact, storageOnly: false } },
      { name: "missing storage-only classification", receipt: { ...exact, storageOnly: undefined } },
      { name: "wrong version", receipt: { ...exact, version: 2 } },
      { name: "diagnostic receipt", receipt: { ...exact, kind: "retained-progressive-diagnostic" } },
      { name: "old worker alias", receipt: { ...exact, sequence: point.failedReport.sequence } },
      { name: "another execution", receipt: { ...exact, executionId: randomUUID() } },
      { name: "another point", receipt: { ...exact, pointContentSignature: input.points[1].pointContentSignature } },
      { name: "another original result", receipt: { ...exact, remoteResultId: input.points[1].resultId } },
      { name: "another original attempt", receipt: { ...exact, remoteResultAttemptId: input.points[1].resultAttemptId } },
      { name: "invalid retained result", receipt: { ...exact, resultId: "not-a-uuid" } },
      { name: "invalid retained attempt", receipt: { ...exact, resultAttemptId: "not-a-uuid" } },
      { name: "invalid receipt date", receipt: { ...exact, receivedAt: "not-a-date" } },
      { name: "missing explicit conflict result", body: { progressiveEvidenceReceipts: [exact] } },
      { name: "multiple receipts", body: { conflictIds: [], progressiveEvidenceReceipts: [exact, exact] } },
      { name: "unrelated response shape", body: { conflictIds: [], receipt: exact } },
      { name: "import conflict", body: { conflictIds: [conflictId], progressiveEvidenceReceipts: [exact] }, status: 409 },
      { name: "success status with import conflict", body: { conflictIds: [conflictId], progressiveEvidenceReceipts: [exact] } },
      { name: "refused with plausible receipt", receipt: exact, status: 409 },
      { name: "unavailable with plausible receipt", receipt: exact, status: 503 },
    ];
    for (const change of changes)
      await isolatedLateStopCase(connection, async connection => {
        const before = await lateStopSnapshot(connection);
        const exchange = vi.fn<typeof fetch>(async (url, init) => {
          const response = await fetcher(url, init);
          return init?.method !== "POST" ? response : Response.json(change.body ?? {
            conflictIds: [], progressiveEvidenceReceipts: [change.receipt],
          }, { status: change.status ?? 200 });
        });
        const result = await recoverProgressiveWorkerLateStopStorage(connection, preview.manifest, { apply: true, fetcher: exchange });
        expect(result, change.name).toMatchObject({ storedCount: 0, points: [
          { pointContentSignature: point.pointContentSignature, outcome: "blocked" },
          { pointContentSignature: input.points[1].pointContentSignature, outcome: "not_sent" },
        ] });
        const after = await lateStopSnapshot(connection);
        expect({ ...after, progressive_worker_delivery_failures: before.progressive_worker_delivery_failures }, change.name).toEqual(before);
        const [failure] = await connection.execute(sql`SELECT sequence,result_attempt_id,state,attempt_count,retry_after,
          last_http_status,last_error,remote_conflict_ids FROM progressive_worker_delivery_failures
          WHERE point_content_signature=${point.pointContentSignature}`);
        expect(failure, change.name).toEqual({ sequence: String(point.failedReport.sequence), result_attempt_id: point.resultAttemptId,
          state: "conflict", attempt_count: 3, retry_after: null, last_http_status: change.status ?? 200,
          last_error: "Operator late-stop retained storage blocked",
          remote_conflict_ids: change.name.includes("import conflict") ? [conflictId] : [] });
        expect(exchange.mock.calls.filter(([, init]) => init?.method === "POST"), change.name).toHaveLength(1);
        expect(exchange.mock.calls.every(([url]) => !new URL(String(url)).pathname.endsWith("/polars")), change.name).toBe(true);
        // A bad acknowledgement must never make this original automatically
        // selectable, nor may another operator attempt silently reset its cap.
        expect(await connection.execute(progressiveDeliverySelectionSql(false)), change.name).toHaveLength(0);
        const sent = exchange.mock.calls.length;
        await expectLateStopRefused(connection, input, exchange);
        expect(exchange.mock.calls, change.name).toHaveLength(sent);
      });
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("keeps a lost retained response terminal without inventing a receipt or repeating the exact hub write", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher, receipt }) => {
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    const before = await lateStopSnapshot(connection);
    const point = input.points[0];
    const remotelyRetained = new Map<string, Record<string, unknown>>();
    const lost = vi.fn<typeof fetch>(async (url, init) => {
      if (init?.method === "POST") {
        // The refusal is spent before the hub can retain anything. Rolling
        // back the later receipt transaction must not restore its eligibility.
        expect(await connection.execute(sql`SELECT sequence,result_attempt_id,state,attempt_count,retry_after,
          last_http_status,last_error,remote_conflict_ids FROM progressive_worker_delivery_failures
          WHERE point_content_signature=${point.pointContentSignature}`))
          .toEqual([{ sequence: String(point.failedReport.sequence), result_attempt_id: point.resultAttemptId,
            state: "conflict", attempt_count: 3, retry_after: null, last_http_status: null,
            last_error: "Operator late-stop retained storage blocked", remote_conflict_ids: [] }]);
      }
      const response = await fetcher(url, init);
      if (init?.method !== "POST") return response;
      const body = JSON.parse(String(init.body));
      expect(body.results[0].remoteResultId).toBe(point.resultId);
      expect(body.results[0].remoteResultAttemptId).toBe(point.resultAttemptId);
      const acknowledged = await response.json() as { progressiveEvidenceReceipts: Record<string, unknown>[] };
      remotelyRetained.set(point.pointContentSignature, acknowledged.progressiveEvidenceReceipts[0]);
      throw new Error("fixture lost response after remote immutable storage");
    });
    const result = await recoverProgressiveWorkerLateStopStorage(connection, preview.manifest, { apply: true, fetcher: lost });
    expect(result).toMatchObject({ storedCount: 0, points: [
      { pointContentSignature: point.pointContentSignature, outcome: "blocked",
        reason: "Late-stop exchange did not produce an authenticated exact storage-only receipt" },
      { pointContentSignature: input.points[1].pointContentSignature, outcome: "not_sent" },
    ] });
    expect(remotelyRetained.size).toBe(1);
    expect(remotelyRetained.get(point.pointContentSignature)).toEqual(receipt(point));
    const after = await lateStopSnapshot(connection);
    expect({ ...after, progressive_worker_delivery_failures: before.progressive_worker_delivery_failures }).toEqual(before);
    expect(await connection.execute(sql`SELECT state,attempt_count,retry_after,last_http_status,last_error FROM progressive_worker_delivery_failures
      WHERE point_content_signature=${point.pointContentSignature}`))
      .toEqual([{ state: "conflict", attempt_count: 3, retry_after: null, last_http_status: null,
        last_error: "Operator late-stop retained storage blocked" }]);
    expect(await connection.execute(sql`SELECT FROM progressive_worker_hub_receipts
      WHERE point_content_signature=${point.pointContentSignature}`)).toHaveLength(0);
    expect(await connection.execute(progressiveDeliverySelectionSql(false))).toHaveLength(0);
    const calls = lost.mock.calls.length;
    for (const apply of [false, true])
      await expectLateStopRefused(connection, preview.manifest, lost, { apply });
    expect(lost.mock.calls).toHaveLength(calls);
    expect(lost.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(1);
    expect(progressiveWorkerLateStopRecoveryCliError(new Error("fixture private cause")))
      .toBe("Late-stop storage recovery stopped without a completion receipt. Inspect authenticated receipt history before any further operator action.");
    expect(progressiveWorkerLateStopRecoveryCliError(new ProgressiveWorkerLateStopRecoveryRefused("exact refused selection")))
      .toBe("exact refused selection");
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("stores only the exact completed prefix and leaves the remaining late-stop originals untouched after a refusal", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher, receipt }) => {
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    const before = await lateStopSnapshot(connection);
    let posts = 0;
    const exchange = vi.fn<typeof fetch>(async (url, init) => {
      const response = await fetcher(url, init);
      if (init?.method !== "POST") return response;
      posts++;
      return posts === 1 ? response : Response.json({ conflictIds: [], error: "stop recheck refused" }, { status: 409 });
    });
    const result = await recoverProgressiveWorkerLateStopStorage(connection, preview.manifest, { apply: true, fetcher: exchange });
    expect(result).toMatchObject({ selectedCount: 3, storedCount: 1, points: [
      { pointContentSignature: input.points[0].pointContentSignature, outcome: "stored" },
      { pointContentSignature: input.points[1].pointContentSignature, outcome: "blocked" },
      { pointContentSignature: input.points[2].pointContentSignature, outcome: "not_sent" },
    ] });
    expect(posts).toBe(2);
    expect(await connection.execute(sql`SELECT receipt FROM progressive_worker_hub_receipts
      WHERE sequence=${input.finalReport.sequence}`)).toEqual([{ receipt: receipt(input.points[0]) }]);
    expect(await connection.execute(sql`SELECT to_jsonb(f) AS row FROM progressive_worker_delivery_failures f
      WHERE point_content_signature=${input.points[2].pointContentSignature}`))
      .toEqual((before.progressive_worker_delivery_failures as { row: Record<string, unknown> }[])
        .filter(({ row }) => row.point_content_signature === input.points[2].pointContentSignature));
    expect(await snapshot(connection, ["results", "result_attempts", "sim_jobs", "sync_sweep_promises"]))
      .toEqual(Object.fromEntries(["results", "result_attempts", "sim_jobs", "sync_sweep_promises"].map(table => [table, before[table]])));
    expect(await connection.execute(progressiveDeliverySelectionSql(false))).toHaveLength(0);
    expect(exchange.mock.calls.some(([url]) => new URL(String(url)).pathname.endsWith("/polars"))).toBe(false);
  }, { count: 3 });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("honors cancellation before inspection and during an uncertain retained exchange without granting automatic retry", async () => {
  await withLateStopRecoveryFixture(async ({ connection, input, fetcher }) => {
    const controller = new AbortController();
    controller.abort();
    const before = await lateStopSnapshot(connection);
    await expect(recoverProgressiveWorkerLateStopStorage(connection, input, { signal: controller.signal, fetcher })).rejects.toThrow();
    expect(fetcher).not.toHaveBeenCalled();
    expect(await lateStopSnapshot(connection)).toEqual(before);
    const preview = await recoverProgressiveWorkerLateStopStorage(connection, input, { fetcher });
    const interrupted = new AbortController();
    const exchange = vi.fn<typeof fetch>(async (url, init) => {
      const response = await fetcher(url, init);
      if (init?.method === "POST") interrupted.abort();
      return response;
    });
    const result = await recoverProgressiveWorkerLateStopStorage(connection, preview.manifest,
      { apply: true, fetcher: exchange, signal: interrupted.signal });
    expect(result).toMatchObject({ storedCount: 0, points: [
      { outcome: "blocked", reason: expect.stringMatching(/cancelled|deadline/) }, { outcome: "not_sent" },
    ] });
    expect(exchange.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(1);
    expect(await connection.execute(sql`SELECT attempt_count,state,retry_after FROM progressive_worker_delivery_failures
      WHERE point_content_signature=${input.points[0].pointContentSignature}`))
      .toEqual([{ attempt_count: 3, state: "conflict", retry_after: null }]);
    expect(await connection.execute(sql`SELECT FROM progressive_worker_hub_receipts
      WHERE sequence=${input.finalReport.sequence}`)).toHaveLength(0);
    expect(await snapshot(connection, ["results", "result_attempts"]))
      .toEqual({ results: before.results, result_attempts: before.result_attempts });
    expect(await connection.execute(progressiveDeliverySelectionSql(false))).toHaveLength(0);
  });
}, LATE_STOP_TEST_TIMEOUT_MS);

it("runs CLI help and refuses ambiguous flags before connecting to a database", async () => {
  const cli = fileURLToPath(
    new URL("../src/progressive-worker-outbox-replay-cli.ts", import.meta.url),
  );
  const execute = promisify(execFile);
  const help = await execute(process.execPath, [
    "--import",
    "tsx",
    cli,
    "--help",
  ]);
  expect(help.stdout).toContain("Default: dry-run");
  expect(help.stdout).toContain("1..64");
  expect(help.stdout).toContain("it does not send evidence to the hub");
  expect(help.stdout).toContain("Archived report reads may use the registered hub");
  await expect(
    execute(process.execPath, ["--import", "tsx", cli, "--apply", "--dry-run"]),
  ).rejects.toMatchObject({
    code: 1,
    stderr: expect.stringContaining("Usage:"),
  });
  const missingReader = Object.assign(new Error(
    "Archived progressive full report reader is not installed",
    { cause: new Error("private operator data") },
  ), { archive: "private operator data" });
  expect(progressiveWorkerOutboxReplayCliError(missingReader)).toBe(
    "worker_archive_reader_unavailable: Worker archive reader is not installed; check the worker replay CLI bootstrap. No selection was applied.",
  );
  expect(progressiveWorkerOutboxReplayCliError(
    new ProgressiveWorkerOutboxReplayRefused("Replay has no exact current worker owner"),
  )).toBe("Replay has no exact current worker owner");
  for (const error of [
    new Error("Archived progressive full report reader is not installed: private operator data"),
    new Error("private operator data"),
    { message: "Archived progressive full report reader is not installed", detail: "private operator data" },
  ]) {
    const message = progressiveWorkerOutboxReplayCliError(error);
    expect(message).toBe("Worker outbox replay failed; no partial selection is applied. Check the manifest and local database.");
    expect(message).not.toContain("private operator data");
    expect(message).not.toContain("worker_archive_reader_unavailable");
  }
}, 30000);

it.each(["steady", "periodic", "contended", ...ownerLeaseJourneys, "tiny received", "tiny undelivered", "canonical result", "canonical frames"])(
  "reads and migrates the %s attempt through its actual worker report and rejects stale custody",
  async (kind) => {
    const ownerLease = ownerLeaseJourneys.find(journey => journey === kind);
    const periodic = kind === "periodic" || kind === "canonical frames" || ownerLease !== undefined;
    const tiny = kind.startsWith("tiny");
    const root = await mkdtemp(join(tmpdir(), "hz-attempt-report-"));
    vi.stubEnv("AIRFOILFOAM_REPORT_VOLUME_DIR", root);
    const network = vi.spyOn(globalThis, "fetch");
    try {
      await withFixture(
        async ({ connection: db, input, receipt }) => {
          const p = input.points[0]!;
          const id = p.resultAttemptId;
          const [body] =
            await db.execute(sql`SELECT report::text AS text,content_signature AS signature
        FROM progressive_worker_reports WHERE sim_job_id=${input.executionId}::uuid AND sequence=${p.sequence}`);
          const full = String(body.text);
          await db.execute(sql`CREATE TEMP TABLE progressive_report_archive_bundles
        (LIKE public.progressive_report_archive_bundles INCLUDING DEFAULTS) ON COMMIT DROP`);
          await db.execute(sql`CREATE TEMP TABLE progressive_report_archive_members
        (LIKE public.progressive_report_archive_members INCLUDING DEFAULTS) ON COMMIT DROP`);
          await db.execute(
            sql`ALTER TABLE progressive_worker_reports
              ADD COLUMN IF NOT EXISTS archived_at timestamptz,
              ADD COLUMN IF NOT EXISTS archive_bundle_id uuid`,
          );
          await db.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_state='cancelled',"ingestedAt"=clock_timestamp()
        WHERE id=${input.executionId}::uuid`);
          await db.execute(
            sql`UPDATE sync_sweep_promises SET status='cancelled'`,
          );
          const ack = { ...receipt(p), storageOnly: true };
          if (kind !== "tiny undelivered") await db.execute(sql`INSERT INTO progressive_worker_hub_receipts VALUES(${input.executionId}::uuid,${p.sequence},
        ${id}::uuid,${p.pointContentSignature},${JSON.stringify(ack)}::jsonb)`);
          const source = await readStoredAttemptEvidenceText(db, id);
          if (ownerLease) {
            // The owner race archives the large attempt through the real
            // original-copy helper. Keep its signed report inline: private
            // archive rows cannot establish the public reader's member custody.
            // Only the selected attempt needs 60 cycles to exceed the transfer
            // limit. Keep six certified cycles on each delivered anchor so the
            // owner races need not repeatedly parse eight oversized histories.
            const report = JSON.parse(full) as ProgressiveRemoteReport;
            expect(report.result!.polars[0]!.points.map((point) => [
              point.aoa_deg,
              point.force_history!.t.length,
              point.frame_track!.frames.length,
            ])).toEqual([
              ...[0, 1, 2, 3, 4, 5, 6].map(alpha => [alpha, 6 * 80, 6 * 24]),
              [10, 60 * 80, 60 * 24],
            ]);
            expect(Buffer.byteLength(source)).toBeGreaterThan(262144);
            const selected = JSON.parse(source);
            expect(selected.force_history.t).toHaveLength(60 * 80);
            expect(selected.frame_track.frames).toHaveLength(60 * 24);
            await verifyHzAttemptTransition(db,id,input,source,root,full,true,undefined,false,undefined,undefined,ownerLease);
            expect(network).not.toHaveBeenCalled();
            return;
          }
          const proof = reportTextIdentity(full);
          const head = {
            sourceKind: "worker",
            kind: "report",
            executionId: input.executionId,
            sequence: p.sequence,
            contentSignature: body.signature,
            reportSha256: proof.sha256,
            reportByteSize: proof.byteSize,
          };
          const bytes = gzipSync(
            JSON.stringify(head).slice(0, -1) + ',"report":' + full + "}\n",
          );
          const sha = createHash("sha256").update(bytes).digest("hex"),
            bundle = randomUUID();
          await db.execute(sql`INSERT INTO progressive_report_archive_bundles(id,source_kind,sim_job_id,bucket,object_key,
        generation,stored_sha256,stored_byte_size,crc32c,member_count,first_sequence,last_sequence,verified_at)
        VALUES (${bundle}::uuid,'worker',${input.executionId}::uuid,'report-test',${"progressive-reports/v1/worker/" + input.executionId + "/" + sha + ".jsonl.gz"},
        '17',${sha},${bytes.length},${crc32c(bytes)},1,${p.sequence},${p.sequence},clock_timestamp())`);
          await db.execute(sql`INSERT INTO progressive_report_archive_members(bundle_id,source_kind,sim_job_id,sequence,
        member_kind,content_signature,report_sha256,report_byte_size) VALUES(${bundle}::uuid,'worker',${input.executionId}::uuid,
        ${p.sequence},'report',${body.signature},${proof.sha256},${proof.byteSize})`);
          await db.execute(sql`UPDATE progressive_worker_reports SET report=public.progressive_report_compact_header(report),
        archived_at=clock_timestamp(),archive_bundle_id=${bundle}::uuid WHERE sim_job_id=${input.executionId}::uuid AND sequence=${p.sequence}`);
          if (kind === "canonical result" || kind === "canonical frames") {
            await verifyHzAttemptTransition(db,id,input,source,root,full,false,undefined,false,undefined,
              kind === "canonical frames" ? "frame_track" : "steady_history");
            return;
          }
          if (tiny) {
            await verifyHzAttemptTransition(db,id,input,source,root,full,false,undefined,false,
              kind === "tiny undelivered" ? "failed" : "received");
            return;
          }
          const read = () =>
            readStoredAttemptEvidenceText(db, id, { source: "worker-report" });
          await expect(read()).rejects.toThrow("archive");
          await storeWorkerReportVolume(
            Readable.from([bytes]),
            { storedSha256: sha, storedByteSize: bytes.length },
            root,
          );
          expect(await read()).toBe(source);
          if (kind === "contended") {
            const other = input.points.find(v => v.resultAttemptId !== id)!;
            await db.execute(sql`INSERT INTO progressive_worker_hub_receipts VALUES(${input.executionId}::uuid,${other.sequence},
              ${other.resultAttemptId}::uuid,${other.pointContentSignature},${JSON.stringify({ ...receipt(other), storageOnly: true })}::jsonb)`);
            await verifyHzAttemptTransition(db, id, input, source, root, full, false, other.resultAttemptId);
            return;
          }
          if (periodic) {
            expect(JSON.parse(source).force_history.t).toHaveLength(6 * 80);
            expect(JSON.parse(source).frame_track.frames).toHaveLength(6 * 24);
            await verifyHzAttemptTransition(db, id, input, source, root, full, true);
            await verifyHzAttemptTransition(db, id, input, source, root, full, true, undefined, true);
            return;
          }
          expect(JSON.parse(source).steady_history.iterations).toHaveLength(
            1100,
          );
          await verifyHzAttemptTransition(db, id, input, source, root, full);
          await db.execute(sql`UPDATE progressive_worker_hub_receipts SET receipt=receipt||jsonb_build_object('remoteResultAttemptId',${randomUUID()}::text)
        WHERE result_attempt_id=${id}::uuid`);
          await expect(read()).rejects.toThrow("scope");
          await db.execute(
            sql`UPDATE progressive_worker_hub_receipts SET receipt=${JSON.stringify(ack)}::jsonb WHERE result_attempt_id=${id}::uuid`,
          );
          await db.execute(
            sql`UPDATE result_attempts SET evidence_payload=evidence_payload||'{"extra":null}'::jsonb WHERE id=${id}::uuid`,
          );
          await expect(read()).rejects.toThrow("replay");
          // PostgreSQL retains numeric scale in ::text even when jsonb equality
          // and a JavaScript round trip would treat both numbers as identical.
          await db.execute(sql`UPDATE result_attempts SET evidence_payload=
          jsonb_set(${source}::jsonb,'{steady_history,cl,0}','0.1200'::jsonb)
          WHERE id=${id}::uuid`);
          expect(
            JSON.parse(await readStoredAttemptEvidenceText(db, id)),
          ).toEqual(JSON.parse(source));
          await expect(read()).rejects.toThrow("replay");
          expect(network).not.toHaveBeenCalled();
        },
        {
          includeHistory: true,
          pendingCount: kind === "contended" ? 2 : 1,
          periodicHistory: periodic,
          periodicCycles: ownerLease ? 60 : 6,
          anchorPeriodicCycles: ownerLease ? 6 : undefined,
          tinyHistory: tiny,
          steadySamples: kind === "canonical result" ? 36 : 1100,
          singleUncertifiedPeriod: kind === "canonical frames",
          storeProjectedRegime: true,
          failedPoints: periodic || tiny,
        },
      );
    } finally {
      network.mockRestore();
      await rm(root, { recursive: true, force: true });
    }
  },
  120000,
);
