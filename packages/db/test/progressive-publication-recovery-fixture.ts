import { randomUUID } from "node:crypto";
import { OPENCFD_2606_ENGINE, type PolarRequest, type JobResult } from "../../engine-client/src";
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import type { DB } from "../src/client";
import { analysisContentHash, createAnalysisTarget } from "../src/analysis-target";
import type { SimulationSetupSnapshot } from "../src/simulation-setup";
import { recoverProgressivePublicationLosses } from "../src/progressive-publication-recovery";
import { claimProgressiveCfdUnit } from "../src/progressive-cfd";
import { composeProgressiveCfdJob } from "../../../apps/sweeper/src/progressive-cfd-jobs";
import { progressiveCfdOrdinaryAttemptCountSql } from "../src/progressive-attempt-budget";
import { progressiveUnsteadyRecipe } from "../src/progressive-cfd-numerical-recovery";
import { refreshPolarClassificationsForJob } from "../src/polar-cache";
import { claimSimJobCancellation } from "../src/job-lifecycle";
import { requeueProgressiveCompletionRetries } from "../src/progressive-completion-retry";
import { sealProgressiveRemoteExecution } from "../src/progressive-remote-execution";
import { storeProgressiveRemoteReport } from "../src/progressive-remote-reports";
import { progressiveReportedPointSources } from "../src/progressive-remote-report";
import { projectSignedProgressivePoint } from "../src/progressive-remote-point-projection";
import { assertProgressiveRemoteEvidenceAttempt } from "../src/progressive-remote-evidence-receipts";
import {
  acknowledgeProgressiveCfdExecutionStop,
  settleProgressiveCfdExecution,
} from "../src/progressive-cfd-settlement";

export async function withRepairedPreciseMediaFixture(
  db: DB,
  resultAttemptIds: string[],
  verify: (
    connection: DB,
    scope: {
      campaignId: string;
      planRevisionId: string;
      generationId: string;
      epochId: string;
      recoveries: Array<{ planId: string; token: string; parentToken: string; parentJobId: string; diagnosticId: string }>;
      units: Array<{
        id: string;
        token: string;
        resultAttemptId: string;
        workId: string;
      }>;
    },
  ) => Promise<void>,
  options: {
    recoveryReason?: "needs_urans" | "hard_solver";
    completionRetry?: boolean;
    steady?: boolean;
    campaign?: { id: string; planRevisionId: string };
  } = {},
) {
  const restore = new Error("Restore repaired precise media fixture");
  try {
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const campaignId = options.campaign?.id ?? randomUUID();
      const planRevisionId = options.campaign?.planRevisionId ?? randomUUID();
      const generationId = randomUUID();
      const [epoch] = await connection.execute(
        sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
      );
      if (!epoch)
        throw new Error("Media recovery fixture requires a current epoch");
      if (!options.campaign) {
        await connection.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,status)
        VALUES (${campaignId}::uuid,${campaignId},'Exact repaired precise media',${campaignId},'active')`);
        await connection.execute(sql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
        VALUES (${planRevisionId}::uuid,${campaignId}::uuid,1,'initial','{}','{}')`);
        await connection.execute(
          sql`UPDATE sim_campaigns SET current_plan_revision_id=${planRevisionId}::uuid WHERE id=${campaignId}::uuid`,
        );
      }
      await connection.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,stage,status)
        VALUES (${generationId}::uuid,${epoch.id}::uuid,${campaignId}::uuid,${planRevisionId}::uuid,${generationId},${"a".repeat(64)},3,'active')`);
      // Build a distinct immutable execution revision for the signed steady
      // fixture. The original source revision and unrelated URANS fixtures stay
      // unchanged; all of this fixture's rows roll back together below.
      if (options.steady) {
        const sourceRevisions = await connection.execute(sql`SELECT DISTINCT simulation_preset_revision_id AS id
          FROM result_attempts WHERE id IN (${sql.join(resultAttemptIds.map(id => sql`${id}::uuid`), sql`, `)})`);
        for (const source of sourceRevisions) {
          const [original] = await connection.execute(sql`SELECT snapshot FROM simulation_preset_revisions WHERE id=${source.id}::uuid`);
          const snapshot = structuredClone(original.snapshot) as SimulationSetupSnapshot;
          snapshot.solver.flowSolverFamily = "simpleFoam";
          const [revision] = await connection.execute(sql`INSERT INTO simulation_preset_revisions
            (preset_id,revision_number,signature_hash,reynolds,mach,reference_length_m,snapshot,solver_implementation_id)
            SELECT preset_id,(SELECT max(revision_number)+1 FROM simulation_preset_revisions WHERE preset_id=source.preset_id),
              ${analysisContentHash(snapshot)},reynolds,mach,reference_length_m,${JSON.stringify(snapshot)}::jsonb,solver_implementation_id
            FROM simulation_preset_revisions source WHERE id=${source.id}::uuid RETURNING id`);
          await connection.execute(sql`UPDATE results SET simulation_preset_revision_id=${revision.id}::uuid
            WHERE id IN (SELECT result_id FROM result_attempts WHERE id IN (${sql.join(resultAttemptIds.map(id => sql`${id}::uuid`), sql`, `)})
              AND simulation_preset_revision_id=${source.id}::uuid)`);
          await connection.execute(sql`UPDATE sim_jobs SET simulation_preset_revision_id=${revision.id}::uuid
            WHERE id IN (SELECT sim_job_id FROM result_attempts WHERE id IN (${sql.join(resultAttemptIds.map(id => sql`${id}::uuid`), sql`, `)})
              AND simulation_preset_revision_id=${source.id}::uuid)`);
          await connection.execute(sql`UPDATE result_attempts SET simulation_preset_revision_id=${revision.id}::uuid
            WHERE id IN (${sql.join(resultAttemptIds.map(id => sql`${id}::uuid`), sql`, `)}) AND simulation_preset_revision_id=${source.id}::uuid`);
        }
      }
      const rawRows =
        await connection.execute(sql`SELECT * FROM result_attempts
        WHERE id IN (${sql.join(
          resultAttemptIds.map((id) => sql`${id}::uuid`),
          sql`, `,
        )}) ORDER BY aoa_deg,id`);
      expect(rawRows).toHaveLength(resultAttemptIds.length);
      const works = new Map<
        string,
        { workId: string; targetId: string; recipeId: string }
      >();
      const jobs = new Map<
        string,
        { tokens: string[]; targetId: string; recipeId: string }
      >();
      const units: Array<{
        id: string;
        token: string;
        resultAttemptId: string;
        workId: string;
      }> = [];
      const recipe: Record<string, unknown> = options.recoveryReason || options.completionRetry || options.steady ? {
        selection: { solver: "simpleFoam", reason: "low_mach_with_sonic_margin" },
      } : {
        selection: { solver: "pimpleFoam", regime: "urans" },
        fidelity: "urans_full",
      };
      const executionRecipe = options.recoveryReason ? {
        ...progressiveUnsteadyRecipe(recipe, options.recoveryReason)!, uransFidelity: "full",
      } : recipe;
      const recoveries: Array<{ planId: string; token: string; parentToken: string; parentJobId: string; diagnosticId: string }> = [];
      for (const raw of rawRows) {
        expect(raw.sim_job_id).toBe(raw.engine_job_id);
        const key = `${raw.airfoil_id}:${raw.simulation_preset_revision_id}`;
        let work = works.get(key);
        if (!work) {
          const [geometry] = await connection.execute(
            sql`SELECT points FROM airfoils WHERE id=${raw.airfoil_id}::uuid`,
          );
          const [revision] =
            await connection.execute(sql`SELECT snapshot FROM simulation_preset_revisions
            WHERE id=${raw.simulation_preset_revision_id}::uuid`);
          const snapshot = revision.snapshot as SimulationSetupSnapshot;
          if (!snapshot.material)
            throw new Error(
              "Precise media fixture requires the immutable material",
            );
          const target = createAnalysisTarget({
            airfoilId: String(raw.airfoil_id),
            points: geometry.points as Array<{ x: number; y: number }>,
            snapshot,
            material: {
              ...snapshot.material,
              speedOfSound: snapshot.material.speedOfSound ?? null,
            },
            transition: {
              model: "fully_turbulent",
              nCrit: 9,
              upper: 0,
              lower: 0,
            },
            branch: "increasing",
          });
          const physical = target.physical;
          const targetId = target.signature;
          const recipeId = analysisContentHash({
            sourceRevisionId: raw.simulation_preset_revision_id,
            recipe: executionRecipe,
          });
          const workId = randomUUID();
          work = { workId, targetId, recipeId };
          works.set(key, work);
          await connection.execute(sql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical)
            VALUES (${targetId},${raw.airfoil_id}::uuid,${JSON.stringify(physical)}::jsonb)`);
          await connection.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
          VALUES (${generationId}::uuid,${targetId},${raw.simulation_preset_revision_id}::uuid,
            ARRAY[${sql.join(
              rawRows
                .filter(
                  (entry) =>
                    entry.airfoil_id === raw.airfoil_id &&
                    entry.simulation_preset_revision_id ===
                      raw.simulation_preset_revision_id,
                )
                .map((entry) => sql`${entry.aoa_deg}`),
              sql`, `,
            )}]::double precision[],
            ${JSON.stringify({ precise: recipe })}::jsonb)`);
          await connection.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage,state)
            VALUES (${workId}::uuid,${generationId}::uuid,${targetId},3,'pending')`);
          await connection.execute(sql`INSERT INTO progressive_cfd_execution_recipes(id,source_revision_id,recipe,execution_revision_id)
            VALUES (${recipeId},${raw.simulation_preset_revision_id}::uuid,${JSON.stringify(executionRecipe)}::jsonb,${raw.simulation_preset_revision_id}::uuid)
            ON CONFLICT (id) DO NOTHING`);
        }
        const unitId = randomUUID();
        const token = randomUUID();
        await connection.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,
          active_budget_seconds,active_seconds,state,attempts,error)
          VALUES (${unitId}::uuid,${work.workId}::uuid,${raw.aoa_deg},${units.length},'precise',${JSON.stringify(recipe)}::jsonb,
          'original precise calculation','media-repair-fixture',32400,25200,'gap',${options.recoveryReason ? 2 : 1},'precise evidence remains unresolved')`);
        await connection.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,sim_job_id,
          started_at,lease_until,outcome,active_seconds,finished_at,error)
          VALUES (${token}::uuid,${unitId}::uuid,'original precise owner',${work.recipeId},${raw.sim_job_id}::uuid,
          clock_timestamp()-interval '9 hours',clock_timestamp()-interval '1 hour','failed',${options.recoveryReason ? 24600 : 25200},
          clock_timestamp()-interval '30 minutes','precise evidence remains unresolved')`);
        await connection.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds)
          VALUES (${token}::uuid,${raw.id}::uuid,${analysisContentHash(raw.evidence_payload)},25200)`);
        units.push({
          id: unitId,
          token,
          resultAttemptId: String(raw.id),
          workId: work.workId,
        });
        const jobId = String(raw.sim_job_id);
        const job = jobs.get(jobId) ?? {
          tokens: [],
          targetId: work.targetId,
          recipeId: work.recipeId,
        };
        job.tokens.push(token);
        jobs.set(jobId, job);
      }
      for (const [jobId, job] of jobs) {
        const request = {
          progressive: {
            executionId: jobId,
            epochId: epoch.id,
            generationId,
            targetId: job.targetId,
            stage: 3,
            recipeId: job.recipeId,
            tokens: job.tokens,
          },
          engineRequest: { execution_id: jobId },
        };
        await connection.execute(sql`UPDATE sim_jobs SET campaign_id=${campaignId}::uuid,status='done',"ingestedAt"=clock_timestamp(),
          request_payload=${JSON.stringify(request)}::jsonb WHERE id=${jobId}::uuid`);
        const proof = {
          version: 1,
          job_id: jobId,
          execution_stopped: true,
          producer_stopped: true,
          namespace_verified: true,
          remaining: [],
          error: null,
          fence: "terminal_result",
          observed_at: new Date().toISOString(),
        };
        await connection.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
          VALUES (${jobId}::uuid,${jobId},${epoch.id}::uuid,${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},clock_timestamp())`);
        if (options.completionRetry || options.steady) {
          const owned = rawRows.filter(raw => raw.sim_job_id === jobId);
          const [physical] = await connection.execute(sql`SELECT physical FROM polar_analysis_targets WHERE id=${job.targetId}`);
          const target = physical.physical as { geometry: number[][]; speed: number; chord: number };
          const [revision] = await connection.execute(sql`SELECT snapshot FROM simulation_preset_revisions
            WHERE id=${owned[0].simulation_preset_revision_id}::uuid`);
          const snapshot = revision.snapshot as SimulationSetupSnapshot;
          const speed = snapshot.flowState!.speedMps;
          const chord = snapshot.referenceGeometry!.referenceLengthM;
          const solverId = randomUUID(), promiseId = randomUUID(), sourceInstanceId = randomUUID();
          const engineRequest: PolarRequest = {
            execution_id: jobId, airfoil: { name: "historical actual FULL URANS", points: target.geometry as [number, number][] },
            chord_lengths: [chord], speeds: [speed], aoa: { angles: owned.map(raw => Number(raw.aoa_deg)) },
            solver: options.steady
              ? { warm_start: true, flow_solver_family: "simpleFoam", force_transient: false }
              : { warm_start: true, flow_solver_family: "pimpleFoam", force_transient: true, urans_fidelity: "full" },
            resources: { case_concurrency: 1, case_solver_budget_seconds: 32400 },
            expected_engine: OPENCFD_2606_ENGINE, expected_execution_pool: "media-recovery-fixture",
            expected_mesh_recovery_version: 0, expected_solver_budget_version: 2,
          };
          const metadata = { ...request.progressive, executionContract: "progressive-cfd-v1", units: owned.map(raw => {
            const unit = units.find(u => u.resultAttemptId === raw.id)!;
            return { unitId: unit.id, token: unit.token, alpha: Number(raw.aoa_deg), activeBudgetSeconds: 32400 };
          }) };
          const envelope = sealProgressiveRemoteExecution({ solverId, promiseId, request: engineRequest, scope: metadata });
          await connection.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash)
            VALUES(${solverId}::uuid,${sourceInstanceId},'original native media source',1,1,1,${analysisContentHash(sourceInstanceId)})`);
          await connection.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,
            aoa_count,"expiresAt",status,source_instance_id,request_payload) VALUES(${promiseId}::uuid,${solverId}::uuid,${owned[0].airfoil_id}::uuid,
            ${owned[0].simulation_preset_revision_id}::uuid,${owned.length},clock_timestamp(),'fulfilled',${sourceInstanceId},
            ${JSON.stringify({ solverId })}::jsonb)`);
          await connection.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
            VALUES(${jobId}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
          await connection.execute(sql`UPDATE sim_jobs SET request_payload=${JSON.stringify({ progressive: metadata, engineRequest,
            remoteProgressiveExecution: envelope })}::jsonb WHERE id=${jobId}::uuid`);
          const runtime = { ...OPENCFD_2606_ENGINE, build_id: "media-recovery-fixture", application_source_sha256: "a".repeat(64) };
          const manifests = options.steady ? await connection.execute(sql`SELECT result_attempt_id,sha256,byte_size
            FROM solver_evidence_artifacts WHERE result_attempt_id IN (${sql.join(owned.map(raw => sql`${raw.id}::uuid`), sql`, `)})
              AND kind='manifest'`) : [];
          const result: JobResult = { job_id: jobId, state: "completed", engine: runtime, polars: [{ chord, speed, reynolds: snapshot.derived!.reynolds!,
            mach: snapshot.derived!.mach!, points: owned.map(raw => ({
              aoa_deg: Number(raw.aoa_deg), case_slug: String(raw.engine_case_slug), cl: Number(raw.cl), cd: Number(raw.cd), cm: Number(raw.cm),
              cl_cd: Number(raw.cl_cd), cl_std: options.steady ? null : Number(raw.cl_std),
              cd_std: options.steady ? null : Number(raw.cd_std), cm_std: options.steady ? null : Number(raw.cm_std),
              stalled: !options.steady, unsteady: !options.steady, converged: true, first_order_fallback: false,
              strouhal: options.steady ? null : Number(raw.strouhal),
              method_key: String(raw.method_key), fidelity: options.steady ? "rans" : "urans_full", images: {}, engine: runtime, solver_active_seconds: 25200,
              ...(options.steady ? { evidence_artifacts: [{ kind: "manifest", path: "evidence/evidence_manifest.json", mime_type: "application/json",
                sha256: String(manifests.find(m => m.result_attempt_id === raw.id)!.sha256),
                byte_size: Number(manifests.find(m => m.result_attempt_id === raw.id)!.byte_size) }] } : {}),
              ...raw.evidence_payload as object,
            })) }] };
          const report = { version: 1 as const, solverId, promiseId, executionId: jobId, assignmentSignature: envelope.contentSignature,
            sequence: 1, status: { job_id: jobId, state: "completed" as const, total_cases: owned.length, completed_cases: owned.length },
            result, stopProof: proof as Parameters<typeof acknowledgeProgressiveCfdExecutionStop>[1]["proof"] };
          const stored = await storeProgressiveRemoteReport(connection, { solverId, promiseId, executionId: jobId, report });
          for (const source of progressiveReportedPointSources(result)) {
            const raw = owned.find(row => row.aoa_deg === source.point.aoa_deg)!;
            const projection = projectSignedProgressivePoint(source.point, source.polar, envelope, undefined, undefined);
            await connection.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(projection.evidencePayload)}::jsonb
              WHERE id=${raw.id}::uuid`);
            await connection.execute(sql`DELETE FROM progressive_cfd_evidence WHERE result_attempt_id=${raw.id}::uuid`);
            await connection.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds)
              VALUES(${units.find(u => u.resultAttemptId === raw.id)!.token}::uuid,${raw.id}::uuid,${analysisContentHash(projection.evidencePayload)},25200)`);
            const delivery = { solverId, promiseId, engineJobId: jobId,
              aoaDeg: Number(raw.aoa_deg), engineCaseSlug: String(raw.engine_case_slug), remoteResultId: randomUUID(), remoteResultAttemptId: randomUUID(),
              resultAttemptId: String(raw.id), progressiveEvidence: { sequence: 1, reportContentSignature: stored.contentSignature,
                pointContentSignature: source.contentSignature } };
            await connection.execute(sql`INSERT INTO progressive_remote_evidence_receipts(sim_job_id,sequence,point_content_signature,
              result_attempt_id,remote_result_id,remote_result_attempt_id,storage_only)
              VALUES(${jobId}::uuid,1,${source.contentSignature},${raw.id}::uuid,${delivery.remoteResultId}::uuid,
                ${delivery.remoteResultAttemptId}::uuid,false)`);
            await assertProgressiveRemoteEvidenceAttempt(connection, delivery);
            if (options.steady) {
              const pointId = randomUUID(), uploadId = randomUUID();
              await connection.execute(sql`INSERT INTO sync_sweep_promise_points
                (id,promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
                VALUES(${pointId}::uuid,${promiseId}::uuid,${raw.airfoil_id}::uuid,
                  ${raw.simulation_preset_revision_id}::uuid,${raw.aoa_deg},'fulfilled')`);
              await connection.execute(sql`INSERT INTO sync_brokered_evidence_uploads
                (id,idempotency_key,promise_id,promise_point_id,solver_id,source_instance_id,remote_result_id,remote_result_attempt_id,
                  aoa_deg,engine_job_id,engine_case_slug,bucket,object_key,generation,stored_sha256,stored_byte_size,
                  tar_sha256,tar_byte_size,manifest_sha256,manifest_byte_size,zstd_level,bundled_file_count,crc32c,
                  state,verified_at)
                SELECT ${uploadId}::uuid,${randomUUID()}::uuid,${promiseId}::uuid,${pointId}::uuid,${solverId}::uuid,${sourceInstanceId},
                  ${delivery.remoteResultId}::uuid,${delivery.remoteResultAttemptId}::uuid,${delivery.aoaDeg},${jobId},${delivery.engineCaseSlug},
                  blob.bucket,blob.object_key,blob.generation,blob.sha256,blob.byte_size,blob.uncompressed_tar_sha256,blob.uncompressed_tar_byte_size,
                  manifest.sha256,manifest.byte_size,10,
                  (SELECT count(*)-1 FROM solver_evidence_artifact_members WHERE archive_id=archive.id),blob.crc32c,
                  'verified',clock_timestamp()
                FROM solver_evidence_archives archive JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id
                JOIN solver_evidence_artifacts manifest ON manifest.result_attempt_id=archive.result_attempt_id AND manifest.kind='manifest'
                WHERE archive.result_attempt_id=${raw.id}::uuid AND archive.state='current'`);
              await connection.execute(sql`UPDATE solver_evidence_artifacts artifact
                SET metadata=artifact.metadata||jsonb_build_object('remoteEvidenceUploadId',upload.id::text,
                  'storageBackend','gcs','bucket',upload.bucket,'objectKey',upload.object_key,'generation',upload.generation,
                  'crc32c',upload.crc32c,'tarSha256',upload.tar_sha256,'tarByteSize',upload.tar_byte_size,
                  'manifestSha256',upload.manifest_sha256,'manifestByteSize',upload.manifest_byte_size)
                FROM solver_evidence_archives archive,sync_brokered_evidence_uploads upload
                WHERE archive.result_attempt_id=${raw.id}::uuid AND upload.id=${uploadId}::uuid
                  AND archive.state='current' AND artifact.id=archive.source_artifact_id`);
              await connection.execute(sql`UPDATE sync_brokered_evidence_uploads upload SET state='bound',bound_at=clock_timestamp(),
                canonical_result_id=archive.result_id,canonical_result_attempt_id=archive.result_attempt_id,canonical_artifact_id=archive.source_artifact_id
                FROM solver_evidence_archives archive WHERE upload.id=${uploadId}::uuid
                  AND archive.result_attempt_id=${raw.id}::uuid AND archive.state='current'`);
            }
          }
        }
      }
      if (options.recoveryReason) {
        for (const unit of units) {
          const raw = rawRows.find((entry) => entry.id === unit.resultAttemptId)!;
          const work = works.get(`${raw.airfoil_id}:${raw.simulation_preset_revision_id}`)!;
          const parentToken = randomUUID();
          const parentJobId = randomUUID();
          const diagnosticId = randomUUID();
          const planId = randomUUID();
          const parentRecipeId = analysisContentHash({ sourceRevisionId: raw.simulation_preset_revision_id, recipe });
          const request = { progressive: { executionId: parentJobId, epochId: epoch.id,
            generationId, targetId: work.targetId, stage: 3, recipeId: parentRecipeId, tokens: [parentToken] },
            engineRequest: { execution_id: parentJobId } };
          await connection.execute(sql`INSERT INTO progressive_cfd_execution_recipes(id,source_revision_id,recipe,execution_revision_id)
            VALUES(${parentRecipeId},${raw.simulation_preset_revision_id}::uuid,${JSON.stringify(recipe)}::jsonb,${raw.simulation_preset_revision_id}::uuid)
            ON CONFLICT(id) DO NOTHING`);
          await connection.execute(sql`INSERT INTO sim_jobs(id,airfoil_id,bc_ids,simulation_preset_revision_id,campaign_id,reference_chord_m,
            engine_job_id,status,"ingestedAt",request_payload)
            SELECT ${parentJobId}::uuid,airfoil_id,bc_ids,simulation_preset_revision_id,${campaignId}::uuid,reference_chord_m,
              ${parentJobId},'done',clock_timestamp(),${JSON.stringify(request)}::jsonb FROM sim_jobs WHERE id=${raw.sim_job_id}::uuid`);
          await connection.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,sim_job_id,
            started_at,lease_until,outcome,active_seconds,finished_at,error)
            VALUES(${parentToken}::uuid,${unit.id}::uuid,'original RANS owner',${parentRecipeId},${parentJobId}::uuid,
              clock_timestamp()-interval '10 hours',clock_timestamp()-interval '9 hours','failed',600,
              clock_timestamp()-interval '9 hours',${options.recoveryReason})`);
          const payload = { fidelity: "rans", aoa_deg: Number(raw.aoa_deg), converged: options.recoveryReason === "needs_urans",
            stalled: false, ...(options.recoveryReason === "needs_urans" ? { rans_hold_certificate: null } : {}),
            failure_disposition: options.recoveryReason === "hard_solver" ? "hard_solver" : null };
          await connection.execute(sql`INSERT INTO result_attempts(id,result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
            sim_job_id,engine_job_id,engine_case_slug,method_key,solver_implementation_id,status,source,regime,valid_for_polar,
            converged,stalled,cl,cd,cm,evidence_payload,"createdAt","solvedAt")
            SELECT ${diagnosticId}::uuid,result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
              ${parentJobId}::uuid,${parentJobId},engine_case_slug,method_key,solver_implementation_id,
              ${options.recoveryReason === "hard_solver" ? "failed" : "done"}::result_status,'solved','rans',${options.recoveryReason === "needs_urans"},
              ${options.recoveryReason === "needs_urans"},false,cl,cd,cm,${JSON.stringify(payload)}::jsonb,
              "createdAt"-interval '1 hour',"solvedAt"-interval '1 hour' FROM result_attempts WHERE id=${raw.id}::uuid`);
          const classifications = await refreshPolarClassificationsForJob(connection, String(raw.airfoil_id),
            String(raw.simulation_preset_revision_id), parentJobId);
          expect(classifications).toHaveLength(1);
          expect(classifications[0].state).toBe(options.recoveryReason === "needs_urans" ? "needs_urans" : "rejected");
          await connection.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds)
            VALUES(${parentToken}::uuid,${diagnosticId}::uuid,${analysisContentHash(payload)},600)`);
          await connection.execute(sql`INSERT INTO progressive_cfd_recovery_plans(id,unit_id,ordinal,parent_attempt_token,parent_job_id,
            diagnostic_attempt_id,diagnostic_signature,scope,reason,recipe)
            VALUES(${planId}::uuid,${unit.id}::uuid,1,${parentToken}::uuid,${parentJobId}::uuid,${diagnosticId}::uuid,
              ${analysisContentHash(payload)},'targeted',${options.recoveryReason},${JSON.stringify(executionRecipe)}::jsonb)`);
          await connection.execute(sql`INSERT INTO progressive_cfd_recovery_claims(attempt_token,recovery_plan_id)
            VALUES(${unit.token}::uuid,${planId}::uuid)`);
          const proof = { version: 1, job_id: parentJobId, execution_stopped: true, producer_stopped: true,
            namespace_verified: true, remaining: [], error: null, fence: "terminal_result", observed_at: new Date().toISOString() };
          await connection.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
            VALUES(${parentJobId}::uuid,${parentJobId},${epoch.id}::uuid,${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},clock_timestamp())`);
          recoveries.push({ planId, token: unit.token, parentToken, parentJobId, diagnosticId });
        }
      }
      if (options.completionRetry) expect(await requeueProgressiveCompletionRetries(connection, {
        campaignId, expectedCount: units.length, unitIds: units.map(unit => unit.id),
      })).toEqual({ requeued: units.length });
      await verify(connection, {
        campaignId,
        planRevisionId,
        generationId,
        epochId: String(epoch.id),
        recoveries,
        units,
      });
      throw restore;
    });
  } catch (error) {
    if (error !== restore) throw error;
  }
}

export async function verifyPublicationRecovery(db: DB, executionId: string) {
  const restore = new Error("Restore isolated publication recovery fixture");
  try {
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const [scope] =
        await connection.execute(sql`SELECT job.campaign_id,dispatch.promise_id,work.generation_id,work.target_id,
        unit.recipe,unit.active_budget_seconds-unit.active_seconds AS remaining
        FROM sim_jobs job JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=job.id
        JOIN progressive_cfd_attempts attempt ON attempt.sim_job_id=job.id JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        JOIN progressive_work work ON work.id=unit.work_id WHERE job.id=${executionId}::uuid LIMIT 1`);
      const recover = (target = connection) =>
        recoverProgressivePublicationLosses(target, String(scope.campaign_id));
      const original =
        await connection.execute(sql`SELECT token,outcome,active_seconds FROM progressive_cfd_attempts
        WHERE sim_job_id=${executionId}::uuid ORDER BY token`);
      expect(original.length).toBeGreaterThan(0);
      expect((await recover()).queuedUnits).toBe(0);
      await connection.execute(sql`UPDATE sync_sweep_promises SET response_payload=jsonb_build_object('remoteCancellation',
        jsonb_build_object('disposition','terminal_local_state','reason','remote job completed without canonical result evidence',
          'receivedAt',clock_timestamp())) WHERE id=${scope.promise_id}::uuid`);
      for (const blocked of ["paused", "cancelled", "archived"]) {
        await expect(
          connection.transaction(async (nested) => {
            const candidate = nested as unknown as DB;
            await candidate.execute(
              sql`UPDATE sim_campaigns SET status=${blocked} WHERE id=${scope.campaign_id}::uuid`,
            );
            await recover(candidate);
          }),
        ).rejects.toThrow("active campaign");
      }
      for (const mutation of [
        sql`UPDATE progressive_generations SET stage=3 WHERE id=${scope.generation_id}::uuid`,
        sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${scope.generation_id}::uuid`,
        sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id IN
          (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`,
        sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`,
        sql`UPDATE sync_sweep_promises SET response_payload=jsonb_build_object('remoteCancellation',
          jsonb_build_object('disposition','operator_release','reason','remote job completed without canonical result evidence'))
          WHERE id=${scope.promise_id}::uuid`,
      ]) {
        const rollback = new Error("Restore rejected recovery scenario");
        try {
          await connection.transaction(async (nested) => {
            const candidate = nested as unknown as DB;
            await candidate.execute(mutation);
            expect((await recover(candidate)).queuedUnits).toBe(0);
            throw rollback;
          });
        } catch (error) {
          if (error !== rollback) throw error;
        }
      }
      const dryRun = new Error("Publication recovery dry run");
      try {
        await connection.transaction(async (nested) => {
          expect((await recover(nested as unknown as DB)).queuedUnits).toBe(
            original.length,
          );
          const temporary = nested as unknown as DB;
          const first = await claimProgressiveCfdUnit(temporary, {
            owner: "isolated-corrective-budget",
            leaseSeconds: 120,
            solverBudgetVersion: 2,
            sameTarget: {
              generationId: String(scope.generation_id),
              targetId: String(scope.target_id),
              recipe: scope.recipe as Record<string, unknown>,
              remainingActiveSeconds: Number(scope.remaining),
              recoveryParentJobId: null,
            },
          });
          expect(first).not.toBeNull();
          const [budget] =
            await temporary.execute(sql`SELECT unit.attempts,${progressiveCfdOrdinaryAttemptCountSql()} AS ordinary
            FROM progressive_cfd_units unit WHERE unit.id=${first!.id}::uuid`);
          expect(budget).toEqual({ attempts: 2, ordinary: 1 });
          throw dryRun;
        });
      } catch (error) {
        if (error !== dryRun) throw error;
      }
      const [notRecorded] = await connection.execute(
        sql`SELECT count(*)::integer AS count FROM progressive_publication_recoveries WHERE sim_job_id=${executionId}::uuid`,
      );
      expect(notRecorded.count).toBe(0);
      await connection.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,started_at,outcome,finished_at)
        SELECT gen_random_uuid(),unit.id,'isolated-expired-claim',clock_timestamp()-interval '1 hour',attempt.started_at-interval '1 hour','expired',clock_timestamp()
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id WHERE attempt.sim_job_id=${executionId}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET attempts=2 WHERE id IN
        (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
      const before =
        await connection.execute(sql`SELECT unit.id,unit.active_seconds,unit.active_budget_seconds,unit.attempts,unit.recipe
        FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
        WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY unit.id`);
      expect((await recover()).queuedUnits).toBe(original.length);
      expect((await recover()).queuedUnits).toBe(0);
      expect(
        await connection.execute(sql`SELECT unit.id,unit.active_seconds,unit.active_budget_seconds,unit.attempts,unit.recipe
        FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
        WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY unit.id`),
      ).toEqual(before);
      await expect(
        connection.transaction(async (nested) => {
          await nested.execute(
            sql`UPDATE progressive_publication_recoveries SET attempts_before=1 WHERE sim_job_id=${executionId}::uuid`,
          );
        }),
      ).rejects.toThrow();
      const leases = [];
      for (let index = 0; index < original.length; index += 1) {
        const lease = await claimProgressiveCfdUnit(connection, {
          owner: `publication-recovery-${randomUUID()}`,
          leaseSeconds: 120,
          solverBudgetVersion: 2,
          sameTarget: {
            generationId: String(scope.generation_id),
            targetId: String(scope.target_id),
            recipe: scope.recipe as Record<string, unknown>,
            remainingActiveSeconds: Number(scope.remaining),
            recoveryParentJobId: null,
          },
        });
        expect(lease).not.toBeNull();
        expect(original.some((attempt) => attempt.token === lease!.token)).toBe(
          false,
        );
        const prior = before.find((unit) => unit.id === lease!.id)!;
        expect(lease!.remainingActiveSeconds).toBe(
          Number(prior.active_budget_seconds) - Number(prior.active_seconds),
        );
        leases.push(lease!);
      }
      const composed = await composeProgressiveCfdJob(connection, leases, {
        cpuSlots: 1,
        meshRecoveryVersion: 1,
        solverBudgetVersion: 2,
      });
      expect(composed.jobId).not.toBe(executionId);
      expect(composed.request.execution_id).toBe(composed.jobId);
      const [claims] =
        await connection.execute(sql`SELECT count(*)::integer AS count FROM progressive_publication_recovery_claims claim
        JOIN progressive_publication_recoveries recovery ON recovery.unit_id=claim.unit_id WHERE recovery.sim_job_id=${executionId}::uuid`);
      expect(claims.count).toBe(original.length);
      const charged =
        await connection.execute(sql`SELECT unit.attempts,${progressiveCfdOrdinaryAttemptCountSql()} AS ordinary
        FROM progressive_cfd_units unit JOIN progressive_publication_recoveries recovery ON recovery.unit_id=unit.id
        WHERE recovery.sim_job_id=${executionId}::uuid`);
      expect(
        charged.every((unit) => unit.attempts === 3 && unit.ordinary === 2),
      ).toBe(true);
      expect(
        await connection.execute(sql`SELECT token,outcome,active_seconds FROM progressive_cfd_attempts
        WHERE sim_job_id=${executionId}::uuid ORDER BY token`),
      ).toEqual(original);
      const [promise] = await connection.execute(
        sql`SELECT status FROM sync_sweep_promises WHERE id=${scope.promise_id}::uuid`,
      );
      expect(promise.status).toBe("cancelled");
      const [result] = await connection.execute(
        sql`SELECT count(*)::integer AS count FROM result_attempts WHERE sim_job_id=${composed.jobId}::uuid`,
      );
      expect(result.count).toBe(0);
      expect((await recover()).queuedUnits).toBe(0);
      const savedGrants = await connection.execute(sql`
        SELECT * FROM progressive_publication_recovery_claims WHERE unit_id IN
          (SELECT unit_id FROM progressive_publication_recoveries WHERE sim_job_id=${executionId}::uuid)
        ORDER BY unit_id
      `);
      async function cancelBeforeStarting(jobId: string) {
        expect(
          await claimSimJobCancellation(
            connection,
            jobId,
            "isolated corrective maintenance stop",
          ),
        ).toMatchObject({ kind: "cancelled" });
        await connection.execute(sql`UPDATE sim_jobs SET engine_job_id=id::text,"ingestedAt"=clock_timestamp()
          WHERE id=${jobId}::uuid`);
        await acknowledgeProgressiveCfdExecutionStop(connection, {
          simJobId: jobId,
          proof: {
            version: 1,
            job_id: jobId,
            execution_stopped: true,
            producer_stopped: true,
            namespace_verified: true,
            remaining: [],
            observed_at: new Date().toISOString(),
            error: null,
            fence: "cancel_marker",
            ownership_basis: "never_started_cancellation_fence",
          },
        });
        return settleProgressiveCfdExecution(connection, jobId);
      }
      expect(await cancelBeforeStarting(composed.jobId)).toMatchObject({
        retry: original.length,
        gaps: 0,
      });
      const retried = [];
      for (const previous of leases) {
        const next = await claimProgressiveCfdUnit(connection, {
          owner: "isolated-corrective-retry",
          leaseSeconds: 120,
          solverBudgetVersion: 2,
          sameTarget: {
            generationId: String(scope.generation_id),
            targetId: String(scope.target_id),
            recipe: scope.recipe as Record<string, unknown>,
            remainingActiveSeconds: Number(scope.remaining),
            recoveryParentJobId: null,
          },
        });
        expect(next).not.toBeNull();
        expect(next!.remainingActiveSeconds).toBe(
          previous.remainingActiveSeconds,
        );
        retried.push(next!);
      }
      const counts = await connection.execute(sql`
        SELECT unit.attempts,${progressiveCfdOrdinaryAttemptCountSql()} AS ordinary
        FROM progressive_cfd_units unit JOIN progressive_publication_recoveries recovery ON recovery.unit_id=unit.id
        WHERE recovery.sim_job_id=${executionId}::uuid
      `);
      expect(
        counts.every((unit) => unit.attempts === 4 && unit.ordinary === 2),
      ).toBe(true);
      expect(
        await connection.execute(sql`
        SELECT * FROM progressive_publication_recovery_claims WHERE unit_id IN
          (SELECT unit_id FROM progressive_publication_recoveries WHERE sim_job_id=${executionId}::uuid)
        ORDER BY unit_id
      `),
      ).toEqual(savedGrants);
      const retryJob = await composeProgressiveCfdJob(connection, retried, {
        cpuSlots: 1,
        meshRecoveryVersion: 1,
        solverBudgetVersion: 2,
      });
      expect(await cancelBeforeStarting(retryJob.jobId)).toMatchObject({
        retry: 0,
        gaps: original.length,
      });
      expect(
        await claimProgressiveCfdUnit(connection, {
          owner: "no-third-zero-work-claim",
          leaseSeconds: 120,
          solverBudgetVersion: 2,
          sameTarget: {
            generationId: String(scope.generation_id),
            targetId: String(scope.target_id),
            recipe: scope.recipe as Record<string, unknown>,
            remainingActiveSeconds: Number(scope.remaining),
            recoveryParentJobId: null,
          },
        }),
      ).toBeNull();
      throw restore;
    });
  } catch (error) {
    if (error !== restore) throw error;
  }
}
