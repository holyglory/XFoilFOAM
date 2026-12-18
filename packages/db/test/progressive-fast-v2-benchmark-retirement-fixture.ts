import { createHash, randomUUID } from "node:crypto";
import { eq, sql, type SQL } from "drizzle-orm";
import { expect } from "vitest";
import type { EngineExecutionStopProof } from "../../engine-client/src/types";
import { composeProgressiveCfdJob } from "../../../apps/sweeper/src/progressive-cfd-jobs";
import { analysisContentHash } from "../src/analysis-target";
import { campaignSummary, listCampaigns, listCampaignsFast } from "../src/campaigns";
import type { DB } from "../src/client";
import { claimProgressiveCfdBatch } from "../src/progressive-cfd";
import { recordProgressiveCfdEvidence } from "../src/progressive-cfd-evidence";
import { acknowledgeProgressiveCfdExecutionStop } from "../src/progressive-cfd-settlement";
import { advanceGeneration } from "../src/progressive-campaigns";
import { SOURCE_GEOMETRY_MESH_VERSION } from "../src/progressive-evidence-geometry";
import { launchFastV2Benchmark, readFastV2BenchmarkReport } from "../src/progressive-fast-v2-benchmark";
import { removeFinishedFastV2Benchmark } from "../src/progressive-fast-v2-benchmark-removal";
import { readProgressiveFitSource } from "../src/progressive-polar-cache";
import { progressiveBenchmarkAttemptSql } from "../src/progressive-recipe-policy";
import { releaseResultClaimsForJob } from "../src/result-claim-lifecycle";
import { refreshPolarClassificationsForJob } from "../src/polar-cache";
import {
  refreshPolarCompatibilityCache,
  resolveRevisionMethodCompatibilityHash,
} from "../src/polar-compatibility-cache";
import {
  forceHistory,
  resultAttempts,
  resultMedia,
  results,
  simJobs,
  solverEvidenceArchives,
  solverEvidenceArtifacts,
} from "../src/schema";
import { createVerifiedRestartArchiveFixture } from "../src/test-fixtures";

interface RetirementFixtureInput {
  sourceCampaignId: string;
  sourceGenerationId: string;
  airfoilId: string;
  executionStopProof: (executionId: string) => EngineExecutionStopProof;
}

interface EvidenceInventoryScope {
  table: string;
  column: string;
  ids: string[];
  ignored?: string[];
}

/** Independent row census: do not call the removal function's inventory helper. */
async function inventory(db: DB, scope: EvidenceInventoryScope) {
  const [row] = await db.execute<{
    count: number;
    sha256: string;
    documents: unknown[];
  }>(sql`
    SELECT count(*)::int AS count,
      encode(sha256(convert_to(coalesce(string_agg(
        encode(sha256(convert_to(doc::text,'UTF8')),'hex'),''
        ORDER BY encode(sha256(convert_to(doc::text,'UTF8')),'hex')),''),'UTF8')),'hex') AS sha256,
      coalesce(jsonb_agg(doc ORDER BY doc::text),'[]'::jsonb) AS documents
    FROM (SELECT to_jsonb(evidence)-${sql.param(scope.ignored ?? [])}::text[] AS doc
      FROM ${sql.identifier(scope.table)} evidence
      WHERE ${sql.identifier(scope.column)}=ANY(${sql.param(scope.ids)}::uuid[])) evidence
  `);
  return row;
}

async function inventories(db: DB, scopes: EvidenceInventoryScope[]) {
  const answer: Record<string, Awaited<ReturnType<typeof inventory>>> = {};
  for (const scope of scopes)
    answer[`${scope.table}.${scope.column}`] = await inventory(db, scope);
  return answer;
}

async function rolledBack(db: DB, verify: (connection: DB) => Promise<void>) {
  const rollback = new Error("Restore isolated benchmark-retirement alternative");
  const reason = await db.transaction(async (transaction) => {
    await verify(transaction as unknown as DB);
    throw rollback;
  }).catch((failure: unknown) => failure);
  if (reason !== rollback) throw reason ?? new Error("Benchmark alternative committed unexpectedly");
}

/** Match the actual refusal, including postgres errors wrapped by Drizzle. */
async function refuses(operation: PromiseLike<unknown>, reason: RegExp, label: string) {
  let failure: unknown;
  try {
    await operation;
  } catch (error) {
    failure = error;
  }
  expect(failure, `${label} must refuse`).toBeInstanceOf(Error);
  for (let depth = 0; depth < 8 && failure instanceof Error; depth++) {
    const cause = (failure as Error & { cause?: unknown }).cause;
    if (!(cause instanceof Error)) break;
    failure = cause;
  }
  expect((failure as Error).message, label).toMatch(reason);
}

/** Real composition/receipt APIs, with isolated accepted and rejected RANS fixtures. */
async function terminalExecution(
  db: DB,
  workId: string,
  benchmark: boolean,
  stopProof: RetirementFixtureInput["executionStopProof"],
  unclaimedResults = false,
) {
  const leases = await claimProgressiveCfdBatch(db, {
    owner: "finished-fast-v2-retirement-fixture",
    leaseSeconds: 120,
    maximumUnits: 2,
    preferredWorkId: workId,
    solverBudgetVersion: 2,
  });
  expect(leases).toHaveLength(2);
  expect(leases.every(lease => lease.workId === workId)).toBe(true);
  const composed = await composeProgressiveCfdJob(db, leases, {
    cpuSlots: 1,
    meshRecoveryVersion: SOURCE_GEOMETRY_MESH_VERSION,
    solverBudgetVersion: 2,
  });
  const [job] = await db.select().from(simJobs).where(eq(simJobs.id, composed.jobId));
  expect(composed.request.solver?.force_transient).toBe(false);
  await db.update(simJobs).set({
    engineJobId: job.id,
    engineState: "running",
    status: "running",
  }).where(eq(simJobs.id, job.id));
  const cells = await db.select().from(results).where(eq(results.simJobId, job.id));
  const rawIds: string[] = [], resultIds: string[] = [], archiveIds: string[] = [], blobIds: string[] = [];
  const acceptedIds: string[] = [], rejectedIds: string[] = [];
  for (const [index, lease] of leases.entries()) {
    const cell = cells.find(row => row.aoaDeg === lease.alpha)!;
    expect(cell).toBeTruthy();
    const accepted = !benchmark || index === 0;
    const cl = 0.2 + 0.1 * lease.alpha;
    const payload = {
      aoa_deg: lease.alpha,
      cl: accepted ? cl : null,
      cd: accepted ? 0.02 : null,
      cm: accepted ? -0.03 : null,
      converged: accepted,
      stalled: false,
      unsteady: false,
      fidelity: "rans",
      first_order_fallback: false,
      solver_active_seconds: 30,
      mesh_recovery_version: SOURCE_GEOMETRY_MESH_VERSION,
      error: accepted ? null : "isolated unconverged benchmark evidence",
    };
    const [raw] = await db.insert(resultAttempts).values({
      resultId: cell.id,
      airfoilId: cell.airfoilId,
      bcId: cell.bcId,
      simulationPresetRevisionId: job.simulationPresetRevisionId,
      simJobId: job.id,
      engineJobId: job.id,
      engineCaseSlug: `retirement-${lease.alpha}`,
      methodKey: job.methodKey,
      solverImplementationId: job.solverImplementationId,
      aoaDeg: lease.alpha,
      regime: "rans",
      status: accepted ? "done" : "failed",
      source: "solved",
      validForPolar: accepted,
      converged: accepted,
      stalled: false,
      cl: payload.cl,
      cd: payload.cd,
      cm: payload.cm,
      clCd: accepted ? cl / 0.02 : null,
      finalResidual: accepted ? 1e-8 : null,
      iterations: 800,
      error: payload.error,
      evidencePayload: payload,
      solvedAt: new Date(),
    }).returning();
    rawIds.push(raw.id);
    resultIds.push(cell.id);
    (accepted ? acceptedIds : rejectedIds).push(raw.id);
    const manifest = Buffer.from(JSON.stringify({ fixture: "benchmark-retirement", attempt: raw.id }));
    await db.insert(solverEvidenceArtifacts).values({
      resultId: cell.id,
      resultAttemptId: raw.id,
      airfoilId: cell.airfoilId,
      simJobId: job.id,
      engineJobId: job.id,
      engineCaseSlug: raw.engineCaseSlug,
      methodKey: job.methodKey,
      solverImplementationId: job.solverImplementationId,
      aoaDeg: lease.alpha,
      kind: "manifest",
      storageKey: `test-fixtures/benchmark-retirement/${raw.id}/manifest.json`,
      mimeType: "application/json",
      sha256: createHash("sha256").update(manifest).digest("hex"),
      byteSize: manifest.byteLength,
    });
    const archive = await createVerifiedRestartArchiveFixture(db, {
      resultId: cell.id,
      resultAttemptId: raw.id,
    });
    archiveIds.push(archive.archiveId);
    blobIds.push(archive.blobId);
    if (benchmark && index === 0) {
      // Retain a genuine version chain: the proof must cover the old blob and
      // its members as well as the current archive, without weakening guards.
      await db.update(solverEvidenceArchives).set({
        state: "superseded", supersededAt: new Date(),
      }).where(eq(solverEvidenceArchives.id, archive.archiveId));
      const current = await createVerifiedRestartArchiveFixture(db, {
        resultId: cell.id, resultAttemptId: raw.id,
      });
      await db.update(solverEvidenceArchives).set({
        supersededByArchiveId: current.archiveId,
      }).where(eq(solverEvidenceArchives.id, archive.archiveId));
      archiveIds.push(current.archiveId);
      blobIds.push(current.blobId);
    }
    await db.insert(forceHistory).values({
      resultId: cell.id,
      resultAttemptId: raw.id,
      t: [0, 1, 2], cl: [cl, cl, cl], cd: [0.02, 0.02, 0.02], cm: [-0.03, -0.03, -0.03],
      sampleCount: 3,
    });
    const png = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jGpsAAAAASUVORK5CYII=", "base64");
    await db.insert(resultMedia).values({
      resultId: cell.id,
      resultAttemptId: raw.id,
      kind: "image",
      field: "pressure",
      role: "instantaneous",
      storageKey: `test-fixtures/benchmark-retirement/${raw.id}/pressure.png`,
      mimeType: "image/png",
      width: 1,
      height: 1,
      sha256: createHash("sha256").update(png).digest("hex"),
      evidenceSha256: analysisContentHash(payload),
      byteSize: png.byteLength,
    });
    if (unclaimedResults) {
      // The initial read still owns the queue entry. A terminal receipt can
      // leave an unselected attempt when that claim is later released.
      expect(cell.status).toBe("queued");
      expect(cell.simJobId).toBe(job.id);
      expect(cell.currentResultAttemptId).toBeNull();
    } else if (accepted) {
      // Selected experiment evidence must stay excluded even if it already
      // occupies its exact result pointer before retirement.
      await db.update(results).set({
        currentResultAttemptId: raw.id,
        status: "done", source: "solved", regime: "rans", fidelity: "rans",
        converged: true, stalled: false, cl, cd: 0.02, cm: -0.03, clCd: cl / 0.02,
      }).where(eq(results.id, cell.id));
    } else {
      await db.update(results).set({
        status: "failed", source: "solved", regime: "rans", fidelity: "rans",
        converged: false, error: payload.error,
      }).where(eq(results.id, cell.id));
    }
  }
  expect(await recordProgressiveCfdEvidence(db, {
    simJobId: job.id,
    engineJobId: job.id,
    resultAttemptIds: rawIds,
  })).toMatchObject({ progressive: true, linked: leases.length });
  await refreshPolarClassificationsForJob(db, job.airfoilId, job.simulationPresetRevisionId!, job.id);
  const classified = await db.execute(sql`SELECT result_attempt_id,state FROM result_classifications
    WHERE result_attempt_id=ANY(${sql.param(rawIds)}::uuid[])`);
  for (const id of acceptedIds)
    expect(classified.find(row => row.result_attempt_id === id)).toMatchObject({ state: "accepted" });
  for (const id of rejectedIds)
    expect(classified.find(row => row.result_attempt_id === id)).toMatchObject({ state: "rejected" });
  await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: job.id, proof: stopProof(job.id) });
  await db.update(simJobs).set({
    status: "done", engineState: "completed", ingestedAt: new Date(),
  }).where(eq(simJobs.id, job.id));
  // Reconstruct settled database history without a solver, fitting service,
  // relaxed acceptance rule, or fabricated accepted result for the failed AoA.
  for (const [index, lease] of leases.entries()) {
    const accepted = !benchmark || index === 0;
    await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome=${accepted ? "complete" : "failed"},
      finished_at=clock_timestamp() WHERE token=${lease.token}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_units SET state=${accepted ? "complete" : "gap"},
      lease_token=NULL,lease_owner=NULL,lease_until=NULL WHERE id=${lease.id}::uuid`);
  }
  if (unclaimedResults) {
    expect(await releaseResultClaimsForJob(db, job.id, ["queued"])).toBe(resultIds.length);
  }
  return { jobId: job.id, revisionId: job.simulationPresetRevisionId!, leases,
    rawIds, resultIds, acceptedIds, rejectedIds, archiveIds, blobIds,
    unclaimedResultIds: unclaimedResults ? resultIds : [],
    selectedAttemptIds: unclaimedResults ? [] : acceptedIds };
}

/** Called by the registered enrollment DB suite; all retained ownership rolls back. */
export async function verifyFinishedFastV2BenchmarkRetirement(db: DB, input: RetirementFixtureInput) {
  await rolledBackSerializable(db, async connection => {
    const [sourceWork] = await connection.execute(sql`SELECT work.id FROM progressive_work work
      JOIN polar_analysis_targets target ON target.id=work.target_id
      WHERE work.generation_id=${input.sourceGenerationId}::uuid AND work.stage=2
        AND target.airfoil_id=${input.airfoilId}::uuid`);
    const ordinary = await terminalExecution(connection, String(sourceWork.id), false, input.executionStopProof);
    // Keep source scheduling out of the benchmark claims; this is rolled back
    // with the entire fixture, and is part of the later preserved source census.
    await connection.execute(sql`UPDATE sim_campaigns SET status='paused' WHERE id=${input.sourceCampaignId}::uuid`);
    const [condition] = await connection.execute(sql`SELECT id,simulation_preset_revision_id FROM sim_campaign_conditions
      WHERE campaign_id=${input.sourceCampaignId}::uuid ORDER BY ord LIMIT 1`);
    const benchmarkId = `retirement-${randomUUID()}`;
    const launchInput = { benchmarkId, sourceCampaignId: input.sourceCampaignId,
      profileIds: [input.airfoilId], conditionIds: [String(condition.id)] };
    const benchmark = await launchFastV2Benchmark(connection, launchInput);
    const generationIds = [benchmark.currentFastGenerationId, benchmark.fastV2GenerationId];
    const executions: Awaited<ReturnType<typeof terminalExecution>>[] = [];
    for (const [index, generationId] of generationIds.entries()) {
      const [work] = await connection.execute(sql`SELECT id FROM progressive_work
        WHERE generation_id=${generationId}::uuid AND stage=2`);
      executions.push(await terminalExecution(connection, String(work.id), true, input.executionStopProof, index === 0));
    }
    await connection.execute(sql`UPDATE progressive_work SET state='gap',error='Retained benchmark gap'
      WHERE generation_id=ANY(${sql.param(generationIds)}::uuid[]) AND stage=2`);
    await connection.execute(sql`UPDATE progressive_generations SET stage=2,status='attention'
      WHERE id=ANY(${sql.param(generationIds)}::uuid[])`);
    await connection.execute(sql`UPDATE progressive_generation_cohorts SET stage=2,status='attention'
      WHERE generation_id=ANY(${sql.param(generationIds)}::uuid[])`);
    await connection.execute(sql`UPDATE sim_campaigns SET status='attention'
      WHERE id=${benchmark.benchmarkCampaignId}::uuid`);
    await connection.execute(sql`UPDATE progressive_scope_requests SET processed_version=requested_version,error=NULL
      WHERE campaign_id=${benchmark.benchmarkCampaignId}::uuid`);
    const sibling = await launchFastV2Benchmark(connection, { ...launchInput, benchmarkId: `${benchmarkId}-sibling` });
    const removal = { campaignId: benchmark.benchmarkCampaignId, benchmarkId,
      sourceCampaignId: input.sourceCampaignId };
    const jobs = executions.map(row => row.jobId);
    const rawIds = executions.flatMap(row => row.rawIds);
    const resultIds = executions.flatMap(row => row.resultIds);
    const unclaimedResultIds = executions.flatMap(row => row.unclaimedResultIds);
    expect(unclaimedResultIds).toHaveLength(2);
    expect(executions.flatMap(row => row.selectedAttemptIds)).toHaveLength(1);
    const unclaimedRows = await connection.execute(sql`SELECT id,status,sim_job_id,engine_job_id,
      current_result_attempt_id,current_result_interpretation_id,current_canonical_selection_id
      FROM results WHERE id=ANY(${sql.param(unclaimedResultIds)}::uuid[]) ORDER BY id`);
    expect(unclaimedRows).toEqual([...unclaimedResultIds].sort().map(id => ({
      id, status: "pending", sim_job_id: null, engine_job_id: null,
      current_result_attempt_id: null, current_result_interpretation_id: null, current_canonical_selection_id: null,
    })));
    expect((await connection.execute(sql`SELECT status FROM result_attempts
      WHERE result_id=ANY(${sql.param(unclaimedResultIds)}::uuid[]) ORDER BY status`)).map(row => row.status).sort())
      .toEqual(["done", "failed"]);
    expect(await connection.execute(sql`SELECT id FROM result_canonical_selections
      WHERE result_id=ANY(${sql.param(unclaimedResultIds)}::uuid[])`)).toEqual([]);
    // The ordinary five-argument inventory must still regard pending rows as
    // unsettled. Only the exact benchmark proof may supply the narrow exception.
    const [strictInventory] = await connection.execute<{ inventory: { count: number; unsettled: number } }>(sql`
      SELECT finished_benchmark_row_inventory('public.results'::regclass,'id'::name,
        ${sql.param(unclaimedResultIds)}::uuid[],ARRAY[]::text[],true) AS inventory`);
    expect(strictInventory.inventory).toMatchObject({ count: 2, unsettled: 2 });
    const archiveIds = executions.flatMap(row => row.archiveIds);
    const blobIds = executions.flatMap(row => row.blobIds);
    const versions = await connection.execute<{ id: string; blob_id: string; state: string }>(sql`
      SELECT id,blob_id,state FROM solver_evidence_archives
      WHERE result_attempt_id=${executions[0].acceptedIds[0]}::uuid ORDER BY state
    `);
    expect(versions.map(row => row.state)).toEqual(["current", "superseded"]);
    const [plan] = await connection.execute(sql`SELECT current_plan_revision_id AS id FROM sim_campaigns
      WHERE id=${removal.campaignId}::uuid`);
    const scopes: EvidenceInventoryScope[] = [
      { table: "sim_campaign_plan_revisions", column: "id", ids: [String(plan.id)], ignored: ["campaign_id", "retained_benchmark_campaign_id"] },
      { table: "progressive_generations", column: "id", ids: generationIds, ignored: ["campaign_id", "retained_benchmark_campaign_id"] },
      { table: "progressive_generation_targets", column: "generation_id", ids: generationIds },
      { table: "progressive_work", column: "generation_id", ids: generationIds },
      { table: "progressive_cfd_units", column: "id", ids: executions.flatMap(row => row.leases.map(lease => lease.id)) },
      { table: "progressive_cfd_attempts", column: "sim_job_id", ids: jobs },
      { table: "progressive_cfd_evidence", column: "result_attempt_id", ids: rawIds },
      { table: "progressive_cfd_execution_stops", column: "sim_job_id", ids: jobs },
      { table: "sim_jobs", column: "id", ids: jobs, ignored: ["campaign_id"] },
      { table: "result_attempts", column: "id", ids: rawIds },
      { table: "results", column: "id", ids: resultIds },
      { table: "result_classifications", column: "result_attempt_id", ids: rawIds },
      { table: "force_history", column: "result_attempt_id", ids: rawIds },
      { table: "result_media", column: "result_attempt_id", ids: rawIds },
      { table: "solver_evidence_artifacts", column: "result_attempt_id", ids: rawIds },
      { table: "solver_evidence_archives", column: "result_attempt_id", ids: rawIds },
      { table: "solver_evidence_archives", column: "id", ids: archiveIds },
      { table: "solver_evidence_blobs", column: "id", ids: blobIds },
      { table: "solver_evidence_artifact_members", column: "archive_id", ids: archiveIds },
      { table: "simulation_preset_revisions", column: "id", ids: [...new Set([
        String(condition.simulation_preset_revision_id), ...executions.map(row => row.revisionId),
      ])] },
    ];
    const campaignState = (db: DB = connection) => inventories(db, [
      { table: "sim_campaign_plan_revisions", column: "id", ids: [String(plan.id)] },
      { table: "progressive_generations", column: "id", ids: generationIds },
      { table: "sim_jobs", column: "id", ids: jobs },
      { table: "sim_campaigns", column: "id", ids: [removal.campaignId, input.sourceCampaignId, sibling.benchmarkCampaignId] },
      { table: "sim_campaign_conditions", column: "campaign_id", ids: [removal.campaignId, input.sourceCampaignId, sibling.benchmarkCampaignId] },
      { table: "progressive_generations", column: "campaign_id", ids: [input.sourceCampaignId, sibling.benchmarkCampaignId] },
    ]);
    const readPublic = async () => {
      const hashes = [...new Set(await Promise.all([ordinary, ...executions].map(async execution => {
        const hash = await resolveRevisionMethodCompatibilityHash(connection, execution.revisionId);
        expect(hash).toMatch(/^[a-f0-9]{64}$/);
        return hash!;
      })))];
      for (const hash of hashes) await refreshPolarCompatibilityCache(connection, input.airfoilId, hash);
      return connection.execute(sql`SELECT member.result_id,member.role,member.cl,member.cd,member.cm,
        fit.compatibility_hash,fit.accepted_point_count,fit.provisional_point_count,fit.evidence_signature
        FROM polar_compatibility_fit_members member JOIN polar_compatibility_fit_sets fit ON fit.id=member.fit_set_id
        WHERE fit.airfoil_id=${input.airfoilId}::uuid AND fit.is_current ORDER BY fit.compatibility_hash,member.result_id`);
    };
    const publicBefore = await readPublic();
    expect(publicBefore.map(row => row.result_id).sort()).toEqual([...ordinary.resultIds].sort());
    expect(publicBefore.every(row => row.role === "selected" && row.accepted_point_count === ordinary.acceptedIds.length)).toBe(true);
    const [prediction] = await connection.execute(sql`SELECT link.prediction_id FROM progressive_prediction_links link
      JOIN progressive_work work ON work.id=link.work_id
      WHERE work.generation_id=${input.sourceGenerationId}::uuid AND work.target_id=${ordinary.leases[0].targetId} AND work.stage=1`);
    const fitBefore = await readProgressiveFitSource(connection, String(prediction.prediction_id));
    expect(fitBefore.evidence.map(row => row.resultAttemptId).sort()).toEqual([...ordinary.rawIds].sort());
    const reportBefore = await readFastV2BenchmarkReport(connection, removal.campaignId);
    expect(reportBefore).toMatchObject({ status: "inconclusive", preciseWorkCreated: false });
    expect(reportBefore.summary.failedAttempts).toBe(executions.flatMap(row => row.rejectedIds).length);
    const evidenceBefore = await inventories(connection, scopes);
    const stateBefore = await campaignState();
    const dry = await removeFinishedFastV2Benchmark(connection, { ...removal, mode: "dry-run" });
    expect(dry).toMatchObject({ ...removal, mode: "dry-run", status: "ready",
      counts: { jobs: jobs.length, resultAttempts: rawIds.length,
        currentResults: executions.flatMap(row => row.selectedAttemptIds).length } });
    expect(dry.proofHash).toMatch(/^[a-f0-9]{64}$/);
    expect([...dry.retainedGenerationIds].sort()).toEqual([...generationIds].sort());
    expect(dry.retainedPlanRevisionIds).toEqual([plan.id]);
    for (const [key, row] of Object.entries(evidenceBefore)) {
      expect(row.count, key).toBeGreaterThan(0);
      // Soft assertions collect every missing proof edge without skipping
      // apply, preservation, public exclusion, or audit/relaunch diagnostics.
      expect.soft(dry.retained[key], key).toEqual({ count: row.count, sha256: row.sha256, unsettled: 0 });
    }
    expect(await inventories(connection, scopes)).toEqual(evidenceBefore);
    expect(await campaignState()).toEqual(stateBefore);
    expect(await connection.execute(sql`SELECT original_campaign_id FROM retained_fast_v2_benchmarks
      WHERE original_campaign_id=${removal.campaignId}::uuid`)).toEqual([]);
    expect((await removeFinishedFastV2Benchmark(connection, { ...removal, mode: "dry-run" })).proofHash).toBe(dry.proofHash);

    for (const mismatch of [
      { identity: { benchmarkId: `${benchmarkId}-wrong` }, reason: /not the exact finished benchmark/ },
      { identity: { sourceCampaignId: sibling.benchmarkCampaignId }, reason: /not the exact finished benchmark/ },
      { identity: { campaignId: input.sourceCampaignId, sourceCampaignId: sibling.benchmarkCampaignId }, reason: /authentic benchmark provenance|not the exact finished benchmark/ },
      { identity: { campaignId: sibling.benchmarkCampaignId }, reason: /not the exact finished benchmark/ },
    ]) {
      await refuses(removeFinishedFastV2Benchmark(connection, {
        ...removal, ...mismatch.identity, mode: "apply", expectedProofHash: dry.proofHash,
      }), mismatch.reason, "different campaign, benchmark, or source identity");
      expect(await campaignState()).toEqual(stateBefore);
      expect(await inventories(connection, scopes)).toEqual(evidenceBefore);
    }
    // A blob generation cannot be edited in place, including a superseded
    // version. Keep those database guards active while testing stale proofs.
    for (const version of versions) {
      await refuses(connection.transaction(transaction => transaction.execute(sql`
        UPDATE solver_evidence_blobs SET generation=(generation::numeric+1)::text
        WHERE id=${version.blob_id}::uuid
      `)), /blobs are immutable/, `${version.state} blob generation`);
      expect(await campaignState()).toEqual(stateBefore);
      expect(await inventories(connection, scopes)).toEqual(evidenceBefore);
    }
    const refusedAlternatives: Array<{ name: string; change: SQL | SQL[]; error: RegExp; changedScope?: string }> = [
      { name: "changed dry-run fact", change: sql`UPDATE sim_campaigns SET priority=priority+1 WHERE id=${removal.campaignId}::uuid`, error: /proof changed/ },
      { name: "changed pending placeholder", change: sql`UPDATE results SET priority=priority+1 WHERE id=${unclaimedResultIds[0]}::uuid`, error: /proof changed/, changedScope: "results.id" },
      { name: "pending placeholder outside its exact attempt cell", change: sql`UPDATE results SET aoa_deg=aoa_deg+1000
        WHERE id=${unclaimedResultIds[0]}::uuid`, error: /unsettled (results|dependency: results)/ },
      { name: "changed retained media", change: sql`UPDATE result_media SET width=width+1 WHERE result_attempt_id=ANY(${sql.param(rawIds)}::uuid[])`, error: /proof changed/, changedScope: "result_media.result_attempt_id" },
      ...versions.map(version => ({
        name: `changed ${version.state} archive member`,
        // Member rows reject UPDATE; replacement is the supported mutation.
        // The enclosing savepoint restores the exact original path and time.
        change: sql`WITH removed AS (
          DELETE FROM solver_evidence_artifact_members
          WHERE archive_id=${version.id}::uuid AND member_path='evidence_manifest.json'
          RETURNING *
        ) INSERT INTO solver_evidence_artifact_members (archive_id,artifact_id,member_path,"createdAt")
          SELECT archive_id,artifact_id,'proof-changed/'||member_path,"createdAt" FROM removed`,
        error: /proof changed/,
        changedScope: "solver_evidence_artifact_members.archive_id",
      })),
      { name: "live engine", change: sql`UPDATE sim_jobs SET engine_state='running' WHERE id=${jobs[0]}::uuid`, error: /live, foreign or unresolved/ },
      { name: "active attempt", change: sql`UPDATE progressive_cfd_attempts SET outcome='running',finished_at=NULL WHERE sim_job_id=${jobs[0]}::uuid`, error: /live, foreign or unresolved/ },
      { name: "pending result still owned by a terminal job", change: sql`UPDATE results SET sim_job_id=${jobs[0]}::uuid
        WHERE id=${unclaimedResultIds[0]}::uuid`, error: /unsettled (results|dependency: results)/ },
      { name: "pending result with a selected attempt", change: sql`UPDATE results SET current_result_attempt_id=${executions[0].acceptedIds[0]}::uuid
        WHERE id=${executions[0].resultIds[0]}::uuid`, error: /unsettled (results|dependency: results)/ },
      { name: "canonical selection without current pointers", change: [
        sql`INSERT INTO result_reducer_versions (reducer_key,reducer_version,build_id,policy_sha256)
          VALUES (${benchmarkId},'v1','retirement-fixture',${analysisContentHash({})})`,
        sql`INSERT INTO result_interpretations
          (result_id,result_attempt_id,reducer_version_id,source,input_evidence_signature,state,regime,cl,cd,cm)
          SELECT raw.result_id,raw.id,reducer.id,'engine_reported',e.evidence_signature,'accepted','rans_hold',raw.cl,raw.cd,raw.cm
          FROM result_attempts raw JOIN progressive_cfd_evidence e ON e.result_attempt_id=raw.id
          CROSS JOIN result_reducer_versions reducer
          WHERE raw.id=${executions[0].acceptedIds[0]}::uuid AND reducer.reducer_key=${benchmarkId}`,
        sql`INSERT INTO result_canonical_selections
          (result_id,result_attempt_id,result_interpretation_id,selection_namespace,reason)
          SELECT result_id,result_attempt_id,id,${benchmarkId},'Retain an existing selection even without current pointers'
          FROM result_interpretations WHERE result_attempt_id=${executions[0].acceptedIds[0]}::uuid`,
      ], error: /unsettled (results|dependency: results)/ },
      { name: "benchmark evidence reused by another unit", change: sql`INSERT INTO progressive_cfd_evidence_reuses
        (successor_unit_id,source_attempt_token,source_result_attempt_id,source_evidence_signature,source_generation_id,source_execution_recipe_id)
        SELECT ${executions[1].leases[0].id}::uuid,e.attempt_token,e.result_attempt_id,e.evidence_signature,
          ${generationIds[0]}::uuid,a.execution_recipe_id
        FROM progressive_cfd_evidence e JOIN progressive_cfd_attempts a ON a.token=e.attempt_token
        WHERE e.result_attempt_id=${executions[0].acceptedIds[0]}::uuid`,
        // The generation FK is examined before the execution ownership check.
        error: /Unsupported benchmark dependency: progressive_generations:progressive_cfd_evidence_reuses\.source_generation_id/ },
      { name: "pending result owned by a live foreign job", change: sql`WITH owner AS (
        UPDATE sim_jobs SET status='running',engine_state='running' WHERE id=${ordinary.jobId}::uuid RETURNING id
      ) UPDATE results SET sim_job_id=owner.id FROM owner WHERE results.id=${unclaimedResultIds[0]}::uuid`,
        error: /unsettled (results|dependency: results)/ },
      { name: "live exact-cell job without a result pointer", change: sql`UPDATE sim_jobs
        SET status='running',engine_state='running',simulation_preset_revision_id=${executions[0].revisionId}::uuid,
          request_payload=jsonb_set(request_payload,'{aoas}',jsonb_build_array(
            (SELECT aoa_deg FROM results WHERE id=${unclaimedResultIds[0]}::uuid)))
        WHERE id=${ordinary.jobId}::uuid`, error: /unsettled (results|dependency: results)/ },
      { name: "foreign campaign plan", change: sql`UPDATE sim_campaigns SET current_plan_revision_id=${plan.id}::uuid WHERE id=${sibling.benchmarkCampaignId}::uuid`, error: /Foreign campaign/ },
      { name: "foreign condition scope", change: sql`UPDATE campaign_condition_scopes SET source_plan_revision_id=${plan.id}::uuid WHERE condition_id=${condition.id}::uuid`, error: /Foreign condition/ },
    ];
    for (const alternative of refusedAlternatives) {
      await rolledBack(connection, async changed => {
        for (const change of Array.isArray(alternative.change) ? alternative.change : [alternative.change])
          await changed.execute(change);
        const changedEvidence = await inventories(changed, scopes);
        const changedState = await campaignState(changed);
        if (alternative.changedScope) {
          const before = evidenceBefore[alternative.changedScope];
          const after = changedEvidence[alternative.changedScope];
          expect(after.count, alternative.name).toBe(before.count);
          expect(after.sha256, alternative.name).not.toBe(before.sha256);
        }
        await refuses(removeFinishedFastV2Benchmark(changed, {
          ...removal, mode: "apply", expectedProofHash: dry.proofHash,
        }), alternative.error, alternative.name);
        expect(await inventories(changed, scopes)).toEqual(changedEvidence);
        expect(await campaignState(changed)).toEqual(changedState);
        expect(await changed.execute(sql`SELECT original_campaign_id FROM retained_fast_v2_benchmarks
          WHERE original_campaign_id=${removal.campaignId}::uuid`)).toEqual([]);
      });
      expect(await campaignState()).toEqual(stateBefore);
      expect(await inventories(connection, scopes)).toEqual(evidenceBefore);
    }
    // Every rejected alternative restored the reviewed proof, not just row
    // counts. The same signed proof must still authorize the final apply.
    expect((await removeFinishedFastV2Benchmark(connection, { ...removal, mode: "dry-run" })).proofHash).toBe(dry.proofHash);
    for (const list of [listCampaignsFast, listCampaigns])
      expect((await list(connection, { limit: 100 })).items.map(row => row.id)).toContain(removal.campaignId);
    expect(await campaignSummary(connection, removal.campaignId)).toBeTruthy();
    const unrelatedScopes: EvidenceInventoryScope[] = [
      { table: "sim_campaigns", column: "id", ids: [input.sourceCampaignId, sibling.benchmarkCampaignId] },
      { table: "sim_campaign_plan_revisions", column: "campaign_id", ids: [input.sourceCampaignId, sibling.benchmarkCampaignId] },
      { table: "sim_campaign_conditions", column: "campaign_id", ids: [input.sourceCampaignId, sibling.benchmarkCampaignId] },
      { table: "sim_campaign_airfoils", column: "campaign_id", ids: [input.sourceCampaignId, sibling.benchmarkCampaignId] },
      { table: "progressive_generations", column: "campaign_id", ids: [input.sourceCampaignId, sibling.benchmarkCampaignId] },
      { table: "sim_jobs", column: "id", ids: [ordinary.jobId] },
      { table: "results", column: "id", ids: ordinary.resultIds },
      { table: "result_attempts", column: "id", ids: ordinary.rawIds },
      { table: "solver_evidence_artifacts", column: "result_attempt_id", ids: ordinary.rawIds },
      { table: "solver_evidence_archives", column: "result_attempt_id", ids: ordinary.rawIds },
      { table: "solver_evidence_blobs", column: "id", ids: ordinary.blobIds },
      { table: "solver_evidence_artifact_members", column: "archive_id", ids: ordinary.archiveIds },
    ];
    const preservedUnrelated = await inventories(connection, unrelatedScopes);
    const applied = await removeFinishedFastV2Benchmark(connection, { ...removal, mode: "apply", expectedProofHash: dry.proofHash });
    expect(applied).toEqual({ ...dry, mode: "apply", status: "removed" });
    expect(await inventories(connection, scopes)).toEqual(evidenceBefore);
    expect(await connection.execute(sql`SELECT id,status,sim_job_id,engine_job_id,
      current_result_attempt_id,current_result_interpretation_id,current_canonical_selection_id
      FROM results WHERE id=ANY(${sql.param(unclaimedResultIds)}::uuid[]) ORDER BY id`)).toEqual(unclaimedRows);
    expect(await inventories(connection, unrelatedScopes)).toEqual(preservedUnrelated);
    expect(await connection.execute(sql`SELECT id FROM sim_campaigns WHERE id=${removal.campaignId}::uuid`)).toEqual([]);
    for (const table of [
      "sim_campaign_conditions", "sim_campaign_airfoils", "sim_campaign_progress",
      "sim_campaign_lifecycle_events", "campaign_catalog_boundaries", "campaign_catalog_snapshot",
      "campaign_profile_expansions", "progressive_scope_requests", "campaign_progressive_execution_policies",
      "progressive_cfd_claim_turns",
    ]) expect(await connection.execute(sql`SELECT campaign_id FROM ${sql.identifier(table)}
      WHERE campaign_id=${removal.campaignId}::uuid`), table).toEqual([]);
    expect(await connection.execute(sql`SELECT id FROM sim_jobs WHERE campaign_id=${removal.campaignId}::uuid`)).toEqual([]);
    for (const table of ["progressive_generations", "sim_campaign_plan_revisions"])
      expect(await connection.execute(sql`SELECT campaign_id,retained_benchmark_campaign_id FROM ${sql.identifier(table)}
        WHERE retained_benchmark_campaign_id=${removal.campaignId}::uuid`))
        .toEqual(Array.from({ length: table === "progressive_generations" ? 2 : 1 }, () => ({
          campaign_id: null, retained_benchmark_campaign_id: removal.campaignId,
        })));
    for (const list of [listCampaignsFast, listCampaigns]) {
      const ids = (await list(connection, { limit: 100 })).items.map(row => row.id);
      expect(ids).not.toContain(removal.campaignId);
      expect(ids).toEqual(expect.arrayContaining([input.sourceCampaignId, sibling.benchmarkCampaignId]));
    }
    await expect(campaignSummary(connection, removal.campaignId)).rejects.toThrow(/not found|does not exist/i);
    expect(await readFastV2BenchmarkReport(connection, removal.campaignId)).toEqual(reportBefore);
    expect(await readProgressiveFitSource(connection, String(prediction.prediction_id))).toEqual(fitBefore);
    expect(await readPublic()).toEqual(publicBefore);
    const flags = await connection.execute(sql`SELECT raw.id,raw.valid_for_polar,raw.status,
      ${progressiveBenchmarkAttemptSql(sql`raw.id`)} AS benchmark
      FROM result_attempts raw WHERE raw.id=ANY(${sql.param([...rawIds, ...ordinary.rawIds])}::uuid[]) ORDER BY raw.id`);
    expect(flags.filter(row => row.benchmark).map(row => row.id).sort()).toEqual([...rawIds].sort());
    expect(flags.filter(row => !row.benchmark).map(row => row.id).sort()).toEqual([...ordinary.rawIds].sort());
    for (const rejected of executions.flatMap(row => row.rejectedIds))
      expect(flags.find(row => row.id === rejected)).toMatchObject({ valid_for_polar: false, status: "failed", benchmark: true });
    const [audit] = await connection.execute(sql`SELECT benchmark_id,source_campaign_id,proof_hash,proof,
      retained_at IS NOT NULL AS dated,database_actor=current_user AS attributed,
      encode(sha256(convert_to(proof::text,'UTF8')),'hex') AS actual_hash
      FROM retained_fast_v2_benchmarks WHERE original_campaign_id=${removal.campaignId}::uuid`);
    expect(audit).toMatchObject({ benchmark_id: benchmarkId, source_campaign_id: input.sourceCampaignId,
      proof_hash: dry.proofHash, actual_hash: dry.proofHash, dated: true, attributed: true,
      proof: { version: 1, benchmarkId, sourceCampaignId: input.sourceCampaignId,
        campaign: { id: removal.campaignId, name: `Fast-v2 benchmark ${benchmarkId}`, status: "attention" },
        plans: [expect.objectContaining({ id: plan.id, campaign_id: removal.campaignId })],
        ids: { plans: [plan.id], generations: expect.arrayContaining(generationIds),
          jobs: expect.arrayContaining(jobs), resultAttempts: expect.arrayContaining(rawIds),
          results: expect.arrayContaining(resultIds), evidenceArchives: [...archiveIds].sort(),
          evidenceBlobs: [...blobIds].sort(), unclaimedPendingResults: [...unclaimedResultIds].sort() },
        dependencies: dry.dependencies, retained: dry.retained } });
    for (const mutation of [
      sql`UPDATE retained_fast_v2_benchmarks SET proof_hash=${"0".repeat(64)} WHERE original_campaign_id=${removal.campaignId}::uuid`,
      sql`DELETE FROM retained_fast_v2_benchmarks WHERE original_campaign_id=${removal.campaignId}::uuid`,
      sql`UPDATE progressive_generations SET benchmark_only=false WHERE retained_benchmark_campaign_id=${removal.campaignId}::uuid`,
      sql`DELETE FROM progressive_generations WHERE retained_benchmark_campaign_id=${removal.campaignId}::uuid`,
      sql`UPDATE sim_campaign_plan_revisions SET plan='{}'::jsonb WHERE retained_benchmark_campaign_id=${removal.campaignId}::uuid`,
    ]) await refuses(connection.transaction(transaction => transaction.execute(mutation)), /immutable/, "retained owner and scientific identity cannot change");
    for (const generationId of generationIds) await advanceGeneration(connection, generationId);
    expect(await inventories(connection, scopes)).toEqual(evidenceBefore);
    await expect(launchFastV2Benchmark(connection, launchInput)).rejects.toThrow(/removed.*cannot be relaunched/);
    for (const identity of [
      { id: removal.campaignId, key: `another-benchmark:${benchmarkId}` },
      { id: randomUUID(), key: `fast-v2-benchmark:${benchmarkId}` },
    ]) await refuses(
      connection.transaction(transaction => transaction.execute(sql`INSERT INTO sim_campaigns
        (id,slug,name,idempotency_key) VALUES(${identity.id}::uuid,${`restored-${identity.id}`},'recreated benchmark',${identity.key})`)),
      /cannot be recreated/,
      "original campaign UUID and original benchmark key are independently reserved",
    );
  });
}

async function rolledBackSerializable(db: DB, verify: (connection: DB) => Promise<void>) {
  const rollback = new Error("Restore complete benchmark-retirement fixture, including immutable retained ownership");
  const reason = await db.transaction(async transaction => {
    await verify(transaction as unknown as DB);
    throw rollback;
  }, { isolationLevel: "serializable" }).catch((failure: unknown) => failure);
  if (reason !== rollback) throw reason ?? new Error("Benchmark retirement fixture committed unexpectedly");
}
