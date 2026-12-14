import { randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { readFile } from "node:fs/promises";
import { delimiter } from "node:path";
import { fileURLToPath } from "node:url";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { expect, it, vi } from "vitest";
import { createClient } from "../src/client";
import {
  analysisContentHash,
  type AnalysisPhysical,
} from "../src/analysis-target";
import { createAttemptServerDependencyVerifier } from "../src/attempt-evidence-dependency-verifier";
import { type AttemptEvidenceArchiveReader } from "../src/attempt-evidence-reader";
import {
  restoreAttemptEvidence,
  setAttemptEvidenceStoragePolicy,
} from "../src/attempt-evidence-projection";
import {
  claimProgressivePolarFit,
  deriveProgressiveFitHistories,
  PROGRESSIVE_FIT_HISTORY_OVERFLOW_ERROR,
  invalidateProgressiveFitPolicy,
  readHistoricalProgressiveFit,
  readProgressiveFitSource,
  storeProgressivePolarFit,
} from "../src/progressive-polar-cache";
import { progressivePredictionFixture } from "../test-support/progressive-prediction";
import { AttemptEvidenceStore } from "../../../apps/sweeper/src/attempt-evidence-store";
import {
  buildProgressiveFitRequest,
  progressiveFitEngineRequest,
  runProgressiveFitBatch,
} from "../../../apps/sweeper/src/progressive-fitting";
import {
  createSettlementFixture,
  seedInlineSettledHistory,
  seedSettledHistory,
} from "../../../apps/sweeper/test-support/attempt-settlement-fixture";
import { settleAttemptEvidenceHistory } from "../../../apps/sweeper/src/attempt-evidence-settlement";
import {
  apiAttemptEvidenceReader,
  readApiAttemptEvidenceForApp,
} from "../../../apps/api/src/attempt-evidence-reader";
import { env } from "../../../apps/api/src/env";
import type {
  ProgressivePolarFitRequest,
  ProgressivePolarFitResponse,
} from "../../engine-client/src/progressive-polar";

const root = new URL("../../../", import.meta.url);

type ClaimPlan = {
  "Node Type": string;
  "Relation Name"?: string;
  "Actual Loops": number;
  "Actual Rows": number;
  "Rows Removed by Filter"?: number;
  Plans?: ClaimPlan[];
};

function planNodes(plan: ClaimPlan): ClaimPlan[] {
  return [plan, ...(plan.Plans ?? []).flatMap(planNodes)];
}

/** Inspect the actual locking query in the same disposable transaction. The
 * EXPLAIN takes only this transaction's own locks and never consumes a lease. */
function inspectFitClaims(db: ReturnType<typeof createClient>["db"], plans: ClaimPlan[]): typeof db {
  return new Proxy(db, {
    get(target, property) {
      if (property === "transaction")
        return (callback: (connection: typeof db) => Promise<unknown>) =>
          target.transaction((tx) => callback(inspectFitClaims(tx as unknown as typeof db, plans)));
      if (property === "execute")
        return async (query: SQL) => {
          if (new PgDialect().sqlToQuery(query).sql.includes("SELECT work.prediction_id, work.source_version, work.attempts")) {
            const [row] = await target.execute(sql`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${query}`);
            plans.push((row["QUERY PLAN"] as Array<{ Plan: ClaimPlan }>)[0].Plan);
          }
          return target.execute(query);
        };
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}

function fit(request: ProgressivePolarFitRequest): ProgressivePolarFitResponse {
  return JSON.parse(
    execFileSync(
      process.env.XFOILFOAM_PYTHON ?? process.env.PYTHON ?? "python3",
      [
        fileURLToPath(
          new URL("tests/progressive_fit_gateway_fixture.py", root),
        ),
      ],
      {
        cwd: fileURLToPath(root),
        encoding: "utf8",
        input: JSON.stringify(progressiveFitEngineRequest(request)),
        timeout: 30_000,
        env: {
          ...process.env,
          PYTHONPATH: [
            fileURLToPath(new URL("src", root)),
            process.env.PYTHONPATH,
          ]
            .filter(Boolean)
            .join(delimiter),
        },
      },
    ),
  );
}

async function createFitReadModelTables(db: ReturnType<typeof createClient>["db"]) {
  for (const name of [
    "calculation_epochs",
    "neuralfoil_predictions",
    "progressive_generation_targets",
    "result_review_verdicts",
    "progressive_polar_models",
    "progressive_polar_geometry_verifications",
    "progressive_polar_fit_work",
  ]) {
    await db.execute(
      sql`CREATE TABLE ${sql.identifier(name)} AS TABLE public.${sql.identifier(name)} WITH NO DATA`,
    );
  }
  await db.execute(sql`ALTER TABLE progressive_polar_models ADD PRIMARY KEY(id)`);
  await db.execute(
    sql`ALTER TABLE progressive_polar_model_evidence ADD PRIMARY KEY(model_id,result_attempt_id)`,
  );
  await db.execute(
    sql`ALTER TABLE progressive_polar_geometry_verifications ADD PRIMARY KEY(model_id,policy_version)`,
  );
  for (const name of [
    "0210_stopped_progressive_attempt_history.sql",
    "0211_progressive_attempt_receipt_sources.sql",
  ]) {
    const body = await readFile(new URL(`../migrations/${name}`, import.meta.url), "utf8");
    for (const statement of body
      .split("--> statement-breakpoint")
      .filter((part) => part.trim()))
      await db.execute(sql.raw(statement));
  }
}

it("derives and replays a complete over-budget steady history joint fit", async () => {
  const fixture = await createSettlementFixture();
  const { db } = fixture;
  try {
    await createFitReadModelTables(db);
    const seeded = [] as Array<{ attemptId: string; resultId: string; jobId: string }>;
    const count = 2000;
    for (let index = 0; index < 17; index++) {
      const row = await seedInlineSettledHistory(db);
      const [stored] = await db.execute(
        sql`SELECT evidence_payload FROM result_attempts WHERE id=${row.attemptId}`,
      );
      const payload = structuredClone(stored.evidence_payload as Record<string, any>);
      const steady = payload.steady_history;
      const values = Array.from({ length: count }, (_, sample) => 0.6 + Math.sin(sample * 0.017) / 100);
      payload.steady_history = {
        ...steady,
        iterations: Array.from({ length: count }, (_, sample) => sample),
        cl: values,
        cd: values.map((value) => Number((value / 40).toFixed(12))),
        cm: values.map((value) => Number((-value / 20).toFixed(12))),
        window: { start_iter: 1733, end_iter: 1999 },
      };
      await db.execute(
        sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(payload)}::jsonb WHERE id=${row.attemptId}`,
      );
      seeded.push(row);
    }
    const target = analysisContentHash("over-budget joint fit fixture");
    const epoch = randomUUID();
    const generation = randomUUID();
    const work = randomUUID();
    const physical = {
      branch: "increasing",
      geometry: [[1, 0], [0, 0], [1, 0]],
      derived: { reynolds: 100000, mach: 0.03 },
      transition: { nCrit: 9, upper: 1, lower: 1 },
      boundary: { sandGrainHeight: 0 },
    } as AnalysisPhysical;
    const prediction = progressivePredictionFixture({
      targetId: target,
      angles: [-2, 0, 2],
      physical,
      recipes: { neuralfoil: {} } as Parameters<typeof progressivePredictionFixture>[0]["recipes"],
    });
    const predictionId = analysisContentHash(prediction);
    await db.execute(sql`INSERT INTO calculation_epochs(id,current) VALUES (${epoch},true)`);
    await db.execute(sql`INSERT INTO polar_analysis_targets(id,physical) VALUES(${target},${JSON.stringify(physical)}::jsonb)`);
    await db.execute(sql`INSERT INTO neuralfoil_predictions(id,epoch_id,target_id,payload) VALUES(${predictionId},${epoch},${target},${JSON.stringify(prediction)}::jsonb)`);
    await db.execute(sql`INSERT INTO progressive_generations(id,epoch_id,benchmark_only) VALUES (${generation},${epoch},false)`);
    await db.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,recipes) VALUES (${generation},${target},'{}')`);
    await db.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage) VALUES(${work},${generation},${target},2)`);
    for (const row of seeded) {
      const unit = randomUUID();
      const token = randomUUID();
      const [stored] = await db.execute(sql`SELECT evidence_payload FROM result_attempts WHERE id=${row.attemptId}`);
      await db.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg) VALUES(${unit},${work},0)`);
      await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,sim_job_id,outcome) VALUES(${token},${unit},${row.jobId},'complete')`);
      await db.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature)
        VALUES(${token},${row.attemptId},${analysisContentHash(stored.evidence_payload)})`);
    }
    await db.execute(sql`INSERT INTO progressive_polar_fit_work(prediction_id,source_version,state,attempts) VALUES(${predictionId},1,'pending',0)`);

    const lease = await claimProgressivePolarFit(db, {
      owner: "over-budget-fit",
      leaseSeconds: 120,
      predictionId,
    });
    if (!lease) throw new Error("Expected the over-budget joint fit lease");
    const request = buildProgressiveFitRequest(lease);
    const wireHistories = request.histories as Array<ProgressivePolarFitRequest["histories"][number] & { sample_offset?: number }>;
    expect(wireHistories).toHaveLength(17);
    expect(wireHistories.every((history) => history.coordinate.length === 267)).toBe(true);
    expect(wireHistories.every((history) => history.sample_offset === 1733)).toBe(true);
    const originalRequestHash = analysisContentHash(request);
    const engineRequest = progressiveFitEngineRequest(request);
    expect(engineRequest.histories.every((history) => !("sample_offset" in history))).toBe(true);
    expect(analysisContentHash(request)).toBe(originalRequestHash);
    const response = fit(request);

    const offsetTampered = structuredClone(request) as typeof request & {
      histories: Array<ProgressivePolarFitRequest["histories"][number] & { sample_offset?: number }>;
    };
    offsetTampered.histories[0].sample_offset = 1732;
    await expect(storeProgressivePolarFit(db, lease, offsetTampered, response)).rejects.toThrow("sample offset");
    const sampleTampered = structuredClone(request);
    sampleTampered.histories[0].coordinate[0] += 1;
    await expect(storeProgressivePolarFit(db, lease, sampleTampered, response)).rejects.toThrow("immutable source");
    const windowTampered = structuredClone(request);
    windowTampered.histories[0].informative_start += 1;
    await expect(storeProgressivePolarFit(db, lease, windowTampered, response)).rejects.toThrow("immutable payload");

    const modelId = await storeProgressivePolarFit(db, lease, request, response);
    const [storedModel] = await db.execute(sql`SELECT request FROM progressive_polar_models WHERE id=${modelId}`);
    const manifest = storedModel.request as { histories: Array<Record<string, unknown>> };
    expect(manifest.histories.every((history) => history.sample_count === count)).toBe(true);
    expect(manifest.histories.every((history) => history.sample_offset === 1733)).toBe(true);
    expect(manifest.histories.every((history) => history.coordinate === undefined && history.coefficients === undefined)).toBe(true);

    const replay = await readHistoricalProgressiveFit(db, modelId);
    expect(replay.request.histories).toHaveLength(17);
    expect((replay.request.histories[0] as typeof wireHistories[number]).sample_offset).toBe(1733);
    expect(progressiveFitEngineRequest(replay.request)).toEqual(engineRequest);
    expect(fit(replay.request)).toEqual(response);

    // Exercise the real worker call, then replay its retained request through
    // the same Python gateway. Only the transport copy loses sample_offset.
    await invalidateProgressiveFitPolicy(db, "over-budget-transport-replay", { preserveCurrent: false });
    const engineCall = vi.fn(async (wire: ProgressivePolarFitRequest) => {
      expect(wire.histories.every((history) => !("sample_offset" in history))).toBe(true);
      expect({ ...wire, lease_token: request.lease_token }).toEqual(engineRequest);
      return fit(wire);
    });
    const delivery = await runProgressiveFitBatch(
      db,
      { fitProgressivePolar: engineCall },
      "over-budget-transport",
      {
        requireSweeperEnabled: false,
        archiveReader: { read: async () => { throw new Error("Inline transport fixture must not read an archive"); } },
      },
    );
    expect(delivery).toEqual({ claimed: 1, stored: 1, errors: [] });
    expect(engineCall).toHaveBeenCalledTimes(1);
    const [delivered] = await db.execute(sql`SELECT model_id FROM progressive_polar_fit_work WHERE prediction_id=${predictionId}`);
    const deliveredReplay = await readHistoricalProgressiveFit(db, String(delivered.model_id));
    expect(deliveredReplay.request.histories.every((history) =>
      (history as typeof wireHistories[number]).sample_offset === 1733,
    )).toBe(true);
    expect(progressiveFitEngineRequest(deliveredReplay.request)).toEqual(engineCall.mock.calls[0][0]);
    expect(fit(deliveredReplay.request)).toEqual(deliveredReplay.response);
    expect(analysisContentHash(request)).toBe(originalRequestHash);

    const fullTime = {
      t: Array.from({ length: count }, (_, sample) => sample),
      cl: Array.from({ length: count }, () => 0.6),
      cd: Array.from({ length: count }, () => 0.015),
      cm: Array.from({ length: count }, () => -0.03),
    };
    const irreducible = Array.from({ length: 17 }, (_, index) => {
      const { sample_offset: _sampleOffset, ...wireHistory } = wireHistories[index];
      return {
        history: {
          ...wireHistory,
          observation: { ...wireHistory.observation, attempt_id: `physical-${index}` },
          coordinate_kind: "physical_time" as const,
          artifact_sha256: analysisContentHash(fullTime),
          informative_start: 0,
          coordinate: [],
          coefficients: [],
        },
        payload: { force_history: fullTime },
      };
    });
    expect(() => deriveProgressiveFitHistories(irreducible)).toThrow(PROGRESSIVE_FIT_HISTORY_OVERFLOW_ERROR);
  } finally {
    await fixture.close();
  }
}, 120_000);

it("rebuilds and historically replays a receipt-bearing fitted history across shorten and restore", async () => {
  const fixture = await createSettlementFixture();
  const observer = createClient({ max: 1 });
  const { db } = fixture;
  const oldBucket = env.evidenceBucket;
  try {
    // Use the existing isolated storage schema and its real archive/settlement fixture.
    // These additional read-model tables and keys stay inside that namespace.
    for (const name of [
      "calculation_epochs",
      "neuralfoil_predictions",
      "progressive_generation_targets",
      "result_review_verdicts",
      "progressive_polar_models",
      "progressive_polar_geometry_verifications",
      "progressive_polar_fit_work",
      "sim_campaigns",
    ]) {
      await db.execute(
        sql`CREATE TABLE ${sql.identifier(name)} AS TABLE public.${sql.identifier(name)} WITH NO DATA`,
      );
    }
    await db.execute(
      sql`ALTER TABLE progressive_polar_models ADD PRIMARY KEY(id)`,
    );
    await db.execute(
      sql`ALTER TABLE progressive_polar_model_evidence ADD PRIMARY KEY(model_id,result_attempt_id)`,
    );
    await db.execute(
      sql`ALTER TABLE progressive_polar_geometry_verifications ADD PRIMARY KEY(model_id,policy_version)`,
    );
    for (const name of [
      "0210_stopped_progressive_attempt_history.sql",
      "0211_progressive_attempt_receipt_sources.sql",
    ]) {
      const body = await readFile(
        new URL(`../migrations/${name}`, import.meta.url),
        "utf8",
      );
      for (const statement of body
        .split("--> statement-breakpoint")
        .filter((part) => part.trim()))
        await db.execute(sql.raw(statement));
    }
    const seeded = await seedSettledHistory(db);
    const { attemptId, resultId, jobId, archive, store } = seeded;
    const target = analysisContentHash("scientific fit fixture");
    const epoch = randomUUID(),
      generation = randomUUID(),
      work = randomUUID(),
      unit = randomUUID(),
      token = randomUUID();
    const physical = {
      branch: "increasing",
      geometry: [
        [1, 0],
        [0, 0],
        [1, 0],
      ],
      derived: { reynolds: 100000, mach: 0.03 },
      transition: { nCrit: 9, upper: 1, lower: 1 },
      boundary: { sandGrainHeight: 0 },
    } as AnalysisPhysical;
    const prediction = progressivePredictionFixture({
      targetId: target,
      angles: [-2, 0, 2],
      physical,
      recipes: { neuralfoil: {} } as Parameters<
        typeof progressivePredictionFixture
      >[0]["recipes"],
    });
    const predictionId = analysisContentHash(prediction);
    const [attempt] = await db.execute(
      sql`SELECT evidence_payload FROM result_attempts WHERE id=${attemptId}`,
    );
    const signature = analysisContentHash(attempt.evidence_payload);
    await db.execute(
      sql`UPDATE sim_jobs SET engine_job_id=${`local:${jobId}`} WHERE id=${jobId}`,
    );
    await db.execute(
      sql`UPDATE results SET aoa_deg=0,current_result_attempt_id=${attemptId} WHERE id=${resultId}`,
    );
    await db.execute(
      sql`INSERT INTO calculation_epochs(id,current) VALUES (${epoch},true)`,
    );
    await db.execute(
      sql`INSERT INTO polar_analysis_targets(id,physical) VALUES(${target},${JSON.stringify(physical)}::jsonb)`,
    );
    await db.execute(
      sql`INSERT INTO neuralfoil_predictions(id,epoch_id,target_id,payload) VALUES(${predictionId},${epoch},${target},${JSON.stringify(prediction)}::jsonb)`,
    );
    await db.execute(
      sql`INSERT INTO progressive_generations(id,epoch_id,benchmark_only) VALUES (${generation},${epoch},false)`,
    );
    await db.execute(
      sql`INSERT INTO progressive_generation_targets(generation_id,target_id,recipes) VALUES (${generation},${target},'{}')`,
    );
    await db.execute(
      sql`INSERT INTO progressive_work(id,generation_id,target_id,stage) VALUES(${work},${generation},${target},2)`,
    );
    await db.execute(
      sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg) VALUES(${unit},${work},0)`,
    );
    await db.execute(
      sql`INSERT INTO progressive_cfd_attempts(token,unit_id,sim_job_id,outcome) VALUES(${token},${unit},${jobId},'complete')`,
    );
    await db.execute(
      sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature) VALUES(${token},${attemptId},${signature})`,
    );
    await db.execute(
      sql`INSERT INTO result_classifications(id,result_attempt_id,state,reasons,classifier_version) VALUES(${randomUUID()},${attemptId},'accepted','{}','fixture')`,
    );
    await db.execute(
      sql`INSERT INTO progressive_polar_fit_work(prediction_id,source_version,state,attempts) VALUES(${predictionId},1,'pending',0)`,
    );

    const readObject = store.read.bind(store);
    const [session] = await db.execute(sql`SELECT pg_backend_pid() AS pid`);
    const read = vi.fn<AttemptEvidenceArchiveReader["read"]>(
      async (identity, signal) => {
        // An observer sees the real one-connection fit pool between statements.
        const [activity] = await observer.db.execute(
          sql`SELECT state,xact_start FROM pg_stat_activity WHERE pid=${session.pid}`,
        );
        expect(activity).toMatchObject({ state: "idle", xact_start: null });
        expect(identity).toMatchObject({
          attemptId,
          resultId,
          simJobId: jobId,
          generation: archive.generation,
        });
        return readObject(identity, signal);
      },
    );
    const reader = { read };
    const acquire = async () => {
      const lease = await claimProgressivePolarFit(db, {
        owner: "archive-fit",
        leaseSeconds: 120,
        predictionId,
        archiveReader: reader,
      });
      if (!lease) throw new Error("Expected the isolated scientific fit lease");
      return lease;
    };
    const hot = await acquire();
    const original = buildProgressiveFitRequest(hot);
    expect(original.histories.map((h) => h.observation.attempt_id)).toEqual([
      attemptId,
    ]);
    expect(original.histories[0].coordinate.length).toBe(1600);
    const expected = fit(original);
    const modelId = await storeProgressivePolarFit(db, hot, original, expected);
    expect(read).not.toHaveBeenCalled();

    await db.execute(sql`UPDATE progressive_polar_fit_work SET state='pending',model_id=NULL WHERE prediction_id=${predictionId}`);
    try {
      await observer.db.transaction(async lock => {
        await lock.execute(sql`SET LOCAL search_path=${sql.identifier(fixture.namespace)},public`);
        await lock.execute(sql`SELECT prediction_id FROM progressive_polar_fit_work WHERE prediction_id=${predictionId} FOR UPDATE`);
        expect(await claimProgressivePolarFit(db, {
          owner: "contended-fit", leaseSeconds: 120, predictionId, requireCfdEvidence: true, archiveReader: reader,
        })).toBeNull();
      });
    } finally {
      await db.execute(sql`UPDATE progressive_polar_fit_work SET state='ready',model_id=${modelId} WHERE prediction_id=${predictionId}`);
    }

    const rollbackScope = new Error("Restore verified fit after scope admission checks");
    await db.transaction(async tx => {
      const scoped = tx as unknown as typeof db;
      const plans: ClaimPlan[] = [];
      const acquireScoped = (overrides: Partial<Parameters<typeof claimProgressivePolarFit>[1]> = {}) => claimProgressivePolarFit(inspectFitClaims(scoped, plans), {
        owner: "scoped-fit", leaseSeconds: 120, predictionId, requireCfdEvidence: true, archiveReader: reader, ...overrides,
      });
      const evidenceScans = () => tx.execute(sql`SELECT relname,seq_scan,seq_tup_read,idx_scan,idx_tup_fetch
        FROM pg_stat_xact_user_tables WHERE relid IN
          ('progressive_cfd_evidence'::regclass,'progressive_cfd_evidence_reuses'::regclass) ORDER BY relname`);
      const before = await evidenceScans();
      expect(await acquireScoped()).toBeNull();
      expect(await evidenceScans(), "Ready fits must not scan evidence during admission").toEqual(before);
      await tx.execute(sql`UPDATE progressive_polar_fit_work SET model_id=NULL WHERE prediction_id=${predictionId}`);
      const missingModel = await acquireScoped();
      expect(missingModel?.source.signature).toBe(hot.source.signature);
      const leased = await evidenceScans();
      expect(await acquireScoped()).toBeNull();
      expect(await evidenceScans(), "Unexpired fit leases must not scan evidence during admission").toEqual(leased);
      await tx.execute(sql`UPDATE progressive_polar_fit_work SET lease_until=clock_timestamp()-interval '1 second'
        WHERE prediction_id=${predictionId}`);
      expect((await acquireScoped())?.source.signature).toBe(hot.source.signature);

      // Model production's join indexes on the otherwise unindexed CTAS tables.
      for (const [table, columns] of [
        ["progressive_work", ["id"]], ["progressive_work", ["target_id", "generation_id", "stage"]],
        ["progressive_generations", ["id"]], ["progressive_generation_targets", ["generation_id", "target_id"]],
        ["progressive_cfd_units", ["id"]], ["progressive_cfd_units", ["work_id", "aoa_deg"]],
        ["progressive_cfd_attempts", ["token"]], ["progressive_cfd_attempts", ["unit_id"]],
        ["progressive_cfd_evidence", ["attempt_token", "result_attempt_id"]],
        ["neuralfoil_predictions", ["id"]], ["progressive_polar_fit_work", ["prediction_id"]],
      ] as const)
        await tx.execute(sql`CREATE INDEX ON ${sql.identifier(table)} (${sql.join(columns.map(column => sql.identifier(column)), sql`,`)})`);
      const campaignId = randomUUID(), revisionId = randomUUID();
      await tx.execute(sql`INSERT INTO sim_campaigns(id,status,current_plan_revision_id) VALUES(${campaignId},'active',${revisionId})`);
      await tx.execute(sql`UPDATE progressive_generations SET campaign_id=${campaignId},plan_revision_id=${revisionId},status='active'
        WHERE id=${generation}`);
      await tx.execute(sql`CREATE TEMP TABLE fit_acquisition_background ON COMMIT DROP AS
        SELECT ordinal,gen_random_uuid() AS work_id,gen_random_uuid() AS unit_id,gen_random_uuid() AS token,
          gen_random_uuid() AS successor_work_id,gen_random_uuid() AS successor_unit_id,
          encode(sha256(convert_to('fit-acquisition-target-'||ordinal,'UTF8')),'hex') AS target_id,
          encode(sha256(convert_to('fit-acquisition-prediction-'||ordinal,'UTF8')),'hex') AS prediction_id
        FROM generate_series(1,512) ordinal`);
      await tx.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,recipes)
        SELECT ${generation}::uuid,target_id,'{}'::jsonb FROM fit_acquisition_background`);
      await tx.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage)
        SELECT work_id,${generation}::uuid,target_id,2 FROM fit_acquisition_background`);
      await tx.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg)
        SELECT unit_id,work_id,0 FROM fit_acquisition_background`);
      await tx.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,outcome)
        SELECT token,unit_id,'complete' FROM fit_acquisition_background`);
      await tx.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature)
        SELECT token,gen_random_uuid(),${signature} FROM fit_acquisition_background`);
      await tx.execute(sql`ANALYZE progressive_work,progressive_generations,progressive_generation_targets,
        progressive_cfd_units,progressive_cfd_attempts,progressive_cfd_evidence,neuralfoil_predictions,progressive_polar_fit_work`);
      const resetClaim = () => tx.execute(sql`UPDATE progressive_polar_fit_work SET state='pending',attempts=0,
        lease_token=NULL,lease_owner=NULL,lease_until=NULL WHERE prediction_id=${predictionId}`);
      const currentOnly = { requireCfdEvidence: false, currentCampaignEvidenceOnly: true };
      await resetClaim();
      expect((await acquireScoped(currentOnly))?.predictionId).toBe(predictionId);
      const sourceReads = planNodes(plans.at(-1)!).filter(node => node["Relation Name"] === "progressive_cfd_evidence");
      expect(sourceReads.length).toBeGreaterThan(0);
      expect(sourceReads.reduce((sum,node) => sum + node["Actual Loops"] *
        (node["Actual Rows"] + (node["Rows Removed by Filter"] ?? 0)),0)).toBeLessThan(512);
      await resetClaim();
      await tx.execute(sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${generation}`);
      expect(await acquireScoped(currentOnly)).toBeNull();
      expect((await acquireScoped())?.predictionId).toBe(predictionId);
      await resetClaim();
      await tx.execute(sql`UPDATE progressive_generations SET status='active',benchmark_only=true WHERE id=${generation}`);
      expect(await acquireScoped()).toBeNull();
      await tx.execute(sql`UPDATE progressive_generations SET benchmark_only=false WHERE id=${generation}`);

      // Only reuse can admit this target after the original epoch retires.
      const successorGeneration = randomUUID(), successorWork = randomUUID(), successorUnit = randomUUID();
      await tx.execute(sql`UPDATE progressive_generations SET epoch_id=${randomUUID()} WHERE id=${generation}`);
      await tx.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,status,benchmark_only)
        VALUES(${successorGeneration},${epoch},${campaignId},${revisionId},'active',false)`);
      await tx.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,recipes)
        SELECT ${successorGeneration}::uuid,target_id,'{}'::jsonb FROM fit_acquisition_background
        UNION ALL SELECT ${successorGeneration}::uuid,${target},'{}'::jsonb`);
      await tx.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage)
        VALUES(${successorWork},${successorGeneration},${target},2)`);
      await tx.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg) VALUES(${successorUnit},${successorWork},0)`);
      await tx.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage)
        SELECT successor_work_id,${successorGeneration}::uuid,target_id,2 FROM fit_acquisition_background WHERE ordinal<=61`);
      await tx.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg)
        SELECT successor_unit_id,successor_work_id,0 FROM fit_acquisition_background WHERE ordinal<=61`);
      await tx.execute(sql`INSERT INTO progressive_cfd_evidence_reuses(successor_unit_id,source_attempt_token,
        source_result_attempt_id,source_generation_id,source_evidence_signature)
        SELECT background.successor_unit_id,background.token,receipt.result_attempt_id,${generation}::uuid,${signature}
        FROM fit_acquisition_background background JOIN progressive_cfd_evidence receipt ON receipt.attempt_token=background.token
        WHERE background.ordinal<=61`);
      await tx.execute(sql`INSERT INTO progressive_cfd_evidence_reuses(successor_unit_id,source_attempt_token,
        source_result_attempt_id,source_generation_id,source_evidence_signature)
        VALUES(${successorUnit},${token},${attemptId},${generation},${signature})`);
      expect((await acquireScoped(currentOnly))?.predictionId).toBe(predictionId);
      await resetClaim();
      await tx.execute(sql`UPDATE progressive_generations SET benchmark_only=true WHERE id=${generation}`);
      expect(await acquireScoped()).toBeNull();
      await tx.execute(sql`UPDATE progressive_generations SET benchmark_only=false WHERE id=${generation}`);
      await tx.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${randomUUID()} WHERE id=${campaignId}`);
      expect(await acquireScoped(currentOnly)).toBeNull();
      expect((await acquireScoped())?.predictionId).toBe(predictionId);
      await tx.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${revisionId} WHERE id=${campaignId}`);
      await resetClaim();

      // More than a common candidate-prefix limit precedes the eligible tail.
      // None has direct evidence in this epoch or a reuse; the shared reuse set
      // must run only once, without hiding the later eligible prediction.
      await tx.execute(sql`INSERT INTO neuralfoil_predictions(id,epoch_id,target_id,payload)
        SELECT prediction_id,${epoch}::uuid,target_id,'{}'::jsonb FROM fit_acquisition_background WHERE ordinal>61`);
      await tx.execute(sql`INSERT INTO progressive_polar_fit_work(prediction_id,source_version,state,attempts,updated_at)
        SELECT prediction_id,1,'pending',0,clock_timestamp()-interval '1 day' FROM fit_acquisition_background WHERE ordinal>61`);
      await tx.execute(sql`UPDATE progressive_polar_fit_work SET updated_at=clock_timestamp() WHERE prediction_id=${predictionId}`);
      await tx.execute(sql`ANALYZE neuralfoil_predictions,progressive_polar_fit_work,progressive_cfd_evidence_reuses`);
      expect((await acquireScoped({ ...currentOnly, predictionId: undefined }))?.predictionId).toBe(predictionId);
      const reuseReads = planNodes(plans.at(-1)!).filter(node => node["Relation Name"] === "progressive_cfd_evidence_reuses");
      expect(reuseReads.length).toBeGreaterThan(0);
      expect(reuseReads.every(node => node["Actual Loops"] === 1)).toBe(true);
      throw rollbackScope;
    }).then(
      () => { throw new Error("Expected scope admission checks to roll back"); },
      (error: unknown) => {
        // Preserve the original assertion and its diff instead of replacing it
        // with a failed identity comparison against the rollback sentinel.
        if (error !== rollbackScope) throw error;
      },
    );

    vi.spyOn(apiAttemptEvidenceReader, "read").mockImplementation(
      store.read.bind(store),
    );
    env.evidenceBucket = "fixture";
    await setAttemptEvidenceStoragePolicy(db, {
      enabled: true,
      consumerContractVersion: 1,
      receiptBearing: true,
    });
    await settleAttemptEvidenceHistory(
      db,
      {
        store,
        readApp: (request) => readApiAttemptEvidenceForApp(db, request),
        verifyDependencies: createAttemptServerDependencyVerifier(db, store),
      },
      { attemptId, archiveId: archive.id },
    );
    const [compacted] =
      await db.execute(sql`SELECT evidence_archive_id, evidence_payload#>'{steady_history,cl}' AS samples
      FROM result_attempts WHERE id=${attemptId}`);
    expect(compacted).toMatchObject({
      evidence_archive_id: archive.id,
      samples: null,
    });
    await invalidateProgressiveFitPolicy(db, "rebuild-scientific-fixture", {
      preserveCurrent: false,
    });
    const cold = await acquire();
    expect(read).toHaveBeenCalledTimes(1);
    const rebuilt = buildProgressiveFitRequest(cold);
    expect(cold.source.signature).toBe(hot.source.signature);
    expect(analysisContentHash({ ...rebuilt, lease_token: hot.token })).toBe(
      analysisContentHash(original),
    );
    const output = fit(rebuilt);
    expect({ ...output, lease_token: hot.token }).toEqual(expected);
    const tampered = structuredClone(rebuilt);
    tampered.histories[0].coefficients[0][0] += 0.001;
    await expect(
      storeProgressivePolarFit(db, cold, tampered, output),
    ).rejects.toThrow("immutable source");
    const rebuiltModel = await storeProgressivePolarFit(
      db,
      cold,
      rebuilt,
      output,
    );
    expect(await storeProgressivePolarFit(db, cold, rebuilt, output)).toBe(
      rebuiltModel,
    );
    expect(read).toHaveBeenCalledTimes(1);

    await invalidateProgressiveFitPolicy(db, "normal-sweeper-refresh", {
      preserveCurrent: false,
    });
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
    vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET", "fixture");
    const workerRead = vi
      .spyOn(AttemptEvidenceStore.prototype, "read")
      .mockImplementation(read);
    const delivery = await runProgressiveFitBatch(
      db,
      {
        fitProgressivePolar: async (request) => {
          const response = fit(request);
          expect({ ...response, lease_token: hot.token }).toEqual(expected);
          return response;
        },
      },
      "archive-fit-worker",
      { requireSweeperEnabled: false },
    );
    expect(delivery).toEqual({ claimed: 1, stored: 1, errors: [] });
    expect(workerRead).toHaveBeenCalledTimes(1);
    workerRead.mockRestore();

    // A damaged original cannot silently fall back to scalar coefficients or a prior curve.
    const corrupt: AttemptEvidenceArchiveReader = {
      read: async (identity, signal) => {
        const source = await readObject(identity, signal);
        return { ...source, payloadText: source.payloadText + " " };
      },
    };
    await expect(
      readProgressiveFitSource(db, predictionId, corrupt),
    ).rejects.toThrow();
    await invalidateProgressiveFitPolicy(db, "recheck-scientific-fixture", {
      preserveCurrent: false,
    });
    const racing = await acquire();
    const racingRequest = buildProgressiveFitRequest(racing);
    const racingOutput = { ...expected, lease_token: racing.token };
    const reviewId = randomUUID();
    await db.execute(
      sql`INSERT INTO result_review_verdicts(id,result_id,verdict) VALUES(${reviewId},${resultId},'exclude')`,
    );
    await expect(
      storeProgressivePolarFit(db, racing, racingRequest, racingOutput),
    ).rejects.toThrow("evidence changed");
    const reviewed = await readProgressiveFitSource(db, predictionId, reader);
    expect(
      buildProgressiveFitRequest({ ...cold, source: reviewed }).observations[0]
        .exclusion_reason,
    ).toBe("review_exclude");
    const replay = await readHistoricalProgressiveFit(db, modelId, reader);
    expect(analysisContentHash(replay.request)).toBe(
      analysisContentHash(original),
    );
    expect(fit(replay.request)).toEqual(expected);

    await db.execute(
      sql`DELETE FROM result_review_verdicts WHERE id=${reviewId}`,
    );
    const { payloadText } = await store.read(archive);
    const calls = read.mock.calls.length;
    await restoreAttemptEvidence(
      db,
      attemptId,
      archive.id,
      payloadText,
      "scientific fixture restore",
    );
    await expect(
      storeProgressivePolarFit(db, racing, racingRequest, racingOutput),
    ).rejects.toThrow(/storage changed|binding changed/);
    expect(read).toHaveBeenCalledTimes(calls);
    const restored = await readProgressiveFitSource(db, predictionId, reader);
    expect(
      analysisContentHash(
        buildProgressiveFitRequest({ ...hot, source: restored }),
      ),
    ).toBe(analysisContentHash(original));
    expect(read).toHaveBeenCalledTimes(calls);
  } finally {
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
    env.evidenceBucket = oldBucket;
    try {
      await fixture.close();
    } finally {
      await observer.sql.end();
    }
  }
}, 120_000);
