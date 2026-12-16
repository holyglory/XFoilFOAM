import { randomUUID } from "node:crypto";
import { afterEach, expect, it, vi } from "vitest";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import type { DB, ProgressiveEvidenceCustodyReceipt } from "@aerodb/db";
import { canonicalAnalysisJson, createClient } from "@aerodb/db";
import {
  brokeredRetentionMetadata,
  rawArchiveMemberFixture,
} from "../../../packages/db/test/progressive-restart-retention-fixture";
import {
  COVERED_STRIP_UNSUPPORTED_CODE,
  EngineClient,
  EngineError,
  type EngineCoveredStripJobResponse,
} from "@aerodb/engine-client";
import * as ownership from "../src/progressive-remote-jobs";
import * as checkpointRetention from "../src/registered-retention-owner";
import * as progressiveReports from "@aerodb/db/progressive-report-reader";
import { reclaimProgressiveRestartState } from "../src/progressive-restart-retention";

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

const executionId = "cf591f48-7ddf-4a80-b039-0aa0b4380556";
const receipt = {
  job_id: executionId,
  covered_strip_version: 1 as const,
  unknown_entries: [],
  bytes_freed: 4096,
  files_removed: 2,
  kept_case_state: false,
};

function fixture(
  blocked = true,
  candidates = true,
  evidenceBase = "a0/evidence",
) {
  const signed = {
    receipt: {
      schemaVersion: 1,
      kind: "hub-progressive-evidence-custody",
      source: {
        solverId: executionId,
        promiseId: executionId,
        engineJobId: executionId,
        engineCaseSlug: "c1_u25",
        aoaDeg: 1e-6,
        remoteResultId: executionId,
        remoteResultAttemptId: executionId,
        progressiveEvidence: {
          sequence: 3,
          reportContentSignature: "a".repeat(64),
          pointContentSignature: "b".repeat(64),
        },
      },
      brokeredUploadId: executionId,
      remote: {
        bucket: "fixture",
        objectKey: "evidence/fixture",
        generation: "123",
        crc32c: "AAAAAA==",
        manifestSha256: "d".repeat(64),
        manifestByteSize: 128,
        storedSha256: "e".repeat(64),
        storedByteSize: 500,
        tarSha256: "f".repeat(64),
        tarByteSize: 1500,
        zstdLevel: 3,
        bundledFileCount: 1,
      },
      canonical: {
        resultId: executionId,
        resultAttemptId: executionId,
        artifactId: executionId,
        archiveId: executionId,
      },
      boundAt: "2026-11-17T00:00:00Z",
    } satisfies ProgressiveEvidenceCustodyReceipt,
    receiptHmac: "c".repeat(64),
  };
  const files = brokeredRetentionMetadata(signed, evidenceBase);
  const stored = { signed, completed: true };
  const report = {
    result: {
      job_id: executionId,
      state: "completed",
      polars: [
        {
          points: [
            {
              case_slug: "c1_u25",
              evidence_artifacts: [
                {
                  kind: "manifest",
                  path: `${evidenceBase}/evidence_manifest.json`,
                  sha256: signed.receipt.remote.manifestSha256,
                  byte_size: signed.receipt.remote.manifestByteSize,
                },
              ],
            },
          ],
        },
      ],
    },
    status: { state: "completed" },
    stopProof: { execution_stopped: true },
  };
  const execute = vi
    .fn()
    .mockResolvedValueOnce([{ disk_admission_blocked: blocked }])
    .mockResolvedValueOnce(
      candidates ? [{ id: executionId, sequence: 3 }] : [],
    )
    .mockResolvedValueOnce([{ report, content_signature: "a".repeat(64) }])
    .mockImplementation(async (query) => {
      const compiled = new PgDialect().sqlToQuery(query);
      if (compiled.sql.includes("AS retained")) {
        expect(compiled.sql).toContain("reclaim.completed_at IS NOT NULL");
        return [
          {
            retained:
              stored.completed &&
              compiled.params.includes(executionId) &&
              compiled.params.includes(
                signed.receipt.source.progressiveEvidence.pointContentSignature,
              ) &&
              compiled.params.some(
                (value) =>
                  typeof value === "string" &&
                  value.startsWith('{"receipt":') &&
                  canonicalAnalysisJson(JSON.parse(value)) ===
                    canonicalAnalysisJson(stored.signed),
              ),
          },
        ];
      }
      return [];
    });
  const db = {
    execute,
    transaction: (run: (connection: DB) => Promise<unknown>) =>
      run(db as unknown as DB),
  } as unknown as DB;
  const stripCoveredJob = vi.fn(async (): Promise<EngineCoveredStripJobResponse> => receipt);
  const fileUrl = vi.fn(
    (id: string, path: string) =>
      `http://engine.invalid/jobs/${id}/files/${path}`,
  );
  const fetcher = vi.fn(async (url: string, _init?: RequestInit) => {
    const prefix = `http://engine.invalid/jobs/${executionId}/files/cases/c1_u25/${evidenceBase}/`;
    const text = url.startsWith(prefix)
      ? files[url.slice(prefix.length)]
      : undefined;
    return new Response(text, { status: text === undefined ? 404 : 200 });
  });
  vi.stubGlobal("fetch", fetcher);
  const owned = vi
    .spyOn(ownership, "assertProgressiveWorkerEvidenceJob")
    .mockResolvedValue(true);
  const released = vi.spyOn(checkpointRetention, "assertRegisteredCheckpointReleased")
    .mockResolvedValue("a".repeat(64));
  return {
    db,
    execute,
    owned,
    released,
    files,
    signed,
    stored,
    report,
    fetcher,
    engine: { stripCoveredJob, fileUrl, stripJob: vi.fn() },
  };
}

it("does not strip without pressure or a terminal candidate", async () => {
  for (const [blocked, candidates] of [
    [false, true],
    [true, false],
  ]) {
    const state = fixture(blocked, candidates);
    expect(
      await reclaimProgressiveRestartState(state.db, state.engine),
    ).toEqual({ stripped: 0, bytesFreed: 0 });
    expect(state.engine.stripCoveredJob).not.toHaveBeenCalled();
  }
});

it("authenticates exact worker ownership and requests only checkpoint stripping", async () => {
  const state = fixture();
  expect(await reclaimProgressiveRestartState(state.db, state.engine)).toEqual({
    stripped: 1,
    bytesFreed: 4096,
  });
  expect(state.owned).toHaveBeenCalledWith(
    state.db,
    expect.objectContaining({
      simJobId: executionId,
      engineJobId: executionId,
      reportSequence: 3,
    }),
  );
  expect(state.engine.stripCoveredJob).toHaveBeenCalledWith(
    executionId,
    { keep_case_state: false },
    { timeoutMs: 30000 },
  );
  expect(state.engine.stripJob).not.toHaveBeenCalled();
  expect(state.released).toHaveBeenCalledWith(state.db, executionId, expect.any(AbortSignal));
  expect(state.released.mock.invocationCallOrder[0]).toBeLessThan(state.engine.stripCoveredJob.mock.invocationCallOrder[0]);
  const dialect = new PgDialect();
  expect(dialect.sqlToQuery(state.execute.mock.calls[0][0]).sql).not.toContain(
    "FOR UPDATE",
  );
  const selected = dialect.sqlToQuery(state.execute.mock.calls[1][0]).sql;
  for (const guard of [
    "FOR UPDATE",
    "SKIP LOCKED",
    "stopped_engine_job_id",
    "live_jobs AS MATERIALIZED",
    "selected AS MATERIALIZED",
    "continue_from,engine_job_id",
    "ingest_lease_expires_at",
    "sim_urans_requests",
    "sim_precalc_obligations",
    "sim_urans_verify_queue",
    "progressive_cfd_budget_extensions",
    "claim_attempt_token",
  ])
    expect(selected).toContain(guard);
  const sourcePlanGuard = selected.indexOf("'closedProgressiveFiles'");
  expect(sourcePlanGuard).toBeGreaterThan(0);
  expect(sourcePlanGuard).toBeLessThan(selected.indexOf('ORDER BY job."updatedAt"'));
  expect(selected).not.toContain("resolve_progressive_report");
  const source = dialect.sqlToQuery(state.execute.mock.calls[2][0]);
  expect(source.sql).toContain("public.resolve_progressive_report");
  expect(source.sql).toContain("WHERE sim_job_id=$1::uuid AND sequence=$2");
  expect(source.params).toEqual([executionId, 3]);
  const saved = dialect.sqlToQuery(state.execute.mock.calls[3][0]);
  expect(saved.sql).toContain("strip_report=");
  expect(saved.sql).not.toContain("ingestedAt");
});

it("holds an old client without calling legacy strip or doing proof reads", async () => {
  const state = fixture();
  expect(await reclaimProgressiveRestartState(state.db, {
    stripJob: state.engine.stripJob,
    fileUrl: state.engine.fileUrl,
  })).toEqual({
    stripped: 0,
    bytesFreed: 0,
    error: "Covered-only stripping requires an updated engine and client",
    hold: { code: COVERED_STRIP_UNSUPPORTED_CODE, requiredVersion: 1 },
  });
  expect(state.execute).not.toHaveBeenCalled();
  expect(state.owned).not.toHaveBeenCalled();
  expect(state.released).not.toHaveBeenCalled();
  expect(state.engine.stripJob).not.toHaveBeenCalled();
  expect(state.engine.fileUrl).not.toHaveBeenCalled();
  expect(state.fetcher).not.toHaveBeenCalled();
});

it.each([404, 405, 501])(
  "holds an old engine answering %i without fallback or follow-up observability",
  async status => {
    const state = fixture();
    const original = structuredClone(state.report);
    const fetcher = vi.fn(async () => new Response(
      JSON.stringify({ detail: `private upstream URL and payload: ${"x".repeat(10000)}` }),
      { status },
    ));
    vi.stubGlobal("fetch", fetcher);
    expect(await reclaimProgressiveRestartState(state.db, new EngineClient("http://engine.invalid")))
      .toEqual({
        stripped: 0,
        bytesFreed: 0,
        error: "Covered-only stripping requires an updated engine and client",
        hold: { code: COVERED_STRIP_UNSUPPORTED_CODE, requiredVersion: 1 },
      });
    expect(fetcher.mock.calls).toHaveLength(1);
    expect((fetcher.mock.calls as unknown as [string, RequestInit][])[0][0])
      .toBe(`http://engine.invalid/jobs/${executionId}/strip-covered-v1`);
    expect(state.fetcher).not.toHaveBeenCalled();
    expect(state.engine.stripJob).not.toHaveBeenCalled();
    expect(state.report).toEqual(original);
    const writes = state.execute.mock.calls
      .map(([query]) => new PgDialect().sqlToQuery(query))
      .filter(query => query.sql.startsWith("UPDATE"));
    expect(writes).toEqual([expect.objectContaining({
      sql: 'UPDATE sim_jobs SET "updatedAt"=clock_timestamp() WHERE id=$1::uuid',
      params: [executionId],
    })]);
  },
);

it.each(["retained checkpoint (HTTP 409)", "older hub without checkpoint checks", "hub unavailable"])(
  "does not remove saved state when the hub refuses: %s", async reason => {
    const state = fixture();
    state.released.mockRejectedValue(new Error(reason));
    expect(await reclaimProgressiveRestartState(state.db, state.engine))
      .toMatchObject({ stripped: 0, bytesFreed: 0, error: expect.stringContaining(reason) });
    expect(state.engine.stripCoveredJob).not.toHaveBeenCalled();
  },
);

it.each([false, "foreign report"])(
  "refuses missing or changed evidence ownership %s",
  async (result) => {
    const state = fixture();
    if (result === false) state.owned.mockResolvedValue(false);
    else state.owned.mockRejectedValue(new Error(String(result)));
    expect(await reclaimProgressiveRestartState(state.db, state.engine))
      .toMatchObject({ stripped: 0, bytesFreed: 0, error: expect.any(String) });
    expect(state.engine.stripCoveredJob).not.toHaveBeenCalled();
    expect(state.released).not.toHaveBeenCalled();
    expect(state.fetcher).not.toHaveBeenCalled();
    const saved = new PgDialect().sqlToQuery(state.execute.mock.calls[3][0]);
    expect(saved.sql).toBe('UPDATE sim_jobs SET "updatedAt"=clock_timestamp() WHERE id=$1::uuid');
    expect(saved.params).toEqual([executionId]);
  },
);

it.each([
  "Archived progressive full report read timed out",
  "Worker delivery preparation ended",
  "Archived progressive full report member bytes changed",
  "Archived progressive report lacks exact verified member custody",
  "Archived progressive full report reader is not installed",
])("rotates an unreadable exact report without stripping: %s", async message => {
  const state = fixture();
  const original = structuredClone(state.report);
  vi.spyOn(progressiveReports, "resolveStoredProgressiveReport")
    .mockRejectedValue(new Error(message));
  expect(await reclaimProgressiveRestartState(state.db, state.engine))
    .toEqual({ stripped: 0, bytesFreed: 0, error: message });
  expect(state.owned).not.toHaveBeenCalled();
  expect(state.released).not.toHaveBeenCalled();
  expect(state.engine.stripCoveredJob).not.toHaveBeenCalled();
  expect(state.fetcher).not.toHaveBeenCalled();
  expect(state.report).toEqual(original);
  const writes = state.execute.mock.calls
    .map(([query]) => new PgDialect().sqlToQuery(query))
    .filter(query => query.sql.startsWith("UPDATE"));
  expect(writes).toEqual([expect.objectContaining({
    sql: 'UPDATE sim_jobs SET "updatedAt"=clock_timestamp() WHERE id=$1::uuid',
    params: [executionId],
  })]);
});

it("keeps a job whose selected report is missing and rotates only that job", async () => {
  const state = fixture();
  state.execute.mockReset()
    .mockResolvedValueOnce([{ disk_admission_blocked: true }])
    .mockResolvedValueOnce([{ id: executionId, sequence: 3 }])
    .mockResolvedValue([]);
  expect(await reclaimProgressiveRestartState(state.db, state.engine)).toEqual({
    stripped: 0, bytesFreed: 0, error: "Restart reclamation report is missing",
  });
  expect(state.owned).not.toHaveBeenCalled();
  expect(state.released).not.toHaveBeenCalled();
  expect(state.engine.stripCoveredJob).not.toHaveBeenCalled();
  expect(state.fetcher).not.toHaveBeenCalled();
  const saved = new PgDialect().sqlToQuery(state.execute.mock.calls[3][0]);
  expect(saved.sql).toBe('UPDATE sim_jobs SET "updatedAt"=clock_timestamp() WHERE id=$1::uuid');
  expect(saved.params).toEqual([executionId]);
});

it.each(["stored payload", "ownership query", "covered strip unsupported"])(
  "rotates past %s using real PostgreSQL savepoints without changing the failed job or its proof",
  async failure => {
    const state = fixture();
    const healthyId = randomUUID();
    const client = createClient({ max: 1 });
    const rollback = new Error("Restore isolated restart retention rotation fixture");
    try {
      await expect(client.db.transaction(async transaction => {
        const connection = transaction as unknown as DB;
        for (const table of [
          "sweeper_state", "sim_jobs", "progressive_worker_reports",
          "progressive_cfd_budget_extensions", "progressive_cfd_evidence",
          "result_attempts", "results", "sim_urans_requests",
          "sim_precalc_obligation_attempts", "sim_precalc_obligations",
          "sim_urans_verify_queue",
        ]) {
          await connection.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} ON COMMIT DROP
            AS SELECT * FROM public.${sql.identifier(table)} WITH NO DATA`);
        }
        await connection.execute(sql`INSERT INTO sweeper_state(id,disk_admission_blocked) VALUES(1,true)`);
        for (const [id, status, updatedAt] of [
          [executionId, "cancelled", "2026-12-04T00:00:00Z"],
          [healthyId, "done", "2026-12-05T00:00:00Z"],
        ]) {
          await connection.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,status,request_payload,"updatedAt",strip_report)
            VALUES(${id}::uuid,${id},${status}::sim_job_status,'{"remoteProgressiveExecution":{}}'::jsonb,
              ${updatedAt}::timestamptz,'{"audit":"keep original proof"}'::jsonb)`);
          const report = structuredClone(state.report);
          report.result.job_id = id;
          await connection.execute(sql`INSERT INTO progressive_worker_reports
            (sim_job_id,sequence,report,content_signature,stopped_engine_job_id,result_payload_hash)
            VALUES(${id}::uuid,3,${JSON.stringify(report)}::jsonb,${"a".repeat(64)},${id},
              ${id === executionId && failure === "stored payload" ? "0".repeat(64) : null})`);
        }
        if (failure === "ownership query") {
          state.owned.mockImplementation(async (db, input) => {
            if (input.simJobId === executionId) await db.execute(sql`SELECT 1 / 0`);
            return true;
          });
        }
        const unsupported = failure === "covered strip unsupported";
        const stripCoveredJob = vi.fn(async (id: string): Promise<EngineCoveredStripJobResponse> => {
          if (unsupported && id === executionId)
            throw new EngineError("private old-engine error", 404);
          return { ...receipt, job_id: id };
        });
        const beforeJob = await connection.execute(sql`SELECT to_jsonb(job)-'updatedAt' AS value FROM sim_jobs job
          WHERE id=${executionId}::uuid`);
        const beforeReports = await connection.execute(sql`SELECT to_jsonb(report) AS value FROM progressive_worker_reports report
          ORDER BY sim_job_id,sequence`);

        const refusal = await reclaimProgressiveRestartState(connection, { stripCoveredJob });
        expect(refusal).toEqual(unsupported ? {
          stripped: 0,
          bytesFreed: 0,
          error: "Covered-only stripping requires an updated engine and client",
          hold: { code: COVERED_STRIP_UNSUPPORTED_CODE, requiredVersion: 1 },
        } : {
          stripped: 0,
          bytesFreed: 0,
          error: failure === "stored payload"
            ? "Missing or inconsistent progressive report result payload"
            : "division by zero",
        });
        const refusedCall = [executionId, { keep_case_state: false }, { timeoutMs: 30000 }];
        expect(stripCoveredJob.mock.calls).toEqual(unsupported ? [refusedCall] : []);
        if (unsupported) expect(state.released).toHaveBeenCalledOnce();
        else expect(state.released).not.toHaveBeenCalled();
        expect(await connection.execute(sql`SELECT to_jsonb(job)-'updatedAt' AS value FROM sim_jobs job
          WHERE id=${executionId}::uuid`)).toEqual(beforeJob);
        const [rotated] = await connection.execute(sql`SELECT "updatedAt">'2026-12-05'::timestamptz AS moved
          FROM sim_jobs WHERE id=${executionId}::uuid`);
        expect(rotated.moved).toBe(true);

        expect(await reclaimProgressiveRestartState(connection, { stripCoveredJob }))
          .toEqual({ stripped: 1, bytesFreed: 4096 });
        expect(stripCoveredJob.mock.calls).toEqual([
          ...(unsupported ? [refusedCall] : []),
          [healthyId, { keep_case_state: false }, { timeoutMs: 30000 }],
        ]);
        expect(await reclaimProgressiveRestartState(connection, { stripCoveredJob }))
          .toEqual(refusal);
        expect(stripCoveredJob.mock.calls).toEqual([
          ...(unsupported ? [refusedCall] : []),
          [healthyId, { keep_case_state: false }, { timeoutMs: 30000 }],
          ...(unsupported ? [refusedCall] : []),
        ]);
        expect(state.fetcher).not.toHaveBeenCalled();
        expect(await connection.execute(sql`SELECT to_jsonb(job)-'updatedAt' AS value FROM sim_jobs job
          WHERE id=${executionId}::uuid`)).toEqual(beforeJob);
        expect(await connection.execute(sql`SELECT to_jsonb(report) AS value FROM progressive_worker_reports report
          ORDER BY sim_job_id,sequence`)).toEqual(beforeReports);
        throw rollback;
      })).rejects.toBe(rollback);
    } finally {
      await client.sql.end();
    }
  },
  120_000,
);

it.each([
  { ...receipt, covered_strip_version: undefined },
  { ...receipt, covered_strip_version: 2 },
  { ...receipt, job_id: "foreign" },
  { ...receipt, unknown_entries: undefined },
  { ...receipt, bytes_freed: -1 },
  { ...receipt, kept_case_state: true },
])("does not certify malformed engine receipts", async (bad) => {
  const state = fixture();
  state.engine.stripCoveredJob.mockResolvedValue(bad as EngineCoveredStripJobResponse);
  const result = await reclaimProgressiveRestartState(state.db, state.engine);
  expect(result).toMatchObject({ stripped: 0, bytesFreed: 0, error: expect.any(String) });
  if (bad.covered_strip_version !== 1)
    expect(result).toEqual({
      stripped: 0,
      bytesFreed: 0,
      error: "Covered-only stripping requires an updated engine and client",
      hold: { code: COVERED_STRIP_UNSUPPORTED_CODE, requiredVersion: 1 },
    });
  expect(state.fetcher).not.toHaveBeenCalled();
  const saved = new PgDialect().sqlToQuery(state.execute.mock.calls[3][0]).sql;
  expect(saved).not.toContain("strip_report");
});

it("preserves a refused archive and does not certify unknown retained entries", async () => {
  const state = fixture();
  state.engine.stripCoveredJob.mockRejectedValueOnce(
    new Error("409 archive authentication refused"),
  );
  expect(
    await reclaimProgressiveRestartState(state.db, state.engine),
  ).toMatchObject({ stripped: 0, bytesFreed: 0 });
  const partial = fixture();
  partial.engine.stripCoveredJob.mockResolvedValue({
    ...receipt,
    unknown_entries: ["forensic-source"],
  });
  expect(
    await reclaimProgressiveRestartState(partial.db, partial.engine),
  ).toEqual({ stripped: 0, bytesFreed: 4096 });
  expect(
    new PgDialect().sqlToQuery(partial.execute.mock.calls[3][0]).sql,
  ).toContain("stripped_at=NULL");
});

it.each(["evidence", "a0/evidence", "transient_a0/evidence"])(
  "completes checkpoint reclamation with retained brokered receipts in the reported %s directory",
  async (base) => {
    const state = fixture(true, true, base);
    const retained = [
      "brokered_hub_binding.database.json",
      "brokered_local_reclaim.intent.json",
      "brokered_local_reclaim.json",
    ].map((name) => `cases/c1_u25/${base}/${name}`);
    const original = { ...receipt, bytes_freed: 0, unknown_entries: retained };
    expect(state.files["brokered_local_reclaim.intent.json"]).toContain(
      "1e-06",
    );
    state.engine.stripCoveredJob.mockResolvedValue(original);
    expect(
      await reclaimProgressiveRestartState(state.db, state.engine),
    ).toEqual({
      stripped: 1,
      bytesFreed: 0,
    });
    const saved = new PgDialect().sqlToQuery(
      state.execute.mock.calls.at(-1)![0],
    );
    expect(saved.sql).toContain("stripped_at=clock_timestamp()");
    expect(saved.params).toContain(JSON.stringify(original));
    expect(state.engine.stripCoveredJob).toHaveBeenCalledWith(
      executionId,
      { keep_case_state: false },
      { timeoutMs: 30000 },
    );
  },
);

it.each([
  "brokered_local_reclaim.json",
  "/cases/c1_u25/a0/evidence/brokered_local_reclaim.json",
  "cases/foreign/a0/evidence/brokered_local_reclaim.json",
  "cases/c1_u25/a1/evidence/brokered_local_reclaim.json",
  "cases/c1_u25/a0/evidence/engine_evidence.tar.zst",
  "cases/c1_u25/a0/evidence/brokered_local_reclaim.json/child",
  "cases/c1_u25/a0/evidence/../evidence/brokered_local_reclaim.json",
  "cases/c1_u25/a0/evidence\\brokered_local_reclaim.json",
])(
  "keeps foreign or unrecognized retained paths incomplete: %s",
  async (path) => {
    const state = fixture();
    state.engine.stripCoveredJob.mockResolvedValue({
      ...receipt,
      unknown_entries: [
        "cases/c1_u25/a0/evidence/brokered_hub_binding.database.json",
        path,
      ],
    });
    expect(
      await reclaimProgressiveRestartState(state.db, state.engine),
    ).toEqual({
      stripped: 0,
      bytesFreed: 4096,
    });
    expect(
      new PgDialect().sqlToQuery(state.execute.mock.calls[3][0]).sql,
    ).toContain("stripped_at=NULL");
  },
);

it("validates every linked raw archive member before restart retention", async () => {
  const { signed } = fixture();
  const client = createClient({ max: 1 });
  try {
    await client.db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const archive = await rawArchiveMemberFixture(connection, signed.receipt);
      const execute = vi.spyOn(connection, "execute");
      expect(await archive.read()).toEqual(archive.expected);
      expect(archive.checkManifest).toHaveBeenCalledOnce();
      expect(execute).toHaveBeenCalledOnce();
      const compiled = new PgDialect().sqlToQuery(execute.mock.calls[0][0] as SQL);
      expect(compiled.sql).toContain("WITH artifacts AS MATERIALIZED");
      expect(compiled.sql).toContain("LEFT JOIN artifacts");
      expect(compiled.params).toContain(archive.canonical.resultAttemptId);
      const summary = await execute.mock.results[0].value;
      expect([...summary]).toEqual([{
        member_count_matches: true, manifest_count_matches: true,
        manifest_matches: true, members_valid: true,
      }]);
      execute.mockRestore();

      const updateFile = (change: SQL) => sql`UPDATE solver_evidence_artifacts
        SET ${change} WHERE id=${archive.fileId}::uuid`;
      const updateManifest = (change: SQL) => sql`UPDATE solver_evidence_artifacts
        SET ${change} WHERE id=${archive.manifestId}::uuid`;
      const foreignId = randomUUID();
      const foreignAttemptId = randomUUID();
      const invalid: Array<[string, SQL]> = [
        ["empty archive", sql`DELETE FROM solver_evidence_artifact_members`],
        ["missing file", sql`DELETE FROM solver_evidence_artifact_members WHERE artifact_id=${archive.fileId}::uuid`],
        ["extra file", sql`INSERT INTO solver_evidence_artifact_members (archive_id,artifact_id,member_path)
          VALUES (${archive.canonical.archiveId}::uuid,${archive.fileId}::uuid,'extra.log')`],
        ["missing artifact", sql`UPDATE solver_evidence_artifact_members SET artifact_id=${foreignId}::uuid
          WHERE artifact_id=${archive.fileId}::uuid`],
        ["extra missing artifact", sql`INSERT INTO solver_evidence_artifact_members (archive_id,artifact_id,member_path)
          VALUES (${archive.canonical.archiveId}::uuid,${foreignId}::uuid,'missing.log')`],
        ["wrong result", updateFile(sql`result_id=${randomUUID()}::uuid`)],
        ["null result", updateFile(sql`result_id=NULL`)],
        ["wrong attempt", updateFile(sql`result_attempt_id=${foreignAttemptId}::uuid`)],
        ["null attempt", updateFile(sql`result_attempt_id=NULL`)],
        // An inner join to the attempt-filtered set would hide this extra link
        // and incorrectly accept the two remaining, otherwise valid members.
        ["extra misbound wrong-attempt row", sql`WITH foreign_artifact AS (
          INSERT INTO solver_evidence_artifacts (id,result_id,result_attempt_id,kind,sha256,byte_size)
          SELECT ${foreignId}::uuid,result_id,${foreignAttemptId}::uuid,kind,sha256,byte_size
          FROM solver_evidence_artifacts WHERE id=${archive.fileId}::uuid RETURNING id
        ) INSERT INTO solver_evidence_artifact_members (archive_id,artifact_id,member_path)
          SELECT ${archive.canonical.archiveId}::uuid,id,'foreign.log' FROM foreign_artifact`],
        ["missing manifest", sql`UPDATE solver_evidence_artifact_members SET member_path='renamed.json'
          WHERE artifact_id=${archive.manifestId}::uuid`],
        ["duplicate manifest", sql`UPDATE solver_evidence_artifact_members SET member_path='evidence_manifest.json'
          WHERE artifact_id=${archive.fileId}::uuid`],
        ["wrong manifest kind", updateManifest(sql`kind='log'`)],
        ["null manifest kind", updateManifest(sql`kind=NULL`)],
        ["wrong manifest checksum", updateManifest(sql`sha256=${"b".repeat(64)}`)],
        ["manifest checksum case differs", updateManifest(sql`sha256=${signed.receipt.remote.manifestSha256.toUpperCase()}`)],
        ["wrong manifest size", updateManifest(sql`byte_size=${signed.receipt.remote.manifestByteSize + 1}`)],
        ["wrong manifest result", updateManifest(sql`result_id=${randomUUID()}::uuid`)],
        ["wrong manifest attempt", updateManifest(sql`result_attempt_id=${foreignAttemptId}::uuid`)],
      ];
      for (const digest of [null, "", "a".repeat(63), "a".repeat(65),
        `${"a".repeat(63)}g`, `${"a".repeat(63)}\n`, `${"a".repeat(63)}é`, "é".repeat(32)]) {
        invalid.push([`invalid checksum ${JSON.stringify(digest)}`, updateFile(sql`sha256=${digest}`)]);
      }
      for (const size of [null, "-1", "9007199254740992", "9223372036854775807"]) {
        invalid.push([`invalid byte size ${size}`, updateFile(sql`byte_size=${size}::bigint`)]);
      }
      const verifyChange = async (label: string, change: SQL, valid: boolean) => {
        const restore = new Error(`Restore raw archive fixture: ${label}`);
        await expect(connection.transaction(async (nested) => {
          const isolated = nested as unknown as DB;
          await isolated.execute(change);
          if (valid) expect(await archive.read(isolated), label).toEqual(archive.expected);
          else await expect(archive.read(isolated), label).rejects.toThrow("every authenticated manifest member");
          throw restore;
        })).rejects.toBe(restore);
      };
      for (const [label, change] of invalid) await verifyChange(label, change, false);
      for (const [label, change] of [
        ["uppercase checksum", updateFile(sql`sha256=${"ABCDEF01".repeat(8)}`)],
        ["zero byte size", updateFile(sql`byte_size=0`)],
        ["maximum safe byte size", updateFile(sql`byte_size=${Number.MAX_SAFE_INTEGER}`)],
        ["unlinked malformed artifact", sql`INSERT INTO solver_evidence_artifacts (id,result_id,result_attempt_id,kind,sha256,byte_size)
          VALUES (${foreignId}::uuid,${archive.canonical.resultId}::uuid,${archive.canonical.resultAttemptId}::uuid,'log',NULL,-1)`],
        ["another archive's malformed member", sql`WITH unrelated_artifact AS (
          INSERT INTO solver_evidence_artifacts (id,result_id,result_attempt_id,kind,sha256,byte_size)
          VALUES (${foreignId}::uuid,${archive.canonical.resultId}::uuid,${archive.canonical.resultAttemptId}::uuid,'log',NULL,-1)
          RETURNING id
        ) INSERT INTO solver_evidence_artifact_members (archive_id,artifact_id,member_path)
          SELECT ${randomUUID()}::uuid,id,'other.log' FROM unrelated_artifact`],
      ] satisfies Array<[string, SQL]>) await verifyChange(label, change, true);

      const manifestError = new Error("Original reported manifest differs");
      archive.checkManifest.mockImplementationOnce(() => { throw manifestError; });
      await expect(archive.read()).rejects.toBe(manifestError);
      expect(await archive.read()).toEqual(archive.expected);
    });
  } finally {
    await client.sql.end();
  }
}, 120_000);

const metadataEntries = [
  "brokered_hub_binding.database.json",
  "brokered_local_reclaim.intent.json",
  "brokered_local_reclaim.json",
].map((name) => `cases/c1_u25/a0/evidence/${name}`);

it.each([
  [
    "foreign authorization",
    (state: ReturnType<typeof fixture>) => {
      const ack = JSON.parse(state.files["brokered_hub_binding.database.json"]);
      ack.authorization.jobId = "foreign";
      state.files["brokered_hub_binding.database.json"] = JSON.stringify(ack);
    },
  ],
  [
    "corrupt intent",
    (state: ReturnType<typeof fixture>) => {
      const intent = JSON.parse(
        state.files["brokered_local_reclaim.intent.json"],
      );
      intent.paths[0].treeSha256 = "a".repeat(64);
      state.files["brokered_local_reclaim.intent.json"] =
        JSON.stringify(intent);
    },
  ],
  [
    "corrupt checksum",
    (state: ReturnType<typeof fixture>) => {
      const completed = JSON.parse(state.files["brokered_local_reclaim.json"]);
      completed.intentSha256 = "a".repeat(64);
      state.files["brokered_local_reclaim.json"] = JSON.stringify(completed);
    },
  ],
  [
    "incomplete database reclaim",
    (state: ReturnType<typeof fixture>) => {
      state.stored.completed = false;
    },
  ],
  [
    "changed database custody",
    (state: ReturnType<typeof fixture>) => {
      state.stored.signed = structuredClone(state.signed);
      state.stored.signed.receiptHmac = "f".repeat(64);
    },
  ],
  [
    "partial metadata",
    (state: ReturnType<typeof fixture>) => {
      delete state.files["brokered_local_reclaim.json"];
    },
  ],
  [
    "invalid JSON",
    (state: ReturnType<typeof fixture>) => {
      state.files["brokered_local_reclaim.intent.json"] = "{";
    },
  ],
  [
    "oversized metadata",
    (state: ReturnType<typeof fixture>) => {
      state.files["brokered_local_reclaim.intent.json"] = " ".repeat(65537);
    },
  ],
] as const)(
  "leaves %s retryable and preserves the engine report",
  async (_name, change) => {
    const state = fixture();
    change(state);
    const original = { ...receipt, unknown_entries: metadataEntries };
    state.engine.stripCoveredJob.mockResolvedValue(original);
    expect(
      await reclaimProgressiveRestartState(state.db, state.engine),
    ).toMatchObject({ stripped: 0, bytesFreed: 4096 });
    const saved = new PgDialect().sqlToQuery(
      state.execute.mock.calls.at(-1)![0],
    );
    expect(saved.sql).toContain("stripped_at=NULL");
    expect(saved.params).toContain(JSON.stringify(original));
  },
);

it("requires a file reader and uses one deadline for every metadata request", async () => {
  const unavailable = fixture();
  unavailable.engine.stripCoveredJob.mockResolvedValue({
    ...receipt,
    unknown_entries: metadataEntries,
  });
  expect(
    await reclaimProgressiveRestartState(unavailable.db, {
      stripCoveredJob: unavailable.engine.stripCoveredJob,
    }),
  ).toEqual({ stripped: 0, bytesFreed: 4096 });
  expect(unavailable.fetcher).not.toHaveBeenCalled();
  const state = fixture();
  state.engine.stripCoveredJob.mockResolvedValue({
    ...receipt,
    unknown_entries: metadataEntries,
  });
  const deadline = vi.spyOn(AbortSignal, "timeout");
  expect(
    await reclaimProgressiveRestartState(state.db, state.engine),
  ).toMatchObject({ stripped: 1 });
  // The owner check runs before stripping. The directory reads start a
  // separate, shared deadline after the strip completes.
  expect(deadline.mock.calls).toEqual([[10000], [10000]]);
  const ownerSignal = deadline.mock.results[0].value;
  const signal = deadline.mock.results[1].value;
  expect(state.released).toHaveBeenCalledWith(state.db, executionId, ownerSignal);
  expect(signal).not.toBe(ownerSignal);
  expect(state.fetcher).toHaveBeenCalledTimes(3);
  for (const call of state.fetcher.mock.calls)
    expect(call[1]).toEqual({ signal, redirect: "error" });
});

it("bounds directory fan-out before reading any retained metadata", async () => {
  const state = fixture();
  const point = state.report.result.polars[0].points[0];
  const manifest = point.evidence_artifacts[0];
  point.evidence_artifacts = Array.from({ length: 129 }, (_, index) => ({
    ...manifest,
    path: `a${index}/evidence/evidence_manifest.json`,
  }));
  state.engine.stripCoveredJob.mockResolvedValue({
    ...receipt,
    unknown_entries: Array.from(
      { length: 129 },
      (_, index) =>
        `cases/c1_u25/a${index}/evidence/brokered_local_reclaim.json`,
    ),
  });
  expect(await reclaimProgressiveRestartState(state.db, state.engine)).toEqual({
    stripped: 0,
    bytesFreed: 4096,
  });
  expect(state.fetcher).not.toHaveBeenCalled();
});

it("does not certify metadata when the shared read deadline expires", async () => {
  const state = fixture();
  const deadline = new AbortController();
  vi.spyOn(AbortSignal, "timeout").mockReturnValue(deadline.signal);
  let reads = 0;
  state.fetcher.mockImplementation(async (_url, options) => {
    const signal = options!.signal!;
    if (++reads === 3) deadline.abort();
    if (signal.aborted) throw new Error("deadline");
    return new Promise<Response>((_resolve, reject) =>
      signal.addEventListener("abort", () => reject(new Error("deadline")), {
        once: true,
      }),
    );
  });
  state.engine.stripCoveredJob.mockResolvedValue({
    ...receipt,
    unknown_entries: metadataEntries,
  });
  expect(
    await reclaimProgressiveRestartState(state.db, state.engine),
  ).toMatchObject({ stripped: 0, bytesFreed: 4096, error: expect.any(String) });
  expect(
    new PgDialect().sqlToQuery(state.execute.mock.calls.at(-1)![0]).sql,
  ).toContain("stripped_at=NULL");
});

it("requires the complete validated set even when only one receipt is reported unknown", async () => {
  const state = fixture();
  state.engine.stripCoveredJob.mockResolvedValue({
    ...receipt,
    unknown_entries: [metadataEntries[0]],
  });
  expect(await reclaimProgressiveRestartState(state.db, state.engine)).toEqual({
    stripped: 1,
    bytesFreed: 4096,
  });
  expect(state.fetcher).toHaveBeenCalledTimes(3);
});
