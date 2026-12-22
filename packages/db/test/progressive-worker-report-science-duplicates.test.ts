import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { gzipSync } from "node:zlib";
import { createRequire } from "node:module";
import { ChildProcess, spawn } from "node:child_process";
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { createClient, type DB } from "../src/client";
import {
  analysisContentHash,
  canonicalAnalysisJson,
} from "../src/analysis-target";
import { canonicalLegacyResultSlot } from "../src/legacy-report-signature";
import {
  canonicalReportJson,
  parseReportJson,
  reportTextIdentity,
  reportJsonObject,
} from "../src/progressive-report-archive";
import { encodeLegacyPage } from "../src/legacy-report-storage-codec";
import * as legacyPageCodec from "../src/legacy-report-storage-codec";
import * as productPageReads from "../../../apps/sweeper/src/legacy-worker-report-product-read";
import * as coldStaging from "../../../apps/sweeper/src/progressive-worker-cold-staging-copies";
import * as coldSupervisor from "../../../apps/sweeper/src/progressive-worker-cold-staging-supervisor";
import {
  prepareHistoricalWorkerStagingCopies,
  coverPreparedHistoricalWorkerStagingCopies,
  makeDefaultHistoricalStagingDatabase,
  coverIsolatedHistoricalWorkerStagingCopies,
  localQuery,
} from "../../../apps/sweeper/src/progressive-worker-cold-staging-copies";
import {
  runHistoricalStagingProcess,
  type WorkerReportReadProcessRequest,
} from "../../../apps/sweeper/src/progressive-worker-cold-staging-supervisor";
import { makeWorkerDeliveryArchiveReader } from "../../../apps/sweeper/src/progressive-worker-report-read";
import {
  verifyLegacyReportCustodyPage,
  applyLegacyReportCustodyPage,
  legacyReportCustodySql,
} from "../src/legacy-report-custody";
import {
  installProgressiveReportArchiveReader,
  DEFAULT_PROGRESSIVE_REPORT_READ_TIMEOUT_MS,
  readProgressiveReport,
  type ProgressiveReportArchiveIdentity,
} from "../src/progressive-report-reader";
import { progressiveEvidenceWakeSql } from "../../../apps/sweeper/src/progressive-evidence-wake";
import { progressiveStagingSelectionSql } from "../../../apps/sweeper/src/progressive-staging-selection";
import {
  progressiveReportedPointSources,
  validateHistoricalProgressiveReport,
  validateProgressiveRemoteReport,
  type ProgressiveRemoteReport,
} from "../src/progressive-remote-report";
import { type ProgressiveRemoteExecutionEnvelope } from "../src/progressive-remote-execution";
import { type LegacyReportMember } from "../src/legacy-report-storage";
import { type EngineClient } from "../../engine-client/src";
import { progressiveRemoteEvidenceResult } from "./progressive-remote-evidence-fixture";
import {
  stageNextProgressiveWorkerEvidence,
  stageProgressiveWorkerEvidence,
} from "../../../apps/sweeper/src/progressive-worker-evidence";
import { readStoredWorkerArchiveText } from "../../../apps/sweeper/src/report-archive-broker-client";
import { readLegacyWorkerReportArchivePage } from "../../../apps/sweeper/src/legacy-worker-report-product-read";
import { storeWorkerReportVolume } from "../../../apps/sweeper/src/worker-report-volume";
import {
  withArchiveFixture,
  type ArchiveFixture,
} from "../../../apps/sweeper/test/progressive-report-archive-fixture";

const client = createClient({ max: 1 });
const { CRC32C } = createRequire(
  new URL("../../../apps/sweeper/package.json", import.meta.url),
)("@google-cloud/storage") as {
  CRC32C: new () => { update(bytes: Buffer): void; toString(): string };
};
afterAll(() => client.sql.end());
afterEach(() => {
  installProgressiveReportArchiveReader(null);
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});
const hash = (value: string | Buffer) =>
  createHash("sha256").update(value).digest("hex");
const noEngine = new Proxy(
  {},
  {
    get() {
      throw new Error(
        "Stored report staging must not call a solver/render endpoint",
      );
    },
  },
) as EngineClient;
type Fixture = Awaited<ReturnType<typeof prepare>>;

interface DuplicateFixtureOptions {
  minimalReports?: boolean;
  firstSequence?: number;
  scientific?: (report: ProgressiveRemoteReport, db: DB) => void | Promise<void>;
}
async function prepare(
  base: ArchiveFixture,
  inline = false,
  options: DuplicateFixtureOptions = {},
) {
  const db = base.db,
    executionId = base.executionId,
    sourceSequence = 3487;
  const [job] = await db.execute(
    sql`SELECT * FROM sim_jobs WHERE id=${executionId}::uuid`,
  );
  const envelope = (
    job.request_payload as {
      remoteProgressiveExecution: ProgressiveRemoteExecutionEnvelope;
    }
  ).remoteProgressiveExecution;
  const instanceId = randomUUID(),
    solverId = envelope.solverId,
    upstream = "https://duplicate-proof.invalid/api/sync/v1";
  await db.execute(sql`UPDATE sync_api_settings SET instance_id=${instanceId}::uuid,remote_solver_registered_id=${solverId}::uuid,
    upstream_base_url=${upstream},remote_solver_transfer_paused=false WHERE id=1`);
  await db.execute(
    sql`UPDATE sync_sweep_promises SET source_base_url=${upstream} WHERE id=${base.promiseId}::uuid`,
  );
  // This real ingestion fixture needs the same immutable setup fields as the
  // ordinary worker. Create a new revision; never mutate a sealed snapshot.
  const [revision] =
    await db.execute(sql`INSERT INTO simulation_preset_revisions
    (preset_id,revision_number,signature_hash,reynolds,mach,reference_length_m,solver_implementation_id,snapshot)
    SELECT preset_id,2,${randomUUID()},reynolds,mach,reference_length_m,solver_implementation_id,
      snapshot||jsonb_build_object('preset',jsonb_build_object('legacyBoundaryConditionId',${(job.bc_ids as string[])[0]}::text))
    FROM simulation_preset_revisions WHERE id=${job.simulation_preset_revision_id}::uuid RETURNING id`);
  await db.execute(sql`UPDATE sim_jobs SET simulation_preset_revision_id=${revision.id}::uuid,
    request_payload=request_payload||jsonb_build_object('upstreamBaseUrl',${upstream}::text,'engineRequest',${JSON.stringify(envelope.request)}::jsonb)
    WHERE id=${executionId}::uuid`);
  await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
    VALUES (${executionId}::uuid,${randomUUID()}::uuid,${envelope.contentSignature},${JSON.stringify({ kind: "authorized", executionId, contentSignature: envelope.contentSignature })}::jsonb)`);
  const result = progressiveRemoteEvidenceResult(envelope);
  result.polars[0].attempts![0].evidence_artifacts = [];
  result.polars[0].attempts![0].error =
    "diagnostic with quote ' and backslash \\";
  const scientific: ProgressiveRemoteReport = {
    version: 1,
    solverId,
    promiseId: base.promiseId,
    executionId,
    assignmentSignature: envelope.contentSignature,
    sequence: sourceSequence,
    status: {
      job_id: executionId,
      state: "running",
      total_cases: envelope.scope.units.length,
      completed_cases: 1,
    },
    result,
    stopProof: null,
  };
  await options.scientific?.(scientific, db);
  const [terminal] =
    await db.execute(sql`SELECT report->'stopProof' AS proof FROM progressive_worker_reports
    WHERE sim_job_id=${executionId}::uuid ORDER BY sequence DESC LIMIT 1`);
  const append = async (
    sequence: number,
    input: {
      nullResult?: boolean;
      headerState?: "running" | "cancelled";
      mutate?: (report: ProgressiveRemoteReport) => void;
      sourceText?: (report: ProgressiveRemoteReport) => string;
    } = {},
  ) => {
    const report = structuredClone(scientific);
    report.sequence = sequence;
    report.status.state = input.headerState ?? "running";
    if (inline)
      report.status.solver_budget_progress = {
        version: 1,
        job_id: executionId,
        observed_at: new Date(1700000000000 + sequence * 1000).toISOString(),
        cases: [
          {
            chord: envelope.request.chord_lengths![0],
            speed: envelope.request.speeds![0],
            aoa_deg: envelope.scope.units[0].alpha,
            solver_running: input.headerState !== "cancelled",
            limit_seconds: envelope.scope.units[0].activeBudgetSeconds,
            solver_active_seconds: sequence / 10,
          },
        ],
      };
    if (inline)
      Object.assign(report.status.solver_budget_progress!.cases[0], {
        numeric_guard: 1.23,
      });
    if (inline)
      Object.assign(report.status, {
        scheduling: { lane: "retained" },
        numericScale: 1.23,
      });
    if (input.nullResult) {
      report.result = null;
      report.status.completed_cases = 0;
    }
    if (input.headerState === "cancelled")
      report.stopProof = terminal.proof as ProgressiveRemoteReport["stopProof"];
    input.mutate?.(report);
    const signature = analysisContentHash(report);
    const text = input.sourceText
      ? input.sourceText(report)
      : JSON.stringify(report);
    if (input.sourceText)
      expect(analysisContentHash(JSON.parse(text))).toBe(signature);
    await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
      VALUES (${executionId}::uuid,${sequence},${signature},${text}::jsonb,clock_timestamp())`);
    return { report, signature };
  };
  if (inline)
    await db.execute(
      sql`UPDATE progressive_report_storage_policy SET normalization_enabled=false WHERE id=1`,
    );
  for (const sequence of options.minimalReports
    ? [options.firstSequence ?? 3473, sourceSequence, 3509]
    : Array.from({ length: 45 }, (_, i) => 3465 + i))
    await append(sequence, {
      nullResult: !options.minimalReports && sequence < 3473,
      headerState: sequence === 3509 ? "cancelled" : "running",
    });
  await db.execute(
    sql`UPDATE sim_jobs SET status='cancelled',engine_state='cancelled' WHERE id=${executionId}::uuid`,
  );
  expect(
    await stageProgressiveWorkerEvidence(db, noEngine, executionId, {
      reportSequence: sourceSequence,
    }),
  ).toMatchObject({ kind: "staged", sequence: sourceSequence });
  const associations = await db.execute(
    sql`SELECT * FROM progressive_worker_evidence_attempts WHERE sim_job_id=${executionId}::uuid AND sequence=${sourceSequence}`,
  );
  expect(associations).toHaveLength(
    progressiveReportedPointSources(result).length,
  );
  for (const point of associations)
    await db.execute(sql`INSERT INTO progressive_worker_hub_receipts
    (sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
    VALUES (${executionId}::uuid,${sourceSequence},${point.result_attempt_id}::uuid,${point.point_content_signature},'{"kind":"retained-progressive-attempt"}'::jsonb)`);
  const volume = await mkdtemp(join(tmpdir(), "science-duplicate-volume-"));
  vi.stubEnv("AIRFOILFOAM_REPORT_VOLUME_DIR", volume);
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  installProgressiveReportArchiveReader({
    read: (identity) => readStoredWorkerArchiveText(db, identity),
  });
  return {
    ...base,
    envelope,
    instanceId,
    solverId,
    sourceSequence,
    append,
    volume,
    scientific,
  };
}

// Each integration case includes database setup, archive I/O and rollback.
// Its end-to-end ceiling is separate from the production timing assertions.
async function fixture(
  run: (f: Fixture) => Promise<void>,
  inline = false,
  angles = [0],
  options: DuplicateFixtureOptions = {},
) {
  await withArchiveFixture(
    client,
    "worker",
    async (base) => {
      const f = await prepare(base, inline, options);
      try {
        await run(f);
      } finally {
        await rm(f.volume, { force: true, recursive: true });
      }
    },
    { reportCount: 1, normalized: true, angles },
  );
}

async function pageFor(f: Fixture, sequences: number[]) {
  const rows = await f.db
    .execute(sql`SELECT r.sequence,r.content_signature,to_jsonb(r.*)::text AS row_text,
    public.resolve_progressive_report(r.report,r.result_payload_hash)::text AS report_text
    FROM progressive_worker_reports r WHERE r.sim_job_id=${f.executionId}::uuid
      AND r.sequence IN (${sql.join(
        sequences.map((s) => sql`${s}`),
        sql`,`,
      )}) ORDER BY r.sequence`);
  const members: LegacyReportMember[] = [];
  for (const row of rows) {
    const sequence = Number(row.sequence),
      signature = String(row.content_signature);
    // Warm logical bodies remain SQL-owned. Cold bodies are read through the
    // installed normal product reader, not interpreted from compact headers.
    let reportText = String(row.report_text);
    if (JSON.parse(reportText).archivedReport === true) {
      const [stored] = await f.db
        .execute(sql`SELECT b.*,m.report_sha256,m.report_byte_size FROM progressive_report_archive_bundles b
        JOIN progressive_report_archive_members m ON m.bundle_id=b.id WHERE m.sim_job_id=${f.executionId}::uuid AND m.sequence=${sequence}
          AND m.source_kind='worker' AND m.member_kind='report'`);
      reportText = await readStoredWorkerArchiveText(f.db, {
        sourceKind: "worker",
        memberKind: "report",
        executionId: f.executionId,
        sequence,
        signature,
        reportSha256: String(stored.report_sha256),
        reportByteSize: Number(stored.report_byte_size),
        bucket: String(stored.bucket),
        objectKey: String(stored.object_key),
        generation: String(stored.generation),
        mimeType: String(stored.mime_type),
        compression: String(stored.compression),
        archiveFormat: String(stored.archive_format),
        storedSha256: String(stored.stored_sha256),
        storedByteSize: Number(stored.stored_byte_size),
        crc32c: String(stored.crc32c),
      });
    }
    members.push({
      kind: "report",
      executionId: f.executionId,
      sequence,
      solverId: f.solverId,
      contentSignature: signature,
      rowText: String(row.row_text),
      rowSha256: hash(String(row.row_text)),
      reportText,
      reportSha256: hash(reportText),
      reportByteSize: Buffer.byteLength(reportText),
    });
  }
  const page = {
    version: 1 as const,
    sourceInstance: f.instanceId,
    solverId: f.solverId,
    scopeSha256: hash(JSON.stringify([f.executionId, sequences])),
    members,
  };
  const packed = encodeLegacyPage({
    ...page,
    start: { execution: 0, kind: "report", after: 0, copied: 0 },
    next: {
      execution: 1,
      kind: "report",
      after: sequences.at(-1)!,
      copied: sequences.length,
    },
  }).bytes;
  const crc = new CRC32C();
  crc.update(packed);
  const object = {
    bucket: "duplicate-proof-test",
    objectKey: `legacy-worker-reports/v1/${f.instanceId}/${f.solverId}/${page.scopeSha256}/${hash(packed)}.jsonl.gz`,
    generation: "1795114887415319",
    sha256: hash(packed),
    byteSize: packed.length,
    crc32c: crc.toString(),
    verifiedAt: new Date().toISOString(),
  };
  await storeWorkerReportVolume(Readable.from([packed]), {
    storedSha256: object.sha256,
    storedByteSize: object.byteSize,
  });
  const verify = () =>
    verifyLegacyReportCustodyPage({
      page,
      object,
      access: {
        mode: "hub-local-reader",
        readHubObject: async () => Buffer.from(packed),
        reader: {
          readPage: (identity) =>
            readLegacyWorkerReportArchivePage(f.db, identity),
        },
      },
    });
  return { proof: await verify(), page, verify, object, packed };
}
const apply = (f: Fixture, page: Awaited<ReturnType<typeof pageFor>>) =>
  applyLegacyReportCustodyPage(f.db, page.proof, {
    apply: true,
    readersReady: true,
  });
function boundPageLiteral(proof: Parameters<typeof legacyReportCustodySql>[0]) {
  const prefix = "SELECT public.register_legacy_report_archive_custody(";
  const statement = legacyReportCustodySql(proof)
    .split("\n")
    .find((line) => line.startsWith(prefix));
  if (!statement?.endsWith(")::text;"))
    throw new Error("Expected the verified PostgreSQL custody page");
  return sql.raw(statement.slice(prefix.length, -")::text;".length));
}
const range = (a: number, b: number) =>
  Array.from({ length: b - a + 1 }, (_, i) => a + i);

async function protectedState(f: Fixture) {
  const state: Record<string, unknown> = {};
  for (const table of [
    "results",
    "result_attempts",
    "progressive_worker_evidence_receipts",
    "progressive_worker_evidence_attempts",
    "progressive_worker_hub_receipts",
    "progressive_worker_evidence_delivery_claims",
    "progressive_remote_reports",
    "progressive_remote_dispatches",
  ]) {
    state[table] = await f.db
      .execute(sql`SELECT to_jsonb(t.*)::text AS row FROM ${sql.identifier(table)} t
      WHERE t.sim_job_id=${f.executionId}::uuid ORDER BY to_jsonb(t.*)::text`);
  }
  state.job = await f.db.execute(
    sql`SELECT to_jsonb(t.*)::text AS row FROM sim_jobs t WHERE t.id=${f.executionId}::uuid`,
  );
  state.promise = await f.db.execute(
    sql`SELECT to_jsonb(t.*)::text AS row FROM sync_sweep_promises t WHERE t.id=${f.promiseId}::uuid`,
  );
  return state;
}

async function prepareBackground(f: Fixture) {
  await f.db.execute(
    sql`UPDATE sync_api_settings SET remote_solver_auth_token='disposable-test-token' WHERE id=1`,
  );
  // The real historical backlog already has a genuine final staging receipt.
  expect(
    await stageProgressiveWorkerEvidence(f.db, noEngine, f.executionId, {
      reportSequence: 3509,
    }),
  ).toMatchObject({ kind: "staged" });
}
// Build repeated normalized fixture reports from the genuine stored source.
// Keep every full report resolvable, with its own canonical signature, while
// avoiding repeated cloning, serialization and normalization of the same large
// history in the parent test heap. Custody and cold authentication still reopen
// every original through the real readers and verify its complete stored bytes.
async function appendNormalizedCopies(
  f: Fixture,
  sequences: number[],
  change?: (sequence: number, status: ProgressiveRemoteReport["status"]) => void,
) {
  if (!sequences.length) return;
  const [source] = await f.db
    .execute(sql`SELECT content_signature,result_payload_hash FROM progressive_worker_reports
    WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence}`);
  if (typeof source?.result_payload_hash !== "string")
    throw new Error("Expected a genuinely normalized scientific source");
  const slotFor = (sequence: number, status = f.scientific.status) => {
    const slot = canonicalLegacyResultSlot(
      reportJsonObject(parseReportJson(
        JSON.stringify({ ...f.scientific, sequence, status, result: null }),
      )),
    );
    if (!slot) throw new Error("Expected an unambiguous canonical result slot");
    return slot;
  };
  const sourceSlot = slotFor(f.sourceSequence);
  const signedResult = createHash("sha256")
    .update(sourceSlot.prefix)
    .update(canonicalAnalysisJson(f.scientific.result));
  expect(signedResult.copy().update(sourceSlot.suffix).digest("hex")).toBe(
    source.content_signature,
  );
  const copies = sequences.map((sequence) => {
    const status = structuredClone(f.scientific.status);
    change?.(sequence, status);
    const slot = slotFor(sequence, status);
    if (slot.prefix !== sourceSlot.prefix)
      throw new Error("Duplicate fixture changed before the canonical result");
    return {
      sequence,
      status, signature: signedResult.copy().update(slot.suffix).digest("hex"),
    };
  });
  // Explicit payload references use the ordinary normalization trigger's full
  // header/payload consistency check. No trigger or proof gate is bypassed.
  const inserted = await f.db.execute(sql`INSERT INTO progressive_worker_reports
    (sim_job_id,sequence,content_signature,report,result_payload_hash,acknowledged_at)
    SELECT r.sim_job_id,c.sequence,c.signature,
      jsonb_set(jsonb_set(r.report,'{sequence}',to_jsonb(c.sequence),false),'{status}',c.status,false),
      r.result_payload_hash,clock_timestamp()
    FROM progressive_worker_reports r
    CROSS JOIN jsonb_to_recordset(${JSON.stringify(copies)}::jsonb) c(sequence bigint,signature text,status jsonb)
    WHERE r.sim_job_id=${f.executionId}::uuid AND r.sequence=${f.sourceSequence}
    RETURNING sequence::int`);
  expect(inserted.map((r) => Number(r.sequence)).sort((a, b) => a - b)).toEqual(
    [...sequences].sort((a, b) => a - b),
  );
}

const coveredRows = (f: Fixture) =>
  f.db
    .execute(sql`SELECT sequence::int,source_sequence::int,result_sha256,result_byte_size::int,point_signatures
  FROM progressive_worker_staging_copies WHERE sim_job_id=${f.executionId}::uuid ORDER BY sequence`);

async function retainedArchiveState(f: Fixture) {
  const state: Record<string, unknown> = {};
  for (const table of [
    "results",
    "result_attempts",
    "progressive_worker_reports",
    "progressive_worker_report_conflicts",
    "progressive_worker_evidence_receipts",
    "progressive_worker_evidence_attempts",
    "progressive_worker_hub_receipts",
    "progressive_worker_evidence_delivery_claims",
    "progressive_worker_report_science_proofs",
    "progressive_report_archive_bundles",
    "progressive_report_archive_members",
  ]) {
    state[table] = await f.db
      .execute(sql`SELECT encode(sha256(convert_to(to_jsonb(t.*)::text,'UTF8')),'hex') AS identity
      FROM ${sql.identifier(table)} t WHERE t.sim_job_id=${f.executionId}::uuid ORDER BY identity`);
  }
  state.job = await f.db.execute(
    sql`SELECT to_jsonb(j.*)::text AS identity FROM sim_jobs j WHERE j.id=${f.executionId}::uuid`,
  );
  state.promise = await f.db.execute(
    sql`SELECT to_jsonb(p.*)::text AS identity FROM sync_sweep_promises p WHERE p.id=${f.promiseId}::uuid`,
  );
  state.histories = await f.db
    .execute(sql`SELECT encode(sha256(convert_to(to_jsonb(h.*)::text,'UTF8')),'hex') AS identity
    FROM force_history h JOIN result_attempts a ON a.id=h.result_attempt_id WHERE a.sim_job_id=${f.executionId}::uuid ORDER BY identity`);
  return state;
}
const commitPrepared = (
  f: Fixture,
  token: NonNullable<
    Awaited<ReturnType<typeof prepareHistoricalWorkerStagingCopies>>
  >,
) =>
  // Match the background boundary: a rejected pin or SQL refusal rolls back
  // the complete optional page and leaves ordinary ingestion available.
  coverPreparedHistoricalWorkerStagingCopies(f.db, token).catch(() => 0);
const volumePath = (f: Fixture, p: Awaited<ReturnType<typeof pageFor>>) =>
  join(f.volume, p.object.sha256.slice(0, 2), p.object.sha256 + ".jsonl.gz");

it.each([true, false])(
  "covers a complete original archived page with one decode and no new science or leases (inline=%s)",
  async (inline) => {
    await fixture(async (f) => {
      await prepareBackground(f);
      const p = await pageFor(f, range(3473, 3509));
      await apply(f, p);
      const expected = range(3473, 3508).filter((s) => s !== f.sourceSequence);
      expect(
        await f.db.execute(sql`SELECT sequence FROM progressive_worker_reports
      WHERE sim_job_id=${f.executionId}::uuid AND sequence BETWEEN 3473 AND 3509 AND archived_at IS NULL`),
      ).toEqual([]);
      if (inline) {
        expect(p.page.members[0].reportText).toContain(
          '"solver_budget_progress"',
        );
        expect(p.page.members[0].reportText).toContain('"scheduling"');
        const [marker] = await f.db
          .execute(sql`SELECT report->'status' AS status FROM progressive_worker_reports
        WHERE sim_job_id=${f.executionId}::uuid AND sequence=3473`);
        expect(marker.status).not.toHaveProperty("solver_budget_progress");
        expect(marker.status).not.toHaveProperty("scheduling");
      }
      const before = await retainedArchiveState(f),
        bytes = await readFile(volumePath(f, p));
      const preparation = vi.spyOn(
        coldStaging,
        "prepareHistoricalWorkerStagingCopies",
      );
      const network = vi
        .spyOn(globalThis, "fetch")
        .mockRejectedValue(
          new Error("No network in complete local-page coverage"),
        );
      const claimed = vi.fn();
      expect(
        await stageNextProgressiveWorkerEvidence(f.db, noEngine, {
          afterEvidenceClaimed: claimed,
        }),
      ).toBe(true);
      expect(claimed).not.toHaveBeenCalled();
      expect(preparation).toHaveBeenCalledOnce();
      const token = await preparation.mock.results[0].value;
      expect(token?.metrics).toMatchObject({ pages: 1, decoderPasses: 1 });
      expect(network).not.toHaveBeenCalled();
      expect((await coveredRows(f)).map((r) => r.sequence)).toEqual(expected);
      expect(await f.db.execute(progressiveStagingSelectionSql(false))).toEqual(
        [],
      );
      expect(await retainedArchiveState(f)).toEqual(before);
      expect(await readFile(volumePath(f, p))).toEqual(bytes);
      // Coverage never invents target evidence; explicit recovery still stages
      // this original and retains the very same rejected/accepted attempt IDs.
      const attempts = before.result_attempts;
      expect(
        await stageProgressiveWorkerEvidence(f.db, noEngine, f.executionId, {
          reportSequence: 3473,
        }),
      ).toMatchObject({ kind: "staged", sequence: 3473 });
      expect((await retainedArchiveState(f)).result_attempts).toEqual(attempts);
    }, inline);
  },
  120000,
);

it("does not claim an original covered by another lane while cold preparation is paused", async () => {
  await fixture(async (f) => {
    await prepareBackground(f);
    await apply(f, await pageFor(f, range(3473, 3509)));
    const before = await retainedArchiveState(f),
      claimed = vi.fn();
    const realPrepare = coldStaging.prepareHistoricalWorkerStagingCopies;
    let release!: () => void, entered!: () => void;
    const paused = new Promise<void>((resolve) => {
      release = resolve;
    });
    const ready = new Promise<void>((resolve) => {
      entered = resolve;
    });
    let first = true;
    let firstToken: Awaited<ReturnType<typeof realPrepare>> | undefined;
    vi.spyOn(
      coldStaging,
      "prepareHistoricalWorkerStagingCopies",
    ).mockImplementation(async (...args) => {
      const shouldPause = first;
      first = false;
      let token: Awaited<ReturnType<typeof realPrepare>>;
      try {
        token = await realPrepare(...args);
        if (shouldPause) firstToken = token;
      } finally {
        if (shouldPause) entered();
      }
      if (shouldPause) await paused;
      return token;
    });
    const earlier = stageNextProgressiveWorkerEvidence(f.db, noEngine, {
      afterEvidenceClaimed: claimed,
    });
    void earlier.catch(() => {});
    // Both lanes use real preparation/commit. The pause holds no DB transaction
    // or owner lock, so the active-preferring lane can finish independently.
    try {
      await ready;
      expect(firstToken).toBeTruthy();
      expect(
        await stageNextProgressiveWorkerEvidence(f.db, noEngine, {
          preferActive: true,
          afterEvidenceClaimed: claimed,
        }),
      ).toBe(true);
      expect((await coveredRows(f)).length).toBeGreaterThan(0);
    } finally {
      release();
      await earlier.catch(() => {});
    }
    expect(await earlier).toBe(false);
    expect(claimed).not.toHaveBeenCalled();
    expect(await retainedArchiveState(f)).toEqual(before);
    expect(
      await stageProgressiveWorkerEvidence(f.db, noEngine, f.executionId, {
        reportSequence: 3473,
      }),
    ).toMatchObject({ kind: "staged", sequence: 3473 });
  }, true);
}, 120000);

// Extend the real archive/DB acceptance boundary. Wrap only its source recheck
// to make PostgreSQL actually wait after the owner lock; connection refusal or
// a rejected JS promise cannot demonstrate server cancellation/lock release.
function interceptColdSql(
  db: DB,
  intercept: (connection: DB, query: SQL) => Promise<unknown> | undefined,
): DB {
  return new Proxy(db, {
    get(target, key) {
      if (key === "transaction")
        return (run: (tx: DB) => Promise<unknown>) =>
          target.transaction((tx) =>
            run(interceptColdSql(tx as unknown as DB, intercept)),
          );
      if (key === "execute")
        return (query: SQL) =>
          intercept(target, query) ?? target.execute(query);
      const value = Reflect.get(target, key);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}
const sqlState = (error: unknown): string | undefined => {
  if (!error || typeof error !== "object") return undefined;
  const detail = error as { code?: string; cause?: unknown };
  return detail.code ?? sqlState(detail.cause);
};

// Kill only the actual optional child, after it reads a real authenticated
// archive. This reproduces a fatal process exit without allocating an OOM load
// or installing a process-wide error handler in the parent test runner.
function killColdChildAfterPageRead() {
  const emit = ChildProcess.prototype.emit;
  let child: ChildProcess | undefined;
  let killed = false;
  let closed = false;
  const transport = vi
    .spyOn(ChildProcess.prototype, "emit")
    .mockImplementation(function (this: ChildProcess, event, ...args) {
      if (this === child && event === "close") closed = true;
      // Buffered replies from the killed child cannot supply a late success.
      if (this === child && event === "message") return true;
      if (!child && event === "message" && args[0]?.kind === "page-read") {
        child = this;
        killed = child.kill("SIGKILL");
        return true;
      }
      return Reflect.apply(emit, this, [event, ...args]);
    });
  return {
    restore: () => transport.mockRestore(),
    assertJoined() {
      expect(killed).toBe(true);
      expect(closed).toBe(true);
      expect(child?.pid).toBeGreaterThan(0);
      expect(child?.pid).not.toBe(process.pid);
      expect(child?.signalCode).toBe("SIGKILL");
      expect(child?.connected).toBe(false);
    },
  };
}

function restoreGate<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>(done => { resolve = done; });
  return { promise, resolve };
}

// Observe only this fixed restore entry. Holding the real close notification
// lets the test distinguish receiving a result from finishing process cleanup.
function observeRestoreChild(holdClose = false, replaceMessage?: (value: unknown) => unknown) {
  const emit = ChildProcess.prototype.emit;
  const closed = restoreGate();
  let child: ChildProcess | undefined, closeArgs: unknown[] | undefined;
  const transport = vi.spyOn(ChildProcess.prototype, "emit").mockImplementation(function (this: ChildProcess, event, ...args) {
    if (!child && this.spawnargs?.some(arg => arg.endsWith("/progressive-worker-report-read-process.ts"))) child = this;
    if (this === child && event === "close") {
      closed.resolve();
      if (holdClose) { closeArgs = args; return true; }
    }
    if (this === child && event === "message" && replaceMessage) args[0] = replaceMessage(args[0]);
    return Reflect.apply(emit, this, [event, ...args]);
  });
  const release = () => {
    holdClose = false;
    if (child && closeArgs) {
      const args = closeArgs;
      closeArgs = undefined;
      Reflect.apply(emit, child, ["close", ...args]);
    }
  };
  return {
    closed: closed.promise,
    get child() { return child; },
    inject(value: unknown) {
      if (!child) throw new Error("Restore child has not started");
      Reflect.apply(emit, child, ["message", value]);
    },
    release,
    restore() { release(); transport.mockRestore(); },
  };
}

async function supervisedReadFixture(f: Fixture) {
  await prepareBackground(f);
  await apply(f, await pageFor(f, [3473, f.sourceSequence]));
  const [stored] = await f.db.execute(sql`SELECT content_signature FROM progressive_worker_reports
    WHERE sim_job_id=${f.executionId}::uuid AND sequence=3473`);
  let identity: ProgressiveReportArchiveIdentity | undefined, text: string | undefined;
  installProgressiveReportArchiveReader({ read: async pin => {
    identity = pin;
    return text = await readStoredWorkerArchiveText(f.db, pin);
  } });
  await readProgressiveReport(f.db, { sourceKind: "worker", executionId: f.executionId,
    sequence: 3473, contentSignature: String(stored.content_signature) });
  if (!identity || text === undefined) throw new Error("Expected a real archived report restore");
  const { signal: _signal, ...pin } = identity;
  const request: WorkerReportReadProcessRequest = { kind: "start", operation: "report-read",
    job: f.executionId, sequence: 3473, expires: Date.now() + DEFAULT_PROGRESSIVE_REPORT_READ_TIMEOUT_MS, identity: pin };
  const execute = async (query: Parameters<typeof localQuery>[0]) => [...await f.db.execute(localQuery(query))];
  const result = (message: Record<string, unknown>) => {
    if (typeof message.text !== "string") throw new Error("Invalid isolated worker report text");
    return message.text;
  };
  return { request, text, execute, result };
}

it.each([false, true])("reaps a real report restore before returning its exact archived bytes (cancel during reaping=%s)", async cancel => {
  await fixture(async f => {
    const read = await supervisedReadFixture(f), before = await retainedArchiveState(f);
    const stop = new AbortController(), process = observeRestoreChild(true);
    const result = vi.fn(read.result);
    let settled = false;
    const outcome = runHistoricalStagingProcess(read.request, { signal: stop.signal, execute: read.execute, result })
      .then(value => ({ value }), error => ({ error })).finally(() => { settled = true; });
    try {
      await process.closed;
      expect(result).toHaveBeenCalledOnce();
      expect(settled, "A result message is provisional until close").toBe(false);
      if (cancel) stop.abort();
      process.release();
      if (cancel) expect(await outcome).toMatchObject({ error: { reason: "aborted" } });
      else expect(await outcome).toEqual({ value: read.text });
      expect(process.child?.pid).toBeGreaterThan(0);
      expect(process.child?.pid).not.toBe(globalThis.process.pid);
      expect(process.child?.connected).toBe(false);
      expect(await retainedArchiveState(f)).toEqual(before);
      expect(await coveredRows(f)).toEqual([]);
      expect(await f.db.execute(progressiveStagingSelectionSql(false))).toHaveLength(1);
    } finally { stop.abort(); process.restore(); await outcome; }
  }, false, [0], { minimalReports: true });
}, 120000);

it.each(["cancel", "deadline", "busy SQL", "premature result"] as const)(
  "joins outstanding caller SQL after a supervised report restore encounters %s and permits an exact retry", async kind => {
    await fixture(async f => {
      const read = await supervisedReadFixture(f), before = await retainedArchiveState(f);
      const entered = restoreGate(), drain = restoreGate(), stop = new AbortController();
      const process = observeRestoreChild(), result = vi.fn(read.result);
      const execute = vi.fn(async (query: Parameters<typeof localQuery>[0]) => {
        const rows = await read.execute(query);
        entered.resolve();
        await drain.promise;
        return rows;
      });
      let settled = false, restoreClock: (() => void) | undefined;
      const outcome = runHistoricalStagingProcess(read.request, { signal: stop.signal, execute, result })
        .then(value => ({ value }), error => ({ error })).finally(() => { settled = true; });
      try {
        await Promise.race([entered.promise, outcome.then(() => { throw new Error("Restore ended before its SQL probe"); })]);
        if (kind === "cancel") stop.abort();
        else if (kind === "deadline") {
          const clock = vi.spyOn(Date, "now").mockReturnValue(read.request.expires);
          restoreClock = () => clock.mockRestore();
          process.inject({ kind: "page-read" });
        } else if (kind === "busy SQL") process.inject({ kind: "sql", id: 2, query: { text: "SELECT 1", params: [] } });
        else process.inject({ kind: "done", text: read.text });
        await process.closed;
        expect(settled, "A dead child must not abandon its caller-owned SQL").toBe(false);
        expect(result).not.toHaveBeenCalled();
        expect(execute).toHaveBeenCalledOnce();
        drain.resolve();
        expect(await outcome).toMatchObject({ error: { reason: kind === "cancel" ? "aborted" : kind === "deadline" ? "deadline" : "protocol" } });
        restoreClock?.();
        expect(await retainedArchiveState(f)).toEqual(before);
        expect(await coveredRows(f)).toEqual([]);
        expect(await f.db.execute(progressiveStagingSelectionSql(false))).toHaveLength(1);
        expect(await runHistoricalStagingProcess({ ...read.request, expires: Date.now() + DEFAULT_PROGRESSIVE_REPORT_READ_TIMEOUT_MS },
          { execute: read.execute, result: read.result })).toBe(read.text);
        expect(await retainedArchiveState(f)).toEqual(before);
      } finally {
        restoreClock?.(); stop.abort(); drain.resolve(); process.restore(); await outcome;
      }
    }, false, [0], { minimalReports: true });
  }, 120000,
);

function invalidRestoreRequest(): WorkerReportReadProcessRequest {
  const job = randomUUID();
  return { kind: "start", operation: "report-read", job, sequence: 3, expires: Date.now() + DEFAULT_PROGRESSIVE_REPORT_READ_TIMEOUT_MS,
    identity: { sourceKind: "worker", memberKind: "report", executionId: job, sequence: 3,
      signature: "a".repeat(64), reportSha256: "b".repeat(64), reportByteSize: 1,
      bucket: "isolated-read", objectKey: "isolated-read", generation: "7", mimeType: "application/gzip",
      compression: "gzip", archiveFormat: "jsonl", storedSha256: "c".repeat(64), storedByteSize: 1, crc32c: "AAAAAA==" } };
}

it.each(["execution", "sequence", "source", "member"] as const)("refuses a real restore child's mismatched %s identity before SQL", async change => {
  const request = invalidRestoreRequest();
  if (change === "execution") request.identity.executionId = randomUUID();
  if (change === "sequence") request.identity.sequence++;
  if (change === "source") request.identity.sourceKind = "remote";
  if (change === "member") Object.assign(request.identity, { memberKind: "conflict" });
  const process = observeRestoreChild(), execute = vi.fn(async () => []), result = vi.fn();
  try {
    await expect(runHistoricalStagingProcess(request, { execute, result })).rejects.toMatchObject({ reason: "operation" });
    await process.closed;
    expect(execute).not.toHaveBeenCalled();
    expect(result).not.toHaveBeenCalled();
    expect(process.child?.connected).toBe(false);
  } finally { process.restore(); }
});

it.each([
  { name: "null", message: null },
  { name: "array", message: [] },
  { name: "unknown kind", message: { kind: "unexpected" } },
  { name: "out-of-order SQL", message: { kind: "sql", id: 2, query: { text: "SELECT 1", params: [] } } },
  { name: "fractional SQL id", message: { kind: "sql", id: 1.5, query: { text: "SELECT 1", params: [] } } },
  { name: "invalid SQL parameters", message: { kind: "sql", id: 1, query: { text: "SELECT 1", params: {} } } },
  { name: "non-text result", message: { kind: "done", text: 42 } },
])(
  "rejects malformed restore IPC without executing SQL or accepting text: $name", async ({ message }) => {
    const request = invalidRestoreRequest();
    request.identity.sequence++; // The real child refuses before accessing storage.
    const process = observeRestoreChild(false, () => message), execute = vi.fn(async () => []);
    try {
      await expect(runHistoricalStagingProcess(request, { execute, result(value) {
        if (typeof value.text !== "string") throw new Error("Invalid isolated worker report text");
        return value.text;
      } })).rejects.toMatchObject({ reason: "protocol" });
      await process.closed;
      expect(execute).not.toHaveBeenCalled();
      expect(process.child?.connected).toBe(false);
    } finally { process.restore(); }
  },
);

it("does not start caller SQL when cancellation arrives before the queued restore RPC executes", async () => {
  const request = invalidRestoreRequest(), stop = new AbortController();
  request.identity.sequence++;
  const process = observeRestoreChild(false, () => {
    // Queue cancellation before the supervisor queues the SQL microtask.
    queueMicrotask(() => stop.abort());
    return { kind: "sql", id: 1, query: { text: "SELECT 1", params: [] } };
  });
  const execute = vi.fn(async () => []), result = vi.fn();
  try {
    await expect(runHistoricalStagingProcess(request, { signal: stop.signal, execute, result }))
      .rejects.toMatchObject({ reason: "aborted" });
    await process.closed;
    expect(execute).not.toHaveBeenCalled();
    expect(result).not.toHaveBeenCalled();
    expect(process.child?.connected).toBe(false);
  } finally { stop.abort(); process.restore(); }
});

// Process startup and joining the reaped child share this test envelope.
// invalidRestoreRequest still supplies the production read deadline.
it("isolates a native delivery read and reaps its child when the archive pin is invalid", async () => {
  const { identity, expires } = invalidRestoreRequest();
  identity.archiveFormat = "shared-result-v1";
  const execute = vi.fn(async () => { throw new Error("An invalid native archive must not query storage"); });
  const db = { execute } as unknown as DB, stop = new AbortController();
  const reader = makeWorkerDeliveryArchiveReader(db), process = observeRestoreChild();
  const outcome = reader.read({ ...identity, signal: stop.signal }, db, { deadlineAtMs: expires });
  try {
    await expect(outcome).rejects.toMatchObject({ message: "Worker report restoration process failed" });
    await reader.join!(stop.signal);
    await process.closed;
    expect(process.child?.pid).toBeGreaterThan(0);
    expect(process.child?.pid).not.toBe(globalThis.process.pid);
    expect(process.child?.connected).toBe(false);
    expect(execute).not.toHaveBeenCalled();
  } finally { stop.abort(); process.restore(); await Promise.allSettled([outcome]); }
}, 30_000);

it.each(["statement", "lock"] as const)(
  "cancels a slow cold %s recheck, releases its transaction locks and restores caller/pool limits",
  async (kind) => {
    const observer = createClient({ max: 1 });
    try {
      await fixture(async (f) => {
        await prepareBackground(f);
        await apply(f, await pageFor(f, range(3473, 3509)));
        const prepared = await prepareHistoricalWorkerStagingCopies(
          f.db,
          f.executionId,
          3473,
        );
        if (!prepared) throw new Error("Expected a real cold preparation");
        const before = await retainedArchiveState(f);
        const limits = sql`SELECT current_setting('statement_timeout') AS statement,current_setting('lock_timeout') AS lock`;
        const poolLimits = await observer.db.execute(limits);
        // A shorter caller limit must win and survive a failed nested call.
        await f.db.execute(
          sql`SET LOCAL statement_timeout='900ms'; SET LOCAL lock_timeout='700ms'`,
        );
        const callerLimits = await f.db.execute(limits);
        const probe = randomUUID(),
          blocker = randomUUID();
        let held!: () => void, observed!: () => void;
        const ownerLocked = new Promise<void>((resolve) => {
          held = resolve;
        });
        const observerReady = new Promise<void>((resolve) => {
          observed = resolve;
        });
        let injected = false;
        const delayed = interceptColdSql(f.db, (connection, query) => {
          const text = new PgDialect().sqlToQuery(query).sql;
          if (
            injected ||
            !text.includes("JOIN public.progressive_worker_evidence_receipts e")
          )
            return;
          injected = true;
          return (async () => {
            // This marker is acquired in the SAME savepoint as the owner lock.
            await connection.execute(
              sql`SELECT pg_advisory_xact_lock(hashtextextended(${probe},0))`,
            );
            held();
            await observerReady;
            if (kind === "lock")
              return connection.execute(
                sql`SELECT pg_advisory_xact_lock(hashtextextended(${blocker},0))`,
              );
            return connection.execute(sql`SELECT pg_sleep(5)`);
          })();
        });
        await observer.db.transaction(async (watch) => {
          if (kind === "lock")
            await watch.execute(
              sql`SELECT pg_advisory_xact_lock(hashtextextended(${blocker},0))`,
            );
          const started = performance.now();
          const result = coverPreparedHistoricalWorkerStagingCopies(
            delayed,
            prepared,
          ).then(
            () => null,
            (error: unknown) => error,
          );
          try {
            await Promise.race([
              ownerLocked,
              result.then(() => {
                throw new Error(
                  "Cold recheck ended before taking the owner lock",
                );
              }),
            ]);
            const [during] = await watch.execute(
              sql`SELECT pg_try_advisory_xact_lock(hashtextextended(${probe},0)) AS available`,
            );
            expect(during.available).toBe(false);
          } finally {
            observed();
            await result;
          }
          expect(sqlState(await result)).toBe(
            kind === "lock" ? "55P03" : "57014",
          );
          expect(performance.now() - started).toBeLessThan(3_000);
          const [after] = await watch.execute(
            sql`SELECT pg_try_advisory_xact_lock(hashtextextended(${probe},0)) AS available`,
          );
          expect(after.available).toBe(true);
        });
        expect(injected).toBe(true);
        expect(await f.db.execute(limits)).toEqual(callerLimits);
        expect(await observer.db.execute(limits)).toEqual(poolLimits);
        expect(await coveredRows(f)).toEqual([]);
        expect(await retainedArchiveState(f)).toEqual(before);
        expect(
          await f.db.execute(progressiveStagingSelectionSql(false)),
        ).toHaveLength(1);
      }, true);
    } finally {
      await observer.sql.end();
    }
  },
  120000,
);

it.each([
  "non-clock-budget",
  "budget-numeric-type",
  "numeric-object",
  "scheduling",
  "unknown-status",
  "numeric-token",
  "invalid-elapsed",
] as const)(
  "keeps an archived original with changed %s on the ordinary path",
  async (reason) => {
    await fixture(async (f) => {
      await prepareBackground(f);
      await stageNextProgressiveWorkerEvidence(f.db, noEngine);
      await stageNextProgressiveWorkerEvidence(f.db, noEngine);
      const earlierCopies = await coveredRows(f);
      await apply(f, await pageFor(f, [f.sourceSequence]));
      await f.append(3510, {
        mutate(r) {
          if (reason === "non-clock-budget")
            Object.assign(r.status.solver_budget_progress!.cases[0], {
              unknown_budget_limit: 17,
            });
          if (reason === "budget-numeric-type")
            Object.assign(r.status.solver_budget_progress!.cases[0], {
              numeric_guard: { text: "1.23" },
            });
          if (reason === "numeric-object")
            Object.assign(r.status, { numericScale: { text: "1.23" } });
          if (reason === "scheduling")
            Object.assign(r.status, { scheduling: { lane: "different" } });
          if (reason === "unknown-status")
            Object.assign(r.status, { unknown_diagnostic: { remaining: 1 } });
          if (reason === "invalid-elapsed")
            r.status.solver_budget_progress!.cases[0].solver_active_seconds =
              -1;
        },
        ...(reason === "numeric-token"
          ? {
              sourceText: (r: ProgressiveRemoteReport) =>
                JSON.stringify(r).replace(
                  '"numericScale":1.23',
                  '"numericScale":1.2300',
                ),
            }
          : {}),
      });
      await f.append(3511, { headerState: "cancelled" });
      const p = await pageFor(f, [3510]);
      await apply(f, p);
      const [target] = await f.db.execute(
        sql`SELECT archived_at FROM progressive_worker_reports WHERE sim_job_id=${f.executionId}::uuid AND sequence=3510`,
      );
      expect(target.archived_at).not.toBeNull();
      const before = await retainedArchiveState(f);
      expect(
        await prepareHistoricalWorkerStagingCopies(f.db, f.executionId, 3510),
      ).toBeNull();
      expect(await coveredRows(f)).toEqual(earlierCopies);
      expect(await retainedArchiveState(f)).toEqual(before);
      expect(
        (await f.db.execute(progressiveStagingSelectionSql(false))).length,
      ).toBeGreaterThan(0);
      // Isolate this original. Ordinary staging validates the stored budget
      // before granting a lease, even when the archive is authentic.
      await stageProgressiveWorkerEvidence(f.db, noEngine, f.executionId, {
        reportSequence: 3511,
      });
      const beforeClaim =
        reason === "invalid-elapsed" ? await retainedArchiveState(f) : null;
      const expectedError =
        reason === "invalid-elapsed"
          ? "Remote report changes an owned physical case or measured budget"
          : "ordinary archived boundary observed";
      const claim = vi.fn(async () => {
        throw new Error("ordinary archived boundary observed");
      });
      await expect(
        stageNextProgressiveWorkerEvidence(f.db, noEngine, {
          afterEvidenceClaimed: claim,
        }),
      ).rejects.toThrow(expectedError);
      if (reason === "invalid-elapsed") {
        expect(claim).not.toHaveBeenCalled();
        expect(await retainedArchiveState(f)).toEqual(beforeClaim);
      } else {
        expect(claim).toHaveBeenCalledOnce();
      }
      expect(
        await f.db.execute(sql`SELECT attempt_count,last_error FROM progressive_worker_staging_failures
          WHERE sim_job_id=${f.executionId}::uuid AND sequence=3510`),
      ).toEqual([{ attempt_count: 1, last_error: expectedError }]);
      expect((await coveredRows(f)).some((r) => r.sequence === 3510)).toBe(
        false,
      );
    }, true);
  },
  120000,
);

it.each([
  "lease",
  "expired-lease-generation",
  "promise",
  "settings",
  "attempt-payload",
  "coefficient",
  "source-association",
  "hub-receipt",
  "competing-attempt",
] as const)(
  "refuses a prepared archived page after %s changes before the owner transaction",
  async (reason) => {
    await fixture(async (f) => {
      await prepareBackground(f);
      await apply(f, await pageFor(f, range(3473, 3509)));
      const prepared = await prepareHistoricalWorkerStagingCopies(
        f.db,
        f.executionId,
        3473,
      );
      expect(prepared).not.toBeNull();
      if (!prepared)
        throw new Error("Expected a real authenticated historical preparation");
      if (reason === "lease" || reason === "expired-lease-generation")
        await f.db
          .execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,
        ingest_lease_expires_at=clock_timestamp()+${reason === "lease" ? "1 hour" : "-1 second"}::interval WHERE id=${f.executionId}::uuid`);
      if (reason === "promise")
        await f.db.execute(
          sql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour' WHERE id=${f.promiseId}::uuid`,
        );
      if (reason === "settings")
        await f.db.execute(
          sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true WHERE id=1`,
        );
      if (reason === "attempt-payload")
        await f.db
          .execute(sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{original_error}','"changed forensic diagnostic"'::jsonb,true)
        WHERE id IN (SELECT result_attempt_id FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence})`);
      if (reason === "coefficient")
        await f.db
          .execute(sql`UPDATE result_attempts SET cl=coalesce(cl,0)+0.01 WHERE id IN
        (SELECT result_attempt_id FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence})`);
      if (reason === "source-association")
        await f.db.execute(
          sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence}`,
        );
      if (reason === "hub-receipt")
        await f.db.execute(
          sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${f.executionId}::uuid`,
        );
      if (reason === "competing-attempt")
        await f.db
          .execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
        SELECT sim_job_id,3509,${f.attemptId}::uuid,point_content_signature FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence}`);
      const before = await retainedArchiveState(f);
      const read = vi.spyOn(
        productPageReads,
        "readLegacyWorkerProductPageMembers",
      );
      const decode = vi.spyOn(legacyPageCodec, "readLegacyPageMembers");
      const network = vi
        .spyOn(globalThis, "fetch")
        .mockRejectedValue(
          new Error("No object reads in coverage transaction"),
        );
      expect(await commitPrepared(f, prepared)).toBe(0);
      expect(read).not.toHaveBeenCalled();
      expect(decode).not.toHaveBeenCalled();
      expect(network).not.toHaveBeenCalled();
      expect(await coveredRows(f)).toEqual([]);
      expect(await retainedArchiveState(f)).toEqual(before);
      expect(await commitPrepared(f, prepared)).toBe(0); // A refusal consumes the pin.
    }, true);
  },
  120000,
);

it("retains every original and ordinary eligibility when the compressed archived page is corrupt", async () => {
  await fixture(async (f) => {
    await prepareBackground(f);
    const p = await pageFor(f, range(3473, 3509));
    await apply(f, p);
    const before = await retainedArchiveState(f),
      path = volumePath(f, p),
      original = await readFile(path),
      changed = Buffer.from(original);
    changed[Math.floor(changed.length / 2)] ^= 1;
    await writeFile(path, changed);
    try {
      await expect(
        prepareHistoricalWorkerStagingCopies(f.db, f.executionId, 3473),
      ).rejects.toThrow();
      expect(await coveredRows(f)).toEqual([]);
      expect(await retainedArchiveState(f)).toEqual(before);
      expect(
        await f.db.execute(progressiveStagingSelectionSql(false)),
      ).toHaveLength(1);
    } finally {
      await writeFile(path, original);
    }
    const prepared = await prepareHistoricalWorkerStagingCopies(
      f.db,
      f.executionId,
      3473,
    );
    expect(prepared).not.toBeNull();
  }, true);
}, 120000);

it.each([
  "missing",
  "duplicate",
  "body-digest",
  "row-digest",
  "signature",
  "scope",
  "crc",
  "eof",
] as const)(
  "refuses a %s page boundary without partial scheduling coverage",
  async (reason) => {
    await fixture(async (f) => {
      await prepareBackground(f);
      const p = await pageFor(f, [3473, f.sourceSequence]);
      await apply(f, p);
      const request: productPageReads.LegacyWorkerProductReadRequest = {
        version: 1,
        sourceInstance: f.instanceId,
        solverId: f.solverId,
        scopeSha256: p.page.scopeSha256,
        object: { ...p.object },
        members: p.page.members.map((m) => ({
          executionId: m.executionId,
          sequence: m.sequence,
          kind: m.kind,
          contentSignature: m.contentSignature,
          reportSha256: m.reportSha256,
          reportByteSize: m.reportByteSize,
          rowSha256: m.rowSha256,
          rowByteSize: Buffer.byteLength(m.rowText),
        })),
      };
      if (reason === "missing") request.members.pop();
      if (reason === "duplicate")
        request.members[1] = { ...request.members[0] };
      if (reason === "body-digest")
        request.members[1].reportSha256 = "a".repeat(64);
      if (reason === "row-digest")
        request.members[1].rowSha256 = "a".repeat(64);
      if (reason === "signature")
        request.members[1].contentSignature = "a".repeat(64);
      if (reason === "scope") request.scopeSha256 = "a".repeat(64);
      if (reason === "crc")
        request.object.crc32c =
          request.object.crc32c === "AAAAAA==" ? "AQAAAA==" : "AAAAAA==";
      const bytes = await readFile(volumePath(f, p)),
        before = await retainedArchiveState(f);
      if (reason === "eof")
        await writeFile(volumePath(f, p), bytes.subarray(0, bytes.length - 1));
      try {
        await expect(
          productPageReads.readLegacyWorkerProductPageMembers(f.db, request),
        ).rejects.toThrow();
        expect(await coveredRows(f)).toEqual([]);
        expect(await retainedArchiveState(f)).toEqual(before);
      } finally {
        if (reason === "eof") await writeFile(volumePath(f, p), bytes);
      }
    });
  },
  120000,
);

it.each([
  { count: 128, bytes: 33 * 64 * 1024, inlineRow: false },
  { count: 120, bytes: 2_232_358, inlineRow: true },
])(
  "charges every logical occurrence in an oversized $count-member page (inline row=$inlineRow)",
  async ({ count, bytes, inlineRow }) => {
    await fixture(async (f) => {
      const p = await pageFor(f, [f.sourceSequence]),
        first = p.page.members[0];
      const chunk = Buffer.alloc(64 * 1024, "a"),
        chunkHash = hash(chunk),
        repeats = Math.floor(bytes / chunk.length),
        tail = Buffer.alloc(bytes % chunk.length, "a");
      const body = Buffer.concat([...Array<Buffer>(repeats).fill(chunk), tail]),
        bodyHash = hash(body),
        row = inlineRow ? body.toString("utf8") : first.rowText;
      const references = [
        ...Array<string>(repeats).fill(chunkHash),
        ...(tail.length ? [hash(tail)] : []),
      ];
      const members = Array.from({ length: count }, (_, i) => ({
        ...first,
        sequence: i + 1,
        reportSha256: bodyHash,
        rowSha256: hash(row),
        reportByteSize: body.length,
        contentSignature: hash("bounded-logical-fixture-" + i),
      }));
      const packed = gzipSync(
        [
          {
            type: "header",
            version: 1,
            sourceInstance: f.instanceId,
            solverId: f.solverId,
            scopeSha256: p.page.scopeSha256,
            start: { execution: 0, kind: "report", after: 0, copied: 0 },
            next: { execution: 1, kind: "report", after: count, copied: count },
            encoding: "sha256-chunks-v1",
          },
          {
            type: "chunk",
            sha256: chunkHash,
            base64: chunk.toString("base64"),
          },
          ...(tail.length
            ? [
                {
                  type: "chunk",
                  sha256: hash(tail),
                  base64: tail.toString("base64"),
                },
              ]
            : []),
          ...(!inlineRow
            ? [
                {
                  type: "chunk",
                  sha256: hash(row),
                  base64: Buffer.from(row).toString("base64"),
                },
              ]
            : []),
          ...members.map(({ rowText: _row, reportText: _body, ...m }) => ({
            ...m,
            type: "member",
            rowChunks: inlineRow ? references : [hash(row)],
            reportChunks: references,
          })),
          { type: "end", memberCount: members.length },
        ]
          .map((line) => JSON.stringify(line))
          .join("\n") + "\n",
      );
      const crc = new CRC32C();
      crc.update(packed);
      const sha = hash(packed),
        request: productPageReads.LegacyWorkerProductReadRequest = {
          version: 1,
          sourceInstance: f.instanceId,
          solverId: f.solverId,
          scopeSha256: p.page.scopeSha256,
          object: {
            bucket: p.object.bucket,
            objectKey: `legacy-worker-reports/v1/${f.instanceId}/${f.solverId}/${p.page.scopeSha256}/${sha}.jsonl.gz`,
            generation: p.object.generation,
            sha256: sha,
            byteSize: packed.length,
            crc32c: crc.toString(),
          },
          members: members.map((m) => ({
            executionId: m.executionId,
            sequence: m.sequence,
            kind: m.kind,
            contentSignature: m.contentSignature,
            reportSha256: m.reportSha256,
            reportByteSize: m.reportByteSize,
            rowSha256: m.rowSha256,
            rowByteSize: Buffer.byteLength(row),
          })),
        };
      expect(packed.length).toBeLessThan(1024 * 1024);
      expect(
        members.reduce(
          (n, m) => n + m.reportByteSize + Buffer.byteLength(row),
          0,
        ),
      ).toBeGreaterThan(256 * 1024 ** 2);
      await storeWorkerReportVolume(Readable.from([packed]), {
        storedSha256: sha,
        storedByteSize: packed.length,
      });
      await expect(
        productPageReads.readLegacyWorkerProductPageMembers(f.db, request),
      ).rejects.toMatchObject({ code: "member_invalid" });
      expect(await coveredRows(f)).toEqual([]);
    });
  },
  120000,
);

it("cancels real cold authentication without blocking the front thread or retaining a worker", async () => {
  await fixture(
    async (f) => {
      await prepareBackground(f);
      await apply(f, await pageFor(f, [3473, f.sourceSequence]));
      const before = await retainedArchiveState(f),
        stop = new AbortController();
      const checkpoint = vi.fn(() => {
        // The worker has fully read/decoded the real page and now parses/hashes
        // its signed originals. This callback runs on the responsive front thread.
        stop.abort();
      });
      await expect(
        prepareHistoricalWorkerStagingCopies(f.db, f.executionId, 3473, {
          signal: stop.signal,
          onPageRead: checkpoint,
        }),
      ).rejects.toThrow("Historical preparation aborted");
      expect(checkpoint).toHaveBeenCalledOnce();
      expect(await coveredRows(f)).toEqual([]);
      expect(await retainedArchiveState(f)).toEqual(before);
      // Completion awaits termination and releases the single cold heap slot.
      const fresh = await prepareHistoricalWorkerStagingCopies(
        f.db,
        f.executionId,
        3473,
      );
      if (!fresh) throw new Error("Cancellation retained a cold worker slot");
      expect(await commitPrepared(f, fresh)).toBe(1);
    },
    false,
    [0],
    {
      minimalReports: true,
      scientific(r) {
        r.result!.polars[0].attempts![0].force_history = {
          t: Array<number>(250_000).fill(0.125),
          cl: Array<number>(250_000).fill(0.4200000000000001),
          cd: Array<number>(250_000).fill(0.0300000000000001),
          cm: Array<number>(250_000).fill(-0.02),
        };
      },
    },
  );
}, 120000);

it("contains a killed RPC cold child, preserves ordinary eligibility and retries exact archived evidence", async () => {
  await fixture(async (f) => {
    await prepareBackground(f);
    const page = await pageFor(f, [3473, f.sourceSequence]);
    await apply(f, page);
    const before = await retainedArchiveState(f);
    const failure = killColdChildAfterPageRead();
    try {
      await expect(
        prepareHistoricalWorkerStagingCopies(f.db, f.executionId, 3473),
      ).rejects.toThrow("Historical staging process did not confirm coverage");
      failure.assertJoined();
    } finally {
      failure.restore();
    }
    expect(await coveredRows(f)).toEqual([]);
    expect(await retainedArchiveState(f)).toEqual(before);
    expect(hash(await readFile(volumePath(f, page)))).toBe(page.object.sha256);
    expect(
      await f.db.execute(progressiveStagingSelectionSql(false)),
    ).toHaveLength(1);
    expect(
      await f.db.execute(sql`SELECT * FROM progressive_worker_staging_failures
        WHERE sim_job_id=${f.executionId}::uuid`),
    ).toEqual([]);
    const fresh = await prepareHistoricalWorkerStagingCopies(
      f.db,
      f.executionId,
      3473,
    );
    if (!fresh) throw new Error("A killed cold child retained its admission slot");
    expect(await commitPrepared(f, fresh)).toBe(1);
    expect((await coveredRows(f)).map((r) => r.sequence)).toEqual([3473]);
    expect(await retainedArchiveState(f)).toEqual(before);
    expect(
      await f.db.execute(progressiveStagingSelectionSql(false)),
    ).toEqual([]);
  }, false, [0], { minimalReports: true });
}, 120000);

it("refuses an expired historical preparation without reopening its original", async () => {
  await fixture(async (f) => {
    await prepareBackground(f);
    await apply(f, await pageFor(f, range(3473, 3509)));
    const prepared = await prepareHistoricalWorkerStagingCopies(
      f.db,
      f.executionId,
      3473,
    );
    if (!prepared) throw new Error("Expected a real bounded preparation");
    const clock = vi.spyOn(Date, "now").mockReturnValue(Date.now() + 31_000);
    const read = vi.spyOn(
      productPageReads,
      "readLegacyWorkerProductPageMembers",
    );
    expect(await commitPrepared(f, prepared)).toBe(0);
    clock.mockRestore();
    expect(await commitPrepared(f, prepared)).toBe(0);
    expect(read).not.toHaveBeenCalled();
    expect(await coveredRows(f)).toEqual([]);
  }, true);
}, 120000);

// Vitest timeouts leave the fixture running. This later stack hook joins it
// before shared teardown resets the archive reader, environment and spies.
let completeArchivedWorkload: Promise<void> | undefined;
afterEach(async () => {
  await completeArchivedWorkload?.catch(() => undefined);
  completeArchivedWorkload = undefined;
}, 300_000);

for (const { members, resultBytes, points, inline } of [
  { members: 2, resultBytes: 18_000_000, points: 1, inline: false },
  { members: 12, resultBytes: 10_793_003, points: 3, inline: true },
  // The production failure shape: a small compressed page repeats one large
  // authentic result 19 times, just below the unchanged 256 MiB logical cap.
  { members: 19, resultBytes: 13_820_000, points: 1, inline: false },
  { members: 120, resultBytes: 2_229_041, points: 1, inline: false },
]) {
  it.sequential(
    `covers the complete ${members}-member archived workload near ${resultBytes} result bytes (${points} points, inline=${inline})`,
    async () => {
      const workloadStarted = performance.now();
      let phaseStarted = workloadStarted;
      const phases: Record<string, number> = {};
      const checkpoint = (phase: string) => {
        const now = performance.now();
        phases[phase] = now - phaseStarted;
        phaseStarted = now;
        console.info(
          "cold-page-workload-phase",
          JSON.stringify({
            members,
            phase,
            phaseMs: phases[phase],
            totalMs: now - workloadStarted,
          }),
        );
      };
      completeArchivedWorkload = fixture(
        async (f) => {
          checkpoint("fixture");
          const separateSource = members === 19;
          const targets = [
            3473,
            ...Array.from(
              { length: members - (separateSource ? 1 : 2) },
              (_, i) => 3330 + i,
            ),
          ];
          const copies = targets.filter((sequence) => sequence !== 3473);
          if (inline) {
            for (const sequence of copies) await f.append(sequence);
          } else await appendNormalizedCopies(f, copies);
          checkpoint("copies");
          await prepareBackground(f);
          checkpoint("staged-source");
          const p = await pageFor(
            f,
            separateSource ? targets : [...targets, f.sourceSequence],
          );
          checkpoint("target-archive");
          // Match the incident's two real page reads: the 19 target copies and
          // their independently archived, genuinely staged scientific source.
          const sourcePage = separateSource
            ? await pageFor(f, [f.sourceSequence])
            : null;
          if (sourcePage) checkpoint("source-archive");
          expect(p.page.members).toHaveLength(members);
          // Measure the actual PG text without reparsing another full JS copy.
          const [size] = await f.db
            .execute(sql`SELECT octet_length((public.resolve_progressive_report(r.report,r.result_payload_hash)->'result')::text)::int AS bytes
            FROM progressive_worker_reports r WHERE r.sim_job_id=${f.executionId}::uuid AND r.sequence=${f.sourceSequence}`);
          expect(Number(size.bytes)).toBeGreaterThan(resultBytes * 0.985);
          expect(Number(size.bytes)).toBeLessThan(resultBytes * 1.005);
          const logicalPage = p.page.members.reduce(
            (n, m) => n + m.reportByteSize + Buffer.byteLength(m.rowText),
            0,
          );
          expect(logicalPage).toBeLessThanOrEqual(256 * 1024 ** 2);
          if (members === 19 || members === 120)
            expect(logicalPage).toBeGreaterThan(250 * 1024 ** 2);
          if (members === 19) {
            expect(p.object.byteSize).toBeLessThan(1024 * 1024);
            expect(logicalPage / p.object.byteSize).toBeGreaterThan(200);
          }
          if (sourcePage) await apply(f, sourcePage);
          await apply(f, p);
          checkpoint("custody");
          const before = await retainedArchiveState(f),
            claimed = vi.fn();
          const selected = await f.db.execute(sql`
            SELECT pick.sim_job_id,pick.sequence::int AS sequence,
              report.archived_at IS NOT NULL AS cold
            FROM (${progressiveStagingSelectionSql(false)}) pick
            JOIN public.progressive_worker_reports report
              ON report.sim_job_id=pick.sim_job_id AND report.sequence=pick.sequence`);
          expect(selected).toHaveLength(1);
          expect(selected[0]).toMatchObject({ sim_job_id: f.executionId, cold: true });
          expect(targets).toContain(Number(selected[0].sequence));
          const realPrepare = coldStaging.prepareHistoricalWorkerStagingCopies;
          let preparationError: unknown;
          const preparation = vi.spyOn(
            coldStaging,
            "prepareHistoricalWorkerStagingCopies",
          ).mockImplementation(async (...args: Parameters<typeof realPrepare>) => {
            try {
              return await realPrepare(...args);
            } catch (error) {
              preparationError = error;
              throw error;
            }
          });
          const coverage = vi.spyOn(
            coldStaging,
            "coverPreparedHistoricalWorkerStagingCopies",
          );
          const started = performance.now();
          const staged = await stageNextProgressiveWorkerEvidence(f.db, noEngine, {
            afterEvidenceClaimed: claimed,
          });
          const elapsedMs = performance.now() - started;
          checkpoint("cold-staging");
          const token = await preparation.mock.results[0]?.value.catch(() => null);
          let coverageError: unknown;
          const covered = await coverage.mock.results[0]?.value.catch((error: unknown) => {
            coverageError = error;
            return null;
          });
          console.info("cold-page-preparation", {
            members,
            selected,
            elapsedMs,
            prepared: token != null,
            metrics: token?.metrics,
            error: preparationError instanceof Error ? preparationError.message : preparationError,
            covered,
            coverageError: coverageError instanceof Error ? coverageError.message : coverageError,
          });
          expect(staged).toBe(true);
          expect(claimed).not.toHaveBeenCalled();
          expect(preparation).toHaveBeenCalledOnce();
          expect(token?.metrics).toMatchObject({
            pages: separateSource ? 2 : 1,
            decoderPasses: separateSource ? 2 : 1,
            logical:
              logicalPage +
              (sourcePage?.page.members.reduce(
                (n, m) => n + m.reportByteSize + Buffer.byteLength(m.rowText),
                0,
              ) ?? 0),
          });
          expect(elapsedMs).toBeLessThan(30_000);
          expect((await coveredRows(f)).map((r) => r.sequence)).toEqual(
            [...targets].sort((a, b) => a - b),
          );
          expect(
            (await coveredRows(f)).every(
              (r) => (r.point_signatures as string[]).length === points,
            ),
          ).toBe(true);
          expect(await retainedArchiveState(f)).toEqual(before);
          expect(hash(await readFile(volumePath(f, p)))).toBe(p.object.sha256);
          if (sourcePage) {
            expect(hash(await readFile(volumePath(f, sourcePage)))).toBe(
              sourcePage.object.sha256,
            );
            expect(
              new Set((await coveredRows(f)).map((r) => r.source_sequence)),
            ).toEqual(new Set([f.sourceSequence]));
            // Equal result tokens must never substitute one report's signed
            // envelope for another, including across the page boundary.
            const signatures = await f.db.execute(sql`
              SELECT sequence::int, report_signature, source_signature
              FROM progressive_worker_staging_copies
              WHERE sim_job_id=${f.executionId}::uuid ORDER BY sequence`);
            expect([...signatures]).toEqual(p.page.members.map((member) => ({
              sequence: member.sequence,
              report_signature: member.contentSignature,
              source_signature: sourcePage.page.members[0].contentSignature,
            })));
          }
          // Retained by the parent's governed log. maxRSS is the process peak,
          // including fixture construction; child failure containment is tested
          // separately without exhausting the host or this parent heap.
          console.info(
            "cold-page-workload",
            JSON.stringify({
              members,
              resultBytes: Number(size.bytes),
              points,
              elapsedMs,
              phases,
              totalMs: performance.now() - workloadStarted,
              processMaxRssKiB: process.resourceUsage().maxRSS,
              preparation: token?.metrics,
              fallbackClaims: claimed.mock.calls.length,
            }),
          );
        },
        inline,
        Array.from({ length: points }, (_, i) => i),
        {
          minimalReports: true,
          scientific(r) {
            const point = r.result!.polars[0].attempts![0];
            const values = [0.125, 0.4200000000000001, 0.0300000000000001, -0.02];
            const bytesPerSample = values.reduce(
              (n, v) => n + JSON.stringify(v).length + 2,
              0,
            );
            const samples = Math.floor(
              (resultBytes - 16_384) / (points * bytesPerSample),
            );
            r.result!.polars[0].attempts = Array.from(
              { length: points },
              (_, i) => ({
                ...structuredClone(point),
                aoa_deg: i,
                case_slug: `isolated-reported-case-${i}`,
                force_history: {
                  t: Array<number>(samples).fill(values[0]),
                  cl: Array<number>(samples).fill(values[1]),
                  cd: Array<number>(samples).fill(values[2]),
                  cm: Array<number>(samples).fill(values[3]),
                },
              }),
            );
            r.status.completed_cases = points;
          },
        },
      );
      await completeArchivedWorkload;
    },
    // Allow full fixture setup/rollback headroom; the measured cold stage
    // still has its unchanged <30 s assertion and reader/SQL/heap limits.
    300_000,
  );
}

it.each([false, true])("refuses an authenticated archived history after one stored evidence sample changes (separate source=%s)", async (separateSource) => {
  await fixture(
    async (f) => {
      await prepareBackground(f);
      if (separateSource) await apply(f, await pageFor(f, [f.sourceSequence]));
      await apply(f, await pageFor(f, separateSource ? [3473] : [3473, f.sourceSequence]));
      const prepared = await prepareHistoricalWorkerStagingCopies(
        f.db,
        f.executionId,
        3473,
      );
      expect(prepared).not.toBeNull();
      expect(prepared?.metrics.pages).toBe(separateSource ? 2 : 1);
      await f.db
        .execute(sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{force_history,cl,399}','0.420001'::jsonb,false)
      WHERE id IN (SELECT result_attempt_id FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence})`);
      const [changed] = await f.db
        .execute(sql`SELECT evidence_payload#>>'{force_history,cl,399}' AS sample FROM result_attempts WHERE id IN
      (SELECT result_attempt_id FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence})`);
      expect(changed.sample).toBe("0.420001");
      if (!prepared) throw new Error("Expected a real history preparation");
      expect(await commitPrepared(f, prepared)).toBe(0);
      expect(
        await prepareHistoricalWorkerStagingCopies(f.db, f.executionId, 3473),
      ).toBeNull();
      expect(await coveredRows(f)).toEqual([]);
      expect(
        await f.db.execute(progressiveStagingSelectionSql(false)),
      ).toHaveLength(1);
    },
    false,
    [0],
    {
      minimalReports: true,
      scientific(r) {
        Object.assign(r.result!.polars[0].attempts![0], {
          force_history: {
            t: Array.from({ length: 400 }, (_, i) => i / 40),
            cl: Array<number>(400).fill(0.42),
            cd: Array<number>(400).fill(0.03),
          },
        });
      },
    },
  );
}, 120000);

it.each([true, false])(
  "the ordinary backlog drain covers only exact terminal snapshots without acquiring evidence leases (inline=%s)",
  async (inline) => {
    await fixture(async (f) => {
      await prepareBackground(f);
      const before = await protectedState(f);
      const claimed = vi.fn();
      for (const preferActive of [true, false]) {
        expect(
          await stageNextProgressiveWorkerEvidence(f.db, noEngine, {
            preferActive,
            afterEvidenceClaimed: claimed,
          }),
        ).toBe(true);
      }
      expect(
        await stageNextProgressiveWorkerEvidence(f.db, noEngine, {
          afterEvidenceClaimed: claimed,
        }),
      ).toBe(false);
      expect(claimed).not.toHaveBeenCalled();
      expect(
        await f.db.execute(progressiveStagingSelectionSql(false)),
      ).toHaveLength(0);
      expect(
        await f.db.execute(progressiveEvidenceWakeSql("staging", true)),
      ).toHaveLength(0);
      expect(
        (await f.db.execute(progressiveEvidenceWakeSql("staging", false)))[0]
          .wake_at,
      ).toBeNull();
      const rows = await coveredRows(f);
      expect(rows.map((r) => r.sequence)).toEqual(
        range(3473, 3508).filter((n) => n !== f.sourceSequence),
      );
      expect(new Set(rows.map((r) => r.source_sequence))).toEqual(
        new Set([f.sourceSequence]),
      );
      expect(new Set(rows.map((r) => r.result_sha256)).size).toBe(1);
      expect(await protectedState(f)).toEqual(before);
      // Explicit recovery still performs normal staging for the individual sequence.
      expect(
        await stageProgressiveWorkerEvidence(f.db, noEngine, f.executionId, {
          reportSequence: 3473,
        }),
      ).toMatchObject({ kind: "staged", sequence: 3473 });
    }, inline);
  },
  120000,
);

it("restores ordinary staging eligibility when the genuine source point or its hub acknowledgement disappears", async () => {
  await fixture(async (f) => {
    await prepareBackground(f);
    await stageNextProgressiveWorkerEvidence(f.db, noEngine);
    expect((await coveredRows(f)).length).toBeGreaterThan(0);
    const [ack] = await f.db.execute(
      sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${f.executionId}::uuid RETURNING *`,
    );
    expect(await coveredRows(f)).toHaveLength(0);
    const claimed = vi.fn();
    expect(
      await stageNextProgressiveWorkerEvidence(f.db, noEngine, {
        afterEvidenceClaimed: claimed,
      }),
    ).toBe(true);
    expect(claimed).toHaveBeenCalledOnce();
    await f.db
      .execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
      VALUES(${f.executionId}::uuid,${ack.sequence},${ack.result_attempt_id}::uuid,${ack.point_content_signature},${JSON.stringify(ack.receipt)}::jsonb)`);
    await stageNextProgressiveWorkerEvidence(f.db, noEngine);
    const rows = await coveredRows(f);
    expect(rows.length).toBeGreaterThan(0);
    await f.db.execute(
      sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.executionId}::uuid AND sequence=${rows[0].source_sequence}`,
    );
    expect(await coveredRows(f)).toHaveLength(0);
  }, true);
}, 120000);

it("replaces per-sequence terminal staging with one indexed proof page on the same original reports", async () => {
  await fixture(async (f) => {
    await prepareBackground(f);
    const original = await protectedState(f);
    await f.db.execute(sql`SAVEPOINT per_sequence_reference`);
    const start = performance.now();
    const sequences = range(3473, 3504).filter((n) => n !== f.sourceSequence);
    for (const n of sequences)
      expect(
        await stageProgressiveWorkerEvidence(f.db, noEngine, f.executionId, {
          reportSequence: n,
        }),
      ).toMatchObject({ kind: "staged", sequence: n });
    const oldMs = Math.round(performance.now() - start);
    await f.db.execute(sql`ROLLBACK TO SAVEPOINT per_sequence_reference`);
    await f.db.execute(sql`RELEASE SAVEPOINT per_sequence_reference`);
    expect(await protectedState(f)).toEqual(original);
    const fast = performance.now(),
      claim = vi.fn();
    expect(
      await stageNextProgressiveWorkerEvidence(f.db, noEngine, {
        afterEvidenceClaimed: claim,
      }),
    ).toBe(true);
    const proofMs = Math.round(performance.now() - fast);
    const rows = await coveredRows(f);
    expect(rows.map((r) => r.sequence)).toEqual(sequences);
    expect(claim).not.toHaveBeenCalled();
    // A scan can be cheaper for this one page. Leave both benchmarks on the
    // default planner and isolate index diagnostics from the shared fixture.
    await f.db.execute(sql`SAVEPOINT proof_index_diagnostics`);
    // These rows are still uncommitted. Autovacuum cannot teach this session
    // that every target has a different sequence and shares one source.
    // Without those statistics the two (job, sequence) and (job, source)
    // indexes can appear equally cheap on this small fixture.
    await f.db.execute(sql`ANALYZE public.progressive_worker_staging_copies`);
    await f.db.execute(sql`SET LOCAL enable_seqscan=off`);
    await f.db.execute(sql`SET LOCAL enable_bitmapscan=off`);
    // Both full selectors must execute correlated probes. The single-key
    // lookup alone cannot catch an uncorrelated materialization.
    for (const [label, query] of [
      ["single", sql`SELECT 1 FROM public.progressive_worker_closed_staging_copies
        WHERE sim_job_id=${f.executionId}::uuid AND sequence=3473`],
      ["terminal", progressiveStagingSelectionSql(false)],
      ["active", progressiveStagingSelectionSql(true)],
    ] as const) {
      const [measured] = await f.db
        .execute(sql`EXPLAIN (ANALYZE,VERBOSE,BUFFERS,FORMAT JSON) ${query}`);
      const nodes = [
        (measured["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0].Plan,
      ];
      const proofScans = [];
      for (const node of nodes) {
        nodes.push(...((node.Plans ?? []) as Record<string, unknown>[]));
        if (
          node["Relation Name"] === "progressive_worker_staging_copies" &&
          Number(node["Actual Loops"]) > 0
        )
          proofScans.push(node);
      }
      expect(proofScans.length, label).toBeGreaterThan(0);
      for (const scan of proofScans) {
        const probe = `${label}: ${scan["Node Type"]} on ${scan["Index Cond"]}, filter ${scan["Filter"]}`;
        expect(scan["Index Name"], probe).toBe(
          "progressive_worker_staging_copies_pkey",
        );
        expect(String(scan["Index Cond"]), probe).toMatch(/sim_job_id.*\bsequence\b/);
      }
    }
    await f.db.execute(sql`ROLLBACK TO SAVEPOINT proof_index_diagnostics`);
    await f.db.execute(sql`RELEASE SAVEPOINT proof_index_diagnostics`);
    expect(await protectedState(f)).toEqual(original);
    console.info(
      JSON.stringify({
        benchmark: "terminal-staging-copies",
        reports: sequences.length,
        oldMs,
        proofMs,
        oldLeases: sequences.length,
        newLeases: claim.mock.calls.length,
        newStagingReceipts: 0,
        newAttemptAssociations: 0,
      }),
    );
  }, true);
}, 120000);

it("uses an authenticated cold 0209 staged original and keeps a reopened promise eligible", async () => {
  await fixture(async (f) => {
    await prepareBackground(f);
    const p = await pageFor(f, [f.sourceSequence]);
    await apply(f, p);
    const targets = range(3473, 3508).filter((s) => s !== f.sourceSequence);
    await apply(f, await pageFor(f, targets));
    const claimed = vi.fn(),
      preparation = vi.spyOn(
        coldStaging,
        "prepareHistoricalWorkerStagingCopies",
      );
    expect(
      await stageNextProgressiveWorkerEvidence(f.db, noEngine, {
        afterEvidenceClaimed: claimed,
      }),
    ).toBe(true);
    expect(claimed).not.toHaveBeenCalled();
    expect(preparation).toHaveBeenCalledOnce();
    const token = await preparation.mock.results[0].value;
    expect(token?.metrics).toMatchObject({ pages: 2, decoderPasses: 2 });
    expect((await coveredRows(f)).length).toBeGreaterThan(0);
    await stageNextProgressiveWorkerEvidence(f.db, noEngine);
    expect(
      await f.db.execute(progressiveStagingSelectionSql(false)),
    ).toHaveLength(0);
    await f.db.execute(
      sql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour' WHERE id=${f.promiseId}::uuid`,
    );
    expect(
      await f.db.execute(progressiveStagingSelectionSql(true)),
    ).toHaveLength(1);
    const claim = vi.fn();
    expect(
      await stageNextProgressiveWorkerEvidence(f.db, noEngine, {
        preferActive: true,
        afterEvidenceClaimed: claim,
      }),
    ).toBe(true);
    expect(claim).toHaveBeenCalledOnce();
  });
}, 120000);
it("invalidates existing coverage when a competing attempt appears on another staged sequence", async () => {
  await fixture(async (f) => {
    await prepareBackground(f);
    await stageNextProgressiveWorkerEvidence(f.db, noEngine);
    expect((await coveredRows(f)).length).toBeGreaterThan(0);
    await f.db
      .execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
      SELECT sim_job_id,3509,${f.attemptId}::uuid,point_content_signature FROM progressive_worker_evidence_attempts
      WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence}`);
    expect(await coveredRows(f)).toEqual([]);
    expect(
      await f.db.execute(progressiveStagingSelectionSql(false)),
    ).toHaveLength(1);
  });
}, 120000);
it("routes new AoA progress, changed coefficients and new failed evidence through the normal lease", async () => {
  await fixture(
    async (f) => {
      await prepareBackground(f);
      await stageNextProgressiveWorkerEvidence(f.db, noEngine);
      await stageNextProgressiveWorkerEvidence(f.db, noEngine);
      await f.append(3510, {
        mutate: (r) => {
          r.status.completed_cases = 2;
          const next = structuredClone(r.result!.polars[0].attempts![0]);
          next.aoa_deg = 1;
          next.case_slug = "second-reported-case";
          r.result!.polars[0].attempts!.push(next);
        },
      });
      await f.append(3511, {
        mutate: (r) => {
          r.result!.polars[0].attempts![0].cl = 0.4001;
        },
      });
      await f.append(3512, {
        mutate: (r) => {
          r.result!.polars[0].attempts![0].error =
            "different measured rejection";
        },
      });
      await f.append(3513, {
        mutate: (r) => {
          r.status.solver_budget_progress!.cases.push({
            ...r.status.solver_budget_progress!.cases[0],
            aoa_deg: 1,
            solver_active_seconds: 0,
          });
        },
      });
      await f.append(3514, { headerState: "cancelled" });
      // The terminal head is staged first. All three different histories must
      // reach their own ingestion lease even if ingest rejects a conflicting solve.
      await stageProgressiveWorkerEvidence(f.db, noEngine, f.executionId, {
        reportSequence: 3514,
      });
      const newAngle = vi.fn();
      expect(
        await stageNextProgressiveWorkerEvidence(f.db, noEngine, {
          afterEvidenceClaimed: newAngle,
        }),
      ).toBe(true);
      expect(newAngle).toHaveBeenCalledOnce();
      const [added] = await f.db
        .execute(sql`SELECT a.aoa_deg,a.status,a.valid_for_polar FROM progressive_worker_evidence_attempts s
      JOIN result_attempts a ON a.id=s.result_attempt_id WHERE s.sim_job_id=${f.executionId}::uuid AND s.sequence=3510 AND a.aoa_deg=1`);
      expect(added).toMatchObject({ aoa_deg: 1, valid_for_polar: false });
      for (let n = 3511; n <= 3513; n++) {
        const lease = vi.fn(async () => {
          throw new Error("observed ordinary lease " + n);
        });
        await expect(
          stageNextProgressiveWorkerEvidence(f.db, noEngine, {
            afterEvidenceClaimed: lease,
          }),
        ).rejects.toThrow("observed ordinary lease " + n);
        expect(lease).toHaveBeenCalledOnce();
      }
      expect(
        (await coveredRows(f)).every((r) => Number(r.sequence) < 3510),
      ).toBe(true);
    },
    true,
    [0, 1],
  );
}, 120000);

it("checks every staged envelope against its own warm status before reusing shared result text", async () => {
  await fixture(async (f) => {
    const second = 3510;
    await f.append(second, {
      mutate(report) {
        Object.assign(report.status, {
          diagnostics: { result: null, 'quoted "key"': ["á", "result", 0.125] },
        });
      },
    });
    await f.append(second + 1, { headerState: "cancelled" });
    expect(
      await stageProgressiveWorkerEvidence(f.db, noEngine, f.executionId, {
        reportSequence: second,
      }),
    ).toMatchObject({ kind: "staged", sequence: second });
    const before = await protectedState(f);
    const sources = await pageFor(f, [f.sourceSequence, second]);
    const [decoded] = await f.db.execute(
      sql`SELECT ${boundPageLiteral(sources.proof)} AS page`,
    );
    const claimed = decoded.page as {
      scientificResults: {
        resultText: string;
        reports: { sequence: number; envelopeText: string }[];
      }[];
      members: {
        sequence: number;
        reportSha256: string;
        reportByteSize: number;
      }[];
    };
    expect(claimed.scientificResults).toHaveLength(1);
    const [group] = claimed.scientificResults;
    expect(group.reports.map((r) => r.sequence)).toEqual([
      f.sourceSequence,
      second,
    ]);

    // The altered status and its claimed full-body digest agree. Only a comparison
    // with the second warm source distinguishes the forged envelope from its original.
    const altered = group.reports[1];
    const [text] = await f.db.execute(sql`
      SELECT env::text AS envelope, jsonb_set(env,'{result}',${group.resultText}::jsonb,false)::text AS body
      FROM (SELECT jsonb_set(${altered.envelopeText}::jsonb,'{status,diagnostics,result}','1.00'::jsonb,false) env) changed`);
    altered.envelopeText = String(text.envelope);
    const member = claimed.members.find((row) => row.sequence === second)!;
    const alteredHash = hash(String(text.body));
    expect(alteredHash).not.toBe(member.reportSha256);
    member.reportSha256 = alteredHash;
    member.reportByteSize = Buffer.byteLength(String(text.body));
    await expect(
      f.db.transaction((tx) =>
        tx.execute(sql`
      SELECT * FROM verified_worker_report_science_sources(${f.executionId}::uuid,${JSON.stringify(claimed)}::jsonb)`),
      ),
    ).rejects.toThrow("Warm scientific source differs from staged body");

    expect(await apply(f, sources)).toMatchObject({
      receipt: { compactedReports: 2, registeredMembers: 2, skipped: [] },
    });
    const witness = await f.db
      .execute(sql`SELECT sequence::integer AS sequence, report_sha256 AS digest
      FROM progressive_worker_report_science_proofs WHERE sim_job_id=${f.executionId}::uuid ORDER BY sequence`);
    expect(witness).toEqual(
      sources.page.members.map((row) => ({
        sequence: row.sequence,
        digest: row.reportSha256,
      })),
    );
    const cold = await pageFor(f, [f.sourceSequence, second]);
    expect(cold.page.members.map((row) => row.reportText)).toEqual(
      sources.page.members.map((row) => row.reportText),
    );
    expect(await apply(f, cold)).toMatchObject({
      receipt: { compactedReports: 0, replayedMembers: 2 },
    });
    expect(await protectedState(f)).toEqual(before);
  });
}, 120000);

it("checks each signed envelope and preserves a one-sample history change on repeated normalized results", async () => {
  await fixture(async (f) => {
    const sequences = [3510, 3511, 3512, 3513];
    for (const sequence of sequences) {
      await f.append(sequence, {
        mutate(report) {
          const times = Array.from({ length: 400 }, (_, i) => i / 40);
          const cl = times.map(() => 0.42);
          if (sequence === 3513) cl[399] = 0.420001;
          Object.assign(report.result!.polars[0].attempts![0], {
            force_history: { t: times, cl, cd: times.map(() => 0.03) },
          });
          if (sequence === 3512)
            Object.assign(report.status, { diagnostics: { result: null } });
        },
      });
    }
    const whole = await pageFor(f, sequences);
    // Compare the cold validator with the ordinary one on the actual PG
    // members. The third header contains a second, nested "result" key.
    const checked = whole.page.members.map((member) => {
      const body = JSON.parse(member.reportText) as ProgressiveRemoteReport;
      const ordinary = validateProgressiveRemoteReport(body, f.envelope);
      const cold = validateHistoricalProgressiveReport(body, f.envelope);
      expect(cold).toEqual(ordinary);
      expect(cold.contentSignature).toBe(member.contentSignature);
      expect(cold.report.result).not.toBe(body.result);
      return cold;
    });
    const frozen = checked[0].report.result!;
    expect(Object.isFrozen(frozen.polars[0].attempts![0].force_history!.cl)).toBe(true);
    for (const [index, original] of checked.entries()) {
      const repeated = validateHistoricalProgressiveReport(
        { ...original.report, result: frozen }, f.envelope,
      );
      expect(repeated.report.result).toBe(frozen);
      expect(repeated.report.status).not.toBe(original.report.status);
      expect(repeated.contentSignature === original.contentSignature).toBe(index !== 3);
    }
    expect(() => validateHistoricalProgressiveReport(
      { ...checked[1].report, result: frozen, executionId: randomUUID() }, f.envelope,
    )).toThrow("exact assigned execution");
    type Group = {
      resultText: string;
      resultSha256: string;
      resultByteSize: number;
      pointSignatures: string[];
      reports: {
        sequence: number;
        contentSignature: string;
        envelopeText: string;
      }[];
    };
    async function scientificSql(proof: typeof whole.proof): Promise<Group[]> {
      const [decoded] = await f.db.execute(
        sql`SELECT ${boundPageLiteral(proof)} AS page`,
      );
      return (decoded.page as { scientificResults: Group[] }).scientificResults;
    }
    const joined = await scientificSql(whole.proof);
    expect(joined.map((x) => x.reports.map((r) => r.sequence))).toEqual([
      [3510, 3511, 3512],
      [3513],
    ]);
    for (const member of whole.page.members) {
      const stored = JSON.parse(member.rowText);
      expect(member.rowText.length).toBeLessThan(member.reportText.length);
      const group = joined.find((g) =>
        g.reports.some((r) => r.sequence === member.sequence),
      )!;
      expect(stored.result_payload_hash).toBe(group.resultSha256);
      const [single] = await scientificSql(
        (await pageFor(f, [member.sequence])).proof,
      );
      expect({
        ...group,
        reports: group.reports.filter((r) => r.sequence === member.sequence),
      }).toEqual(single);
      const envelope = single.reports[0];
      const [reconstructed] = await f.db.execute(
        sql`SELECT jsonb_set(${envelope.envelopeText}::jsonb,'{result}',${single.resultText}::jsonb,false)::text AS body`,
      );
      expect(reconstructed.body).toBe(member.reportText);
    }

    const member = whole.page.members[1],
      original = { ...member };
    member.contentSignature = "f".repeat(64);
    member.rowText = member.rowText.replace(
      `"content_signature": "${original.contentSignature}"`,
      `"content_signature": "${member.contentSignature}"`,
    );
    member.rowSha256 = hash(member.rowText);
    await expect(whole.verify()).rejects.toThrow("canonical signature");
    Object.assign(member, original);
    // A changed canonical prefix may not borrow the prior hash midstate,
    // even when the result, suffix, and stored original-row hint all match.
    const prefix = `"assignmentSignature": "${f.scientific.assignmentSignature}"`;
    const foreignPrefix = `"assignmentSignature": "${"e".repeat(64)}"`;
    member.rowText = member.rowText.replace(prefix, foreignPrefix);
    member.reportText = member.reportText.replace(prefix, foreignPrefix);
    expect(member.rowText).not.toBe(original.rowText);
    expect(member.reportText).not.toBe(original.reportText);
    member.reportSha256 = hash(member.reportText);
    member.rowSha256 = hash(member.rowText);
    await expect(whole.verify()).rejects.toThrow("canonical signature");
    Object.assign(member, original);
    // Keep the normalized row/hash hint but change the actual restored result.
    member.reportText = member.reportText.replace("0.42", "0.43");
    expect(member.reportText).not.toBe(original.reportText);
    Object.assign(member, {
      reportSha256: hash(member.reportText),
      reportByteSize: Buffer.byteLength(member.reportText),
    });
    await expect(whole.verify()).rejects.toThrow("canonical signature");
  });
}, 120000);

it("authenticates each reconstructed result across consecutive and changing payloads, then replays exact originals", async () => {
  await fixture(async (f) => {
    const diagnosticKey = 'quote"\\line\n翼';
    // PostgreSQL preserves trailing numeric scale while the transport signature
    // uses the parsed number. Both representations must survive a normal read.
    const textWithScale = (report: ProgressiveRemoteReport) =>
      JSON.stringify(report).replaceAll(
        '"numericScale":1.23',
        '"numericScale":1.2300',
      );
    const first = 3510,
      second = 3513,
      held = 3515,
      last = 3517;
    for (const sequence of range(first, last)) {
      await f.append(sequence, {
        mutate(report) {
          Object.assign(report.status, {
            [diagnosticKey]: { numericScale: 1.23, notes: ["λ", null] },
          });
          Object.assign(report.result!, {
            numericScale: 1.23,
            label:
              sequence === held
                ? "different"
                : sequence === second || sequence === second + 1
                  ? "B"
                  : "A",
          });
        },
        sourceText: textWithScale,
      });
    }
    await f.append(last + 1, { headerState: "cancelled" });
    for (const sequence of [first, second]) {
      expect(
        await stageProgressiveWorkerEvidence(f.db, noEngine, f.executionId, {
          reportSequence: sequence,
        }),
      ).toMatchObject({ kind: "staged" });
    }
    const before = await protectedState(f);
    const original = await pageFor(f, range(first, last));
    const input = original.page.members;
    const hashes = input.map(
      (m) => JSON.parse(m.rowText).result_payload_hash as string,
    );
    expect(new Set(hashes).size).toBe(3);
    expect(hashes).toEqual([
      hashes[0],
      hashes[0],
      hashes[0],
      hashes[3],
      hashes[3],
      hashes[5],
      hashes[0],
      hashes[0],
    ]);
    for (const m of input) {
      expect(m.reportText).toContain('"numericScale": 1.2300');
      expect(m.reportText).toContain(JSON.stringify(diagnosticKey));
    }
    const missing = "0".repeat(64);
    await expect(
      f.db.transaction((tx) =>
        tx.execute(sql`
      SELECT resolve_progressive_report(report,${missing}) FROM progressive_worker_reports
      WHERE sim_job_id=${f.executionId}::uuid AND sequence=${first}`),
      ),
    ).rejects.toThrow(
      "Missing or inconsistent progressive report result payload",
    );
    await expect(
      f.db.transaction((tx) =>
        tx.execute(sql`
      DELETE FROM progressive_report_result_payloads WHERE content_hash=${hashes[0]}`),
      ),
    ).rejects.toThrow("Progressive report result payload is still referenced");
    await expect(
      f.db.transaction((tx) =>
        tx.execute(sql`UPDATE progressive_report_result_payloads
          SET result=jsonb_set(result,'{numericScale}','1.24'::jsonb)
          WHERE content_hash=${hashes[0]}`),
      ),
    ).rejects.toThrow("Progressive report result payload is immutable");
    // The final duplicate has a real witness. A different claimed body must
    // roll back the earlier row updates, even after switching payload groups.
    const [decoded] = await f.db.execute(
      sql`SELECT ${boundPageLiteral(original.proof)} AS page`,
    );
    const changed = decoded.page as {
      members: { sequence: number; reportSha256: string }[];
    };
    changed.members.find((m) => m.sequence === last)!.reportSha256 = missing;
    await expect(
      f.db.transaction((tx) =>
        tx.execute(
          sql`SELECT register_legacy_report_archive_custody(${JSON.stringify(changed)}::jsonb)`,
        ),
      ),
    ).rejects.toThrow("Legacy source differs from registered restore");
    const [unchanged] = await f.db
      .execute(sql`SELECT count(*)::int AS n FROM progressive_worker_reports
      WHERE sim_job_id=${f.executionId}::uuid AND sequence BETWEEN ${first} AND ${last} AND archived_at IS NULL`);
    expect(unchanged.n).toBe(input.length);

    const skipped = [
      expect.objectContaining({ sequence: held, reason: "report_not_staged" }),
    ];
    expect(await apply(f, original)).toMatchObject({
      receipt: {
        registeredMembers: 7,
        compactedReports: 7,
        duplicateReports: 5,
        skipped,
      },
    });
    const hold = input.find((m) => m.sequence === held)!;
    // A direct UPDATE with a catalog entry carrying a different digest must
    // still fail at the independent 0202 trigger. The savepoint reverts the entry.
    await expect(
      f.db.transaction(async (tx) => {
        const [row] =
          await tx.execute(sql`SELECT archive_bundle_id AS bundle FROM progressive_worker_reports
        WHERE sim_job_id=${f.executionId}::uuid AND sequence=${first}`);
        await tx.execute(sql`INSERT INTO progressive_report_archive_members
        (bundle_id,source_kind,sim_job_id,sequence,member_kind,content_signature,report_sha256,report_byte_size,legacy_row_sha256,legacy_row_byte_size)
        VALUES (${row.bundle}::uuid,'worker',${f.executionId}::uuid,${held},'report',${hold.contentSignature},${missing},
          ${hold.reportByteSize},${hold.rowSha256},${Buffer.byteLength(hold.rowText)})`);
        await tx.execute(sql`UPDATE progressive_worker_reports SET report=progressive_report_compact_header(report),result_payload_hash=NULL,
          archive_bundle_id=${row.bundle}::uuid,archived_at=clock_timestamp()
        WHERE sim_job_id=${f.executionId}::uuid AND sequence=${held}`);
      }),
    ).rejects.toThrow("Exact report bytes differ from verified archive member");
    expect(await apply(f, original)).toMatchObject({
      receipt: {
        registeredMembers: 0,
        compactedReports: 0,
        replayedMembers: 7,
        skipped,
      },
    });
    const restored = await pageFor(f, range(first, last));
    expect(
      restored.page.members.map((m) => [
        m.contentSignature,
        m.reportText,
        m.reportSha256,
      ]),
    ).toEqual(
      input.map((m) => [m.contentSignature, m.reportText, m.reportSha256]),
    );
    expect(await protectedState(f)).toEqual(before);
  });
}, 120000);

it("reclaims all 36 original-page duplicates using an already-cold genuinely staged source, preserving scientific identities", async () => {
  await fixture(async (f) => {
    await f.append(3464); // Another real report still references this exact shared result.
    const originalPage = await pageFor(f, range(3465, 3509));
    const duplicates = range(3473, 3509).filter(
      (sequence) => sequence !== f.sourceSequence,
    );
    const oldMigration = await readFile(
      new URL(
        "../migrations/0205_legacy_report_archive_members.sql",
        import.meta.url,
      ),
      "utf8",
    );
    const newMigration = await readFile(
      new URL(
        "../migrations/0209_reconstructible_worker_report_duplicates.sql",
        import.meta.url,
      ),
      "utf8",
    );
    await f.db.execute(
      sql.raw(
        oldMigration
          .slice(
            oldMigration.indexOf(
              "CREATE FUNCTION register_legacy_report_archive_custody",
            ),
          )
          .replace(
            "CREATE FUNCTION register_",
            "CREATE OR REPLACE FUNCTION register_",
          ),
      ),
    );
    expect(await apply(f, originalPage)).toMatchObject({
      receipt: {
        compactedReports: 9,
        registeredMembers: 9,
        skipped: duplicates.map((sequence) =>
          expect.objectContaining({ sequence, reason: "report_not_staged" }),
        ),
      },
    });
    // Recreate the actual deployed starting state with the real old function.
    // No immutability trigger is disabled and no proof row is deleted.
    expect(
      await f.db
        .execute(sql`SELECT sequence FROM progressive_worker_report_science_proofs
      WHERE sim_job_id=${f.executionId}::uuid`),
    ).toEqual([]);
    await f.db.execute(
      sql.raw(
        newMigration.slice(
          newMigration.indexOf(
            "CREATE OR REPLACE FUNCTION register_legacy_report_archive_custody",
          ),
        ),
      ),
    );
    originalPage.proof = await originalPage.verify();
    const before = await protectedState(f);
    // Exercise the operator's SQL text entry point with the same original page.
    const operatorSql = legacyReportCustodySql(originalPage.proof, {
      apply: true,
      readersReady: true,
    });
    const registration = operatorSql
      .split("\n")
      .find((line) => line.startsWith("SELECT public.register_"))!;
    const [outcome] = await f.db.execute(sql.raw(registration));
    const receipt = JSON.parse(String(Object.values(outcome)[0]));
    expect(
      receipt.changedMembers.map((row: { sequence: number }) => row.sequence),
    ).toEqual(duplicates);
    expect({ receipt }).toMatchObject({
      receipt: {
        duplicateReports: 36,
        compactedReports: 36,
        replayedMembers: 9,
        registeredBundles: 0,
        registeredMembers: 36,
        changedMembers: duplicates.map((sequence) =>
          expect.objectContaining({
            sequence,
            scientificSource: expect.objectContaining({
              stagedSequence: f.sourceSequence,
            }),
          }),
        ),
        prunedSharedPayloads: 0,
        prunedSharedPayloadBytes: 0,
        skipped: [],
      },
    });
    expect(await protectedState(f)).toEqual(before);
    for (const member of originalPage.page.members) {
      const restored = await readProgressiveReport(f.db, {
        sourceKind: "worker",
        executionId: f.executionId,
        sequence: member.sequence,
        contentSignature: member.contentSignature,
      });
      expect(
        hash(canonicalReportJson(parseReportJson(member.reportText))),
      ).toBe(member.contentSignature);
      expect(analysisContentHash(restored)).toBe(member.contentSignature);
      expect(analysisContentHash(restored.result)).toBe(
        analysisContentHash(JSON.parse(member.reportText).result),
      );
    }
    expect(await apply(f, originalPage)).toMatchObject({
      receipt: {
        compactedReports: 0,
        replayedMembers: 45,
        prunedSharedPayloads: 0,
      },
    });
  });
}, 120000);

it("revisits earlier pages safely once a later page authenticates the genuine staged source", async () => {
  await fixture(async (f) => {
    const early = await pageFor(f, range(3473, 3475));
    const before = await protectedState(f);
    expect(await apply(f, early)).toMatchObject({
      receipt: {
        compactedReports: 0,
        skipped: range(3473, 3475).map((sequence) =>
          expect.objectContaining({ sequence, reason: "report_not_staged" }),
        ),
      },
    });
    await apply(f, await pageFor(f, [f.sourceSequence]));
    expect(await apply(f, early)).toMatchObject({
      receipt: {
        duplicateReports: 3,
        compactedReports: 3,
        prunedSharedPayloads: 0,
        skipped: [],
      },
    });
    expect(await protectedState(f)).toEqual(before);
  });
}, 120000);

it("keeps a payload across pages and deletes only its known last reference; unrelated unreferenced science stays intact", async () => {
  await fixture(async (f) => {
    const [payload] = await f.db.execute(
      sql`SELECT r.result_payload_hash AS hash,p.byte_size FROM progressive_worker_reports r JOIN progressive_report_result_payloads p ON p.content_hash=r.result_payload_hash WHERE r.sim_job_id=${f.executionId}::uuid AND r.sequence=3473`,
    );
    const [orphan] = await f.db.execute(
      sql`SELECT public.store_progressive_report_result(${JSON.stringify({ unrelated: randomUUID(), polars: [] })}::jsonb) AS hash`,
    );
    const before = await protectedState(f);
    await apply(f, await pageFor(f, [f.sourceSequence]));
    const remaining = range(3473, 3509).filter((s) => s !== f.sourceSequence);
    let lastPage: Awaited<ReturnType<typeof pageFor>> | undefined;
    for (let start = 0; start < remaining.length; start += 7) {
      lastPage = await pageFor(f, remaining.slice(start, start + 7));
      const last = start + 7 >= remaining.length;
      expect(await apply(f, lastPage)).toMatchObject({
        receipt: {
          duplicateReports: Math.min(7, remaining.length - start),
          prunedSharedPayloads: last ? 1 : 0,
          prunedSharedPayloadBytes: last ? Number(payload.byte_size) : 0,
          skipped: [],
        },
      });
      expect(
        await f.db.execute(
          sql`SELECT content_hash FROM progressive_report_result_payloads WHERE content_hash=${payload.hash}`,
        ),
      ).toHaveLength(last ? 0 : 1);
    }
    expect(
      await f.db.execute(
        sql`SELECT content_hash FROM progressive_report_result_payloads WHERE content_hash=${orphan.hash}`,
      ),
    ).toHaveLength(1);
    expect(await apply(f, lastPage!)).toMatchObject({
      receipt: { prunedSharedPayloads: 0 },
    });
    expect(await protectedState(f)).toEqual(before);
    // Normal future staging of a cold duplicate reuses the same attempt IDs.
    const scienceBefore = await f.db.execute(
      sql`SELECT to_jsonb(t.*)::text AS row FROM result_attempts t WHERE t.sim_job_id=${f.executionId}::uuid ORDER BY t.id`,
    );
    expect(
      await stageProgressiveWorkerEvidence(f.db, noEngine, f.executionId, {
        reportSequence: remaining[0],
      }),
    ).toMatchObject({ kind: "staged" });
    expect(
      await f.db.execute(
        sql`SELECT to_jsonb(t.*)::text AS row FROM result_attempts t WHERE t.sim_job_id=${f.executionId}::uuid ORDER BY t.id`,
      ),
    ).toEqual(scienceBefore);
  });
}, 120000);

it.each([
  "changed-point",
  "different-result-status",
  "different-envelope",
  "different-status-owner",
  "different-older-shape",
  "missing-source-attempt",
  "ambiguous-source-attempt",
  "no-staged-source",
] as const)(
  "retains genuinely different or missing evidence: %s",
  async (reason) => {
    await fixture(async (f) => {
      if (reason !== "no-staged-source")
        await apply(f, await pageFor(f, [f.sourceSequence]));
      // New immutable snapshots exercise changes; no stored report/result is edited.
      const changedSnapshot =
        reason.startsWith("different") || reason === "changed-point";
      const candidateSequence = changedSnapshot ? 3510 : 3505;
      if (changedSnapshot) {
        // Append below a later real final stop, then preserve closed ownership.
        await f.append(3510, {
          mutate: (r) => {
            if (reason === "changed-point")
              r.result!.polars[0].attempts![0].cl = 0.4001;
            if (reason === "different-result-status")
              r.result!.state = "failed";
            if (reason === "different-status-owner")
              r.status.job_id = randomUUID();
            if (reason === "different-older-shape")
              Reflect.deleteProperty(r.result!, "polars");
            if (reason === "different-envelope")
              (r as unknown as Record<string, unknown>).extraIdentity =
                "changed";
          },
        });
        await f.append(3511, { headerState: "cancelled" });
      }
      if (reason === "missing-source-attempt")
        await f.db.execute(
          sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence}`,
        );
      if (reason === "ambiguous-source-attempt")
        await f.db.execute(sql`INSERT INTO progressive_worker_evidence_attempts
          (sim_job_id,sequence,result_attempt_id,point_content_signature)
          SELECT sim_job_id,sequence,${f.attemptId}::uuid,point_content_signature
          FROM progressive_worker_evidence_attempts WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence}`);
      const page = await pageFor(f, [candidateSequence]);
      const before = await protectedState(f);
      expect(await apply(f, page)).toMatchObject({
        receipt: {
          compactedReports: 0,
          prunedSharedPayloads: 0,
          skipped: [expect.objectContaining({ reason: "report_not_staged" })],
        },
      });
      expect(await protectedState(f)).toEqual(before);
    });
  },
  120000,
);

it("recognizes an inline duplicate through its exact result text", async () => {
  await fixture(async (f) => {
    await apply(f, await pageFor(f, [f.sourceSequence]));
    await f.db.execute(
      sql`UPDATE progressive_report_storage_policy SET normalization_enabled=false WHERE id=1`,
    );
    await f.append(3510, { headerState: "cancelled" });
    const [row] = await f.db
      .execute(sql`SELECT result_payload_hash FROM progressive_worker_reports
      WHERE sim_job_id=${f.executionId}::uuid AND sequence=3510`);
    expect(row.result_payload_hash).toBeNull();
    expect(await apply(f, await pageFor(f, [3510]))).toMatchObject({
      receipt: {
        compactedReports: 1,
        duplicateReports: 1,
        prunedSharedPayloads: 0,
        skipped: [],
      },
    });
  });
}, 120000);

it("honors hub report references and does not prune an unrelated or replay-only unreferenced payload", async () => {
  await fixture(async (f) => {
    const [source] = await f.db
      .execute(sql`SELECT public.resolve_progressive_report(report,result_payload_hash) AS report,result_payload_hash
      FROM progressive_worker_reports WHERE sim_job_id=${f.executionId}::uuid AND sequence=${f.sourceSequence}`);
    const hubReport = {
      ...(source.report as Record<string, unknown>),
      sequence: 9000,
    };
    const [job] = await f.db
      .execute(sql`SELECT request_payload->'remoteProgressiveExecution' AS envelope
      FROM sim_jobs WHERE id=${f.executionId}::uuid`);
    const envelope = job.envelope as ProgressiveRemoteExecutionEnvelope;
    // A hub reference needs its actual transport ownership graph. This local
    // fixture adds no scientific result or point and rolls back in full.
    await f.db
      .execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
      VALUES (${f.executionId}::uuid,${f.promiseId}::uuid,${f.solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
    await f.db
      .execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
      VALUES (${f.executionId}::uuid,9000,${analysisContentHash(hubReport)},${JSON.stringify(hubReport)}::jsonb)`);
    const page = await pageFor(f, range(3465, 3509));
    const before = await protectedState(f);
    expect(await apply(f, page)).toMatchObject({
      receipt: {
        duplicateReports: 36,
        compactedReports: 45,
        prunedSharedPayloads: 0,
      },
    });
    expect(
      await f.db.execute(
        sql`SELECT content_hash FROM progressive_report_result_payloads WHERE content_hash=${source.result_payload_hash}`,
      ),
    ).toHaveLength(1);
    expect(await protectedState(f)).toEqual(before);
    expect(await apply(f, page)).toMatchObject({
      receipt: {
        compactedReports: 0,
        replayedMembers: 45,
        prunedSharedPayloads: 0,
      },
    });
  });
}, 120000);

// The registered science-duplicate-reclamation case owns this disposable clone.
// Savepoint fixtures cannot prove independent-worker SQL, socket failures or a
// real root COMMIT. Keep this final fixture committed until the case DB is
// discarded by its owner; never enable it against the shared development DB.
async function committedScienceFixture(
  run: (f: Fixture, root: ReturnType<typeof makeDefaultHistoricalStagingDatabase>, observer: typeof client) => Promise<void>,
  options: DuplicateFixtureOptions = {},
) {
  const root = makeDefaultHistoricalStagingDatabase(1);
  const observer = createClient({ max: 1 });
  let volume: string | undefined;
  try {
    const [target] = await root.db.execute(
      sql`SELECT current_database() AS name`,
    );
    if (
      process.env.NODE_ENV !== "test" ||
      process.env.PROGRESSIVE_REPORT_ARCHIVE_DISPOSABLE_DB !== "1" ||
      process.env.DEVCOORDINATOR_CHECK_NAME !==
        "science-duplicate-reclamation" ||
      !process.env.DEVCOORDINATOR_RUN_ID ||
      !/^dc2_case_[0-9a-f]{32}$/.test(String(target.name)) ||
      target.name !== root.sql.options.database ||
      target.name !== observer.sql.options.database
    )
      throw new Error(
        "ROOT cold staging requires its registered disposable case database",
      );

    // Reuse every real setup/archive step. Only the fixture's outer rollback
    // wrapper is replaced; all product transactions use the real root pool.
    const setup = new Proxy(root.db, {
      get(db, key) {
        if (key === "transaction")
          return (run: (connection: DB) => Promise<unknown>) => run(root.db);
        const value = Reflect.get(db, key);
        return typeof value === "function" ? value.bind(db) : value;
      },
    });
    await withArchiveFixture(
      { ...root, db: setup },
      "worker",
      async (base) => {
        const f = await prepare(base, false, { ...options, minimalReports: true });
        volume = f.volume;
        await prepareBackground(f);
        await run(f, root, observer);
      },
      { reportCount: 1, normalized: true, angles: [0] },
    );
  } finally {
    await Promise.all([root.sql.end(), observer.sql.end()]);
    if (volume) await rm(volume, { recursive: true, force: true });
  }
}

it("contains real ROOT cold lock/idle failures, joins workers and retries without false evidence", async () => {
      await committedScienceFixture(async (f, root, observer) => {
        await apply(f, await pageFor(f, [3473, f.sourceSequence]));
        const before = await retainedArchiveState(f);
        const limits = sql`SELECT current_setting('statement_timeout') AS statement,
        current_setting('lock_timeout') AS lock,current_setting('idle_in_transaction_session_timeout') AS idle`;
        const poolLimits = await root.db.execute(limits);
        const attempts = await root.db
          .execute(sql`SELECT id FROM result_attempts
        WHERE sim_job_id=${f.executionId}::uuid ORDER BY id`);
        // Supplied roots and nested callers retain their exact DB, even when
        // the parent of the transaction was created by the production factory.
        expect(
          await coverIsolatedHistoricalWorkerStagingCopies(
            observer.db,
            f.executionId,
            3473,
          ),
        ).toBeNull();
        await root.db.transaction(async (tx) => {
          expect(
            await coverIsolatedHistoricalWorkerStagingCopies(
              tx as unknown as DB,
              f.executionId,
              3473,
            ),
          ).toBeNull();
        });

        const probe = randomUUID(),
          blocker = randomUUID();
        const functionName = `cold_root_${randomUUID().replaceAll("-", "")}`;
        const triggerName = `${functionName}_trigger`;
        let release!: () => void, acquired!: () => void;
        const released = new Promise<void>((resolve) => {
          release = resolve;
        });
        const ready = new Promise<void>((resolve) => {
          acquired = resolve;
        });
        const holding = observer.db.transaction(async (tx) => {
          await tx.execute(
            sql`SELECT pg_advisory_xact_lock(hashtextextended(${blocker},0))`,
          );
          acquired();
          await released;
        });
        void holding.catch(() => {});
        let pending: Promise<unknown> | undefined;
        let triggerCreated = false;
        try {
          await Promise.race([
            ready,
            holding.then(() => {
              throw new Error("Blocker ended before admission");
            }),
          ]);
          // A real insert trigger waits after all guarded rechecks and the owner
          // lock. A refused connection would not exercise rollback correctness.
          await root.db.execute(
            sql.raw(`CREATE FUNCTION public.${functionName}() RETURNS trigger LANGUAGE plpgsql AS $body$
          BEGIN
            IF NEW.sim_job_id='${f.executionId}'::uuid THEN
              IF current_setting('lock_timeout')<>'250ms' OR current_setting('idle_in_transaction_session_timeout')<>'250ms'
                OR (SELECT setting::int FROM pg_settings WHERE name='statement_timeout')>2000 THEN
                RAISE EXCEPTION 'Missing bounded root cold commit guards';
              END IF;
              PERFORM pg_advisory_xact_lock(hashtextextended('${probe}',0));
              PERFORM pg_advisory_xact_lock(hashtextextended('${blocker}',0));
            END IF;
            RETURN NEW;
          END $body$`),
          );
          await root.db
            .execute(sql`CREATE TRIGGER ${sql.identifier(triggerName)} BEFORE INSERT
          ON public.progressive_worker_staging_copies FOR EACH ROW EXECUTE FUNCTION ${sql.identifier(functionName)}()`);
          triggerCreated = true;
          let overlap: Promise<number | null> | undefined;
          pending = coverIsolatedHistoricalWorkerStagingCopies(
            root.db,
            f.executionId,
            3473,
            {
              onPageRead: () => {
                // The opposite lane cannot create a second optional worker/client.
                overlap = coverIsolatedHistoricalWorkerStagingCopies(
                  root.db,
                  f.executionId,
                  3473,
                );
              },
            },
          ).then(
            () => null,
            (error: unknown) => error,
          );
          expect(sqlState(await pending)).toBe("55P03");
          expect(overlap).toBeDefined();
          expect(await overlap).toBe(0);
        } finally {
          release();
          await holding;
          await pending;
          if (triggerCreated)
            await root.db.execute(
              sql`DROP TRIGGER ${sql.identifier(triggerName)} ON public.progressive_worker_staging_copies`,
            );
          await root.db.execute(
            sql`DROP FUNCTION IF EXISTS ${sql.identifier(functionName)}()`,
          );
        }
        const [unlocked] = await root.db.execute(
          sql`SELECT pg_try_advisory_xact_lock(hashtextextended(${probe},0)) AS available`,
        );
        expect(unlocked.available).toBe(true);
        await root.db.transaction(async (tx) => {
          expect(
            await tx.execute(
              sql`SELECT id FROM sim_jobs WHERE id=${f.executionId}::uuid FOR UPDATE NOWAIT`,
            ),
          ).toHaveLength(1);
        });
        expect(await coveredRows(f)).toEqual([]);
        expect(await retainedArchiveState(f)).toEqual(before);

        // Holding this row in the independent observer proves the child can
        // finish archive I/O before it needs the short owner transaction. It
        // also prevents a fast child from committing before SIGKILL arrives.
        await observer.db.transaction(async (tx) => {
          expect(
            await tx.execute(sql`SELECT id FROM sim_jobs
              WHERE id=${f.executionId}::uuid FOR UPDATE NOWAIT`),
          ).toHaveLength(1);
          const childFailure = killColdChildAfterPageRead();
          try {
            await expect(
              coverIsolatedHistoricalWorkerStagingCopies(
                root.db,
                f.executionId,
                3473,
              ),
            ).rejects.toThrow("Historical staging process did not confirm coverage");
            childFailure.assertJoined();
          } finally {
            childFailure.restore();
          }
        });
        expect(await coveredRows(f)).toEqual([]);
        expect(await retainedArchiveState(f)).toEqual(before);
        expect(
          await root.db.execute(progressiveStagingSelectionSql(false)),
        ).toHaveLength(1);
        expect(await root.db.execute(limits)).toEqual(poolLimits);

        // Pause the ACTUAL dedicated child after its first transaction reads
        // pg_settings and executes the local limits query. Count that boundary
        // without importing a second Drizzle package identity into the child.
        // PostgreSQL drops the idle transaction at 250ms; postgres-js then resumes
        // on its stale socket in this heap only. No global process-error handler.
        const source = new URL(
          "../../../apps/sweeper/src/progressive-worker-cold-staging-copies.ts",
          import.meta.url,
        ).href;
        const worker = spawn(
          process.execPath,
          [
            "-e",
            `
        const [source,loader,job,probe]=process.argv.slice(1);
        let phase='loader',transactions=0,statements=0;
        const report=(kind,extra={})=>process.send({kind,phase,transactions,statements,...extra});
        Promise.resolve().then(()=>{
          const {tsImport}=require(loader);
          phase='source-import';report('progress');
          return tsImport(source,source);
        })
          .then(async m=>{
            phase='database';report('progress');
            let injected=false;
            const wrap=(db,transaction=0)=>new Proxy(db,{get(target,key){
              if(key==='transaction')return run=>target.transaction(tx=>{
                phase='settings-read';report('progress');
                return run(wrap(tx,++transactions));
              });
              if(key==='execute')return async query=>{
                statements++;
                const rows=await target.execute(query);
                if(transaction===1 && statements===1){phase='local-limits';report('progress');}
                if(!injected && transaction===1 && statements===2){
                  injected=true;
                  phase='idle-probe';report('progress');
                  // execute(string) builds SQL with this transaction's own
                  // Drizzle instance. The probe key is a parent-generated UUID.
                  const [row]=await target.execute("SELECT pg_backend_pid() AS pid, "+
                    "pg_advisory_xact_lock(hashtextextended('"+probe+"',0)), "+
                    "current_setting('idle_in_transaction_session_timeout') AS idle");
                  phase='parked';report('parked',{pid:row.pid,idle:row.idle});
                  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,1200);
                  phase='resumed';
                }
                return rows;
              };
              const value=Reflect.get(target,key);return typeof value==='function'?value.bind(target):value;
            }});
            return m.coverHistoricalWorkerStagingPageInWorker(job,3473,Date.now()+30000,wrap);
          })
          .then(()=>report('unexpected-success'),error=>{
            // Error messages/SQL/connection details may contain secrets. Keep
            // only bounded class names and SQLSTATE/Node codes from the chain.
            const errors=[];
            for(let depth=0;error && depth<8;depth++,error=error.cause){
              const name=typeof error.name==='string' && /^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(error.name)?error.name:undefined;
              const code=typeof error.code==='string' && /^(?:[0-9A-Z]{5}|ERR_[A-Z0-9_]{1,60}|MODULE_NOT_FOUND)$/.test(error.code)?error.code:undefined;
              errors.push({name,code});
            }
            report('failed',{errors});
          })
          .finally(()=>process.disconnect());
      `,
            source,
            createRequire(import.meta.url).resolve("tsx/esm/api"),
            f.executionId,
            probe,
          ],
          { stdio: ["ignore", "ignore", "ignore", "ipc"] },
        );
        type ColdWorkerMessage = {
          kind: string;
          pid?: number;
          idle?: string;
          phase?: string;
          transactions?: number;
          statements?: number;
          errors?: { name?: string; code?: string }[];
        };
        const messages: ColdWorkerMessage[] = [];
        let resolveParked!: (message: ColdWorkerMessage) => void;
        let rejectParked!: (error: Error) => void;
        const parking = new Promise<ColdWorkerMessage>((resolve, reject) => {
          resolveParked = resolve;
          rejectParked = reject;
        });
        const failParking = (reason: string) => {
          rejectParked(
            new Error(
              `Cold worker ${reason}; last state: ${JSON.stringify(messages.at(-1))}`,
            ),
          );
        };
        let failure: unknown;
        worker.on("error", (error) => {
          failure = error;
          const code = (error as Error & { code?: unknown }).code;
          messages.push({
            ...messages.at(-1),
            kind: "worker-error",
            errors: [
              {
                name: /^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(error.name)
                  ? error.name
                  : undefined,
                code:
                  typeof code === "string" &&
                  /^(?:[0-9A-Z]{5}|ERR_[A-Z0-9_]{1,60}|MODULE_NOT_FOUND)$/.test(code)
                    ? code
                    : undefined,
              },
            ],
          });
          failParking("crashed before idle probe");
        });
        const exited = new Promise<number | null>((resolve) => {
          worker.once("close", (code) => {
            failParking(`exited before idle probe (code ${code})`);
            resolve(code);
          });
        });
        worker.on("message", (message: ColdWorkerMessage) => {
          messages.push(message);
          if (message.kind === "parked") resolveParked(message);
          else if (
            message.kind === "failed" ||
            message.kind === "unexpected-success"
          )
            failParking("ended before idle probe");
        });
        const parkingDeadline = setTimeout(() => {
          failParking("did not reach idle probe within 15000ms");
        }, 15_000);
        let timedOut = false;
        const workerDeadline = setTimeout(() => {
          timedOut = true;
          worker.kill("SIGKILL");
        }, 30_000);
        try {
          const parked = await parking;
          clearTimeout(parkingDeadline);
          expect(parked).toMatchObject({ idle: "250ms" });
          const pid = parked.pid!;
          await expect
            .poll(
              async () => {
                const rows = await root.db.execute(
                  sql`SELECT pid FROM pg_stat_activity WHERE pid=${pid}`,
                );
                return rows.length;
              },
              { timeout: 3_000, interval: 10 },
            )
            .toBe(0);
          const [releasedLock] = await root.db.execute(
            sql`SELECT pg_try_advisory_xact_lock(hashtextextended(${probe},0)) AS available`,
          );
          expect(releasedLock.available).toBe(true);
          const exitCode = await exited;
          expect(timedOut).toBe(false);
          // An uncaught driver failure is now a child exit, rather than a
          // worker-thread error event in this surviving parent process.
          expect(
            Boolean(failure) || exitCode !== 0 ||
            messages.some((m) => m.kind === "failed"),
          ).toBe(true);
          expect(messages.some((m) => m.kind === "unexpected-success")).toBe(
            false,
          );
        } finally {
          clearTimeout(parkingDeadline);
          clearTimeout(workerDeadline);
          if (worker.exitCode === null && worker.signalCode === null)
            worker.kill("SIGKILL");
          await exited;
        }
        // The parent and its original pool are still usable after the real drop.
        expect(await root.db.execute(limits)).toEqual(poolLimits);
        expect(await coveredRows(f)).toEqual([]);
        expect(await retainedArchiveState(f)).toEqual(before);
        expect(
          await root.db.execute(
            sql`SELECT * FROM progressive_worker_staging_failures WHERE sim_job_id=${f.executionId}::uuid`,
          ),
        ).toEqual([]);

        const stop = new AbortController();
        const aborted = coverIsolatedHistoricalWorkerStagingCopies(
          root.db,
          f.executionId,
          3473,
          {
            signal: stop.signal,
          },
        );
        stop.abort();
        await expect(aborted).rejects.toThrow("Historical preparation aborted");
        expect(await coveredRows(f)).toEqual([]);

        const legacy = vi.spyOn(
          coldStaging,
          "prepareHistoricalWorkerStagingCopies",
        );
        const claimed = vi.fn();
        // Lose the real post-COMMIT response at the transport boundary. The
        // worker exits without confirmation; ordinary claim rechecks committed
        // coverage instead of creating a lease, science or a success receipt.
        const emit = ChildProcess.prototype.emit;
        let lost = false;
        const transport = vi
          .spyOn(ChildProcess.prototype, "emit")
          .mockImplementation(function (this: ChildProcess, event, ...args) {
            if (
              !lost &&
              event === "message" &&
              args[0]?.kind === "done" &&
              typeof args[0].covered === "number"
            ) {
              lost = true;
              return true;
            }
            return Reflect.apply(emit, this, [event, ...args]);
          });
        try {
          expect(
            await stageNextProgressiveWorkerEvidence(root.db, noEngine, {
              afterEvidenceClaimed: claimed,
            }),
          ).toBe(false);
          expect(lost).toBe(true);
          expect((await coveredRows(f)).map((r) => r.sequence)).toEqual([3473]);
          expect(claimed).not.toHaveBeenCalled();
          expect(await retainedArchiveState(f)).toEqual(before);
        } finally {
          transport.mockRestore();
        }
        await root.db.execute(
          sql`DELETE FROM progressive_worker_staging_copies WHERE sim_job_id=${f.executionId}::uuid`,
        );
        // The two service preferences can select the same archived page.
        // Hold the real supervisor at admission, before it takes any locks.
        // A busy slot must not turn a closed job into an ingesting worker.
        const owner = sql`SELECT status,xmin::text,ingest_lease_token FROM sim_jobs
          WHERE id=${f.executionId}::uuid`;
        const untouched = await observer.db.execute(owner);
        const entered = restoreGate(), resume = restoreGate();
        const run = coldSupervisor.runHistoricalStagingProcess;
        const supervisor = vi.spyOn(coldSupervisor, "runHistoricalStagingProcess")
          .mockImplementationOnce(async (request, options) => {
            entered.resolve();
            await resume.promise;
            return run(request, options);
          });
        const retry = stageNextProgressiveWorkerEvidence(root.db, noEngine, {
          afterEvidenceClaimed: claimed,
        });
        try {
          await Promise.race([entered.promise, retry.then(() => {
            throw new Error("Missing historical preparation");
          })]);
          expect(await stageNextProgressiveWorkerEvidence(root.db, noEngine, {
            preferActive: true, afterEvidenceClaimed: claimed,
          })).toBe(false);
          expect(await observer.db.execute(owner)).toEqual(untouched);
          expect(await coveredRows(f)).toEqual([]);
          expect(await retainedArchiveState(f)).toEqual(before);
        } finally {
          resume.resolve();
          await retry.catch(() => {});
          supervisor.mockRestore();
        }
        expect(await retry).toBe(true);
        expect(await observer.db.execute(owner)).toEqual(untouched);
        expect(legacy).not.toHaveBeenCalled();
        expect(claimed).not.toHaveBeenCalled();
        expect((await coveredRows(f)).map((r) => r.sequence)).toEqual([3473]);
        expect(
          await stageNextProgressiveWorkerEvidence(root.db, noEngine),
        ).toBe(false);
        expect(
          await root.db.execute(
            sql`SELECT id FROM result_attempts WHERE sim_job_id=${f.executionId}::uuid ORDER BY id`,
          ),
        ).toEqual(attempts);
        expect(await retainedArchiveState(f)).toEqual(before);
        await expect
          .poll(
            async () => {
              const [state] = await root.db
                .execute(sql`SELECT count(*)::int AS n FROM pg_stat_activity
          WHERE datname=current_database() AND application_name='progressive-cold-staging'`);
              return state.n;
            },
            { timeout: 3_000, interval: 10 },
          )
          .toBe(0);
      });
}, 120000);

it("authenticates one 15,969,244-byte local history across a bounded page in the real isolated worker", async () => {
  const size = 15_969_244, first = 3300;
  await committedScienceFixture(async (f, root, observer) => {
    const { db, executionId } = f;
    const rejected = new Set(range(3320, 3327));
    // Keep 2 genuine siblings beyond the first page. Every changed header
    // except the deliberately corrupt signature is correctly signed.
    await appendNormalizedCopies(f, range(first + 1, first + 129).filter(
      (n) => n !== 3323 && n !== 3326,
    ), (n, status) => {
      const progress = status.solver_budget_progress!;
      progress.observed_at = new Date(1700000000000 + n * 1000).toISOString();
      status.updated_at = progress.observed_at;
      progress.cases[0].solver_active_seconds = n / 10;
      if (n === 3320) Object.assign(status, { unknown_phase: "new" });
      if (n === 3321) progress.cases[0].solver_running = false;
      if (n === 3322) Object.assign(progress.cases[0], { unreviewed: 1 });
      if (n === 3324) progress.cases[0].solver_active_seconds = -1;
      if (n === 3327) status.completed_cases = 0;
    });
    await db.execute(sql`INSERT INTO progressive_worker_reports
      (sim_job_id,sequence,content_signature,report,result_payload_hash,acknowledged_at)
      SELECT sim_job_id,3323,content_signature,jsonb_set(report,'{sequence}','3323'),result_payload_hash,clock_timestamp()
      FROM progressive_worker_reports WHERE sim_job_id=${executionId}::uuid AND sequence=${first}`);
    await f.append(3326, { mutate(r) {
      r.result!.polars[0].attempts![0].force_history!.cl[137] = 0.39;
    } });
    const retry = (seq: number) => sql`INSERT INTO progressive_worker_staging_failures
      (sim_job_id,sequence,attempt_count,retry_after,last_error)
      VALUES (${executionId}::uuid,${seq},1,clock_timestamp()+interval '1 hour','fixture')`;
    await db.execute(retry(3325));
    const [payload] = await db.execute(sql`SELECT p.byte_size::int AS bytes,p.content_hash AS sha,
      encode(sha256(convert_to(p.result::text,'UTF8')),'hex') AS actual
      FROM progressive_worker_reports r JOIN progressive_report_result_payloads p ON p.content_hash=r.result_payload_hash
      WHERE r.sim_job_id=${executionId}::uuid AND r.sequence=${first}`);
    expect(payload.bytes).toBe(size);
    expect(payload.sha).toBe(payload.actual);

    // Keep the real dictionary key, count and every stored byte intact.
    // A corrupted read with the same byte count cannot authenticate a page.
    let substitutions = 0;
    const corrupt = interceptColdSql(db, (connection, query) => {
      if (!new PgDialect().sqlToQuery(query).sql.includes("SELECT p.result::text AS body"))
        return;
      return connection.execute(query).then(([row]) => {
        const body = String(row.body).replace('"fixture": "x', '"fixture": "y');
        if (body !== row.body && Buffer.byteLength(body) === size) substitutions++;
        return [{ ...row, body }];
      });
    });
    expect(await prepareHistoricalWorkerStagingCopies(corrupt, executionId, first)).toBeNull();
    expect(substitutions).toBe(1);
    expect(await coveredRows(f)).toHaveLength(0);

    // Independent change after CPU preparation invalidates the WHOLE page.
    let payloadReads = 0;
    const measured = interceptColdSql(db, (_, query) => {
      if (new PgDialect().sqlToQuery(query).sql.includes("SELECT p.result::text AS body"))
        payloadReads++;
      return undefined;
    });
    const token = await prepareHistoricalWorkerStagingCopies(measured, executionId, first);
    expect(payloadReads).toBe(1);
    if (!token) throw new Error("Missing local normalized staging preparation");
    expect(token.metrics).toMatchObject({ logical: size, decoderPasses: 0, pages: 0 });
    expect(token.metrics.headers).toBeLessThanOrEqual(2 * 1024 ** 2);
    await observer.db.execute(retry(first + 1));
    expect(await coverPreparedHistoricalWorkerStagingCopies(db, token)).toBe(0);
    await observer.db.execute(sql`DELETE FROM progressive_worker_staging_failures
      WHERE sim_job_id=${executionId}::uuid AND sequence=${first + 1}`);
    expect(await coverPreparedHistoricalWorkerStagingCopies(db, token)).toBe(0);
    expect(await coveredRows(f)).toHaveLength(0);

    const before = await retainedArchiveState(f);
    const claimed = vi.fn();
    const isolated = vi.spyOn(coldStaging, "coverIsolatedHistoricalWorkerStagingCopies");
    const start = performance.now();
    // Both service preferences see this same cold-start backlog. A busy
    // process must not let the other lane steal an ingest lease mid-proof.
    const changed = await Promise.all([false, true].map((preferActive) =>
      stageNextProgressiveWorkerEvidence(root.db, noEngine, {
        preferActive, afterEvidenceClaimed: claimed,
      }),
    ));
    expect(changed.sort()).toEqual([false, true]);
    const elapsedMs = Math.round(performance.now() - start);
    expect(claimed).not.toHaveBeenCalled();
    expect(isolated).toHaveBeenCalledOnce();
    const expected = range(first, first + 127).filter((n) => !rejected.has(n));
    expect(await isolated.mock.results[0].value).toBe(expected.length);
    const rows = await coveredRows(f);
    expect(rows.map((r) => r.sequence)).toEqual(expected);
    expect(rows.every((r) => r.result_sha256 === payload.actual && r.result_byte_size === size &&
      r.source_sequence === f.sourceSequence && (r.point_signatures as string[]).length === 1)).toBe(true);
    expect(await retainedArchiveState(f)).toEqual(before);
    expect(elapsedMs).toBeLessThan(30_000);
    console.info("large-local-staging", JSON.stringify({
      resultBytes: size, covered: rows.length, retained: rejected.size, beyondPage: 2,
      elapsedMs, payloadReads, leases: claimed.mock.calls.length, preparation: token.metrics,
    }));

    // Losing the genuine hub receipt revokes existing copies and forces
    // ordinary staging through the actual ingestion lease on the next visit.
    await observer.db.execute(sql`DELETE FROM progressive_worker_hub_receipts
      WHERE sim_job_id=${executionId}::uuid AND sequence=${f.sourceSequence}`);
    expect(await coveredRows(f)).toHaveLength(0);
    expect(await stageNextProgressiveWorkerEvidence(root.db, noEngine, {
      afterEvidenceClaimed: claimed,
    })).toBe(true);
    expect(claimed).toHaveBeenCalledOnce();
    expect(await coveredRows(f)).toHaveLength(0);
  }, {
    firstSequence: first,
    async scientific(report, db) {
      const polar = report.result!.polars[0], point = polar.attempts![0];
      report.status.solver_budget_progress = {
        version: 1, job_id: report.executionId, observed_at: "2026-01-01T00:00:00Z",
        cases: [{ chord: polar.chord, speed: polar.speed, aoa_deg: point.aoa_deg,
          solver_running: true, limit_seconds: 900, solver_active_seconds: 100 }],
      };
      // The same four numeric vectors as the archived workload. Match the
      // measured PG size exactly with a small, signed result metadata field.
      const values = [0.125, 0.4200000000000001, 0.0300000000000001, -0.02];
      const samples = Math.floor((size - 16_384) /
        values.reduce((n, v) => n + JSON.stringify(v).length + 2, 0));
      const [t, cl, cd, cm] = values.map((v) => Array<number>(samples).fill(v));
      point.force_history = { t, cl, cd, cm };
      const result = Object.assign(report.result!, { fixture: "" });
      const [base] = await db.execute(sql`SELECT octet_length(${JSON.stringify(result)}::jsonb::text) AS bytes`);
      result.fixture = "x".repeat(size - Number(base.bytes));
    },
  });
}, 300_000);
