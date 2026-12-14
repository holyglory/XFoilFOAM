import { sql, type SQL } from "drizzle-orm";
import { CasingCache } from "drizzle-orm/casing";
import { PgDialect, PgTransaction } from "drizzle-orm/pg-core";
import { createRequire } from "node:module";
import { Worker, isMainThread, parentPort } from "node:worker_threads";
import { createClient, type DB } from "@aerodb/db/client";
import { databaseUrl } from "@aerodb/db/env";
import {
  parseReportJson,
  reportJsonObject,
  reportTextIdentity,
  reportValidationValue,
  canonicalReportJson,
  type ReportJson,
} from "@aerodb/db/progressive-report-archive";
import { LegacyOriginSigner } from "@aerodb/db/legacy-report-signature";
import {
  progressiveReportedPointSources,
  validateProgressiveRemoteReport,
  type ProgressiveRemoteReport,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db";
import {
  readLegacyWorkerProductPageMembers,
  validateLegacyWorkerProductReadRequest,
  type LegacyWorkerProductReadRequest,
} from "./legacy-worker-report-product-read";
import {
  budgetIdentity,
  reportTokenIdentity,
  historicalWorkerStagingOwner,
} from "./progressive-worker-staging-copies";
import {
  prepareHistoricalProgressiveReportAttempts,
  recheckHistoricalProgressiveReportAttempts,
} from "./progressive-evidence-reuse";

const MAX_MEMBERS = 128;
const MAX_HEADERS = 2 * 1024 ** 2;
const MAX_LOGICAL = 256 * 1024 ** 2;
const PREPARATION_MS = 30_000;
const COMMIT_MS = 2_000;
const SQL_MS = 3_000;
const LOCK_MS = 250;
const IDLE_MS = 250;
// Scheduling admission only: the general product reader/CLI keeps its codec
// limits. A miss or resource refusal always retains ordinary staging.
const MAX_STORED = 16 * 1024 ** 2;
const MAX_ORIGINAL = 32 * 1024 ** 2;
type Row = Record<string, unknown>;

// One target page, plus at most one different source page. Both complete pages
// keep the existing codec's per-page logical/member/compressed bounds. These
// additional totals also bound retained preparation across the two pages.
interface ReadBudget {
  pages: number;
  logical: number;
  stored: number;
  headers: number;
  decoderPasses: number;
}
interface Catalog {
  request: LegacyWorkerProductReadRequest;
  rows: Row[];
  pins: string;
}
const digest = (value: ReturnType<typeof sql>) =>
  sql`encode(sha256(convert_to(${value}::text,'UTF8')),'hex')`;

/** Inventory the entire immutable object, including other jobs and conflicts.
 * A job-specific bundle is only one part of a legacy page's catalog. */
async function coldPageCatalog(
  db: DB,
  job: string,
  sequence: number,
  lock = false,
): Promise<Catalog | null> {
  const rows = await db.execute(sql`WITH anchor AS MATERIALIZED (
    SELECT b.bucket,b.object_key,b.generation FROM public.progressive_worker_reports r
    JOIN public.progressive_report_archive_bundles b ON b.id=r.archive_bundle_id AND b.sim_job_id=r.sim_job_id
      AND b.source_kind='worker' AND b.archive_format='legacy-jsonl'
    WHERE r.sim_job_id=${job}::uuid AND r.sequence=${sequence} AND r.archived_at IS NOT NULL
      AND r.report->>'archivedReport'='true' AND r.acknowledged_at IS NOT NULL)
    SELECT to_jsonb(b.*) AS bundle,m.sim_job_id::text AS job,m.sequence::float8 AS seq,m.member_kind AS kind,
      m.source_kind AS member_source,m.content_signature AS sig,m.report_sha256 AS sha,m.report_byte_size::float8 AS bytes,
      m.legacy_row_sha256 AS row_sha,m.legacy_row_byte_size::float8 AS row_bytes,
      ${digest(sql`jsonb_build_array(to_jsonb(b.*),to_jsonb(m.*))`)} AS identity
    FROM anchor JOIN public.progressive_report_archive_bundles b USING(bucket,object_key,generation)
    JOIN public.progressive_report_archive_members m ON m.bundle_id=b.id
    ORDER BY m.sim_job_id,m.member_kind,m.sequence LIMIT ${MAX_MEMBERS + 1}
    ${lock ? sql`FOR SHARE OF b,m SKIP LOCKED` : sql``}`);
  if (!rows.length || rows.length > MAX_MEMBERS) return null;
  const bundle = rows[0].bundle as Row;
  const objectFields = [
    "bucket",
    "object_key",
    "generation",
    "source_kind",
    "mime_type",
    "compression",
    "archive_format",
    "stored_sha256",
    "stored_byte_size",
    "crc32c",
    "legacy_instance_id",
    "legacy_solver_id",
    "legacy_scope_sha256",
    "legacy_page_member_count",
    "legacy_read_mode",
    "legacy_local_storage_key",
  ];
  const bundles = new Map<string, Row[]>();
  for (const row of rows) {
    const b = row.bundle as Row;
    if (
      objectFields.some((key) => b[key] !== bundle[key]) ||
      b.source_kind !== "worker" ||
      b.archive_format !== "legacy-jsonl" ||
      b.mime_type !== "application/gzip" ||
      b.compression !== "gzip" ||
      b.legacy_read_mode !== "hub-local-reader" ||
      !b.verified_at ||
      !b.legacy_local_verified_at ||
      Number(b.legacy_page_member_count) !== rows.length ||
      b.sim_job_id !== row.job ||
      row.member_source !== "worker" ||
      !row.row_sha ||
      !Number.isSafeInteger(row.row_bytes) ||
      Number(row.row_bytes) < 1
    )
      return null;
    const siblings = bundles.get(String(b.id)) ?? [];
    siblings.push(row);
    bundles.set(String(b.id), siblings);
  }
  for (const siblings of bundles.values()) {
    const b = siblings[0].bundle as Row;
    if (
      Number(b.member_count) !== siblings.length ||
      Number(b.first_sequence) !==
        Math.min(...siblings.map((r) => Number(r.seq))) ||
      Number(b.last_sequence) !==
        Math.max(...siblings.map((r) => Number(r.seq)))
    )
      return null;
  }
  const request = validateLegacyWorkerProductReadRequest({
    version: 1,
    sourceInstance: bundle.legacy_instance_id,
    solverId: bundle.legacy_solver_id,
    scopeSha256: bundle.legacy_scope_sha256,
    object: {
      bucket: bundle.bucket,
      objectKey: bundle.object_key,
      generation: bundle.generation,
      sha256: bundle.stored_sha256,
      byteSize: Number(bundle.stored_byte_size),
      crc32c: bundle.crc32c,
    },
    members: rows.map((r) => ({
      executionId: r.job,
      sequence: Number(r.seq),
      kind: r.kind,
      contentSignature: r.sig,
      reportSha256: r.sha,
      reportByteSize: Number(r.bytes),
      rowSha256: r.row_sha,
      rowByteSize: Number(r.row_bytes),
    })),
  });
  if (
    !request.members.some(
      (m) =>
        m.kind === "report" && m.executionId === job && m.sequence === sequence,
    )
  )
    return null;
  const logical = request.members.reduce(
    (n, m) => n + m.reportByteSize + m.rowByteSize!,
    0,
  );
  if (
    request.object.byteSize > MAX_STORED ||
    request.members.some(
      (m) => m.reportByteSize > MAX_ORIGINAL || m.rowByteSize! > MAX_ORIGINAL,
    ) ||
    logical > MAX_LOGICAL
  )
    return null; // Charge every repeated logical occurrence.
  return { request, rows, pins: JSON.stringify(rows.map((r) => r.identity)) };
}

function headerIdentity(envelope: ReportJson): string | undefined {
  const {
    sequence: _sequence,
    result: _result,
    status,
    ...rest
  } = reportJsonObject(envelope);
  const {
    updated_at: clock,
    solver_budget_progress: _budget,
    ...fixed
  } = reportJsonObject(status!);
  if (
    clock !== undefined &&
    (typeof clock !== "string" || !Number.isFinite(Date.parse(clock)))
  )
    return;
  const budget = budgetIdentity(envelope);
  if (budget === undefined) return;
  return reportTokenIdentity({ ...rest, status: fixed }) + ":" + budget;
}
interface Original {
  sequence: number;
  signature: string;
  header: ReportJson;
  stable?: string;
  bundle?: string;
  resultText: string | null;
  resultSha?: string;
  resultBytes?: number;
}

/** Every sibling passes its independent row/member/body/signature checks before
 * any page can be prepared. Only the exact original headers can join a group;
 * compact archived headers omit scheduling and budget fields. */
async function authenticatedPage(
  db: DB,
  catalog: Catalog,
  budget: ReadBudget,
  signal: AbortSignal,
): Promise<Map<string, Original>> {
  signal.throwIfAborted();
  const logical = catalog.request.members.reduce(
    (n, m) => n + m.reportByteSize + m.rowByteSize!,
    0,
  );
  if (
    ++budget.pages > 2 ||
    (budget.logical += logical) > 2 * MAX_LOGICAL ||
    (budget.stored += catalog.request.object.byteSize) > 2 * MAX_STORED
  )
    throw new Error("Historical preparation exceeds complete-page bounds");
  const { proof, members } = await readLegacyWorkerProductPageMembers(
    db,
    catalog.request,
    signal,
  );
  budget.decoderPasses += proof.decoderPasses;
  if (!isMainThread) parentPort?.postMessage({ kind: "page-read" });
  if (
    catalog.rows.some(
      (r) => (r.bundle as Row).legacy_local_storage_key !== proof.storageKey,
    )
  )
    throw new Error("Historical page differs from its registered local copy");
  const originals = new Map<string, Original>(),
    signer = new LegacyOriginSigner();
  let prior: { text: string; sha: string; bytes: number } | undefined;
  for (const member of members) {
    signal.throwIfAborted();
    const prefix = '{"report": ';
    const inline =
      member.rowText.startsWith(prefix) &&
      member.rowText.startsWith(member.reportText, prefix.length);
    const row = reportJsonObject(
      parseReportJson(
        inline
          ? prefix +
              "null" +
              member.rowText.slice(prefix.length + member.reportText.length)
          : member.rowText,
      ),
    );
    if (
      row.sim_job_id !== member.executionId ||
      canonicalReportJson(row.sequence!) !== String(member.sequence) ||
      row.content_signature !== member.contentSignature
    )
      throw new Error(
        "Historical member has a different original row identity",
      );
    const signed = signer.matches(
      member.reportText,
      member.executionId,
      catalog.request.solverId,
      member.sequence,
      member.contentSignature,
      (envelope, resultText, _repeated, cut) => {
        const header = { ...envelope, result: null };
        budget.headers +=
          Buffer.byteLength(cut.prefix) + Buffer.byteLength(cut.suffix);
        if (budget.headers > MAX_HEADERS)
          throw new Error("Historical preparation exceeds header budget");
        const original: Original = {
          sequence: member.sequence,
          signature: member.contentSignature,
          header,
          resultText,
          bundle: String(
            (
              catalog.rows.find(
                (r) =>
                  r.job === member.executionId &&
                  r.kind === member.kind &&
                  Number(r.seq) === member.sequence,
              )!.bundle as Row
            ).id,
          ),
        };
        if (resultText !== null) {
          if (!prior || resultText !== prior.text)
            prior = {
              text: resultText,
              ...(() => {
                const identity = reportTextIdentity(resultText);
                return { sha: identity.sha256, bytes: identity.byteSize };
              })(),
            };
          // Equal strings have already been checked byte-for-byte. Keep one
          // result text per run instead of retaining each flattened heartbeat.
          original.resultText = prior.text;
          original.resultSha = prior.sha;
          original.resultBytes = prior.bytes;
          if (
            row.result_payload_hash != null &&
            row.result_payload_hash !== prior.sha
          )
            throw new Error(
              "Historical original result differs from its original row payload identity",
            );
        }
        if (member.kind === "report") {
          original.stable = headerIdentity(header);
          originals.set(`${member.executionId}:${member.sequence}`, original);
        }
      },
    );
    if (!signed)
      throw new Error(
        "Historical original has a different signed content identity",
      );
  }
  signal.throwIfAborted();
  return originals;
}

function validateOriginal(
  original: Original,
  envelope: ProgressiveRemoteExecutionEnvelope,
  result?: ProgressiveRemoteReport["result"],
): ProgressiveRemoteReport | null {
  if (!original.resultText?.startsWith("{") || original.stable === undefined)
    return null;
  // Decode/validate once for the scientific group. Every other original still
  // has its own token-preserving signature, original-body and header proof.
  const value = {
    ...(reportValidationValue(original.header) as Record<string, unknown>),
    result:
      result ?? reportValidationValue(parseReportJson(original.resultText)),
  };
  const validated = validateProgressiveRemoteReport(value, envelope);
  if (validated.contentSignature !== original.signature) return null;
  return validated.report;
}

async function targetRows(
  db: DB,
  job: string,
  sequences: number[],
  lock = false,
) {
  return db.execute(sql`SELECT r.sequence::float8 AS seq,r.content_signature AS sig,r.archive_bundle_id::text AS bundle,
    ${digest(sql`to_jsonb(r.*)`)} AS identity
    FROM public.progressive_worker_reports r WHERE r.sim_job_id=${job}::uuid
      AND r.sequence IN (${sql.join(
        sequences.map((s) => sql`${s}`),
        sql`,`,
      )})
      AND r.archived_at IS NOT NULL AND r.archive_bundle_id IS NOT NULL AND r.report->>'archivedReport'='true'
      AND r.acknowledged_at IS NOT NULL
      AND NOT EXISTS(SELECT 1 FROM public.progressive_worker_evidence_receipts e WHERE e.sim_job_id=r.sim_job_id AND e.sequence=r.sequence)
      AND NOT EXISTS(SELECT 1 FROM public.progressive_worker_report_conflicts c WHERE c.sim_job_id=r.sim_job_id AND c.sequence=r.sequence)
      AND NOT EXISTS(SELECT 1 FROM public.progressive_worker_staging_failures f WHERE f.sim_job_id=r.sim_job_id AND f.sequence=r.sequence)
      AND NOT EXISTS(SELECT 1 FROM public.progressive_worker_closed_staging_copies c WHERE c.sim_job_id=r.sim_job_id AND c.sequence=r.sequence)
    ORDER BY r.sequence ${lock ? sql`FOR SHARE OF r SKIP LOCKED` : sql``}`);
}

// A real same-sequence receipt is required. Favor an authenticated original on
// the target page, then bounded real neighbors and the indexed 0209 result key.
async function sourceRows(
  db: DB,
  job: string,
  sequence: number,
  original: Original,
  points: string[],
  page: number[],
) {
  return db.execute(sql`WITH ids AS (
    (SELECT sequence FROM public.progressive_worker_report_science_proofs WHERE sim_job_id=${job}::uuid
      AND result_sha256=${original.resultSha} AND result_byte_size=${original.resultBytes} AND sequence IN
      (${sql.join(
        page.map((s) => sql`${s}`),
        sql`,`,
      )}) ORDER BY sequence LIMIT 1)
    UNION (SELECT sequence FROM public.progressive_worker_evidence_receipts WHERE sim_job_id=${job}::uuid AND sequence<${sequence} ORDER BY sequence DESC LIMIT 1)
    UNION (SELECT sequence FROM public.progressive_worker_evidence_receipts WHERE sim_job_id=${job}::uuid AND sequence>${sequence} ORDER BY sequence LIMIT 1)
    UNION (SELECT sequence FROM public.progressive_worker_report_science_proofs WHERE sim_job_id=${job}::uuid
      AND result_sha256=${original.resultSha} AND result_byte_size=${original.resultBytes} AND sequence<>${sequence} ORDER BY sequence LIMIT 1))
    SELECT r.sequence::float8 AS seq,r.content_signature AS sig,r.archived_at IS NOT NULL AS cold,r.archive_bundle_id::text AS bundle,
      ${digest(sql`to_jsonb(r.*)`)} AS identity
    FROM ids JOIN public.progressive_worker_evidence_receipts e ON e.sim_job_id=${job}::uuid AND e.sequence=ids.sequence
    JOIN public.progressive_worker_reports r ON r.sim_job_id=e.sim_job_id AND r.sequence=e.sequence AND r.content_signature=e.content_signature
    WHERE r.sequence<>${sequence} AND r.acknowledged_at IS NOT NULL
      AND NOT EXISTS(SELECT 1 FROM public.progressive_worker_report_conflicts c WHERE c.sim_job_id=r.sim_job_id AND c.sequence=r.sequence)
      AND CASE WHEN r.archived_at IS NOT NULL THEN EXISTS (
        SELECT 1 FROM public.progressive_worker_report_science_proofs p JOIN public.progressive_report_archive_members m
          ON m.bundle_id=r.archive_bundle_id AND m.source_kind='worker' AND m.member_kind='report' AND m.sim_job_id=r.sim_job_id
          AND m.sequence=r.sequence AND m.content_signature=r.content_signature AND m.report_sha256=p.report_sha256 AND m.report_byte_size=p.report_byte_size
        WHERE p.sim_job_id=r.sim_job_id AND p.sequence=r.sequence AND p.report_content_signature=r.content_signature
          AND p.result_sha256=${original.resultSha} AND p.result_byte_size=${original.resultBytes} AND p.point_signatures=${JSON.stringify(points)}::jsonb)
      ELSE r.archive_bundle_id IS NULL AND r.report->>'archivedReport' IS DISTINCT FROM 'true'
        AND pg_column_size(r.report)<=${MAX_LOGICAL} AND (r.result_payload_hash IS NULL OR EXISTS (
          SELECT 1 FROM public.progressive_report_result_payloads p WHERE p.content_hash=r.result_payload_hash AND p.byte_size<=${MAX_LOGICAL})) END
      AND public.worker_report_science_evidence_matches(r.sim_job_id,r.sequence,${JSON.stringify(points)}::jsonb)
    ORDER BY (r.sequence IN (${sql.join(
      page.map((s) => sql`${s}`),
      sql`,`,
    )})) DESC,abs(r.sequence-${sequence}) LIMIT 4`);
}

interface PreparedGroup {
  original: Pick<Original, "resultSha" | "resultBytes">;
  source: Pick<Original, "sequence" | "signature">;
  sourceIdentity: string;
  targets: { seq: number; sig: string; identity: string }[];
  points: string[];
  reuse: NonNullable<
    Awaited<ReturnType<typeof prepareHistoricalProgressiveReportAttempts>>
  >;
}
interface PreparedPage {
  job: string;
  sequence: number;
  owner: string;
  groups: PreparedGroup[];
  catalogs: { job: string; sequence: number; catalog: Catalog }[];
  expires: number;
  metrics: Readonly<
    ReadBudget & { preparationMs: number; processMaxRssKiB: number }
  >;
}
export interface HistoricalWorkerStagingPreparation {
  readonly job: string;
  readonly sequence: number;
  readonly metrics: PreparedPage["metrics"];
}
const preparations = new WeakMap<
  HistoricalWorkerStagingPreparation,
  PreparedPage
>();

/** Optional bounded preparation only. No lease, science, receipt or archive
 * writes. Missing/unverifiable/non-equivalent originals retain ordinary work. */
async function prepareHistoricalWorkerStagingPage(
  db: DB,
  job: string,
  sequence: number,
  expires: number,
): Promise<PreparedPage | null> {
  const started = Date.now(),
    signal = AbortSignal.timeout(Math.max(1, expires - started));
  const owner = await historicalWorkerStagingOwner(
    db,
    job,
    sequence,
    false,
    true,
  );
  if (!owner) return null;
  const catalog = await coldPageCatalog(db, job, sequence);
  if (!catalog) return null;
  const budget: ReadBudget = {
    pages: 0,
    logical: 0,
    stored: 0,
    headers: 0,
    decoderPasses: 0,
  };
  const originals = await authenticatedPage(db, catalog, budget, signal);
  const page = catalog.request.members
    .filter((m) => m.kind === "report" && m.executionId === job)
    .map((m) => m.sequence);
  const targets = await targetRows(db, job, page);
  if (!targets.some((r) => Number(r.seq) === sequence)) return null;
  const groups = new Map<
    string,
    { original: Original; targets: PreparedGroup["targets"] }
  >();
  for (const row of targets) {
    const original = originals.get(`${job}:${row.seq}`);
    if (
      !original ||
      original.signature !== row.sig ||
      original.bundle !== row.bundle ||
      !original.resultText?.startsWith("{") ||
      original.stable === undefined
    )
      continue;
    const key = JSON.stringify([
      original.resultSha,
      original.resultBytes,
      original.stable,
    ]);
    const group = groups.get(key) ?? { original, targets: [] };
    if (group.original.resultText !== original.resultText)
      throw new Error("Historical result identity differs");
    group.targets.push({
      seq: Number(row.seq),
      sig: String(row.sig),
      identity: String(row.identity),
    });
    groups.set(key, group);
  }
  const catalogs = [{ job, sequence, catalog }],
    prepared: PreparedGroup[] = [];
  const env = owner.envelope as ProgressiveRemoteExecutionEnvelope;
  for (const group of groups.values()) {
    signal.throwIfAborted();
    let report: ProgressiveRemoteReport | null;
    try {
      report = validateOriginal(group.original, env);
    } catch {
      continue;
    }
    if (!report?.result) continue;
    const points = progressiveReportedPointSources(report.result)
      .map((p) => p.contentSignature)
      .sort();
    if (!points.length || points.length > 512) continue;
    const sources = await sourceRows(
      db,
      job,
      group.original.sequence,
      group.original,
      points,
      page,
    );
    for (const row of sources) {
      signal.throwIfAborted();
      const srcSeq = Number(row.seq);
      let source =
        row.cold === true ? originals.get(`${job}:${srcSeq}`) : undefined;
      if (!source && row.cold === true) {
        if (budget.pages >= 2) continue;
        const sourceCatalog = await coldPageCatalog(db, job, srcSeq);
        if (!sourceCatalog) continue;
        const members = await authenticatedPage(
          db,
          sourceCatalog,
          budget,
          signal,
        );
        catalogs.push({ job, sequence: srcSeq, catalog: sourceCatalog });
        for (const [key, value] of members) originals.set(key, value);
        source = originals.get(`${job}:${srcSeq}`);
      } else if (!source && row.cold === false) {
        const [warm] = await db.execute(sql`WITH original AS MATERIALIZED (
          SELECT public.resolve_progressive_report(r.report,r.result_payload_hash)::text AS body FROM public.progressive_worker_reports r
          WHERE r.sim_job_id=${job}::uuid AND r.sequence=${srcSeq} AND r.content_signature=${row.sig}
            AND r.archived_at IS NULL AND r.archive_bundle_id IS NULL)
          SELECT body FROM original WHERE octet_length(body)<=${Math.min(MAX_ORIGINAL, 2 * MAX_LOGICAL - budget.logical)}`);
        if (typeof warm?.body !== "string") continue;
        budget.logical += Buffer.byteLength(warm.body);
        const fields = new Map<string, string>(),
          parsed = parseReportJson(warm.body, fields),
          raw = fields.get("result");
        if (
          reportTextIdentity(canonicalReportJson(parsed)).sha256 !== row.sig ||
          !raw?.startsWith("{")
        )
          continue;
        const result = reportTextIdentity(raw);
        budget.headers += Buffer.byteLength(warm.body) - result.byteSize;
        if (budget.headers > MAX_HEADERS)
          throw new Error("Historical preparation exceeds header budget");
        source = {
          sequence: srcSeq,
          signature: String(row.sig),
          header: { ...reportJsonObject(parsed), result: null },
          stable: headerIdentity(parsed),
          resultText: raw,
          resultSha: result.sha256,
          resultBytes: result.byteSize,
        };
      }
      if (
        !source ||
        source.signature !== row.sig ||
        (row.cold === true && source.bundle !== row.bundle) ||
        source.stable !== group.original.stable ||
        source.resultSha !== group.original.resultSha ||
        source.resultBytes !== group.original.resultBytes ||
        source.resultText !== group.original.resultText
      )
        continue;
      let original: ProgressiveRemoteReport | null;
      try {
        original = validateOriginal(source, env, report.result);
      } catch {
        continue;
      }
      if (!original) continue;
      const reuse = await prepareHistoricalProgressiveReportAttempts(
        db,
        report,
        env,
        original,
        signal,
      );
      if (!reuse) continue;
      prepared.push({
        original: {
          resultSha: group.original.resultSha,
          resultBytes: group.original.resultBytes,
        },
        source: { sequence: source.sequence, signature: source.signature },
        sourceIdentity: String(row.identity),
        targets: group.targets,
        points,
        reuse,
      });
      break;
    }
  }
  signal.throwIfAborted();
  if (Date.now() >= expires) return null;
  if (!prepared.some((g) => g.targets.some((t) => t.seq === sequence)))
    return null;
  return {
    job,
    sequence,
    owner: String(owner.identity),
    groups: prepared,
    catalogs,
    expires,
    metrics: {
      ...budget,
      preparationMs: Date.now() - started,
      processMaxRssKiB: process.resourceUsage().maxRSS,
    },
  };
}

/** Caller owns a short transaction. Recheck all groups before inserting any
 * scheduling copies; never reopen/decode an original inside this transaction. */
async function coverPreparedHistoricalWorkerStagingPage(
  db: DB,
  page: PreparedPage,
  signal: AbortSignal,
): Promise<number> {
  if (Date.now() >= page.expires || signal.aborted) return 0;
  // Single-use, including a refused commit.
  const { job, sequence } = page;
  const owner = await historicalWorkerStagingOwner(
    db,
    job,
    sequence,
    true,
    true,
  );
  if (!owner || owner.identity !== page.owner) return 0;
  for (const item of page.catalogs) {
    const current = await coldPageCatalog(db, item.job, item.sequence, true);
    if (!current || current.pins !== item.catalog.pins) return 0;
  }
  for (const group of page.groups) {
    const current = await targetRows(
      db,
      job,
      group.targets.map((t) => t.seq),
      true,
    );
    if (
      JSON.stringify(
        current.map((r) => ({
          seq: Number(r.seq),
          sig: String(r.sig),
          identity: String(r.identity),
        })),
      ) !== JSON.stringify(group.targets)
    )
      return 0;
    const [source] =
      await db.execute(sql`SELECT 1 FROM public.progressive_worker_reports r
      JOIN public.progressive_worker_evidence_receipts e ON e.sim_job_id=r.sim_job_id AND e.sequence=r.sequence AND e.content_signature=r.content_signature
      WHERE r.sim_job_id=${job}::uuid AND r.sequence=${group.source.sequence} AND r.content_signature=${group.source.signature}
        AND r.acknowledged_at IS NOT NULL AND ${digest(sql`to_jsonb(r.*)`)}=${group.sourceIdentity}
        AND NOT EXISTS(SELECT 1 FROM public.progressive_worker_report_conflicts c WHERE c.sim_job_id=r.sim_job_id AND c.sequence=r.sequence)
        AND public.worker_report_science_evidence_matches(r.sim_job_id,r.sequence,${JSON.stringify(group.points)}::jsonb)
      FOR SHARE OF r,e SKIP LOCKED`);
    if (
      !source ||
      !(await recheckHistoricalProgressiveReportAttempts(
        db,
        group.reuse,
        signal,
      ))
    )
      return 0;
  }
  if (Date.now() >= page.expires) return 0;
  signal.throwIfAborted();
  let count = 0;
  for (const group of page.groups) {
    const inserted =
      await db.execute(sql`INSERT INTO public.progressive_worker_staging_copies
      (sim_job_id,sequence,source_sequence,report_signature,source_signature,result_sha256,result_byte_size,point_signatures,promise_id,solver_id)
      SELECT ${job}::uuid,m.seq,${group.source.sequence},m.sig,${group.source.signature},${group.original.resultSha},${group.original.resultBytes},
        ${JSON.stringify(group.points)}::jsonb,${owner.promise}::uuid,${owner.solver}::uuid
      FROM jsonb_to_recordset(${JSON.stringify(group.targets)}::jsonb) m(seq bigint,sig text)
      ON CONFLICT(sim_job_id,sequence) DO NOTHING RETURNING sequence`);
    count += inserted.length;
    signal.throwIfAborted();
    if (Date.now() >= page.expires)
      throw new Error("Historical preparation expired before coverage commit");
  }
  return count;
}

type WireQuery = { text: string; params: unknown[] };
type SqlReply = { id: number; rows?: Row[]; error?: string };

// Render SQL with impossible-in-PostgreSQL NUL parameter markers, keeping every
// value separate. Rebinding does not parse $n inside quoted SQL/identifiers or
// interpolate a value into command text.
function wireQuery(query: SQL): WireQuery {
  const dialect = new PgDialect();
  const built = query.toQuery({
    casing: new CasingCache(),
    escapeName: (name) => dialect.escapeName(name),
    escapeString: (value) => dialect.escapeString(value),
    escapeParam: (index) => `\0${index}\0`,
  });
  return { text: built.sql, params: built.params };
}
function localQuery(query: WireQuery): SQL {
  return sql.join(
    query.text.split(/(\0\d+\0)/).map((part) => {
      if (!part.startsWith("\0")) return sql.raw(part);
      const index = Number(part.slice(1, -1));
      if (
        !Number.isSafeInteger(index) ||
        index < 0 ||
        index >= query.params.length
      )
        throw new Error("Invalid cold preparation SQL parameter");
      return sql`${query.params[index]}`;
    }),
  );
}

function remaining(expires: number): number {
  const ms = expires - Date.now();
  if (ms < 1) throw new Error("Historical preparation deadline exceeded");
  return ms;
}

/** Local to this transaction/savepoint. Never change session GUCs, cancel a
 * backend, or race rollback against a still-running shared-pool query. Every
 * statement gets a fresh remaining budget, including the SQL-only rechecks. */
async function withHistoricalSql<T>(
  db: DB,
  expires: number,
  operation: (bounded: DB) => Promise<T>,
): Promise<T> {
  const ownsTransaction = !(db instanceof PgTransaction);
  return db.transaction(async (tx) => {
    remaining(expires); // Also refuse work that waited for pool admission.
    const connection = tx as unknown as DB;
    const settings = await connection.execute(sql`
      SELECT name, current_setting(name) AS value, setting::integer AS ms
      FROM pg_settings WHERE name IN ('statement_timeout','lock_timeout','idle_in_transaction_session_timeout')
    `);
    const previous = new Map(settings.map((r) => [String(r.name), r]));
    const limit = async () => {
      // A root transaction has its own exclusive pool borrower. Its idle
      // watchdog may close ONLY that cold borrower if the front thread pauses.
      // A nested caller keeps its connection and idle policy untouched. Reserve
      // the idle interval so SQL plus idle cleanup fits the remaining deadline.
      const idle = ownsTransaction
        ? Math.min(
            IDLE_MS,
            Number(previous.get("idle_in_transaction_session_timeout")?.ms) ||
              IDLE_MS,
          )
        : 0;
      const ms = remaining(expires) - idle;
      if (ms < 1) throw new Error("Historical preparation deadline exceeded");
      const statement = Math.max(
        1,
        Math.min(
          ms,
          SQL_MS,
          Number(previous.get("statement_timeout")?.ms) || SQL_MS,
        ),
      );
      const lock = Math.max(
        1,
        Math.min(
          ms,
          LOCK_MS,
          Number(previous.get("lock_timeout")?.ms) || LOCK_MS,
        ),
      );
      await connection.execute(sql`SELECT
        set_config('statement_timeout',${`${statement}ms`},true),
        set_config('lock_timeout',${`${lock}ms`},true)
        ${ownsTransaction ? sql`,set_config('idle_in_transaction_session_timeout',${`${idle}ms`},true)` : sql``}`);
      remaining(expires);
    };
    const bounded = {
      async execute(query: SQL) {
        await limit();
        const rows = await connection.execute(query);
        remaining(expires);
        return rows;
      },
    } as unknown as DB;
    const result = await operation(bounded);
    remaining(expires);
    // A successful savepoint release keeps SET LOCAL changes. Restore the
    // caller's values explicitly; errors roll back both work and local limits.
    if (!ownsTransaction) {
      await connection.execute(sql`SELECT
        set_config('statement_timeout',${String(previous.get("statement_timeout")!.value)},true),
        set_config('lock_timeout',${String(previous.get("lock_timeout")!.value)},true)`);
    } // Root transactions keep the limits through COMMIT; SET LOCAL then resets.
    return result;
  });
}

// One optional cold CPU task at a time bounds aggregate heap/decoded buffers in
// this process. Busy, failed and oversized tasks preserve ordinary ingestion;
// active/warm selection and explicit recovery never wait for this worker.
let coldPreparationRunning = false;

// Only this factory's root pool can opt in. In particular, a transaction,
// proxy or explicitly supplied database must never be redirected to the env DB.
const defaultHistoricalDatabases = new WeakMap<DB, string>();
export function makeDefaultHistoricalStagingDatabase(max = 1) {
  const client = createClient({ max });
  defaultHistoricalDatabases.set(client.db, databaseUrl());
  return client;
}

/** null means the caller owns its database path. Zero means this optional
 * isolated attempt did not confirm coverage; ordinary claim must recheck it. */
export async function coverIsolatedHistoricalWorkerStagingCopies(
  db: DB,
  job: string,
  sequence: number,
  options: { signal?: AbortSignal; onPageRead?: () => void } = {},
): Promise<number | null> {
  if (!defaultHistoricalDatabases.has(db) || db instanceof PgTransaction)
    return null;
  options.signal?.throwIfAborted();
  if (
    defaultHistoricalDatabases.get(db) !== databaseUrl() ||
    coldPreparationRunning
  )
    return 0;
  coldPreparationRunning = true;
  const expires = Date.now() + PREPARATION_MS;
  let worker: Worker | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let onAbort: (() => void) | undefined;
  try {
    // Inherit the exact configured environment. No URL, password, SQL or DB
    // handle crosses workerData/messages. This heap owns BOTH preparation SQL
    // and the guarded commit, including postgres-js's asynchronous callbacks.
    worker = new Worker(
      `
      const { parentPort, workerData } = require('node:worker_threads');
      const { tsImport } = require(workerData.loader);
      tsImport(workerData.source, workerData.source)
        .then(m => m.coverHistoricalWorkerStagingPageInWorker(workerData.job, workerData.sequence, workerData.expires))
        .then(covered => parentPort.postMessage({kind:'done',covered}),
          error => {
            let code;
            for(let depth=0;error && depth<8;depth++,error=error.cause) {
              if(typeof error.code==='string' && /^[0-9A-Z]{5}$/.test(error.code)) {code=error.code;break;}
            }
            parentPort.postMessage({kind:'failed',code});
          })
        .finally(() => parentPort.close());
    `,
      {
        eval: true,
        execArgv: [],
        workerData: {
          source: import.meta.url,
          loader: createRequire(import.meta.url).resolve("tsx/esm/api"),
          job,
          sequence,
          expires,
        },
        resourceLimits: {
          maxOldGenerationSizeMb: 512,
          maxYoungGenerationSizeMb: 16,
          stackSizeMb: 4,
        },
      },
    );
    const running = worker;
    return await new Promise<number>((resolve, reject) => {
      let settled = false;
      const finish = (error?: Error, covered = 0) => {
        if (settled) return;
        settled = true;
        error ? reject(error) : resolve(covered);
      };
      onAbort = () => finish(new Error("Historical preparation aborted"));
      options.signal?.addEventListener("abort", onAbort, { once: true });
      timer = setTimeout(
        () => finish(new Error("Historical preparation deadline exceeded")),
        Math.max(1, expires - Date.now()),
      );
      // Do not suppress uncaught process errors. An uncaught driver error is
      // local to this worker and its error/exit is an ordinary optional miss.
      running.once("error", () =>
        finish(new Error("Historical staging worker failed")),
      );
      running.once("exit", () =>
        finish(new Error("Historical staging worker exited before completion")),
      );
      running.on("message", (message) => {
        if (settled) return;
        if (Date.now() >= expires) {
          finish(new Error("Historical preparation deadline exceeded"));
          return;
        }
        if (message?.kind === "page-read") {
          try {
            options.onPageRead?.();
          } catch {
            finish(new Error("Historical staging observer failed"));
          }
        } else if (
          message?.kind === "done" &&
          Number.isSafeInteger(message.covered) &&
          message.covered >= 0 &&
          message.covered <= MAX_MEMBERS
        ) {
          finish(undefined, message.covered);
        } else if (message?.kind === "failed") {
          // Retain only a validated SQLSTATE, never driver messages/parameters.
          const error = new Error(
            "Historical staging worker did not confirm coverage",
          );
          if (
            typeof message.code === "string" &&
            /^[0-9A-Z]{5}$/.test(message.code)
          )
            Object.assign(error, { code: message.code });
          finish(error);
        } else {
          finish(
            new Error("Historical staging worker did not confirm coverage"),
          );
        }
      });
      if (options.signal?.aborted) onAbort();
    });
  } finally {
    if (timer) clearTimeout(timer);
    if (onAbort) options.signal?.removeEventListener("abort", onAbort);
    try {
      // Join on success, abort, timeout AND crash before releasing admission.
      await worker?.terminate();
    } finally {
      coldPreparationRunning = false;
    }
  }
}

/** One heap and one connection for the complete optional operation. The
 * adapter is an in-worker diagnostic seam; production never serializes one. */
export async function coverHistoricalWorkerStagingPageInWorker(
  job: string,
  sequence: number,
  expires: number,
  adapt: (db: DB) => DB = (db) => db,
): Promise<number> {
  if (isMainThread || !parentPort)
    throw new Error("Cold staging requires its isolated worker");
  remaining(expires);
  const client = createClient({
    max: 1,
    connection: {
      application_name: "progressive-cold-staging",
      statement_timeout: `${SQL_MS}ms`,
      lock_timeout: `${LOCK_MS}ms`,
      idle_in_transaction_session_timeout: `${IDLE_MS}ms`,
    },
  });
  try {
    const db = adapt(client.db);
    // Never hold a transaction over archive I/O or CPU authentication. Each
    // read has its own server-bounded transaction in this same isolated heap.
    const reads = {
      execute: (query: SQL) =>
        withHistoricalSql(db, expires, (connection) =>
          connection.execute(query),
        ),
    } as unknown as DB;
    const page = await prepareHistoricalWorkerStagingPage(
      reads,
      job,
      sequence,
      expires,
    );
    if (!page) return 0;
    const commitExpires = Math.min(expires, Date.now() + COMMIT_MS);
    const signal = AbortSignal.timeout(remaining(commitExpires));
    return await withHistoricalSql(db, commitExpires, (connection) =>
      coverPreparedHistoricalWorkerStagingPage(connection, page, signal),
    );
  } finally {
    // No pool or late driver callback may outlive the worker's result message.
    await client.sql.end({ timeout: 0 });
  }
}

export async function prepareHistoricalWorkerStagingCopies(
  db: DB,
  job: string,
  sequence: number,
  options: { signal?: AbortSignal; onPageRead?: () => void } = {},
): Promise<HistoricalWorkerStagingPreparation | null> {
  options.signal?.throwIfAborted();
  if (coldPreparationRunning) return null;
  coldPreparationRunning = true;
  const started = Date.now(),
    expires = started + PREPARATION_MS;
  let worker: Worker | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let inFlight: Promise<void> | null = null;
  let onAbort: (() => void) | undefined;
  try {
    // tsImport is the installed runtime's scoped TS loader. SQL runs only on
    // the caller's connection; workerData/RPC carries no database credentials.
    worker = new Worker(
      `
      const { parentPort, workerData } = require('node:worker_threads');
      const { tsImport } = require(workerData.loader);
      tsImport(workerData.source, workerData.source)
        .then(m => m.prepareHistoricalWorkerStagingPageInWorker(workerData.job, workerData.sequence, workerData.expires))
        .then(page => parentPort.postMessage({kind:'done',page}),
          error => parentPort.postMessage({kind:'failed',error:String(error?.message ?? error)}));
    `,
      {
        eval: true,
        execArgv: [],
        workerData: {
          source: import.meta.url,
          loader: createRequire(import.meta.url).resolve("tsx/esm/api"),
          job,
          sequence,
          expires,
        },
        resourceLimits: {
          maxOldGenerationSizeMb: 512,
          maxYoungGenerationSizeMb: 16,
          stackSizeMb: 4,
        },
      },
    );
    const running = worker;
    const page = await new Promise<PreparedPage | null>((resolve, reject) => {
      let settled = false;
      const finish = (error?: Error, value: PreparedPage | null = null) => {
        if (settled) return;
        settled = true;
        error ? reject(error) : resolve(value);
      };
      onAbort = () => finish(new Error("Historical preparation aborted"));
      options.signal?.addEventListener("abort", onAbort, { once: true });
      timer = setTimeout(
        () => finish(new Error("Historical preparation deadline exceeded")),
        remaining(expires),
      );
      running.once("error", (error) => finish(error));
      running.once("exit", () =>
        finish(
          new Error("Historical preparation worker exited before completion"),
        ),
      );
      running.on(
        "message",
        (message: {
          kind: "sql" | "done" | "failed" | "page-read";
          id?: number;
          query?: WireQuery;
          page?: PreparedPage | null;
          error?: string;
        }) => {
          if (settled) return;
          if (message.kind === "page-read") {
            try {
              options.onPageRead?.();
            } catch (error) {
              finish(error instanceof Error ? error : new Error(String(error)));
            }
            return;
          }
          if (message.kind === "done") {
            finish(undefined, message.page ?? null);
            return;
          }
          if (message.kind === "failed") {
            finish(new Error(message.error));
            return;
          }
          if (message.kind !== "sql" || !message.query || inFlight) {
            finish(
              new Error("Invalid concurrent cold preparation SQL request"),
            );
            return;
          }
          const query = message.query;
          inFlight = withHistoricalSql(db, expires, async (connection) => [
            ...(await connection.execute(localQuery(query))),
          ])
            .then(
              (rows) => {
                if (!settled) running.postMessage({ id: message.id, rows });
              },
              (error) => {
                if (!settled)
                  running.postMessage({
                    id: message.id,
                    error: String(error?.message ?? error),
                  });
              },
            )
            .finally(() => {
              inFlight = null;
            });
        },
      );
      if (options.signal?.aborted) onAbort();
    });
    if (!page) return null;
    remaining(expires);
    const metrics = Object.freeze({
      ...page.metrics,
      preparationMs: Date.now() - started,
    });
    const token = Object.freeze({ job, sequence, metrics });
    preparations.set(token, { ...page, metrics });
    return token;
  } finally {
    if (timer) clearTimeout(timer);
    if (onAbort) options.signal?.removeEventListener("abort", onAbort);
    // The per-statement server timeout drains this exact query before rollback
    // or returning to ordinary staging. A timer never cancels another borrower.
    try {
      await inFlight;
    } finally {
      try {
        await worker?.terminate();
      } finally {
        coldPreparationRunning = false;
      }
    }
  }
}

/** Worker-only adapter. All codecs, lossless parsing, validation, projection
 * comparisons and hashing run in this cancellable heap. Only parameterized SQL
 * requests and the small prepared identity set cross the thread boundary. */
export async function prepareHistoricalWorkerStagingPageInWorker(
  job: string,
  sequence: number,
  expires: number,
): Promise<PreparedPage | null> {
  if (isMainThread || !parentPort)
    throw new Error("Cold preparation requires its isolated worker");
  const port = parentPort;
  let id = 0;
  const pending = new Map<
    number,
    { resolve: (rows: Row[]) => void; reject: (error: Error) => void }
  >();
  const reply = (message: SqlReply) => {
    const request = pending.get(message.id);
    if (!request) return;
    pending.delete(message.id);
    message.error
      ? request.reject(new Error(message.error))
      : request.resolve(message.rows ?? []);
  };
  port.on("message", reply);
  const db = {
    execute(query: SQL) {
      remaining(expires);
      const requestId = ++id;
      return new Promise<Row[]>((resolve, reject) => {
        pending.set(requestId, { resolve, reject });
        port.postMessage({
          kind: "sql",
          id: requestId,
          query: wireQuery(query),
        });
      });
    },
  } as unknown as DB;
  try {
    return await prepareHistoricalWorkerStagingPage(db, job, sequence, expires);
  } finally {
    port.off("message", reply);
  }
}

/** Background callers pass the pool DB so this helper owns the complete lock
 * lifetime. Savepoint callers retain their outer transaction's preexisting
 * locks/idle policy; success restores their statement/lock limits exactly. */
export async function coverPreparedHistoricalWorkerStagingCopies(
  db: DB,
  token: HistoricalWorkerStagingPreparation,
): Promise<number> {
  const page = preparations.get(token);
  if (!page) return 0;
  preparations.delete(token);
  if (Date.now() >= page.expires) return 0;
  const expires = Math.min(page.expires, Date.now() + COMMIT_MS);
  const signal = AbortSignal.timeout(Math.max(1, expires - Date.now()));
  return withHistoricalSql(db, expires, (connection) =>
    coverPreparedHistoricalWorkerStagingPage(connection, page, signal),
  );
}
