import { sql } from "drizzle-orm";
import type { DB } from "@aerodb/db/client";
import {
  canonicalReportJson,
  parseReportJson,
  reportJsonObject,
  reportTextIdentity,
  reportValidationValue,
} from "@aerodb/db/progressive-report-archive";
import { freezePreparedProgressiveReportSources } from "@aerodb/db/progressive-remote-evidence";
import type { ProgressiveRemoteExecutionEnvelope } from "@aerodb/db/progressive-remote-execution";
import { validateHistoricalProgressiveReport } from "@aerodb/db/progressive-remote-report";
import { prepareHistoricalProgressiveReportAttempts } from "./progressive-evidence-reuse";
import {
  budgetIdentity,
  headerIdentity,
  largeLocalPayloadSize,
  memberSigner,
  reportTokenIdentity,
} from "./progressive-worker-staging-copies";

/** One local 0198 dictionary row. The key narrows the search only. Authenticate
 * the original bytes and each complete signed report in the supervised process.
 * The ordinary historical commit rechecks the full row pins under owner locks. */
export async function prepareLargeLocalStagingGroup(
  db: DB,
  job: string,
  sequence: number,
  envelope: ProgressiveRemoteExecutionEnvelope,
  signal: AbortSignal,
  members: number,
  maxHeaders: number,
) {
  // Limit indexed probes BEFORE checking individual headers. A real receipt
  // can precede or follow the page. A scheduling copy can never be its source.
  const rows = await db.execute(sql`WITH anchor AS MATERIALIZED (
      SELECT p.content_hash AS sha,p.byte_size::int AS bytes
      FROM public.progressive_worker_reports r
      JOIN public.progressive_report_result_payloads p ON p.content_hash=r.result_payload_hash
      WHERE r.sim_job_id=${job}::uuid AND r.sequence=${sequence} AND r.archived_at IS NULL
        AND r.archive_bundle_id IS NULL AND r.acknowledged_at IS NOT NULL AND ${largeLocalPayloadSize}
    ), keys AS MATERIALIZED (
      (SELECT sequence FROM public.progressive_worker_reports
       WHERE sim_job_id=${job}::uuid AND sequence>=${sequence} ORDER BY sequence LIMIT ${members})
      UNION (SELECT sequence FROM public.progressive_worker_evidence_receipts
        WHERE sim_job_id=${job}::uuid AND sequence<${sequence} ORDER BY sequence DESC LIMIT 4)
      UNION (SELECT sequence FROM public.progressive_worker_evidence_receipts
        WHERE sim_job_id=${job}::uuid AND sequence>${sequence} ORDER BY sequence LIMIT 4)
    ), originals AS MATERIALIZED (
      SELECT a.sha,a.bytes,r.sequence AS seq,e.sequence IS NOT NULL AS staged,
        octet_length(r.report::text) AS header_bytes
      FROM keys k JOIN public.progressive_worker_reports r ON r.sim_job_id=${job}::uuid AND r.sequence=k.sequence
      JOIN anchor a ON a.sha=r.result_payload_hash
      LEFT JOIN public.progressive_worker_evidence_receipts e ON e.sim_job_id=r.sim_job_id AND e.sequence=r.sequence
      WHERE r.acknowledged_at IS NOT NULL AND r.archived_at IS NULL AND r.archive_bundle_id IS NULL
        AND r.assignment_signature=${envelope.contentSignature}
        AND pg_column_size(r.report)<=${maxHeaders} AND r.report->>'archivedReport' IS DISTINCT FROM 'true'
        AND (e.sequence IS NULL OR (e.sequence<>${sequence} AND e.content_signature=r.content_signature))
        AND NOT EXISTS(SELECT 1 FROM public.progressive_worker_report_conflicts c WHERE c.sim_job_id=r.sim_job_id AND c.sequence=r.sequence)
        AND NOT EXISTS(SELECT 1 FROM public.progressive_worker_staging_failures f WHERE f.sim_job_id=r.sim_job_id AND f.sequence=r.sequence)
        AND NOT EXISTS(SELECT 1 FROM public.progressive_worker_closed_staging_copies c WHERE c.sim_job_id=r.sim_job_id AND c.sequence=r.sequence)
    ), sized AS MATERIALIZED (
      SELECT *,sum(header_bytes) OVER (ORDER BY (seq=${sequence}) DESC,staged DESC,abs(seq-${sequence}),seq) AS total
      FROM originals)
    SELECT s.sha,s.bytes,s.seq::float8 AS seq,s.staged,r.content_signature AS sig,r.report::text AS header,
      encode(sha256(convert_to(to_jsonb(r.*)::text,'UTF8')),'hex') AS identity
    FROM sized s JOIN public.progressive_worker_reports r ON r.sim_job_id=${job}::uuid AND r.sequence=s.seq
    WHERE s.total<=${maxHeaders} ORDER BY s.seq`);
  const first = rows.find((r) => Number(r.seq) === sequence);
  if (!first || !rows.some((r) => r.staged)) return null;
  signal.throwIfAborted();
  const anchor = reportJsonObject(parseReportJson(String(first.header)));
  const stable = headerIdentity(anchor), budget = budgetIdentity(anchor);
  if (stable === undefined || budget === undefined) return null;
  const matching = rows.map((row) => ({
    row, header: reportJsonObject(parseReportJson(String(row.header))),
  })).filter(({ row, header }) =>
    canonicalReportJson(header.sequence) === String(row.seq) && headerIdentity(header) === stable,
  );
  if (!matching.some(({ row }) => row.staged)) return null;
  const [payload] = await db.execute(sql`
    SELECT p.result::text AS body FROM public.progressive_report_result_payloads p
    WHERE p.content_hash=${first.sha} AND p.byte_size=${first.bytes} AND ${largeLocalPayloadSize}`);
  if (typeof payload?.body !== "string") return null;
  const result = reportTextIdentity(payload.body);
  if (result.sha256 !== first.sha || result.byteSize !== first.bytes) return null;
  const parsed = reportJsonObject(parseReportJson(payload.body));
  // Match progressive_report_result_header exactly, including absent vs null.
  const compact = reportTokenIdentity(Object.hasOwn(parsed, "state") ? { state: parsed.state } : {});
  const sign = memberSigner(canonicalReportJson(parsed), budget);
  const targets = [];
  let source;
  for (const { row, header } of matching) {
    signal.throwIfAborted();
    if (reportTokenIdentity(header.result) !== compact || sign(header) !== row.sig)
      continue;
    const pin = { seq: Number(row.seq), sig: String(row.sig), identity: String(row.identity) };
    if (row.staged) source ??= { ...pin, header };
    else targets.push(pin);
  }
  if (!source || !targets.some((t) => t.seq === sequence)) return null;
  signal.throwIfAborted();
  const { report, contentSignature } = validateHistoricalProgressiveReport(
    { ...reportValidationValue(anchor) as object, result: reportValidationValue(parsed) },
    envelope,
  );
  if (contentSignature !== first.sig || report.sequence !== sequence) return null;
  const points = freezePreparedProgressiveReportSources(report)?.all.map((p) => p.contentSignature).sort();
  if (!points?.length || points.length > 512) return null;
  const [settled] = await db.execute(sql`SELECT 1 WHERE public.worker_report_science_evidence_matches(
    ${job}::uuid,${source.seq},${JSON.stringify(points)}::jsonb)`);
  if (!settled) return null;
  const reuse = await prepareHistoricalProgressiveReportAttempts(
    db, report, envelope,
    { ...reportValidationValue(source.header) as object, result: report.result },
    source.sig, signal,
  );
  if (!reuse || reuse.sourceSequence !== source.seq) return null;
  return {
    headers: rows.reduce((n, r) => n + Buffer.byteLength(String(r.header)), 0),
    group: {
      original: { resultSha: result.sha256, resultBytes: result.byteSize },
      source: { sequence: source.seq, signature: source.sig },
      sourceIdentity: source.identity,
      targets, points, reuse,
    },
  };
}
