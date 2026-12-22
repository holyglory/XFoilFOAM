import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { inspectArchivedMomentumMismatch, type ReviewedMomentumAttempt } from "./steady-scheme";
import { approvedWallAudit, sha256, type WallInputs } from "./wall-audit-seals";

const names = ["boundary", "faces", "points"] as const;
const hex = /^[a-f0-9]{64}$/;
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
type Row = Record<string, any>;

export class WallRefused extends Error {}

export function requireWall(value: unknown, detail: string): asserts value {
  if (!value) throw new WallRefused(detail);
}

type Member = [string, number];
export type WallPin = {
  attempt: string; job: string; unit: string; target: string; stage: number; alpha: number; airfoil: string;
  blob: string; archive: string; generation: string; sha256: string; byte_size: number;
  uncompressed_sha256: string; uncompressed_size: number; crc32c: string; object_key: string;
  row_sha256: string; line: number; group: number; direct_line: number; wall_sha256: string;
  members_sha256: string; members: Record<typeof names[number], Member>;
  study: string; credited: boolean; audit: string; order?: ReviewedMomentumAttempt & { declared: boolean };
  representative: string; manifest: string; crossedFaces: number[][];
};

const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

// Bind the independent scheme review only on a byte-for-byte owner match.
// A row in the order inventory cannot introduce a new wall withdrawal.
export function readWallAudit(files: WallInputs) {
  const seal = approvedWallAudit(files);
  requireWall(seal, "Unreviewed wall audit or roster");
  const reports = files.audits.map(f => JSON.parse(f.audit.toString("utf8")));
  const pins = seal.audits.flatMap((source,index) => readInventory(source, reports[index],
    files.audits[index].roster, index ? { source: seal.audits[0], report: reports[0] } : null));
  const attempts = new Map(pins.map(p => [p.attempt, p]));
  const representatives = new Map(pins.map(p => [p.archive, p]));
  requireWall(attempts.size === pins.length && representatives.size === pins.length &&
    pins.every(p => representatives.get(p.representative)?.members_sha256 === p.members_sha256),
  "Ambiguous crossing ownership or missing representative");

  let overlaps = 0;
  for (const line of files.order.toString("utf8").trimEnd().split("\n").filter(Boolean)) {
    const row = JSON.parse(line);
    const pin = attempts.get(row.attempt);
    if (!pin) continue;
    requireWall(!pin.order && pin.credited && pin.stage === 3 && row.stage === pin.stage &&
      row.reused === false && row.verdict === "mismatch" && row.sim_job_id === pin.job &&
      row.blob_id === pin.blob && row.unit_id === pin.unit && row.archive_id === pin.archive &&
      row.target_id === pin.target && row.aoa_deg === pin.alpha && row.object_key === pin.object_key &&
      row.generation === pin.generation && row.crc32c === pin.crc32c && row.byte_size === pin.byte_size &&
      row.sha256 === pin.sha256 && uuid.test(row.result_id) && hex.test(row.evidence_signature) &&
      uuid.test(row.dictionary_id) && hex.test(row.dictionary_sha256) && typeof row.first_order_fallback === "boolean",
    "Different owner in overlapping scheme review");
    pin.order = { resultId: row.result_id, resultAttemptId: pin.attempt, evidenceSignature: row.evidence_signature,
      simJobId: pin.job, archiveId: pin.archive, blobId: pin.blob, unitId: pin.unit,
      dictionaryId: row.dictionary_id, dictionarySha256: row.dictionary_sha256, declared: row.first_order_fallback };
    overlaps++;
  }
  requireWall(overlaps === seal.overlaps, "Incomplete scheme cross-check");
  return { seal, pins: pins.sort((a,b) => a.attempt.localeCompare(b.attempt)) };
}

type Source = NonNullable<ReturnType<typeof approvedWallAudit>>["audits"][number];
function readInventory(seal: Source, report: Row, roster: Buffer, prior: { source: Source; report: Row } | null) {
  const lines = roster.toString("utf8").trimEnd().split("\n");
  const groups = new Map<number,Row>(report.groups.map((g: Row) => [g.group,g]));
  requireWall(report.schema === seal.study + "-v1" && report.input_sha256 === seal.input &&
    report.retrieved_sha256 === seal.retrieval && lines.length === seal.units &&
    report.units.length === seal.units && report.groups.length === seal.groups && groups.size === seal.groups &&
    sha256(report.units.map((r: Row) => JSON.stringify(r) + "\n").join("")) === seal.rows &&
    report.units.filter((r: Row) => r.basis === "direct").length === seal.direct &&
    (prior ? report.prior.audit_sha256 === prior.source.audit && report.prior.input_sha256 === prior.source.input &&
      report.prior.units_sha256 === prior.source.rows && report.prior.retrieved_sha256 === prior.source.retrieval
      : report.summary.verified_archives === seal.groups), "Incomplete wall audit");

  const pins: WallPin[] = [];
  for (const [i, row] of (report.units as Row[]).entries()) {
    // The export binds the exact attempt even when two rows share a unit.
    const raw = JSON.parse(lines[i]);
    requireWall(row.line === i + 1 && row.row_sha256 === sha256(lines[i]) &&
      ["attempt","job","archive","blob","target","unit","airfoil","stage","alpha","generation","sha256",
        "crc32c","byte_size","uncompressed_sha256","uncompressed_size"].every(k => raw[k] === row[k]),
    "Attempt inventory mismatch");
    if (row.status !== "crossed") continue;
    const g = groups.get(row.group);
    const source = prior && g?.direct_roster === prior.source.study ? prior.report : report;
    const direct = source.units[row.direct_line-1];
    const facePairs = g?.wall?.bottom?.evidence?.crossings;
    requireWall(g && g.group === row.group && g.status === "crossed" && row.unknown === null &&
      (!prior || g.direct_attempt === direct?.attempt && g.direct_row_sha256 === direct?.row_sha256 &&
        (g.direct_roster === seal.study || g.direct_roster === prior.source.study)) &&
      g.line === row.direct_line && direct?.basis === "direct" && direct.group === row.group &&
      direct.status === "crossed" && direct.unit === g.direct_unit && direct.sha256 === g.sha256 &&
      direct.generation === g.generation && hex.test(g.verified.manifest_sha256) &&
      g.wall.crossing_both === true && g.wall.xy_offsets === 0 && g.wall.bottom.closed && g.wall.top.closed &&
      Array.isArray(facePairs) && facePairs.length > 0 && facePairs.every((p: number[]) =>
        p.length === 2 && p.every(Number.isSafeInteger) && g.wall.first_face <= p[0] && p[0] < p[1] &&
        p[1] < g.wall.first_face + g.wall.wall_faces) &&
      same(facePairs, g.wall.top.evidence.crossings) && same(row.crossed_faces.bottom, facePairs) &&
      same(row.crossed_faces.top, facePairs) && hex.test(row.wall_sha256) && row.wall_sha256 === g.wall.wall_sha256,
    "No sealed strict two-sided intersection");
    requireWall(names.every(k => same(raw.members[k], g.members[k]) && hex.test(g.members[k][0]) &&
      Number.isSafeInteger(g.members[k][1]) && g.members[k][1] > 0) &&
      Object.keys(raw.members).length === names.length && g.members_sha256 === row.members_sha256 &&
      sha256(JSON.stringify(names.map(k => [k,...raw.members[k]])) + "\n") === row.members_sha256 &&
      [row.job,row.unit,row.archive,row.blob,row.attempt,row.airfoil].every(id => uuid.test(id)) &&
      [row.target,row.sha256,row.uncompressed_sha256].every(id => hex.test(id)) &&
      typeof raw.object_key === "string" && raw.object_key.length > 0 &&
      /^[1-9]\d{0,19}$/.test(row.generation) && [2,3].includes(row.stage), "Wall owner or member mismatch");
    pins.push({ ...raw, study: seal.study, credited: seal.credited, audit: seal.audit, line: row.line, row_sha256: row.row_sha256, group: row.group, direct_line: g.line,
      members_sha256: row.members_sha256, wall_sha256: row.wall_sha256, representative: direct.archive,
      manifest: g.verified.manifest_sha256, crossedFaces: facePairs });
  }
  requireWall(pins.length > 0 && pins.length === seal.crossings &&
    new Set(pins.map(p => p.group)).size === seal.crossedGroups, "Crossing coverage changed");
  return pins;
}

export type WallAudit = ReturnType<typeof readWallAudit>;

// Repeat the full current-archive join for every sibling. A shared mesh
// licenses no inference about the sibling's manifest, job, blob or attempt.
export async function bindWallArchives(db: DB, pins: WallPin[], lock: boolean) {
  const ids = pins.map(p => p.archive);
  const archives = await db.execute<Row>(sql`SELECT ar.id, ar.result_attempt_id, ar.result_id, ar.blob_id,
      b.bucket,b.object_key,b.generation,b.sha256,b.byte_size,b.crc32c,b.uncompressed_tar_byte_size,
      b.uncompressed_tar_sha256,b."verifiedAt"::text AS verified, bundle.id AS bundle,
      raw.sim_job_id,raw.engine_job_id,raw.engine_case_slug,raw.method_key,raw.solver_runtime_build_id,
      raw.solver_implementation_id,raw.airfoil_id,raw.aoa_deg
    FROM solver_evidence_archives ar
    JOIN solver_evidence_blobs b ON b.id=ar.blob_id AND b."verifiedAt" IS NOT NULL AND b.backend='gcs'
      AND b.compression='zstd' AND b.mime_type='application/zstd' AND btrim(b.bucket)<>''
    JOIN result_attempts raw ON raw.id=ar.result_attempt_id AND raw.result_id=ar.result_id
    JOIN solver_evidence_artifacts bundle ON bundle.id=ar.source_artifact_id AND bundle.kind='engine_bundle'
      AND bundle.result_attempt_id=raw.id AND bundle.result_id=raw.result_id
      AND bundle.engine_job_id=raw.engine_job_id AND bundle.sim_job_id=raw.sim_job_id
      AND bundle.engine_case_slug=raw.engine_case_slug AND bundle.sha256=b.sha256 AND bundle.byte_size=b.byte_size
    WHERE ar.id=ANY(${sql.param(ids)}::uuid[]) AND ar.state='current'
    ORDER BY ar.id ${lock ? sql`FOR SHARE OF ar,b,bundle` : sql``}`);
  const links = await db.execute<Row>(sql`SELECT link.archive_id,link.member_path,item.id,item.kind,item.role,
      item.sha256,item.byte_size,item.result_id,item.result_attempt_id,item.sim_job_id,item.engine_job_id,
      item.engine_case_slug,item.method_key,item.solver_runtime_build_id,item.solver_implementation_id,
      item.airfoil_id,item.aoa_deg
    FROM solver_evidence_artifact_members link JOIN solver_evidence_artifacts item ON item.id=link.artifact_id
    WHERE link.archive_id=ANY(${sql.param(ids)}::uuid[]) AND (link.member_path='evidence_manifest.json'
      OR link.member_path ~ '^openfoam/constant/polyMesh/(points|faces|boundary)($|[.])')
    ORDER BY link.archive_id,link.member_path LIMIT ${4*pins.length+1}
    ${lock ? sql`FOR SHARE OF link,item` : sql``}`);
  const byId = new Map(archives.map(a => [a.id, a]));
  const members = new Map<string, Row[]>();
  for (const item of links) {
    const group = members.get(item.archive_id) ?? [];
    group.push(item);
    members.set(item.archive_id, group);
  }
  const mismatches = new Map<string, NonNullable<Awaited<ReturnType<typeof inspectArchivedMomentumMismatch>>>>();
  for (const pin of pins) {
    if (!pin.order) continue;
    const proof = await inspectArchivedMomentumMismatch(db, pin.order, lock);
    requireWall(proof && proof.declared === pin.order.declared && byId.get(pin.archive)?.result_id === pin.order.resultId,
      "Cannot reprove the overlapping dictionary");
    mismatches.set(pin.attempt, proof);
  }
  return pins.map(pin => {
    const a = byId.get(pin.archive), items = members.get(pin.archive);
    requireWall(a && items && items.length === 4 && a.result_attempt_id === pin.attempt &&
      a.sim_job_id === pin.job && a.engine_job_id === pin.job && a.airfoil_id === pin.airfoil &&
      a.aoa_deg === pin.alpha && a.blob_id === pin.blob && a.object_key === pin.object_key &&
      a.generation === pin.generation && a.sha256 === pin.sha256 && a.crc32c === pin.crc32c &&
      Number(a.byte_size) === pin.byte_size && a.uncompressed_tar_sha256 === pin.uncompressed_sha256 &&
      Number(a.uncompressed_tar_byte_size) === pin.uncompressed_size &&
      items.every(item => ["result_id","result_attempt_id","sim_job_id","engine_job_id","engine_case_slug",
        "method_key","solver_runtime_build_id","solver_implementation_id","airfoil_id","aoa_deg"].every(k => item[k] === a[k])),
    `${pin.study} line ${pin.line}: current archive, owner, or generation changed`);
    const manifest = items.find(m => m.member_path === "evidence_manifest.json");
    requireWall(manifest?.kind === "manifest" && hex.test(manifest.sha256) && Number(manifest.byte_size) > 0 &&
      (pin.archive !== pin.representative || manifest.sha256 === pin.manifest) &&
      names.every(k => {
        const part = items.find(m => m.member_path === "openfoam/constant/polyMesh/" + k);
        return part?.kind === "mesh" && part.role === "mesh" && part.sha256 === pin.members[k][0] &&
          Number(part.byte_size) === pin.members[k][1];
      }), `${pin.study} line ${pin.line}: missing or changed mesh triple or manifest`);
    return { study: pin.study, auditSha256: pin.audit, credited: pin.credited,
      ...(pin.order ? { order: { ...pin.order, ...mismatches.get(pin.attempt)! } } : {}),
      resultAttemptId: pin.attempt, resultId: String(a.result_id), unitId: pin.unit, simJobId: pin.job,
      target: pin.target, stage: pin.stage, alpha: pin.alpha, archiveId: pin.archive, blobId: pin.blob,
      generation: pin.generation, archiveSha256: pin.sha256, manifestSha256: String(manifest.sha256),
      members: pin.members, memberIds: items.map(item => String(item.id)), wallSha256: pin.wall_sha256,
      line: pin.line, representativeArchiveId: pin.representative, crossedFaces: pin.crossedFaces,
      rowSha256: pin.row_sha256, custodySha256: analysisContentHash({ a, items }) };
  });
}
