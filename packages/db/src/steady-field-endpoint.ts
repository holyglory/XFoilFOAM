import { createHash } from "node:crypto";
import { sql } from "drizzle-orm";
import type { PolarRequest } from "../../engine-client/src/types";
import type { DB } from "./client";
import { parseEvidenceManifest } from "./evidence-archive-manifest";
import { parseReportJson } from "./progressive-report-archive";
import { readReviewedSteadyArchive, STALE_RANS_FIELDS, type ReviewedMomentumAttempt } from "./steady-scheme";

// Private operator input. These are the original UTF-8 members, not a supplied
// verdict. Never include log contents or force values in a plan or exception.
export type FieldClockMembers = Record<"manifest" | "control" | "force" | "clock" | "log", string>;
type Attempt = Record<string, any>;

export class FieldClockRefused extends Error {}

function check(ok: unknown, detail: string): asserts ok {
  if (!ok) throw new FieldClockRefused(`Unproved RANS field lag: ${detail}`);
}

function statement(text: string, key: string) {
  const values = text.split("\n").filter(line => line.trimStart().split(/\s/, 1)[0] === key);
  const match = values.length === 1 && /^\s*\w+\s+([A-Za-z0-9]+);\s*$/.exec(values[0]);
  check(match, "missing or ambiguous clock statement");
  return match[1];
}

const digest = (text: string) => createHash("sha256").update(text).digest("hex");

// Decode before opening the serializable transaction. A stopped march can
// contain several angle logs and older failed coefficient generations.
export function readFieldClocks(input: FieldClockMembers) {
  check(input && Object.keys(input).sort().join(",") === "clock,control,force,log,manifest" &&
    Object.values(input).every(value => typeof value === "string" && value.length > 0 &&
      Buffer.byteLength(value) <= 8_388_608) && Buffer.byteLength(input.manifest) <= 1_048_576, "member inputs");
  parseReportJson(input.manifest); // rejects duplicate JSON keys
  const root = JSON.parse(input.manifest);
  const { bundled, excluded, memberSet } = parseEvidenceManifest(Buffer.from(input.manifest));
  check(root.schemaVersion === 2 && root.methodKey === "openfoam.rans" && root.unsteady === false &&
    root.windowStart == null && root.windowEnd == null && typeof root.engine?.build_id === "string" && root.engine.build_id.length > 0 &&
    memberSet.length <= 512 && excluded.every(entry => entry.path.startsWith("frames/")), "steady manifest");
  const entries = new Map(bundled.map(entry => [entry.path, entry]));
  const member = (path: string, role: string, text?: string) => {
    const entry = entries.get(path);
    check(entry && entry.role === role && entry.byteSize > 0 &&
      (text === undefined || entry.byteSize === Buffer.byteLength(text) && entry.sha256 === digest(text)),
    "member identity, bytes or role");
    return entry;
  };
  member("openfoam/system/controlDict", "dictionary", input.control);
  const family = statement(input.control, "application");
  check(["simpleFoam", "rhoSimpleFoam"].includes(family) && statement(input.control, "startFrom") === "latestTime" &&
    statement(input.control, "deltaT") === "1", "warm steady controls");
  const saved = statement(input.clock, "value");
  check(/^[1-9]\d{0,8}$/.test(saved) && statement(input.clock, "index") === saved, "saved field clock");
  const fields = `time_directories/${saved}/`;
  check(bundled.every(entry => !entry.path.startsWith("time_directories/") || entry.path.startsWith(fields)),
    "multiple saved times");
  member(fields + "uniform/time", "time_directory", input.clock);
  for (const name of family === "rhoSimpleFoam" ? ["U", "p", "T", "k", "omega"] : ["U", "p", "k", "omega"])
    member(fields + name, "time_directory");

  const forceRoot = "openfoam/postProcessing/forceCoeffs1/";
  const segments = bundled.filter(entry => entry.path.startsWith(forceRoot)).map(entry => {
    const match = /^(0|[1-9]\d{0,8})\/coefficient(?:_[0-9]+)?\.dat$/.exec(entry.path.slice(forceRoot.length));
    check(match && entry.role === "force_coefficients", "unrecognized force member");
    return Number(match[1]);
  });
  const start = Math.max(...segments);
  check(start > 0 && segments.filter(value => value === start).length === 1, "ambiguous final force generation");
  const force = member(`${forceRoot}${start}/coefficient.dat`, "force_coefficients", input.force);
  const logSha = digest(input.log);
  const logs = bundled.filter(entry => entry.role === "log" && entry.sha256 === logSha);
  check(logs.length === 1, "non-unique log");
  const log = member(logs[0].path, "log", input.log);
  const steps = input.log.split("\n").filter(line => /^\s*(?:Time\s*=|End\s*$)/.test(line));
  check(steps.pop()?.trim() === "End", "unfinished solver log");
  const rows = input.force.split("\n").filter(line => line.trim() && !line.trimStart().startsWith("#"));
  check(rows.length >= 200 && rows.length === steps.length, "unfinished solve");
  for (let i = 0; i < rows.length; i++) {
    const columns = rows[i].trim().split(/\s+/);
    const iteration = String(start + i + 1);
    check(steps[i].trimEnd() === `Time = ${iteration}` && columns[0] === iteration && columns.length === 13 &&
      columns.every(value => /^[+-]?(?:\d+\.?\d*|\.\d+)(?:[Ee][+-]?\d+)?$/.test(value) && Number.isFinite(Number(value))),
    "solver and force clocks disagree");
  }
  const end = start + rows.length;
  check(statement(input.control, "endTime") === String(end) && start < Number(saved) && Number(saved) < end,
    "no proven in-segment field lag");
  return { root, family, memberSet, manifestSha256: digest(input.manifest), log, force,
    saved: Number(saved), end, start };
}

export async function inspectArchivedFieldLag(
  db: DB, entry: ReviewedMomentumAttempt, raw: Attempt, request: PolarRequest,
  witness: ReturnType<typeof readFieldClocks>, lock: boolean,
) {
  const proof = await readReviewedSteadyArchive(db, entry, lock, "matched");
  const { root, family, memberSet, manifestSha256, log, force, saved, end, start } = witness;
  const index = request.aoa?.angles?.indexOf(raw.aoa_deg) ?? -1;
  const slug = raw.engine_case_slug;
  const hold = raw.evidence_payload?.rans_hold_certificate;
  check(proof && proof.declared === false && proof.family === family && proof.manifest_sha256 === manifestSha256 &&
    proof.build_id === root.engine.build_id && (proof.source_revision ?? null) === (root.engine.source_revision ?? null) &&
    (proof.application_source_sha256 ?? null) === (root.engine.application_source_sha256 ?? null) &&
    raw.method_key === root.methodKey && raw.status === "done" && raw.source === "solved" &&
    raw.converged === true && raw.stalled === false && raw.valid_for_polar === true &&
    request.solver?.warm_start === true && request.solver.force_transient !== true && index >= 0 &&
    root.aoaDeg === raw.aoa_deg && root.speedMps === request.speeds?.[0] && root.chordM === request.chord_lengths?.[0] &&
    typeof slug === "string" && /^[A-Za-z0-9_-]+$/.test(slug) &&
    root.casePath === `/data/airfoilfoam/jobs/${entry.simJobId}/cases/${slug}` && root.postPath === root.casePath &&
    log.path === `openfoam/logs/${slug}/log.a${index}` &&
    (hold == null || hold.end_iteration === end), "execution owner, request or endpoint");
  // No member gap, extra alias, borrowed role or cross-attempt clock. The
  // manifest and every physical member must still be bound on apply/replay.
  const actual = await db.execute(sql`SELECT link.member_path, item.sha256, item.byte_size, item.role, item.kind,
      item.id, item.result_attempt_id, item.result_id, item.sim_job_id, item.engine_job_id, item.engine_case_slug,
      item.airfoil_id, item.aoa_deg, item.method_key, item.solver_implementation_id, item.solver_runtime_build_id
    FROM solver_evidence_artifact_members link JOIN solver_evidence_artifacts item ON item.id=link.artifact_id
    WHERE link.archive_id=${entry.archiveId}::uuid ORDER BY link.member_path LIMIT 513
    ${lock ? sql`FOR SHARE OF link,item` : sql``}`);
  const expected = new Map(memberSet.map(member => [member.path, member]));
  const clockRoles = new Set(["time_directory", "dictionary", "log", "force_coefficients"]);
  check(actual.length === expected.size && actual.every(item => {
    const member = expected.get(String(item.member_path));
    return member && member.sha256 === item.sha256 && member.byteSize === Number(item.byte_size) &&
      (member.path === "evidence_manifest.json" ? item.kind === "manifest" :
        member.role === item.role && (!clockRoles.has(member.role ?? "") || item.kind === member.role)) &&
      item.result_attempt_id === raw.id && item.result_id === raw.result_id && item.sim_job_id === raw.sim_job_id &&
      item.engine_job_id === raw.engine_job_id && item.engine_case_slug === slug && item.airfoil_id === raw.airfoil_id &&
      item.aoa_deg === raw.aoa_deg && item.method_key === raw.method_key &&
      item.solver_implementation_id === raw.solver_implementation_id && item.solver_runtime_build_id === raw.solver_runtime_build_id;
  }), "current physical inventory");
  return { reason: STALE_RANS_FIELDS, savedIteration: saved, finalIteration: end, lag: end - saved,
    forceStart: start, family, buildId: String(proof.build_id), generation: String(proof.generation),
    archiveSha256: String(proof.archive_sha256), manifestSha256, log, force,
    inventorySha256: digest(JSON.stringify(actual.map(row => [row.member_path, row.id, row.kind, row.role]))) };
}
