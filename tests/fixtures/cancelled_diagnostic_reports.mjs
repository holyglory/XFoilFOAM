// Executed only by the governed retention check. These are isolated contract
// fixtures; the cloud verifier receives genuine gzip/JSONL bytes, without GCS.
import { randomUUID, createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { Readable } from "node:stream";
import { gzipSync } from "node:zlib";
import { sealProgressiveRemoteExecution } from "@aerodb/db/progressive-remote-execution";
import { OPENCFD_2606_ENGINE } from "../../packages/engine-client/src/engine-identity.ts";

const input = JSON.parse(readFileSync(0, "utf8"));
const hash = (bytes) => createHash("sha256").update(bytes).digest("hex");
const copy = (value) => structuredClone(value);
function crc32c(bytes) {
  let crc = 0xffffffff;
  for (const byte of bytes) {
    crc ^= byte;
    for (let bit = 0; bit < 8; ++bit) crc = (crc >>> 1) ^ (crc & 1 ? 0x82f63b78 : 0);
  }
  const result = Buffer.alloc(4);
  result.writeUInt32BE((crc ^ 0xffffffff) >>> 0);
  return result.toString("base64");
}
if (input.op === "fixture") {
  const job = randomUUID(), promise = randomUUID();
  const count = input.count ?? 8, version = input.version ?? 1;
  const versions = input.versions ?? Array(count).fill(version);
  const units = Array.from({ length: count }, (_, i) => ({
    unitId: randomUUID(), token: randomUUID(), alpha: i - 2, activeBudgetSeconds: 900,
  }));
  const envelope = sealProgressiveRemoteExecution({
    solverId: input.solver, promiseId: promise,
    scope: { executionContract: "progressive-cfd-v1", executionId: job, epochId: input.epoch,
      generationId: input.generation, targetId: "a".repeat(64), recipeId: "b".repeat(64),
      stage: 2, tokens: units.map(u => u.token), units },
    request: { execution_id: job, expected_engine: OPENCFD_2606_ENGINE,
      expected_execution_pool: "retirement-fixture", expected_solver_budget_version: 2,
      expected_mesh_recovery_version: 1, airfoil: { name: "diagnostic-contract-fixture" },
      chord_lengths: [1], speeds: [30], aoa: { angles: units.map(u => u.alpha) },
      solver: { flow_solver_family: "simpleFoam", force_transient: false, warm_start: true },
      resources: { case_concurrency: 1, case_solver_budget_seconds: 900 } },
  });
  const engine = { ...input.engineDefaults, ...OPENCFD_2606_ENGINE, build_id: "isolated-retirement-fixture",
    application_source_sha256: "c".repeat(64) };
  const failures = units.map((u, index) => ({ ...input.pointDefaults, case_slug: "condition", aoa_deg: u.alpha,
    cl: null, cd: null, cm: null, converged: false, unsteady: false,
    first_order_fallback: false, method_key: "openfoam.rans", images: {},
    solver_active_seconds: index / 10, engine,
    failure_disposition: versions[index] === 1 ? "material_domain" : (input.failureKind ?? "hard_solver"),
    error: "isolated material-domain rejection", evidence_artifacts: [] }));
  for (const [index, fields] of (input.pointOverrides ?? []).entries()) Object.assign(failures[index], fields);
  // The first sequence owns two points. Later reports repeat every earlier
  // source, as real cumulative worker reports do.
  const reportPoints = input.reportPointCounts ? input.reportPointCounts.map(n=>n===null ? null : failures.slice(0,n)) :
    input.fullInitialReport ? [failures] : input.singleSource ? failures.map(p=>[p]) :
    Array.from({length:count-1},(_,i)=>failures.slice(0,i+2));
  let completed=0;
  const reports = reportPoints.map((points, index) => {
    completed=input.singleSource ? index+1 : Math.max(completed,points?.length??0);
    const state = index === reportPoints.length - 1 ? (input.terminalState ?? "failed") : "running";
    return { version: 1, solverId: envelope.solverId, promiseId: promise, executionId: job,
      assignmentSignature: envelope.contentSignature,
      sequence: input.reportSequences?.[index] ?? index + (input.firstSequence ?? 1),
      status: { job_id: job, state, total_cases: count, completed_cases: completed, engine },
      result: points===null ? null : { job_id: job, state, engine, execution_pool: "retirement-fixture",
        mesh_recovery_version: 1, polars: [{ chord: 1, speed: 30, reynolds: 2000000,
          points: [], attempts: points }] }, stopProof: index !== reportPoints.length - 1 ? null : {
        version: 1, job_id: job, execution_stopped: true, producer_stopped: true,
        namespace_verified: true, remaining: [], observed_at: "2026-12-18T00:00:00Z",
        error: null, fence: "terminal_result", ownership_basis: "recorded_execution_namespace" } };
  });
  const finalStop=reports.at(-1).stopProof;
  if(input.repeatCount) {
    reports.at(-1).status.state=reports.at(-1).result.state="running";
    reports.at(-1).stopProof=null;
  }
  for(let i=0;i<(input.repeatCount??0);i++) {
    const report={...copy(reports.at(-1)),sequence:input.reportSequences?.[reports.length] ?? reports.at(-1).sequence+1};
    if(i===input.repeatCount-1) {
      report.status.state=report.result.state=input.terminalState ?? "failed";
      report.stopProof=copy(finalStop);
    }
    if(input.repeatFault==="mesh") report.result.mesh_recovery_version++;
    if(input.repeatFault==="point") report.result.polars[0].attempts.at(-1).error="changed repeated failure";
    reports.push(report);
  }
  const lines = reports.map(report => {
    const member = reportTextIdentity(JSON.stringify(report));
    return JSON.stringify({ sourceKind: "remote", kind: "report", executionId: job,
      sequence: report.sequence, contentSignature: analysisContentHash(report),
      reportSha256: member.sha256, reportByteSize: member.byteSize, report });
  });
  const bytes = gzipSync(lines.join("\n") + "\n");
  const workerBytes = gzipSync(lines.map(line => JSON.stringify({ ...JSON.parse(line), sourceKind: "worker" })).join("\n") + "\n");
  const archiveIdentity = { bucket: "isolated-report-fixture", objectKey: "fixture/reports.jsonl.gz",
    generation: "1797638400000001", mimeType: "application/gzip", compression: "gzip", archiveFormat: "jsonl",
    storedSha256: hash(bytes), storedByteSize: bytes.length, crc32c: crc32c(bytes),
    memberCount: reports.length, firstSequence: reports[0].sequence, lastSequence: reports.at(-1).sequence };
  const workerArchiveIdentity = { ...archiveIdentity, objectKey: "fixture/worker-reports.jsonl.gz",
    storedSha256: hash(workerBytes), storedByteSize: workerBytes.length, crc32c: crc32c(workerBytes) };
  const bundleSizes=input.bundleSizes ?? (input.bundleCount ? Array.from({length:input.bundleCount},(_,index)=>
    Math.floor((index+1)*reports.length/input.bundleCount)-Math.floor(index*reports.length/input.bundleCount)) : null);
  if(bundleSizes && bundleSizes.reduce((n,size)=>n+size,0)!==reports.length) throw Error("invalid fixture inventory");
  let offset=0;
  const catalogs = bundleSizes?.map((size,index)=>{
    const first=offset, last=offset+size;
    offset=last;
    const members=lines.slice(first,last), selected=reports.slice(first,last);
    if(!members.length) throw Error("empty fixture catalog");
    const packed=gzipSync(members.join("\n")+"\n");
    const workerPacked=gzipSync(members.map(line=>JSON.stringify({...JSON.parse(line),sourceKind:"worker"})).join("\n")+"\n");
    const remote={...archiveIdentity,objectKey:`fixture/reports-${index}.jsonl.gz`,storedSha256:hash(packed),
      storedByteSize:packed.length,crc32c:crc32c(packed),memberCount:members.length,
      firstSequence:selected[0].sequence,lastSequence:selected.at(-1).sequence};
    return {archiveIdentity:remote,workerArchiveIdentity:{...remote,objectKey:`fixture/worker-reports-${index}.jsonl.gz`,
      storedSha256:hash(workerPacked),storedByteSize:workerPacked.length,crc32c:crc32c(workerPacked)},
      bundle:packed.toString("base64"),workerBundle:workerPacked.toString("base64"),sequences:selected.map(r=>r.sequence)};
  });
  const points = failures.map((point, index) => {
    const report = input.receiptSequences ? reports.find(report=>report.sequence===input.receiptSequences[index]) :
      input.reportPointCounts ? reports.find(report=>report.result?.polars[0].attempts.some(
      source=>source.aoa_deg===point.aoa_deg)) :
      reports[input.fullInitialReport ? 0 : input.singleSource ? index : Math.max(0, index - 1)];
    const source = progressiveReportedPointSources(report.result).find(s => s.point.aoa_deg === point.aoa_deg);
    const projection = progressiveRemotePointProjection({ ...source, envelope, report });
    const member = reportTextIdentity(JSON.stringify(report));
    return { point, projection, payload: projection.evidencePayload, signature: source.contentSignature,
      sequence: report.sequence, reportSignature: analysisContentHash(report),
      member: member.sha256, memberSize: member.byteSize,
      receipt: { kind: "retained-progressive-diagnostic", version:versions[index], sequence: report.sequence,
        ...(versions[index] === 2 ? { failureKind: point.failure_disposition } : {}),
        receivedAt: "2026-12-18T00:00:00.000Z", executionId: job,
        pointContentSignature: source.contentSignature, reportContentSignature: analysisContentHash(report) } };
  });
  const diagnosticProofs = points.map(p => ({
    diagnostic: p.receipt, point: p.signature, seq: p.sequence, report: p.reportSignature,
    bucket: archiveIdentity.bucket, key: archiveIdentity.objectKey, generation: archiveIdentity.generation,
    crc: archiveIdentity.crc32c, size: archiveIdentity.storedByteSize, sha: archiveIdentity.storedSha256,
    member: p.member, memberSize: p.memberSize, history: null, sourceCase: p.point.case_slug,
    sourceAlpha: p.point.aoa_deg, method: p.point.method_key, envelope,
    archiveIdentity: { ...archiveIdentity, sourceKind: "remote", memberKind: "report", executionId: job,
      sequence: p.sequence, signature: p.reportSignature, reportSha256: p.member, reportByteSize: p.memberSize },
    ...(input.noHubAttempts ? {diagnosticOnly:true} : {}),
    attempt: p.receipt.version === 1 && !input.noHubAttempts ? { id: randomUUID(), projection: p.projection } : null,
  }));
  const reportMembers=reports.map(report=>({sequence:report.sequence,reportSignature:analysisContentHash(report),
    member:reportTextIdentity(JSON.stringify(report)).sha256,memberSize:reportTextIdentity(JSON.stringify(report)).byteSize}));
  console.log(JSON.stringify({ job, envelope, reports, points, archiveIdentity, workerArchiveIdentity,catalogs,
    diagnosticProofs,reportMembers,
    bundle: bytes.toString("base64"), workerBundle: workerBytes.toString("base64"),
    localResult: { ...reports.at(-1).result, state: input.terminalState ?? "failed",
      polars:[{...reports.at(-1).result.polars[0],attempts:failures}] } }));
} else {
  const points = input.points;
  const bytes = Buffer.from(input.bundle, "base64");
  const expected = points.map(p => p.point);
  const verified = {};
  for (const point of points)
    verified[point.point] = await verifyV1Diagnostic(input.job, point, Readable.from(bytes), expected);
  const rejected = [];
  for (const change of ["member", "payload", "method", "point", "scope", "receipt", "truncated", "foreign"]) {
    const point = copy(points[0]);
    let source = bytes, allowed = expected;
    if (change === "member") point.member = "d".repeat(64);
    if (change === "payload") point.attempt.projection.evidencePayload.error = "different payload";
    if (change === "method") point.attempt.projection.methodKey = "another.solver";
    if (change === "point") point.point = point.diagnostic.pointContentSignature = points[2].point;
    if (change === "scope") point.envelope = { ...point.envelope, promiseId: randomUUID() };
    if (change === "receipt") point.diagnostic.failureKind = "material_domain";
    if (change === "truncated") source = bytes.subarray(0, bytes.length - 4);
    if (change === "foreign") allowed = expected.slice(0, -1);
    try { await verifyV1Diagnostic(input.job, point, Readable.from(source), allowed); }
    catch { rejected.push(change); }
  }
  if (rejected.length !== 8) throw Error("A diagnostic proof accepted mismatched source data");
  console.log(JSON.stringify({ verified, rejected }));
}
