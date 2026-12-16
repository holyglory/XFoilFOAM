import { createHash, timingSafeEqual } from "node:crypto";
import { addAbortSignal, Readable } from "node:stream";
import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { sql } from "drizzle-orm";
import { z } from "zod";
import {
  analysisContentHash,
  registeredWorkerArchiveOwner,
  validateProgressiveExecutionStopProof,
  verifyProgressiveEvidenceCustodyReceipt,
  verifyProgressiveRemoteExecution,
  type DB,
  type ProgressiveEvidenceCustodyReceipt,
} from "@aerodb/db";
import type { EngineExecutionStopProof } from "@aerodb/engine-client";
import { progressiveCheckpointRetentionHoldSql } from "@aerodb/db/progressive-checkpoint-authority";
import {
  readRegisteredProcessorWorkingFiles, recheckRegisteredProcessorWorkingFiles,
} from "@aerodb/db/processor-working-file-registration";
import type { HistoricalRawOwner } from "./historical-raw-source";
import { syncRequestSignal } from "./sync-admission";
import { env } from "./env";

// Native custody v1 bounds from processor_file_restore.py. The payload is never
// parsed as JSON here: manifest mtimeNs and object generations must stay exact.
const MAX_SCOPE_BYTES = 64 * 1024;
const MAX_RECEIPT_BYTES = 128 * 1024;
const MAX_MANIFEST_BYTES = 64 * 1024 ** 2;
const MAX_TAR_BYTES = 12 * 1024 ** 3 + MAX_MANIFEST_BYTES + 50_000 * 16_384 + 1024 ** 2;
const MAX_STORED_BYTES = MAX_TAR_BYTES + Math.floor(MAX_TAR_BYTES / 128) + 1024 ** 2;
const PREFIX_BYTES = 24;
const MAX_FRAME_BYTES = PREFIX_BYTES + MAX_SCOPE_BYTES + MAX_RECEIPT_BYTES + MAX_MANIFEST_BYTES + MAX_STORED_BYTES;
export const PROCESSOR_SOURCE_DEADLINE_MS = 20 * 60_000;

const uuid = z.string().regex(/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/);
const sha = z.string().regex(/^[0-9a-f]{64}$/);
const generation = z.string().regex(/^[1-9][0-9]{0,19}$/)
  .refine(g => /^[1-9][0-9]{0,19}$/.test(g) && BigInt(g) <= 18_446_744_073_709_551_615n);
const requestSchema = z.object({
  source: z.object({
    instanceId: uuid, solverId: uuid, engineJobId: uuid,
    planSha256: sha, readbackSha256: sha, scientificSha256: sha,
    casePath: z.string().regex(/^cases\/[A-Za-z0-9._-]{1,255}\/transient_a(?:0|[1-9][0-9]*)$/)
      .refine(p => ![".", ".."].includes(p.split("/")[1]!)),
  }).strict(),
  scopeSha256: sha, receiptSha256: sha, generation, proofGeneration: generation,
}).strict();
type SourceRequest = z.infer<typeof requestSchema>;
const registeredRequestSchema = z.object({
  engineJobId: uuid, casePath: requestSchema.shape.source.shape.casePath.refine(p => p.length <= 512),
}).strict();
const ordinarySourceSchema = z.object({
  upload: uuid, manifest: sha, generation,
  directory: z.string().regex(/^cases\/[A-Za-z0-9][A-Za-z0-9_.-]*(?:\/[A-Za-z0-9][A-Za-z0-9_.-]*)*\/evidence$/),
}).strict();
const readbackSchema = z.object({
  version: z.literal(1), plan: sha, filesSha256: sha, files: z.number().int().positive().safe(),
  bytes: z.number().int().positive().safe(), workerInstance: uuid, assignment: sha,
  sources: z.array(ordinarySourceSchema).nonempty().max(256),
}).strict();
const pinsSchema = z.object({ assignment: sha, promise: uuid, upload: uuid, generation, manifest: sha });
type Pins = z.infer<typeof pinsSchema>;
const PIN_ASSIGNMENT = "x-xfoilfoam-processor-assignment-sha256";
const PIN_PROMISE = "x-xfoilfoam-processor-promise-id";
const PIN_UPLOAD = "x-xfoilfoam-processor-ordinary-upload-id";
const PIN_GENERATION = "x-xfoilfoam-processor-ordinary-generation";
const PIN_MANIFEST = "x-xfoilfoam-processor-ordinary-manifest-sha256";
const digest = (s: string) => createHash("sha256").update(s).digest();
const caseName = (request: SourceRequest) => request.source.casePath.split("/")[1]!;
const refused = () => { throw Error("Processor source ownership changed"); };

async function workerSource(db: DB, request: SourceRequest) {
  const s = request.source;
  const owner = await registeredWorkerArchiveOwner(db, s.engineJobId);
  if (owner.workerInstance !== s.instanceId || owner.envelope.solverId !== s.solverId) refused();
  const [row] = await db.execute(sql`SELECT j.strip_report->'closedWorkingFileRead' AS witness,
      j.strip_report->'closedProgressiveFiles' AS prior, last.sequence, last.content_signature, last.report->'stopProof' AS proof
    FROM sim_jobs j JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
      AND p.id=${owner.envelope.promiseId}::uuid AND p.registered_solver_id=${s.solverId}::uuid
      AND p.status IN ('cancelled','expired','fulfilled')
    JOIN LATERAL (SELECT * FROM progressive_worker_reports WHERE sim_job_id=j.id ORDER BY sequence DESC LIMIT 1) last
      ON last.acknowledged_at IS NOT NULL AND last.stopped_engine_job_id=j.id::text
      AND last.assignment_signature=${owner.envelope.contentSignature}
    WHERE j.id=${s.engineJobId}::uuid AND j.engine_job_id=j.id::text AND j.stripped_at IS NULL
      AND j.status IN ('done','failed','cancelled')
      AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
      AND j.strip_report#>>'{closedProgressiveFiles,complete}'='true'
      AND j.strip_report#>>'{closedProgressiveFiles,outcome}'='duplicate-files'
      AND j.strip_report#>>'{closedProgressiveFiles,planSha256}'=${s.planSha256}
      AND j.strip_report#>>'{closedProgressiveFiles,scientificSha256}'=${s.scientificSha256}
      AND encode(sha256(convert_to((j.strip_report->'closedWorkingFileRead')::text,'UTF8')),'hex')=${s.readbackSha256}
      AND NOT ${progressiveCheckpointRetentionHoldSql(sql`j.id`, sql`j.engine_job_id`)}
      AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM progressive_worker_report_conflicts c WHERE c.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM progressive_worker_reports r WHERE r.sim_job_id=j.id AND r.acknowledged_at IS NULL)
      AND NOT EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=j.id AND a.outcome='running')
      AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c WHERE c.sim_job_id=j.id AND c.claim_expires_at>clock_timestamp())
      AND NOT EXISTS(SELECT FROM progressive_worker_archive_deliveries c WHERE c.sim_job_id=j.id AND c.claim_expires_at>clock_timestamp())
      AND NOT EXISTS(SELECT FROM progressive_worker_archive_reclaims c WHERE c.sim_job_id=j.id AND c.claim_expires_at>clock_timestamp())
      AND NOT EXISTS(SELECT FROM progressive_worker_delivery_failures c WHERE c.sim_job_id=j.id AND c.state='conflict')
      AND NOT EXISTS(SELECT FROM sim_jobs child WHERE child.id<>j.id AND child.status IN ('pending','submitted','running','ingesting')
        AND (child.parent_job_id=j.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=j.id::text
          OR child.request_payload#>>'{remoteProgressiveExecution,request,continue_from,engine_job_id}'=j.id::text))`);
  if (!row) return refused();
  const proof = row.proof as EngineExecutionStopProof;
  validateProgressiveExecutionStopProof(proof);
  if (proof.job_id !== s.engineJobId) refused();
  const witness = readbackSchema.parse(row.witness);
  const prior = row.prior as { files: number; bytes: number; verifiedArchives: number };
  if (witness.plan !== s.planSha256 || witness.workerInstance !== s.instanceId ||
      witness.assignment !== owner.envelope.contentSignature || prior.files !== witness.files ||
      prior.bytes !== witness.bytes || prior.verifiedArchives !== witness.sources.length ||
      new Set(witness.sources.map(a => a.upload)).size !== witness.sources.length ||
      new Set(witness.sources.map(a => a.directory)).size !== witness.sources.length) refused();
  // Ordinary aN/evidence and processor transient_aN are distinct namespaces.
  // Only the owning case name is inferred here; the native scope authenticates
  // the exact transient suffix before returning a single byte.
  const held = witness.sources.filter(a => a.directory.split("/")[1] === caseName(request))
    .sort((a, b) => a.upload.localeCompare(b.upload))[0];
  if (!held) return refused();
  const rows = await db.execute(sql`SELECT ar.receipt,ar.point_content_signature,h.receipt AS hub,
      a.id,a.result_id,a.aoa_deg,r.content_signature AS report_signature
    FROM progressive_worker_archive_receipts ar
    JOIN progressive_worker_hub_receipts h USING(sim_job_id,point_content_signature)
    JOIN progressive_worker_archive_reclaims reclaimed USING(sim_job_id,point_content_signature)
    JOIN result_attempts a ON a.id=h.result_attempt_id AND a.sim_job_id=ar.sim_job_id
      AND a.engine_job_id=${s.engineJobId} AND a.engine_case_slug=${caseName(request)}
    JOIN progressive_worker_reports r ON r.sim_job_id=ar.sim_job_id
      AND r.sequence=(ar.receipt#>>'{receipt,source,progressiveEvidence,sequence}')::bigint
      AND r.assignment_signature=${witness.assignment} AND r.acknowledged_at IS NOT NULL
    JOIN solver_evidence_artifacts mf ON mf.result_attempt_id=a.id AND mf.result_id=a.result_id
      AND mf.engine_job_id=${s.engineJobId} AND mf.kind='manifest' AND mf.sha256=${held.manifest}
      AND mf.storage_key=${"jobs/" + s.engineJobId + "/" + held.directory + "/evidence_manifest.json"}
    WHERE ar.sim_job_id=${s.engineJobId}::uuid AND ar.brokered_upload_id=${held.upload}::uuid
      AND reclaimed.completed_at IS NOT NULL LIMIT 2`);
  if (rows.length !== 1) return refused();
  const r = rows[0]!;
  const signed = r.receipt as { receipt: ProgressiveEvidenceCustodyReceipt; receiptHmac: string };
  const bound = verifyProgressiveEvidenceCustodyReceipt(signed, owner.authToken, signed.receipt);
  const source = bound.source, hub = r.hub as { resultId: string; resultAttemptId: string };
  if (bound.brokeredUploadId !== held.upload || source.solverId !== s.solverId ||
      source.engineJobId !== s.engineJobId || source.promiseId !== owner.envelope.promiseId ||
      source.engineCaseSlug !== caseName(request) || source.remoteResultAttemptId !== r.id ||
      source.remoteResultId !== r.result_id || r.aoa_deg == null || source.aoaDeg !== Number(r.aoa_deg) ||
      source.progressiveEvidence.pointContentSignature !== r.point_content_signature ||
      source.progressiveEvidence.reportContentSignature !== r.report_signature ||
      bound.canonical.resultId !== hub.resultId || bound.canonical.resultAttemptId !== hub.resultAttemptId ||
      bound.remote.generation !== held.generation || bound.remote.manifestSha256 !== held.manifest) refused();
  return { owner, pins: { assignment: witness.assignment, promise: owner.envelope.promiseId, upload: held.upload, generation: held.generation, manifest: held.manifest },
    signature: analysisContentHash({ witness, stoppedSequence: row.sequence, stoppedSignature: row.content_signature, receipt: signed }) };
}

async function hubSource(db: DB, request: SourceRequest, solver: HistoricalRawOwner, pins: Pins) {
  const s = request.source;
  if (solver.id !== s.solverId || solver.instanceId !== s.instanceId) return refused();
  const rows = await db.execute(sql`SELECT d.envelope,st.proof,st.proof_signature,
      last.sequence,last.content_signature,last.report->'stopProof' AS report_proof,u.id,u.generation,u.manifest_sha256
    FROM progressive_remote_dispatches d
    JOIN registered_remote_solvers owner ON owner.id=d.solver_id AND owner.id=${s.solverId}::uuid
      AND owner.instance_id=${s.instanceId} AND owner.revoked_at IS NULL AND owner.auth_token_hash=${solver.authTokenHash}
    JOIN sync_sweep_promises p ON p.id=d.promise_id AND p.id=${pins.promise}::uuid
      AND p.registered_solver_id=owner.id AND p.source_instance_id=owner.instance_id
      AND p.request_payload->>'solverId'=owner.id::text AND p.status IN ('cancelled','expired','fulfilled')
    JOIN sim_jobs j ON j.id=d.sim_job_id AND j.engine_job_id=j.id::text
      AND j.status IN ('done','failed','cancelled') AND j.engine_state IN ('completed','failed','cancelled')
      AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
    JOIN progressive_cfd_execution_stops st ON st.sim_job_id=j.id AND st.engine_job_id=j.id::text
    JOIN LATERAL (SELECT * FROM progressive_remote_reports WHERE sim_job_id=j.id ORDER BY sequence DESC LIMIT 1) last
      ON last.report#>>'{stopProof,job_id}'=j.id::text AND last.report#>>'{stopProof,execution_stopped}'='true'
      AND last.report->>'assignmentSignature'=d.content_signature
    JOIN progressive_remote_progress_receipts ack ON ack.sim_job_id=last.sim_job_id
      AND ack.sequence=last.sequence AND ack.content_signature=last.content_signature
    JOIN sync_brokered_evidence_uploads u ON u.id=${pins.upload}::uuid AND u.solver_id=owner.id
      AND u.source_instance_id=owner.instance_id AND u.promise_id=p.id AND u.engine_job_id=j.id::text
      AND u.engine_case_slug=${caseName(request)} AND u.state='bound'
      AND u.bound_at IS NOT NULL AND u.verified_at IS NOT NULL
      AND u.generation=${pins.generation} AND u.manifest_sha256=${pins.manifest}
    JOIN result_attempts a ON a.id=u.canonical_result_attempt_id AND a.result_id=u.canonical_result_id
      AND a.sim_job_id=j.id AND a.engine_job_id=j.id::text AND a.engine_case_slug=u.engine_case_slug
    JOIN solver_evidence_artifacts artifact ON artifact.id=u.canonical_artifact_id
      AND artifact.result_attempt_id=a.id AND artifact.result_id=a.result_id
      AND artifact.kind='engine_bundle' AND artifact.sha256=u.stored_sha256 AND artifact.byte_size=u.stored_byte_size
    WHERE d.sim_job_id=${s.engineJobId}::uuid AND d.content_signature=${pins.assignment}
      AND NOT ${progressiveCheckpointRetentionHoldSql(sql`j.id`, sql`j.engine_job_id`)}
      AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=j.id AND a.outcome='running')
      AND NOT EXISTS(SELECT FROM sync_brokered_evidence_uploads live WHERE live.engine_job_id=j.id::text
        AND (live.claim_expires_at>clock_timestamp() OR live.state IN ('requested','issuing','issued','verifying','verified')))
      AND NOT EXISTS(SELECT FROM sync_import_conflicts c WHERE c.status='pending'
        AND (c.incoming_payload->>'engineJobId'=j.id::text OR c.incoming_payload->>'executionId'=j.id::text
          OR c.incoming_payload->>'promiseId'=p.id::text OR c.artifact_manifest->>'promiseId'=p.id::text))
      AND NOT EXISTS(SELECT FROM sim_jobs child WHERE child.id<>j.id AND child.status IN ('pending','submitted','running','ingesting')
        AND (child.parent_job_id=j.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=j.id::text
          OR child.request_payload#>>'{remoteProgressiveExecution,request,continue_from,engine_job_id}'=j.id::text)) LIMIT 2`);
  if (rows.length !== 1) return refused();
  const row = rows[0]!;
  verifyProgressiveRemoteExecution(row.envelope, { executionId: s.engineJobId, solverId: s.solverId,
    promiseId: pins.promise, contentSignature: pins.assignment });
  const proof = row.proof as EngineExecutionStopProof;
  validateProgressiveExecutionStopProof(proof);
  const reportedStop = row.report_proof as EngineExecutionStopProof;
  validateProgressiveExecutionStopProof(reportedStop);
  if (reportedStop.job_id !== s.engineJobId || proof.job_id !== s.engineJobId || analysisContentHash(proof) !== row.proof_signature) refused();
  return analysisContentHash(row);
}

/** Validate only the binary envelope. All four components remain unmodified. */
async function framedBody(response: Response, signal: AbortSignal, recheck: () => Promise<void>, finish: () => void) {
  const length = response.headers.get("content-length");
  if (response.status !== 200 || !response.body || response.headers.get("content-type") !== "application/octet-stream" ||
      response.headers.has("content-encoding") || response.headers.get("cache-control")?.replace(/\s/g, "") !== "private,no-store" ||
      !length || !/^[1-9][0-9]{0,10}$/.test(length) || BigInt(length) > BigInt(MAX_FRAME_BYTES)) {
    await response.body?.cancel();
    throw Error("Invalid processor source response");
  }
  const reader = response.body.getReader();
  try {
    const prefix = Buffer.alloc(PREFIX_BYTES);
    let copied = 0;
    let pending: Uint8Array = new Uint8Array(0);
    while (copied < prefix.length) {
      signal.throwIfAborted();
      const next = await reader.read();
      if (next.done) throw Error("Truncated processor source prefix");
      const count = Math.min(next.value.length, prefix.length - copied);
      prefix.set(next.value.subarray(0, count), copied);
      copied += count;
      pending = next.value.subarray(count);
    }
    const scope = prefix.readUInt32BE(4), receipt = prefix.readUInt32BE(8), manifest = prefix.readUInt32BE(12);
    const archive = prefix.readBigUInt64BE(16);
    if (!prefix.subarray(0, 4).equals(Buffer.from("XFP1")) || scope === 0 || scope > MAX_SCOPE_BYTES ||
        receipt === 0 || receipt > MAX_RECEIPT_BYTES || manifest === 0 || manifest > MAX_MANIFEST_BYTES ||
        archive === 0n || archive > BigInt(MAX_STORED_BYTES) ||
        BigInt(PREFIX_BYTES + scope + receipt + manifest) + archive !== BigInt(length))
      throw Error("Invalid processor source frame bounds");
    await recheck();
    signal.throwIfAborted();
    async function* bytes() {
      let seen = PREFIX_BYTES;
      let final: Uint8Array | undefined;
      try {
        signal.throwIfAborted();
        yield prefix;
        for (;;) {
          if (pending.length) {
            seen += pending.length;
            if (seen > Number(length)) throw Error("Extra processor source bytes");
            signal.throwIfAborted();
            // Hold the final chunk until EOF and the fresh ownership check.
            // A client must not see Content-Length bytes before those pass.
            if (seen === Number(length)) final = pending;
            else yield pending;
          }
          const next = await reader.read();
          if (next.done) break;
          pending = next.value;
        }
        if (seen !== Number(length)) throw Error("Truncated processor source body");
        signal.throwIfAborted();
        await recheck();
        signal.throwIfAborted();
        if (final) yield final;
      } finally {
        await reader.cancel().catch(() => {});
        reader.releaseLock();
        finish();
      }
    }
    return { length, stream: addAbortSignal(signal, Readable.from(bytes(), { objectMode: false, highWaterMark: 64 * 1024 })) };
  } catch (error) {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
    throw error;
  }
}

/** Read-only registration lookup and remote source; no registration or canonical writes. */
export function registerProcessorWorkingFileRoutes(app: FastifyInstance, access: {
  db: DB;
  authenticate: (req: FastifyRequest, reply: FastifyReply) => Promise<HistoricalRawOwner | null>;
}) {
  let busy = false;
  const run = async (req: FastifyRequest, reply: FastifyReply, hub: boolean) => {
    const role = hub ? "hub" : "remote-solver", token = env.engineControlPlaneToken;
    if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== role || !token)
      return reply.code(403).send({ error: "Processor source is unavailable" });
    const solver = hub ? await access.authenticate(req, reply) : null;
    if (hub && !solver) return;
    if (!hub && !timingSafeEqual(digest(req.headers.authorization ?? ""), digest("Bearer " + token)))
      return reply.code(401).send({ error: "Engine authorization required" });
    const parsed = requestSchema.safeParse(req.body);
    const path = hub ? z.object({ job: uuid }).strict().safeParse(req.params) : null;
    const pins = hub ? pinsSchema.safeParse({ assignment: req.headers[PIN_ASSIGNMENT],
      promise: req.headers[PIN_PROMISE], upload: req.headers[PIN_UPLOAD],
      generation: req.headers[PIN_GENERATION], manifest: req.headers[PIN_MANIFEST] }) : null;
    if (!parsed.success || Object.keys(req.query as object).length ||
        (hub && (!path?.success || path.data.job !== parsed.data.source.engineJobId || !pins?.success)))
      return reply.code(400).send({ error: "Invalid exact processor source" });
    if (busy) return reply.code(503).header("retry-after", "1")
      .send({ code: "sync_capacity_busy", retryAfterMs: 1000, error: "Processor source transfer is busy" });
    busy = true;
    const abort = new AbortController();
    const timer = setTimeout(() => abort.abort(), PROCESSOR_SOURCE_DEADLINE_MS);
    timer.unref();
    const close = () => { if (!reply.raw.writableEnded) abort.abort(); };
    const disconnected = () => abort.abort();
    req.raw.once("aborted", disconnected);
    reply.raw.once("close", close);
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      req.raw.removeListener("aborted", disconnected);
      reply.raw.removeListener("close", close);
      busy = false;
    };
    reply.raw.once("finish", finish);
    reply.raw.once("close", finish);
    const admission = syncRequestSignal();
    const signal = admission ? AbortSignal.any([abort.signal, admission]) : abort.signal;
    if (req.raw.aborted || reply.raw.destroyed) abort.abort();
    let response: Response | undefined;
    try {
      const request = parsed.data;
      let url: string, headers: Record<string, string>, recheck: () => Promise<void>;
      if (hub) {
        if (!pins?.success) return refused();
        const binding = pins.data;
        const signature = await hubSource(access.db, request, solver!, binding);
        const engine = env.engineUrl;
        url = engine.replace(/\/$/, "") + "/internal/processor-working-files/source";
        headers = { authorization: "Bearer " + token };
        recheck = async () => {
          if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== role || env.engineUrl !== engine ||
              env.engineControlPlaneToken !== token || await hubSource(access.db, request, solver!, binding) !== signature) refused();
        };
      } else {
        const before = await workerSource(access.db, request);
        url = before.owner.baseUrl + "/progressive-executions/" + request.source.engineJobId + "/processor-working-files/read";
        headers = { "x-xfoilfoam-solver-token": before.owner.authToken,
          [PIN_ASSIGNMENT]: before.pins.assignment, [PIN_PROMISE]: before.pins.promise, [PIN_UPLOAD]: before.pins.upload,
          [PIN_GENERATION]: before.pins.generation, [PIN_MANIFEST]: before.pins.manifest };
        recheck = async () => {
          const after = await workerSource(access.db, request);
          if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== role || env.engineControlPlaneToken !== token ||
              after.signature !== before.signature || after.owner.authToken !== before.owner.authToken ||
              after.owner.baseUrl !== before.owner.baseUrl) refused();
        };
      }
      signal.throwIfAborted();
      response = await fetch(url, { method: "POST", redirect: "error", signal,
        headers: { ...headers, accept: "application/octet-stream", "accept-encoding": "identity", "content-type": "application/json" },
        body: JSON.stringify(request) });
      if (response.status === 503) {
        await response.body?.cancel();
        finish();
        return reply.code(503).header("retry-after", "1").send({ error: "Processor source temporarily unavailable" });
      }
      const body = await framedBody(response, signal, recheck, finish);
      // Destroying the output must also release a generator which has not begun.
      body.stream.once("close", () => {
        if (!body.stream.readableEnded) abort.abort();
        finish();
      });
      return reply.type("application/octet-stream").header("content-length", body.length)
        .header("cache-control", "private, no-store").send(body.stream);
    } catch {
      abort.abort();
      await response?.body?.cancel().catch(() => {});
      finish();
      return reply.code(409).send({ error: "Pinned processor source is unavailable or changed" });
    }
  };
  const registered = async (req: FastifyRequest, reply: FastifyReply) => {
    reply.header("cache-control", "private, no-store");
    const token = env.engineControlPlaneToken;
    if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver" || !token)
      return reply.code(403).send({ error: "Processor registration is unavailable" });
    if (!timingSafeEqual(digest(req.headers.authorization ?? ""), digest("Bearer " + token)))
      return reply.code(401).send({ error: "Engine authorization required" });
    let body: unknown;
    try {
      // The scoped parser retains the original JSON, so duplicate keys,
      // whitespace variants and alternate encodings cannot disappear in parsing.
      if (req.headers["content-type"] !== "application/json" || typeof req.body !== "string") throw Error();
      body = JSON.parse(req.body);
      if (JSON.stringify(body) !== req.body) throw Error();
    } catch { return reply.code(400).send({ error: "Invalid exact processor registration" }); }
    const parsed = registeredRequestSchema.safeParse(body);
    if (!parsed.success || Object.keys(req.query as object).length)
      return reply.code(400).send({ error: "Invalid exact processor registration" });
    if (busy) return reply.code(503).header("retry-after", "1")
      .send({ code: "sync_capacity_busy", retryAfterMs: 1000, error: "Processor source transfer is busy" });
    busy = true;
    const abort = new AbortController();
    const disconnected = () => abort.abort();
    req.raw.once("aborted", disconnected);
    reply.raw.once("close", disconnected);
    const admission = syncRequestSignal();
    const signal = AbortSignal.any([abort.signal, AbortSignal.timeout(PROCESSOR_SOURCE_DEADLINE_MS),
      ...(admission ? [admission] : [])]);
    if (req.raw.aborted || reply.raw.destroyed) abort.abort();
    try {
      const entry = await readRegisteredProcessorWorkingFiles(access.db,
        parsed.data.engineJobId, parsed.data.casePath, signal);
      if (entry) {
        // Reuse the live HZ owner, acknowledged stop and signed ordinary custody
        // checks from the existing transfer. This does not fetch remote bytes.
        await workerSource(access.db, entry.pins);
        await recheckRegisteredProcessorWorkingFiles(access.db, entry, signal);
      }
      signal.throwIfAborted();
      if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver" || env.engineControlPlaneToken !== token) refused();
      if (!entry) return reply.code(404).send({ error: "Processor registration not found" });
      return reply.type("application/json").send(Buffer.from(JSON.stringify(entry)));
    } catch {
      return reply.code(409).send({ error: "Pinned processor registration is unavailable or changed" });
    } finally {
      req.raw.removeListener("aborted", disconnected);
      reply.raw.removeListener("close", disconnected);
      busy = false;
    }
  };
  // Encapsulation keeps raw compact-JSON parsing exclusive to this internal
  // lookup; the existing signed binary source routes retain their parsers.
  app.register(async scope => {
    scope.removeContentTypeParser("application/json");
    scope.addContentTypeParser("application/json", { parseAs: "string", bodyLimit: 4096 },
      (_req, body, done) => done(null, body));
    scope.post("/internal/processor-working-files/registered", { bodyLimit: 4096 }, registered);
  });
  app.post("/internal/processor-working-files/source", { bodyLimit: 4096 }, (req, reply) => run(req, reply, false));
  app.post("/api/sync/v1/progressive-executions/:job/processor-working-files/read", { bodyLimit: 4096 }, (req, reply) => run(req, reply, true));
}
