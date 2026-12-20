import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { sql, type SQL } from "drizzle-orm";
import { type DB, assertProgressiveExecutionIdentity, validateProgressiveExecutionStopProof } from "@aerodb/db";
import { canonicalAnalysisJson } from "@aerodb/db/analysis-target";
import {
  progressiveCfdNoAcceptedHistoryAndSettledSql,
  progressiveCfdOrdinaryAttemptCountSql,
  progressiveCfdOrdinaryRetryHistoryAvailableSql,
  progressiveCfdBoundedNoEvidenceRecoveryAvailableSql,
  progressiveCfdCompletionRetryAvailableSql,
  recoveryClaimConsumedSql,
} from "@aerodb/db/progressive-attempt-budget";

/** Deliberately one reviewed local pilot. This module has no apply operation. */
export const HUB_TIME_PREVIEW_JOB = "5754e2ff-fcfd-4e93-95df-f3346d90ddcb";
export const HUB_TIME_PREVIEW_TIMEOUT_MS = 15 * 60_000;
const MAX_MEMBERS = 20_000;
const SHA = /^[a-f0-9]{64}$/;
const digest = (value: unknown) => createHash("sha256").update(canonicalAnalysisJson(value)).digest("hex");

export class HubTimePreviewRefused extends Error {
  constructor(readonly operation: string, readonly reason: string,
    readonly diagnostic?: {errorClass?:string;exitCode?:number|null;stderrBytes?:number}) {
    super(`HUB time preview refused: ${operation}/${reason}`);
  }
}

/** Ship only the one read-only mapping function absent from the older worker.
 * The SHA binds both exact Python arguments before Docker sees either one. */
export function hubTimePreviewCommand(worker: string, program: string, retention: string) {
  const start = retention.indexOf("def _full_strip_manifest_members(");
  const end = retention.indexOf("\n\ndef _relative_retention_path(", start);
  const mapper = retention.slice(start, end);
  const signature = createHash("sha256").update(program).update("\0").update(mapper).digest("hex");
  if (start < 0 || end <= start || signature !== "849945379dea8f9379cd6e9b8eb9f0b7d56758fee89a606fed1da9f79e0541d2")
    throw new HubTimePreviewRefused("native", "preview-bundle-drift");
  return ["docker", "exec", "-i", worker, "python3", "-B", "-c", program, mapper];
}

function requireProof(value: unknown, reason: string): asserts value {
  if (!value) throw new HubTimePreviewRefused("database-preflight", reason);
}
function uint(value: unknown): string {
  const text = String(value);
  requireProof(/^(0|[1-9][0-9]*)$/.test(text) && Number.isSafeInteger(Number(text)), "invalid-byte-size");
  return text;
}
export type HubTimePreviewScope = Awaited<ReturnType<typeof readHubTimePreviewScope>>;

/** Short read-only snapshots, with PK/job/unit lookups before archive members.
 * No database transaction or lock survives into native/cloud verification. */
export async function readHubTimePreviewScope(db: DB, jobId = HUB_TIME_PREVIEW_JOB, signal?: AbortSignal) {
  signal?.throwIfAborted();
  requireProof(jobId === HUB_TIME_PREVIEW_JOB, "outside-reviewed-pilot");
  return db.transaction(async raw => {
    const tx = raw as unknown as DB;
    const execute = async (query: SQL) => {
      signal?.throwIfAborted();
      const rows = await tx.execute(query);
      signal?.throwIfAborted();
      return rows;
    };
    await execute(sql`SET LOCAL statement_timeout = '5s'`);
    await execute(sql`SET LOCAL lock_timeout = '500ms'`);
    await execute(sql`SET LOCAL jit = off`);
    const [role] = await execute(sql`SELECT remote_solver_enabled FROM sync_api_settings WHERE id=1`);
    requireProof(role?.remote_solver_enabled === false, "hub-role-unproved");
    const [job] = await execute(sql`
      SELECT id,engine_job_id,campaign_id,status,engine_state,request_payload,
        "ingestedAt",stripped_at,ingest_lease_token,strip_report
      FROM sim_jobs WHERE id=${jobId}::uuid`);
    requireProof(job && ["failed","cancelled"].includes(String(job.status))
      && job.ingestedAt && !job.stripped_at && job.ingest_lease_token === null,
      "job-not-closed-failed-local");
    const request = job.request_payload as Record<string, unknown>;
    assertProgressiveExecutionIdentity(jobId, String(job.engine_job_id), request);
    requireProof(!Object.hasOwn(request,"remoteProgressiveExecution"), "remote-execution");
    const strip = job.strip_report as Record<string,unknown> | null;
    requireProof(!strip || !["closedProcessorFileRead","closedWorkingFileRead","processorRegistered"]
      .some(key=>Object.hasOwn(strip,key)), "registered-working-file-reader");
    const progressive = request.progressive as Record<string, unknown>;
    requireProof(progressive?.executionContract === "progressive-cfd-v1", "execution-contract");
    const remote = await execute(sql`SELECT sim_job_id FROM progressive_remote_dispatches WHERE sim_job_id=${jobId}::uuid`);
    requireProof(remote.length === 0, "remote-dispatch");
    const [stop] = await execute(sql`SELECT engine_job_id,epoch_id,proof,proof_signature
      FROM progressive_cfd_execution_stops WHERE sim_job_id=${jobId}::uuid`);
    requireProof(stop && stop.engine_job_id === jobId && stop.epoch_id === progressive.epochId
      && SHA.test(String(stop.proof_signature)) && digest(stop.proof) === stop.proof_signature, "recorded-stop-owner");
    validateProgressiveExecutionStopProof(stop.proof as Parameters<typeof validateProgressiveExecutionStopProof>[0]);
    requireProof((stop.proof as Record<string,unknown>).job_id === jobId
      && (stop.proof as Record<string,unknown>).ownership_basis === "recorded_execution_namespace", "recorded-execution-stop");

    const attempts = await execute(sql`
      WITH chosen AS MATERIALIZED (
        SELECT token,unit_id,execution_recipe_id,outcome,finished_at,started_at,sim_job_id
        FROM progressive_cfd_attempts WHERE sim_job_id=${jobId}::uuid LIMIT 9
      )
      SELECT (SELECT count(*)::int FROM chosen) AS chosen_count,
        attempt.token,attempt.unit_id,attempt.outcome,attempt.finished_at,
        attempt.execution_recipe_id,unit.aoa_deg,unit.state,unit.lease_token,unit.lease_owner,unit.lease_until,
        unit.attempts,unit.active_seconds,unit.active_budget_seconds,
        work.id AS work_id,work.stage,work.target_id,work.generation_id,
        generation.epoch_id,generation.campaign_id,
        evidence.result_attempt_id,evidence.evidence_signature,
        raw.result_id,raw.sim_job_id,raw.engine_job_id,raw.engine_case_slug,raw.status,raw.source,raw.aoa_deg AS raw_alpha,
        ${progressiveCfdNoAcceptedHistoryAndSettledSql()} AS settled_history,
        NOT EXISTS (SELECT 1 FROM progressive_cfd_attempts later WHERE later.unit_id=unit.id
          AND (later.started_at,later.token)>(attempt.started_at,attempt.token)) AS latest,
        (SELECT count(*)::int FROM progressive_cfd_attempts h WHERE h.unit_id=unit.id) AS history_count,
        NOT EXISTS (SELECT 1 FROM progressive_cfd_attempts h WHERE h.unit_id=unit.id
          AND (h.finished_at IS NULL OR h.outcome='running')) AS history_terminal,
        EXISTS (SELECT 1 FROM progressive_cfd_budget_extensions x WHERE x.unit_id=unit.id) AS extension,
        EXISTS (SELECT 1 FROM progressive_cfd_recovery_plans recovery WHERE recovery.unit_id=unit.id
          AND NOT ${recoveryClaimConsumedSql()}) AS unspent_recovery,
        (${progressiveCfdOrdinaryAttemptCountSql()} < 2 AND ${progressiveCfdOrdinaryRetryHistoryAvailableSql()}
          AND unit.active_seconds < unit.active_budget_seconds) AS ordinary_authority,
        ${progressiveCfdBoundedNoEvidenceRecoveryAvailableSql()} AS bounded_authority,
        ${progressiveCfdCompletionRetryAvailableSql()} AS completion_authority,
        EXISTS (SELECT 1 FROM progressive_diagnostic_retry_reviews review WHERE review.unit_id=unit.id
          AND (review.state='pending' OR review.lease_token IS NOT NULL)) AS review,
        EXISTS (SELECT 1 FROM progressive_publication_recoveries x WHERE x.unit_id=unit.id) AS publication,
        EXISTS (SELECT 1 FROM progressive_ambiguous_rans_retry_authorizations x WHERE x.unit_id=unit.id) AS reviewed_retry
      FROM chosen attempt
      CROSS JOIN LATERAL (SELECT u.* FROM progressive_cfd_units u WHERE u.id=attempt.unit_id OFFSET 0) unit
      JOIN progressive_work work ON work.id=unit.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id
      LEFT JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=attempt.token
      LEFT JOIN result_attempts raw ON raw.id=evidence.result_attempt_id
      WHERE attempt.sim_job_id=${jobId}::uuid ORDER BY attempt.token`);
    requireProof(attempts.length === 8 && attempts.every(a=>a.chosen_count === 8)
      && new Set(attempts.map(a=>a.unit_id)).size === 8
      && new Set(attempts.map(a=>a.result_attempt_id)).size === 8, "exact-eight-attempts");
    const requestedUnits = progressive.units as Array<Record<string,unknown>>;
    const tokens = progressive.tokens as string[];
    requireProof(Array.isArray(requestedUnits) && requestedUnits.length === 8
      && Array.isArray(tokens) && tokens.length === 8 && new Set(tokens).size === 8, "request-membership");
    const archives = [];
    for (const a of attempts) {
      requireProof(["failed","cancelled"].includes(String(a.outcome)) && a.finished_at
        && a.state === "gap" && a.lease_token === null && a.lease_owner === null && a.lease_until === null
        && a.sim_job_id === jobId && a.engine_job_id === jobId && a.result_id
        && a.source === "queued" && a.status === "failed" && a.raw_alpha === a.aoa_deg
        && typeof a.engine_case_slug === "string" && a.engine_case_slug.length > 0
        && SHA.test(String(a.evidence_signature)) && a.settled_history === true && a.latest === true
        && a.history_terminal === true && a.history_count === a.attempts
        && a.generation_id === progressive.generationId && a.epoch_id === progressive.epochId
        && a.campaign_id === job.campaign_id && a.target_id === progressive.targetId
        && a.stage === progressive.stage && a.execution_recipe_id === progressive.recipeId
        && tokens.includes(String(a.token))
        && requestedUnits.filter(u=>u.unitId===a.unit_id && u.token===a.token && u.alpha===a.aoa_deg).length===1,
        "failed-attempt-owner-or-history");
      for (const key of ["extension","unspent_recovery","ordinary_authority","bounded_authority",
        "completion_authority","review","publication","reviewed_retry"])
        requireProof(a[key] === false, "authority-"+key);
      const consumers = await execute(sql`
        SELECT 'media' AS kind FROM result_media WHERE result_id=${a.result_id}::uuid
        UNION ALL SELECT 'render' FROM field_render_cache WHERE result_id=${a.result_id}::uuid
        UNION ALL SELECT 'repair' FROM result_media_repairs WHERE result_attempt_id=${a.result_attempt_id}::uuid
        UNION ALL SELECT 'review' FROM result_review_verdicts WHERE result_id=${a.result_id}::uuid AND "revokedAt" IS NULL
        UNION ALL SELECT 'urans-checkpoint' FROM sim_urans_requests WHERE continue_from_result_attempt_id=${a.result_attempt_id}::uuid
        UNION ALL SELECT 'urans-result' FROM sim_urans_requests WHERE continue_from_result_id=${a.result_id}::uuid
        UNION ALL SELECT 'precalc' FROM sim_precalc_obligation_attempts WHERE result_attempt_id=${a.result_attempt_id}::uuid
        UNION ALL SELECT 'verification-source' FROM sim_urans_verify_queue WHERE precalc_result_attempt_id=${a.result_attempt_id}::uuid
        UNION ALL SELECT 'verification-result' FROM sim_urans_verify_queue WHERE precalc_result_id=${a.result_id}::uuid
        LIMIT 1`);
      requireProof(consumers.length === 0, "media-render-or-review-consumer");
      const rows = await execute(sql`
        SELECT ar.id,ar.result_id,ar.result_attempt_id,ar.source_artifact_id,ar.blob_id,
          b.backend,b.compression,b.mime_type,b.bucket,b.object_key,b.generation,b.sha256,b.byte_size::text,b.crc32c,
          b.uncompressed_tar_sha256,b.uncompressed_tar_byte_size::text,b."verifiedAt" AS verified_at,
          src.kind,src.result_id AS source_result_id,src.result_attempt_id AS source_attempt_id,
          src.sha256 AS source_sha256,src.byte_size::text AS source_byte_size
        FROM solver_evidence_archives ar
        JOIN solver_evidence_blobs b ON b.id=ar.blob_id
        JOIN solver_evidence_artifacts src ON src.id=ar.source_artifact_id
        WHERE ar.result_attempt_id=${a.result_attempt_id}::uuid AND ar.state='current'`);
      requireProof(rows.length === 1, "one-current-archive");
      const ar = rows[0]!;
      requireProof(ar.result_id === a.result_id && ar.result_attempt_id === a.result_attempt_id
        && ar.backend === "gcs" && ar.compression === "zstd" && ar.mime_type === "application/zstd"
        && ar.verified_at && ar.bucket && ar.object_key
        && /^[1-9][0-9]{0,19}$/.test(String(ar.generation)) && SHA.test(String(ar.sha256))
        && SHA.test(String(ar.uncompressed_tar_sha256)) && ar.kind === "engine_bundle"
        && ar.source_result_id === a.result_id && ar.source_attempt_id === a.result_attempt_id
        && ar.source_sha256 === ar.sha256 && ar.source_byte_size === ar.byte_size, "archive-source-owner");
      // OFFSET 0 retains the parameterized artifact PK lookup. No artifact-body scan.
      const members = await execute(sql`
        SELECT m.member_path,artifact.id,artifact.kind,artifact.storage_key,
          artifact.result_id,artifact.result_attempt_id,artifact.sha256,artifact.byte_size::text
        FROM solver_evidence_artifact_members m
        CROSS JOIN LATERAL (SELECT id,kind,storage_key,result_id,result_attempt_id,sha256,byte_size
          FROM solver_evidence_artifacts WHERE id=m.artifact_id OFFSET 0) artifact
        WHERE m.archive_id=${ar.id}::uuid ORDER BY m.member_path COLLATE "C" LIMIT ${MAX_MEMBERS+1}`);
      requireProof(members.length > 1 && members.length <= MAX_MEMBERS, "bounded-member-inventory");
      for (const member of members) requireProof(member.id!==ar.source_artifact_id && member.result_id===a.result_id
        && member.result_attempt_id===a.result_attempt_id && SHA.test(String(member.sha256)), "member-owner");
      const manifests = members.filter(m=>m.member_path === "evidence_manifest.json" && m.kind === "manifest");
      requireProof(manifests.length === 1, "exact-manifest-member");
      const manifest = manifests[0]!;
      const memberSet = members.map(m=>[String(m.member_path),uint(m.byte_size),String(m.sha256)]);
      archives.push({token:String(a.token),unitId:String(a.unit_id),resultAttemptId:String(a.result_attempt_id),
        resultId:String(a.result_id),archiveId:String(ar.id),blobId:String(ar.blob_id),sourceArtifactId:String(ar.source_artifact_id),
        evidenceSignature:String(a.evidence_signature),caseSlug:String(a.engine_case_slug),
        manifest:{storageKey:String(manifest.storage_key),sha256:String(manifest.sha256),byteSize:uint(manifest.byte_size)},
        memberCount:members.length,memberSetSha256:createHash("sha256").update(JSON.stringify(memberSet)).digest("hex"),
        remote:{bucket:String(ar.bucket),objectKey:String(ar.object_key),generation:String(ar.generation),
          storedSha256:String(ar.sha256),storedSize:uint(ar.byte_size),crc32c:String(ar.crc32c),
          tarSha256:String(ar.uncompressed_tar_sha256),tarSize:uint(ar.uncompressed_tar_byte_size)}});
    }
    // Separate indexed arms: no correlated JSON condition over the jobs table.
    const refs = await execute(sql`
      SELECT 'child' AS kind FROM sim_jobs WHERE parent_job_id=${jobId}::uuid
      UNION ALL SELECT 'other-engine-owner' FROM sim_jobs WHERE engine_job_id=${jobId} AND id<>${jobId}::uuid
      UNION ALL SELECT 'continuation' FROM sim_jobs WHERE
        CASE WHEN octet_length(request_payload #>> '{engineRequest,continue_from,engine_job_id}'::text[])<=36
          THEN request_payload #>> '{engineRequest,continue_from,engine_job_id}'::text[] ELSE NULL::text END=${jobId}
      UNION ALL SELECT 'remote-continuation' FROM sim_jobs WHERE
        CASE WHEN octet_length(request_payload #>> '{remoteProgressiveExecution,request,continue_from,engine_job_id}'::text[])<=36
          THEN request_payload #>> '{remoteProgressiveExecution,request,continue_from,engine_job_id}'::text[] ELSE NULL::text END=${jobId}
      UNION ALL SELECT 'checkpoint-source' FROM progressive_cfd_budget_extensions WHERE source_engine_job_id=${jobId}
      LIMIT 1`);
    requireProof(refs.length === 0, "continuation-or-other-owner");
    const body = {version:1,mode:"read-only" as const,jobId,requestSha256:digest(request),
      stripReportSha256:digest(job.strip_report),stopSignature:String(stop.proof_signature),
      stopProofSha256:digest(stop.proof),guardSha256:digest(attempts),archives};
    return {...body,scopeSha256:digest(body)};
  }, {isolationLevel:"repeatable read",accessMode:"read only"});
}

/** The native child keeps the engine lock until the second DB snapshot is
 * checked and explicitly acknowledged. EOF/abort/error releases it. */
export async function previewHubProgressiveTimeDuplicates(db: DB, options: {
  nativeCommand: readonly string[]; signal: AbortSignal;
}) {
  options.signal.throwIfAborted();
  const scope = await readHubTimePreviewScope(db,HUB_TIME_PREVIEW_JOB,options.signal);
  options.signal.throwIfAborted();
  const [command,...args] = options.nativeCommand;
  if (!command) throw new HubTimePreviewRefused("native", "missing-command");
  const child = spawn(command,args,{stdio:["pipe","pipe","pipe"],shell:false});
  const lines = createInterface({input:child.stdout,crlfDelay:Infinity});
  let stderrBytes=0;
  child.stderr.on("data",(chunk:Buffer)=>{stderrBytes+=chunk.length;});
  let exitError: Error | undefined;
  const exited = new Promise<number|null>(resolve=>{
    child.once("error",error=>{exitError=error;resolve(null);});
    child.once("close",code=>resolve(code));
  });
  let abortKill: ReturnType<typeof setTimeout> | undefined;
  const stop = () => {
    child.kill("SIGTERM");
    abortKill ??= setTimeout(()=>child.kill("SIGKILL"),2000);
    abortKill.unref();
  };
  options.signal.addEventListener("abort",stop,{once:true});
  const watchdog = setTimeout(()=>child.kill("SIGKILL"),HUB_TIME_PREVIEW_TIMEOUT_MS+2000);
  watchdog.unref();
  child.stdin.on("error",()=>{}); // A child refusal may close stdin first.
  let bytes=0;
  try {
    child.stdin.write(JSON.stringify(scope)+"\n");
    let prepared: Record<string,unknown> | undefined;
    let completed: Record<string,unknown> | undefined;
    for await (const line of lines) {
      bytes+=Buffer.byteLength(line);
      if (bytes>8*1024*1024) throw new HubTimePreviewRefused("native","response-limit");
      const message = JSON.parse(line) as Record<string,unknown>;
      if (message.kind === "refused") {
        const code = typeof message.reason === "string" && /^[a-z0-9-]{1,80}$/.test(message.reason)
          ? message.reason : "verification-failed";
        const errorClass=typeof message.errorClass === "string" && /^[A-Za-z][A-Za-z0-9_]{0,79}$/.test(message.errorClass)
          ? message.errorClass : undefined;
        throw new HubTimePreviewRefused("native",code,{errorClass});
      }
      if (message.kind === "prepared" && !prepared && !completed
          && message.scopeSha256===scope.scopeSha256) {
        prepared=message;
        options.signal.throwIfAborted();
        const rechecked = await readHubTimePreviewScope(db,HUB_TIME_PREVIEW_JOB,options.signal);
        options.signal.throwIfAborted();
        requireProof(rechecked.scopeSha256===scope.scopeSha256,"scope-changed-during-readback");
        child.stdin.end(JSON.stringify({confirmScopeSha256:scope.scopeSha256})+"\n");
      } else if (message.kind === "complete" && prepared && !completed
          && message.scopeSha256===scope.scopeSha256) completed=message;
      else throw new HubTimePreviewRefused("native","protocol");
    }
    const code = await exited;
    options.signal.throwIfAborted();
    if (exitError || code!==0 || !completed) throw new HubTimePreviewRefused("native", "child-failed",
      {errorClass:"NativeProcessError",exitCode:code,stderrBytes});
    return {mode:"read-only",jobId:HUB_TIME_PREVIEW_JOB,activationAuthorized:false,
      scopeSha256:scope.scopeSha256,native:completed.preview,stderrBytes};
  } finally {
    clearTimeout(watchdog);
    clearTimeout(abortKill);
    options.signal.removeEventListener("abort",stop);
    child.stdin.destroy();
    lines.close();
    if (child.exitCode===null && child.signalCode===null) {
      child.kill("SIGTERM");
      const kill = setTimeout(()=>child.kill("SIGKILL"),2000);
      kill.unref();
      await exited;
      clearTimeout(kill);
    }
  }
}
