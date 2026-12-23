import { classifyPolarEvidence } from "@aerodb/core";
import {
  analysisContentHash, exactValidSolverManifestSql, refreshPolarClassificationsForJob,
  type DB, type Sql, type ResultMediaRepair,
} from "@aerodb/db";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "@aerodb/db/attempt-evidence-digest";
import { readPolarAttemptEvidenceForConsumerProof } from "@aerodb/db/polar-cache";
import { assertProgressiveStorageEvidenceRecoveryHost } from "@aerodb/db/progressive-storage-recovery-scope";
import { validateProgressiveExecutionStopProof } from "@aerodb/db/progressive-execution-stop-proof";
import { verifyProgressiveRemoteExecution } from "@aerodb/db/progressive-remote-execution";
import { assertProgressiveRemoteEvidenceAttempt } from "@aerodb/db/progressive-remote-evidence-receipts";
import { progressiveRetentionReader, withPreparedProgressiveRemoteRetention } from "@aerodb/db/progressive-remote-retention";
import type { EngineClient, EngineExecutionStopProof } from "@aerodb/engine-client";
import { sql, type SQL } from "drizzle-orm";
import { recoverUnselectedAttemptMedia } from "./unselected-attempt-media-recovery";
import { retainedFirstWakeDiagnosticSql } from "./retained-first-wake-media-source";
import { publicationPolicySql } from "@aerodb/db/progressive-model-policy";

/** Ordinary completion requires engine:case:manifest. This deliberately cannot
 * satisfy that predicate or enter publication/downstream finalization. */
export const RETAINED_FAILED_FAST_MEDIA_PREFIX = "retained-failed-fast-media:v1:";
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;
const DISCOVERY_SCAN_LIMIT = 128;

export interface RetainedFailedFastMediaCursor { afterAttemptId?: string }
const discoveryCursors = new WeakMap<DB, RetainedFailedFastMediaCursor>();

interface Source {
  resultId: string; resultAttemptId: string; jobId: string; airfoilId: string; revisionId: string;
  generationId: string; workId: string; unitId: string; token: string;
  targetId: string; epochId: string;
  firstWake: boolean;
  publicationIds: string[];
  identity: Record<string, unknown>; evidence_signature: string;
  evidence_payload: unknown; evidence_archive_id: unknown; archived_application_sha256: unknown;
  envelope: unknown; solverId: string; promiseId: string; assignmentSignature: string;
  request: { progressive: unknown; engineRequest: unknown }; stop: EngineExecutionStopProof; stopSignature: string;
  delivery: Parameters<typeof assertProgressiveRemoteEvidenceAttempt>[1];
}

class RetainedFailedFastMediaRefusal extends Error {}
function refused(): never { throw new RetainedFailedFastMediaRefusal("Retained failed FAST media lost its exact source, nonaccepted verdict or live media claim"); }

/** One singleton failed cold stage-2 source, including the spent V7 first wake.
 * No accepted/source/policy mutation.
 * Discovery uses indexed receipt/attempt keys and skips every existing queue
 * owner, classification and media row before any cold evidence or engine I/O. */
function sources(resultAttemptId?: string | SQL, discovery = false, limit = 2, lock = false) {
  return sql`
    SELECT raw.result_id AS "resultId", raw.id AS "resultAttemptId", job.id AS "jobId",
      raw.airfoil_id AS "airfoilId", raw.simulation_preset_revision_id AS "revisionId",
      generation.id AS "generationId", work.target_id AS "targetId",generation.epoch_id AS "epochId",
      ${retainedFirstWakeDiagnosticSql(sql`raw`)} AS "firstWake",
      ARRAY(SELECT owner.model_id FROM progressive_model_publications owner
        WHERE owner.dependencies && ARRAY[raw.id] ORDER BY owner.model_id) AS "publicationIds",
      work.id AS "workId", unit.id AS "unitId", original.token,
      evidence.evidence_signature, ${attemptDigestColumns(sql`raw`, true)},
      dispatch.envelope, dispatch.solver_id AS "solverId", dispatch.promise_id AS "promiseId",
      dispatch.content_signature AS "assignmentSignature", job.request_payload AS request,
      stopped.proof AS stop, stopped.proof_signature AS "stopSignature",
      jsonb_build_object('solverId',dispatch.solver_id,'promiseId',dispatch.promise_id,'engineJobId',job.id,
        'aoaDeg',raw.aoa_deg,'engineCaseSlug',raw.engine_case_slug,'remoteResultId',receipt.remote_result_id,
        'remoteResultAttemptId',receipt.remote_result_attempt_id,'resultAttemptId',raw.id,
        'progressiveEvidence',jsonb_build_object('sequence',receipt.sequence,'reportContentSignature',report.content_signature,
          'pointContentSignature',receipt.point_content_signature),
        'recoveryScope',jsonb_build_object('campaignId',campaign.id,'planRevisionId',generation.plan_revision_id,
          'generationId',generation.id,'epochId',epoch.id,'stage',2)) AS delivery,
      jsonb_build_object('result',to_jsonb(cell),'attempt',to_jsonb(raw),
        'job',to_jsonb(job),'receipt',to_jsonb(receipt),'evidence',to_jsonb(evidence),
        'stop',to_jsonb(stopped),'dispatch',to_jsonb(dispatch),'generation',to_jsonb(generation),
        'campaign',to_jsonb(campaign),'epoch',to_jsonb(epoch),'work',to_jsonb(work),'unit',to_jsonb(unit),
        'original',to_jsonb(original),'scope',to_jsonb(scope),'recipe',to_jsonb(execution_recipe),
        'archive',to_jsonb(archive),'blob',to_jsonb(blob)) AS identity
    FROM progressive_remote_evidence_receipts receipt
    JOIN result_attempts raw ON raw.id=receipt.result_attempt_id AND raw.sim_job_id=receipt.sim_job_id
    JOIN sim_jobs job ON job.id=raw.sim_job_id AND job.engine_job_id=raw.engine_job_id
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=job.id
    JOIN progressive_remote_reports report ON report.sim_job_id=receipt.sim_job_id AND report.sequence=receipt.sequence
    JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=job.id AND stopped.engine_job_id=job.engine_job_id
    JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id
    JOIN progressive_cfd_attempts original ON original.token=evidence.attempt_token AND original.sim_job_id=job.id
    JOIN progressive_cfd_units unit ON unit.id=original.unit_id
    JOIN progressive_work work ON work.id=unit.work_id AND work.stage=2
    JOIN progressive_generations generation ON generation.id=work.generation_id
      AND generation.id::text=job.request_payload#>>'{progressive,generationId}'
    JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
    JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id AND campaign.id=job.campaign_id
      AND campaign.current_plan_revision_id=generation.plan_revision_id
    JOIN progressive_generation_targets scope ON scope.generation_id=generation.id AND scope.target_id=work.target_id
    JOIN polar_analysis_targets target ON target.id=work.target_id AND target.airfoil_id=raw.airfoil_id
    JOIN progressive_cfd_execution_recipes execution_recipe ON execution_recipe.id=original.execution_recipe_id
      AND execution_recipe.source_revision_id=scope.revision_id AND execution_recipe.execution_revision_id=raw.simulation_preset_revision_id
    JOIN results cell ON cell.id=raw.result_id AND cell.airfoil_id=raw.airfoil_id AND cell.bc_id=raw.bc_id
      AND cell.simulation_preset_revision_id=raw.simulation_preset_revision_id AND cell.aoa_deg=raw.aoa_deg
    JOIN solver_evidence_archives archive ON archive.result_id=cell.id AND archive.result_attempt_id=raw.id AND archive.state='current'
    JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id AND blob.backend='gcs'
      AND blob.compression='zstd' AND blob."verifiedAt" IS NOT NULL
    WHERE NOT receipt.storage_only AND generation.status='active' AND generation.stage=2 AND NOT generation.benchmark_only
      AND campaign.status IN ('active','attention','paused')
      AND job.status IN ('done','failed','cancelled') AND job."ingestedAt" IS NOT NULL
      AND (job.ingest_lease_expires_at<=clock_timestamp() OR (job.ingest_lease_token IS NULL AND job.ingest_lease_expires_at IS NULL))
      AND job.request_payload#>>'{progressive,stage}'='2'
      AND job.request_payload->'engineRequest'=dispatch.envelope->'request'
      AND job.request_payload#>>'{engineRequest,solver,flow_solver_family}'='simpleFoam'
      AND job.request_payload#>>'{engineRequest,solver,n_iterations}'='1500'
      AND coalesce(job.request_payload#>>'{engineRequest,solver,force_transient}','false')='false'
      AND coalesce(job.request_payload#>>'{engineRequest,solver,transient_fallback}','false')='false'
      AND (job.request_payload#>'{engineRequest,continue_from}' IS NULL OR job.request_payload#>'{engineRequest,continue_from}'='null'::jsonb)
      AND CASE WHEN jsonb_typeof(job.request_payload#>'{engineRequest,aoa,angles}')='array'
        THEN jsonb_array_length(job.request_payload#>'{engineRequest,aoa,angles}') ELSE 0 END=1
      AND CASE WHEN jsonb_typeof(job.request_payload#>'{engineRequest,chord_lengths}')='array'
        THEN jsonb_array_length(job.request_payload#>'{engineRequest,chord_lengths}') ELSE 0 END=1
      AND CASE WHEN jsonb_typeof(job.request_payload#>'{engineRequest,speeds}')='array'
        THEN jsonb_array_length(job.request_payload#>'{engineRequest,speeds}') ELSE 0 END=1
      AND (unit.purpose='initial' OR ${retainedFirstWakeDiagnosticSql(sql`raw`)})
      AND unit.state IN ('pending','gap') AND work.state IN ('pending','gap')
      AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
      AND original.outcome IN ('complete','failed','cancelled') AND raw.aoa_deg=unit.aoa_deg AND raw.aoa_deg=ANY(scope.angles)
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts newer WHERE newer.unit_id=unit.id
        AND (newer.started_at,newer.token)>(original.started_at,original.token))
      AND NOT EXISTS (SELECT FROM result_attempts sibling WHERE sibling.sim_job_id=job.id AND sibling.id<>raw.id)
      AND raw.status='done' AND raw.source='solved' AND raw.regime='rans' AND NOT raw.unsteady
      AND raw.stalled AND NOT raw.valid_for_polar AND raw.converged IS FALSE AND raw.iterations=1500
      AND raw.cl>'-Infinity'::float8 AND raw.cl<'Infinity'::float8
      AND raw.cd>'-Infinity'::float8 AND raw.cd<'Infinity'::float8
      AND raw.cm>'-Infinity'::float8 AND raw.cm<'Infinity'::float8
      AND cell.status='pending' AND cell.current_result_attempt_id IS NULL AND cell.sim_job_id IS NULL
      AND NOT retired_fast_v2_scratch_contains('results',cell.id::text)
      AND cell.current_result_interpretation_id IS NULL AND cell.current_canonical_selection_id IS NULL
      AND NOT EXISTS (SELECT FROM result_classifications quality WHERE quality.result_attempt_id=raw.id
        ${discovery ? sql`` : sql`AND quality.state NOT IN ('needs_urans','rejected')`})
      AND NOT EXISTS (SELECT FROM sim_urans_verify_queue verify WHERE verify.latest_result_attempt_id=raw.id)
      AND NOT EXISTS (SELECT FROM solver_evidence_orphan_quarantines quarantine WHERE quarantine.engine_job_id=raw.engine_job_id AND quarantine.engine_case_slug=raw.engine_case_slug)
      AND NOT EXISTS (SELECT FROM solver_evidence_incomplete_quarantines quarantine WHERE quarantine.engine_job_id=raw.engine_job_id AND quarantine.engine_case_slug=raw.engine_case_slug)
      AND ${exactValidSolverManifestSql(sql`cell.id`,sql`raw.id`)}
      ${resultAttemptId ? sql`AND raw.id=${resultAttemptId}::uuid` : sql``}
      ${discovery ? sql`AND NOT EXISTS (SELECT FROM result_media_repairs repair WHERE repair.result_id=cell.id)
        AND NOT EXISTS (SELECT FROM result_media media WHERE media.result_attempt_id=raw.id)` : sql``}
    ORDER BY receipt.received_at,raw.id LIMIT ${limit}
    ${lock ? sql`FOR SHARE OF generation,epoch,campaign,work,unit,original,job,receipt,raw,cell,archive,blob,dispatch,stopped,scope,execution_recipe,target,report NOWAIT` : sql``}
  `;
}

function sourceSignature(source: Source) {
  // A published exclusion may only replay against the same immutable owners.
  // Leave the signatures of all existing, independent repairs unchanged.
  const identity=source.publicationIds.length
    ? {...source.identity,publishedExclusions:source.publicationIds} : source.identity;
  return RETAINED_FAILED_FAST_MEDIA_PREFIX+analysisContentHash(identity);
}

/** A publication depends on excluded observations, too. The one safe case is
 * a spent, unclassified first-wake point explicitly excluded from the current
 * prediction-only display. Every owner must agree. Neither media nor this
 * predicate can change the verdict, authorize a fit or grant CFD credit. */
function blockingPublicationSql(targetId:string|SQL, epochId:string|SQL, attemptId:string|SQL,
  firstWake:boolean|SQL, lock=false) {
  return sql`EXISTS (
    SELECT FROM progressive_model_publications proof
    WHERE proof.dependencies && ARRAY[${attemptId}::uuid]
      AND (NOT ${firstWake} OR NOT EXISTS (
        SELECT FROM progressive_polar_model_evidence link
        JOIN progressive_cfd_evidence claimed ON claimed.attempt_token=link.attempt_token
          AND claimed.result_attempt_id=link.result_attempt_id
        JOIN progressive_first_wake_claims spent ON spent.attempt_token=link.attempt_token
        JOIN result_attempts point ON point.id=link.result_attempt_id
        JOIN progressive_polar_models m ON m.id=link.model_id
        JOIN neuralfoil_predictions n ON n.id=m.prediction_id
        JOIN progressive_polar_fit_work fit ON fit.prediction_id=n.id AND fit.model_id=m.id
        WHERE link.model_id=proof.model_id AND link.result_attempt_id=${attemptId}::uuid
          AND proof.allowed AND ${publicationPolicySql(sql`proof.policy_sha256`)}
          AND n.target_id=${targetId} AND n.epoch_id=${epochId}::uuid
          AND fit.state='ready' AND fit.lease_token IS NULL AND fit.policy_refresh_model_id IS NULL
          AND NOT EXISTS (SELECT FROM result_classifications rc WHERE rc.result_attempt_id=point.id)
          AND m.request->>'epoch_id'=n.epoch_id::text AND m.request->'histories'='[]'::jsonb
          AND m.response#>>'{estimate,target_signature}'=n.target_id
          AND m.response#>>'{estimate,prior_prediction_id}'=n.id::text
          AND m.response#>>'{estimate,best_method}'='neuralfoil'
          AND m.response#>'{estimate,contributors}'='[]'::jsonb
          AND (SELECT count(*)=1 AND bool_and(observation @> jsonb_build_object(
            'observation_id','attempt-'||point.id::text,'attempt_id',point.id,'result_id',point.result_id,
            'target_signature',n.target_id,'method','openfoam_fast','alpha',0,
            'eligible',false,'coefficients',NULL,'standard_error',NULL,
            'numerical_convergence','unconverged','exclusion_reason','rans-unverified-momentum-scheme'))
            FROM jsonb_array_elements(CASE WHEN jsonb_typeof(m.request->'observations')='array'
              THEN m.request->'observations' END) observation
            WHERE observation->>'attempt_id'=point.id::text OR observation->>'observation_id'='attempt-'||point.id::text)
          AND (SELECT count(*)=1 AND bool_and(exclusion->>'reason'='rans-unverified-momentum-scheme')
            FROM jsonb_array_elements(CASE WHEN jsonb_typeof(m.response#>'{estimate,excluded}')='array'
              THEN m.response#>'{estimate,excluded}' END) exclusion
            WHERE exclusion->>'observation_id'='attempt-'||point.id::text)
          ${lock ? sql`FOR SHARE OF fit NOWAIT` : sql``}
      ))
  )`;
}

/** Metadata-only prefilter. V7 can avoid classification entirely for an owner;
 * every other source still skips that known refusal before queueing.
 * The claim still takes the original publication,
 * target and fit locks before any classification write. An excluded owner is
 * not a failed repair: leave it discoverable after a later cursor wrap. */
function knownClassificationOwnerSql(targetId: string | SQL, epochId: string | SQL, attemptId: string | SQL,
  firstWake: boolean | SQL = false) {
  return sql`(NOT ${firstWake} AND EXISTS (
    SELECT FROM neuralfoil_predictions prediction
    JOIN progressive_polar_fit_work fit ON fit.prediction_id=prediction.id
    WHERE prediction.target_id=${targetId} AND prediction.epoch_id=${epochId}::uuid
      AND (fit.model_id IS NOT NULL OR fit.policy_refresh_model_id IS NOT NULL OR fit.lease_token IS NOT NULL)
  )) OR ${blockingPublicationSql(targetId,epochId,attemptId,firstWake)}`;
}

/** Limit the scalar current-source page before touching requests, reports or
 * archived payload metadata. Each remaining exact lookup uses the native
 * selector's indexed attempt filter; no identity predicate is removed. */
function discoveryPageSql(opts: { limit: number; resultAttemptId?: string; afterAttemptId?: string }) {
  return sql`
    WITH scan_page AS MATERIALIZED (
      SELECT raw.id,work.target_id,generation.epoch_id,unit.purpose='adaptive' AS first_wake
      FROM result_attempts raw
      JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id
      JOIN progressive_cfd_attempts original ON original.token=evidence.attempt_token AND original.sim_job_id=raw.sim_job_id
      JOIN progressive_cfd_units unit ON unit.id=original.unit_id
      JOIN progressive_work work ON work.id=unit.work_id AND work.stage=2
      JOIN progressive_generations generation ON generation.id=work.generation_id
        AND generation.status='active' AND generation.stage=2 AND NOT generation.benchmark_only
      JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id AND epoch.current
      JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
        AND campaign.current_plan_revision_id=generation.plan_revision_id AND campaign.status IN ('active','attention','paused')
      JOIN results cell ON cell.id=raw.result_id AND cell.status='pending' AND cell.sim_job_id IS NULL
        AND cell.current_result_attempt_id IS NULL AND cell.current_result_interpretation_id IS NULL
        AND cell.current_canonical_selection_id IS NULL
      WHERE raw.status='done' AND raw.source='solved' AND raw.regime='rans' AND NOT raw.unsteady
        AND raw.stalled AND NOT raw.valid_for_polar AND raw.converged IS FALSE AND raw.iterations=1500
        AND raw.cl>'-Infinity'::float8 AND raw.cl<'Infinity'::float8
        AND raw.cd>'-Infinity'::float8 AND raw.cd<'Infinity'::float8
        AND raw.cm>'-Infinity'::float8 AND raw.cm<'Infinity'::float8
        AND (unit.purpose='initial' OR (unit.purpose='adaptive' AND EXISTS (
          SELECT FROM progressive_first_wake_claims spent WHERE spent.unit_id=unit.id AND spent.attempt_token=original.token)))
        AND unit.state IN ('pending','gap') AND work.state IN ('pending','gap')
        AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
        AND NOT EXISTS (SELECT FROM result_classifications quality WHERE quality.result_attempt_id=raw.id)
        AND NOT EXISTS (SELECT FROM result_media media WHERE media.result_attempt_id=raw.id)
        AND NOT EXISTS (SELECT FROM result_media_repairs repair WHERE repair.result_id=raw.result_id)
        ${opts.resultAttemptId ? sql`AND raw.id=${opts.resultAttemptId}::uuid` : sql``}
        ${opts.afterAttemptId ? sql`AND raw.id>${opts.afterAttemptId}::uuid` : sql``}
      ORDER BY raw.id LIMIT ${opts.resultAttemptId ? 1 : DISCOVERY_SCAN_LIMIT}
    ), eligible_ids AS MATERIALIZED (
      SELECT id FROM scan_page
      WHERE NOT (${knownClassificationOwnerSql(sql`scan_page.target_id`,sql`scan_page.epoch_id`,sql`scan_page.id`,sql`scan_page.first_wake`)})
    ), exact_sources AS MATERIALIZED (
      SELECT candidate.id AS candidate_id,source.* FROM eligible_ids candidate
      CROSS JOIN LATERAL (${sources(sql`candidate.id`,true,2,false)}) source
      ORDER BY candidate.id LIMIT ${opts.limit}
    )
    SELECT (SELECT count(*)::int FROM scan_page) AS scanned,
      CASE WHEN (SELECT count(*) FROM exact_sources)>=${opts.limit}
        THEN (SELECT candidate_id FROM exact_sources ORDER BY candidate_id DESC LIMIT 1)
        ELSE (SELECT id FROM scan_page ORDER BY id DESC LIMIT 1)
      END AS "nextAfterAttemptId",
      COALESCE((SELECT jsonb_agg(to_jsonb(selected)-'candidate_id' ORDER BY candidate_id)
        FROM exact_sources selected),'[]'::jsonb) AS candidates
  `;
}

function verifySource(source: Source) {
  if (!matchesOriginalAttemptDigest(source,source.evidence_signature)) refused();
  validateProgressiveExecutionStopProof(source.stop);
  if (source.stop.job_id!==source.jobId || analysisContentHash(source.stop)!==source.stopSignature) refused();
  const envelope=verifyProgressiveRemoteExecution(source.envelope,{executionId:source.jobId,
    solverId:source.solverId,promiseId:source.promiseId,contentSignature:source.assignmentSignature});
  if (analysisContentHash(envelope.request)!==analysisContentHash(source.request.engineRequest) ||
      analysisContentHash(envelope.scope)!==analysisContentHash(source.request.progressive)) refused();
}

/** Called only by the existing slow media maintenance pass. Durable queue rows
 * recover missed receipts/restarts; existing healthy, blocked and done owners
 * are never reopened. At most one new obligation per ordinary 120s pass. */
export async function discoverRetainedFailedFastMedia(db: DB, opts: {
  limit?: number; resultAttemptId?: string; cursor?: RetainedFailedFastMediaCursor;
} = {}): Promise<number> {
  const limit=opts.limit??1;
  const resultAttemptId=opts.resultAttemptId;
  if (!Number.isSafeInteger(limit)||limit<1||limit>8||(resultAttemptId&&!UUID.test(resultAttemptId))||
      (opts.cursor?.afterAttemptId&&!UUID.test(opts.cursor.afterAttemptId))||(resultAttemptId&&opts.cursor))
    throw new Error("Retained failed FAST media requires a 1..8 bounded scope");
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE!=="hub") return 0;
  let cursor=opts.cursor;
  if (!resultAttemptId&&!cursor) {
    cursor=discoveryCursors.get(db);
    if (!cursor) { cursor={};discoveryCursors.set(db,cursor); }
  }
  const afterAttemptId=cursor?.afterAttemptId;
  const outcome=await db.transaction(async rawTx=>{
    const tx=rawTx as unknown as DB;
    await tx.execute(sql`SET LOCAL statement_timeout='5s'`);
    await tx.execute(sql`SET LOCAL lock_timeout='500ms'`);
    await assertProgressiveStorageEvidenceRecoveryHost(tx);
    const [page]=await tx.execute(discoveryPageSql({limit,resultAttemptId,afterAttemptId})) as unknown as
      Array<{scanned:number;nextAfterAttemptId:string|null;candidates:Source[]}>;
    let inserted=0;
    for (const source of page.candidates) {
      // Queue metadata cannot publish evidence. Full signed/scientific proof
      // runs under the existing bounded claim; corrupt sources exhaust once
      // instead of starving the rest of discovery on every maintenance pass.
      const rows=await tx.execute(sql`INSERT INTO result_media_repairs(result_id,result_attempt_id,evidence_signature,background_owner)
        SELECT ${source.resultId}::uuid,${source.resultAttemptId}::uuid,${sourceSignature(source)},false
        WHERE NOT (${knownClassificationOwnerSql(source.targetId,source.epochId,source.resultAttemptId,source.firstWake)})
          AND NOT EXISTS (SELECT FROM result_classifications quality WHERE quality.result_attempt_id=${source.resultAttemptId}::uuid)
          AND NOT EXISTS (SELECT FROM result_media media WHERE media.result_attempt_id=${source.resultAttemptId}::uuid)
        ON CONFLICT(result_id) DO NOTHING RETURNING id`);
      inserted+=rows.length;
    }
    return {inserted,nextAfterAttemptId:page.nextAfterAttemptId};
  });
  // Advance only after commit, including rejected prefixes. A full selected
  // batch stops at its last selected ID so its unvisited tail is not lost.
  // An empty page wraps on the next maintenance pass. A restart simply scans
  // again; excluded transient owners have no durable failure/claim marker.
  if (cursor&&cursor.afterAttemptId===afterAttemptId) {
    if (outcome.nextAfterAttemptId) cursor.afterAttemptId=outcome.nextAfterAttemptId;
    else delete cursor.afterAttemptId;
  }
  return outcome.inserted;
}

export function isRetainedFailedFastMedia(claim: Pick<ResultMediaRepair,"evidenceSignature">) {
  return claim.evidenceSignature.startsWith(RETAINED_FAILED_FAST_MEDIA_PREFIX);
}

/** Existing worker owns retry budget, fencing and concurrency. The only
 * scientific write is exact-job nonaccepted classification. No settlement,
 * publication, fitting, scheduler, approval or solver entrypoint is called. */
export async function repairRetainedFailedFastMedia(opts: {
  db: DB; sql: Sql; engine: EngineClient; claim: ResultMediaRepair; heartbeat: () => Promise<void>;
}): Promise<number> {
  const {db}=opts;
  const claim={...opts.claim};
  const claimToken=claim.claimToken;
  if (!isRetainedFailedFastMedia(claim)||!claimToken) refused();
  const guard=async(tx:DB)=>{
    await tx.execute(sql`SET LOCAL lock_timeout='500ms'`);
    await assertProgressiveStorageEvidenceRecoveryHost(tx);
    const [lease]=await tx.execute(sql`SELECT id FROM result_media_repairs
      WHERE id=${claim.id}::uuid AND result_id=${claim.resultId}::uuid AND result_attempt_id=${claim.resultAttemptId}::uuid
        AND state='running' AND claim_token=${claim.claimToken}::uuid AND evidence_signature=${claim.evidenceSignature}
        AND selected_recovery_receipt_id IS NULL AND claim_expires_at>clock_timestamp() FOR SHARE`);
    if(!lease)refused();
    // Classification INSERT has an existing publication-revocation trigger.
    // Take its same dependency fence before testing reverse dependencies: a
    // concurrent publisher must not slip between that test and the write.
    await tx.execute(sql`SELECT slot FROM progressive_publication_fences
      WHERE slot=ANY(progressive_publication_slots(ARRAY[${claim.resultAttemptId}::uuid]))
      ORDER BY slot FOR SHARE NOWAIT`);
    const rows=await tx.execute(sources(claim.resultAttemptId,false,2,true)) as unknown as Source[];
    if(rows.length!==1||sourceSignature(rows[0])!==claim.evidenceSignature)refused();
    const source=rows[0];
    if(source.publicationIds.length) {
      const [blocked]=await tx.execute(sql`SELECT 1 WHERE ${blockingPublicationSql(
        source.targetId,source.epochId,source.resultAttemptId,source.firstWake,true)}`);
      if(blocked)refused();
    }
    verifySource(rows[0]);
    return rows[0];
  };
  try {
    const source=await db.transaction(tx=>guard(tx as unknown as DB));
    return await withPreparedProgressiveRemoteRetention(db,source.jobId,progressiveRetentionReader(),async()=>{
    await assertProgressiveRemoteEvidenceAttempt(db,source.delivery);
    // Cold evidence/proof reads happen before the guarded write transaction.
    const evidence=await readPolarAttemptEvidenceForConsumerProof(db,source.airfoilId,source.revisionId,source.jobId);
    const classified=classifyPolarEvidence(evidence).classifications;
    if(evidence.length!==1||classified.length!==1||evidence[0].resultAttemptId!==source.resultAttemptId||
        !['needs_urans','rejected'].includes(classified[0].state))refused();
    const expected=classified[0].state as 'needs_urans'|'rejected';
    const unclassifiedFirstWake=await db.transaction(async rawTx=>{
      const tx=rawTx as unknown as DB;
      await tx.execute(sql`SET LOCAL statement_timeout='15s'`);
      await guard(tx);
      const existing=await tx.execute(sql`SELECT state FROM result_classifications WHERE result_attempt_id=${source.resultAttemptId}::uuid FOR UPDATE`);
      if(existing.length&&existing[0].state!==expected)refused();
      if(source.publicationIds.length) {
        if(!source.firstWake||existing.length)refused();
        return true;
      }
      if(!existing.length) {
        // The native classification trigger invalidates every fit for this
        // physical target, even one that never used this failed attempt.
        // Freeze the FK parent against new prediction inserts, then lock the
        // existing fit rows. A spent V7 source can keep its verdict in memory
        // and render only diagnostics; other sources refuse existing owners.
        // Repairing images never authorizes replacing either of them.
        await tx.execute(sql`SELECT id FROM polar_analysis_targets WHERE id=${source.targetId} FOR UPDATE NOWAIT`);
        const fits=await tx.execute(sql`SELECT fit.model_id,fit.policy_refresh_model_id,fit.lease_token
          FROM neuralfoil_predictions prediction JOIN progressive_polar_fit_work fit ON fit.prediction_id=prediction.id
          WHERE prediction.target_id=${source.targetId} AND prediction.epoch_id=${source.epochId}::uuid
          ORDER BY fit.prediction_id FOR SHARE OF fit NOWAIT`);
        // A crash can leave complete diagnostic media before queue completion.
        // Retain that mode if the fit owner subsequently leaves; inserting a
        // verdict now would change its profile identity and render it again.
        if(source.firstWake) {
          const [media]=await tx.execute(sql`SELECT 1 FROM result_media
            WHERE result_attempt_id=${source.resultAttemptId}::uuid
              AND starts_with(render_profile_key,${'attempt-media:v1:'+source.resultAttemptId+':'}) LIMIT 1`);
          if(media)return true;
        }
        if(fits.some(row=>row.model_id!==null||row.policy_refresh_model_id!==null||row.lease_token!==null)) {
          if(source.firstWake) return true;
          throw new RetainedFailedFastMediaRefusal("Retained failed FAST classification deferred: current display or fit owner requires separate review");
        }
        const rows=await refreshPolarClassificationsForJob(tx,source.airfoilId,source.revisionId,source.jobId);
        if(rows.length!==1||!['needs_urans','rejected'].includes(rows[0].state))refused();
      }
      const [post]=await tx.execute(sql`SELECT state FROM result_classifications WHERE result_attempt_id=${source.resultAttemptId}::uuid`);
      if(post?.state!==expected)refused();
      return false;
    });
    await opts.heartbeat();
    const recovery={sql:opts.sql,engine:opts.engine,
      target:{resultId:source.resultId,resultAttemptId:source.resultAttemptId,expectedClassification:expected},
      ...(unclassifiedFirstWake ? {unclassifiedFirstWake:true as const} : {}),
      repairFence:{id:claim.id,claimToken,evidenceSignature:claim.evidenceSignature},
      beforeWrite:async(tx:DB)=>{await guard(tx);},heartbeat:opts.heartbeat};
    const preview=await recoverUnselectedAttemptMedia({...recovery,mode:'dry-run'});
    const applied=await recoverUnselectedAttemptMedia({...recovery,mode:'apply',expectedSignature:preview.plan.signature,
      // beforeWrite already holds every exact source/verdict/claim fence on
      // this transaction. Persist media and completion together; a second
      // post-commit NOWAIT acquisition could strand a successful last attempt.
      completeRepair:async(tx:DB)=>{
        const done=await tx.execute(sql`UPDATE result_media_repairs SET state='done',claim_token=NULL,claimed_at=NULL,claim_expires_at=NULL,
          completed_at=clock_timestamp(),downstream_finalized_at=clock_timestamp(),last_error=NULL,"updatedAt"=clock_timestamp()
          WHERE id=${claim.id}::uuid AND state='running' AND claim_token=${claim.claimToken}::uuid
            AND evidence_signature=${claim.evidenceSignature} AND result_id=${source.resultId}::uuid
            AND result_attempt_id=${source.resultAttemptId}::uuid AND selected_recovery_receipt_id IS NULL
            AND claim_expires_at>clock_timestamp() RETURNING id`);
        if(done.length!==1)refused();
      }});
    return applied.media.length;
    },[source.resultAttemptId]);
  } catch(error) {
    if(error instanceof RetainedFailedFastMediaRefusal)throw error;
    refused(); // Never persist provider, SQL, paths or credential-bearing errors.
  }
}
