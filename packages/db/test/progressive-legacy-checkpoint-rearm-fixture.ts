import { randomUUID, randomInt, createHash } from "node:crypto";
import { Readable } from "node:stream";
import { gzipSync } from "node:zlib";
import { sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { crc32c } from "../../core/src/result-history-storage";
import type { DB } from "../src/client";
import { analysisContentHash } from "../src/analysis-target";
import { simulationSetupSignature, type SimulationSetupSnapshot } from "../src/simulation-setup";
import { projectSignedProgressivePoint } from "../src/progressive-remote-point-projection";
import { sealProgressiveRemoteExecution } from "../src/progressive-remote-execution";
import { readProgressiveReportArchiveText, reportTextIdentity } from "../src/progressive-report-archive";
import { installProgressiveReportArchiveReader } from "../src/progressive-report-reader";
import { rearmUnusedProgressiveCheckpoint } from "../src/progressive-unused-checkpoint-rearm";
import { LEGACY_CHECKPOINT_REARM, type CanonicalCheckpointDeployment, type LegacyCheckpointLiveRequest } from "../src/progressive-legacy-checkpoint-rearm";
import { claimProgressiveCfdUnit } from "../src/progressive-cfd";

type Row = Record<string, any>;
const h = (b: Buffer) => createHash("sha256").update(b).digest("hex");
export const legacyScenarios = ["positive", "rollback", "replayed-live-proof", "changed-deployment", "missing-live-proof",
  "corrupt-member", "replayed-archive-aad", "changed-generation", "source-owner-changed", "accepted-history",
  "newer-claim", "diagnostic-has-work", "different-destination", "extra-diagnostic", "archive-row-only", "lost-live-lease", "wrong-canonical-result", "changed-member-set", "active-sibling", "unrestored-proof", "changed-stop-epoch", "changed-terminal-counter",
  "single-terminal", "sparse-terminal-only", "newer-progress", "extra-child-report", "terminal-drift", "wrong-canonical-setup",
  "changed-setup-values", "missing-setup-proof", "bad-worker-setup-id", "setup-catalog-drift",
  "wrong-archive-attempt", "wrong-archive-result", "wrong-archive-artifact"] as const;
export type LegacyScenario = typeof legacyScenarios[number];

export function readCheckpointRearmSettings(db: DB) {
  return db.execute<{ name: string; setting: string }>(sql`SELECT name,setting FROM pg_settings
    WHERE name IN ('statement_timeout','lock_timeout','jit','join_collapse_limit','from_collapse_limit') ORDER BY name`);
}

/** Called inside an outer rollback transaction by the existing rearm suite.
 * Uses real immutable public report catalogs, actual gzip/CRC/member readers,
 * and normal claim persistence. Only object transport and the authenticated
 * native lock lease are isolated test adapters; their identities are unique. */
export async function verifyLegacyCheckpointRecovery(db: DB, ctx: Row, scenario: LegacyScenario) {
  const { id, chosen, request, scope, stop, confirmation, recipe: oldRecipe } = ctx;
  const callerSettings = await readCheckpointRearmSettings(db);
  const recoverySettings = callerSettings.map(s => ({ ...s, setting: s.name === "statement_timeout"
    ? String(Math.min(Number(s.setting) || 15_000, 15_000)) : s.name === "lock_timeout"
    ? String(Math.min(Number(s.setting) || 2_000, 2_000)) : s.name === "jit" ? "off" : "1" }));
  type Settings = Awaited<ReturnType<typeof readCheckpointRearmSettings>>;
  const restoredSettings: Promise<Settings>[] = [], guardedSettings: Promise<Settings>[] = [];
  const observeSettings = (observations: Promise<Settings>[]) => {
    const observed = Promise.resolve(readCheckpointRearmSettings(db));
    observations.push(observed);
    return observed;
  };
  const instanceId=randomUUID();
  await db.execute(sql`UPDATE registered_remote_solvers SET instance_id=${instanceId} WHERE id=${id.solver}::uuid`);
  const insert = (table: string, value: Row) => ctx.insert(table,value,db);
  await db.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
    SELECT * FROM progressive_remote_reports WITH NO DATA`);
  const firstJob = randomUUID(), firstRaw = randomUUID(), firstRevision = randomUUID();
  const sourceRecipe = { ...oldRecipe, selection: { solver: "pimpleFoam", reason: "bounded_needs_urans_recovery" } };
  const firstRecipe = { ...oldRecipe, selection: { solver: "simpleFoam", reason: "low_mach_with_sonic_margin" } };
  const sourceRecipeId = analysisContentHash({ sourceRevisionId: id.revision, recipe: sourceRecipe });
  const firstRecipeId = analysisContentHash({ sourceRevisionId: id.revision, recipe: firstRecipe });
  const runtime = { family: "openfoam", distribution: "opencfd", version: "2606", numerics_revision: "2",
    adapter_contract_version: 1, build_id: "isolated-legacy-reader", application_source_sha256: "c".repeat(64) };
  const logical = { family: runtime.family, distribution: runtime.distribution, version: runtime.version,
    numerics_revision: runtime.numerics_revision, adapter_contract_version: runtime.adapter_contract_version };
  const deployment: CanonicalCheckpointDeployment = { sourceRevision: "d".repeat(40), sourceIdentitySha256: "e".repeat(64),
    workerContainerId: "f".repeat(64), workerImageId: "sha256:"+"a".repeat(64), workerStartedAt: "2026-01-01T00:00:00Z", engine: runtime };
  const sourceCase = "c1_u90", transient = "transient_a5", failedCase = sourceCase+"_a0";
  const destinationError = `FileNotFoundError: [Errno 2] No such file or directory: '/data/airfoilfoam/jobs/${id.failedJob}/cases/${failedCase}/transient'`;
  const point = (error: string | null, seconds: number, regime: "rans" | "urans", slug: string): Row => ({
    aoa_deg:0,case_slug:slug,cl:0.5,cd:0.02,cm:-0.01,converged:regime==="rans",unsteady:regime==="urans",
    first_order_fallback:false,fidelity:regime==="urans"?"urans_full":"rans",error,solver_active_seconds:seconds,
    failure_disposition:error?(seconds===0?"infrastructure":"hard_solver"):"none",engine:runtime,
    method_key:regime==="urans"||seconds===0?"openfoam.urans":"openfoam.rans",quality_warnings:[],images:{},video:{},
    continuation_transient_subdir:regime==="urans"?transient:null,
    force_history:regime==="urans"?{t:[0,0.1,0.2],cl:[0.5,0.5,0.5],cd:[0.02,0.02,0.02],cm:[-0.01,-0.01,-0.01],samples:3}:null,
    steady_history:null,frame_track:null,
  });
  const originals = [
    {job:firstJob,token:id.older,raw:firstRaw,seconds:12,remaining:43200,recipe:firstRecipeId,revision:firstRevision,
      point:point(null,12,"rans",sourceCase),state:"completed"},
    {job:id.sourceJob,token:id.source,raw:id.raw,seconds:300,remaining:43188,recipe:sourceRecipeId,revision:id.executionRevision,
      point:point("stopped by the wall-clock budget guard",300,"urans",sourceCase),state:"failed"},
    {job:id.failedJob,token:id.failed,raw:randomUUID(),seconds:0,remaining:43200,recipe:sourceRecipeId,revision:id.executionRevision,
      point:point(destinationError,0,"rans",failedCase),state:"failed"},
  ];
  await db.execute(sql`UPDATE progressive_cfd_units SET active_seconds=312,recipe=${JSON.stringify(firstRecipe)}::jsonb`);
  await db.execute(sql`UPDATE progressive_cfd_execution_recipes SET id=${sourceRecipeId},recipe=${JSON.stringify(sourceRecipe)}::jsonb`);
  await insert("progressive_cfd_execution_recipes",{id:firstRecipeId,source_revision_id:id.revision,execution_revision_id:firstRevision,recipe:firstRecipe});
  const setupSnapshot = { preset:{id:randomUUID(),slug:"isolated-source",name:"Source setup",enabled:true,
    legacyBoundaryConditionId:randomUUID()}, flowState:{mediumId:randomUUID(),speedMps:90,density:1.2},
    solver:{flowSolverFamily:"pimpleFoam",transientMaxCourant:0.2}, output:{writeImages:true},
    mesh:{nSurface:120}, engine:logical };
  const setupSignature = simulationSetupSignature(setupSnapshot as unknown as SimulationSetupSnapshot);
  await insert("simulation_preset_revisions",{id:id.executionRevision,preset_id:setupSnapshot.preset.id,
    signature_hash:setupSignature,snapshot:setupSnapshot});
  const workerRevision = randomUUID();
  const workerSnapshot = {...setupSnapshot,preset:{...setupSnapshot.preset,id:randomUUID(),slug:"isolated-local",
    legacyBoundaryConditionId:randomUUID(),enabled:false},flowState:{...setupSnapshot.flowState,mediumId:randomUUID()}};
  const planId = randomUUID();
  await db.execute(sql`DELETE FROM progressive_remote_dispatches`);
  let firstSignature = "";
  const objects = new Map<string,Buffer>();
  const terminals = new Map<string,Row>();
  const archiveReport = async (report: Row) => {
    const signatureReport=analysisContentHash(report);
    await insert("progressive_remote_reports",{sim_job_id:report.executionId,sequence:report.sequence,content_signature:signatureReport,report});
    const [stored]=await db.execute(sql`SELECT report::text AS text FROM progressive_remote_reports
      WHERE sim_job_id=${report.executionId}::uuid AND sequence=${report.sequence}`);
    const text=String(stored.text), proof=reportTextIdentity(text), bundle=randomUUID(), key=`isolated/${bundle}.jsonl.gz`;
    const metadata={kind:"report",sourceKind:"remote",executionId:report.executionId,sequence:report.sequence,contentSignature:signatureReport,
      reportSha256:proof.sha256,reportByteSize:proof.byteSize};
    const bytes=gzipSync(JSON.stringify(metadata).slice(0,-1)+',"report":'+text+"}\n");
    objects.set(key,bytes);
    await db.execute(sql`INSERT INTO public.progressive_report_archive_bundles
      (id,source_kind,sim_job_id,bucket,object_key,generation,stored_sha256,stored_byte_size,crc32c,member_count,first_sequence,last_sequence,verified_at)
      VALUES (${bundle}::uuid,'remote',${report.executionId}::uuid,'isolated-legacy',${key},'12345678901234567',${h(bytes)},${bytes.length},${crc32c(bytes)},1,${report.sequence},${report.sequence},clock_timestamp())`);
    await db.execute(sql`INSERT INTO public.progressive_report_archive_members
      (bundle_id,source_kind,sim_job_id,sequence,member_kind,content_signature,report_sha256,report_byte_size)
      VALUES (${bundle}::uuid,'remote',${report.executionId}::uuid,${report.sequence},'report',${signatureReport},${proof.sha256},${proof.byteSize})`);
    await db.execute(sql`UPDATE progressive_remote_reports SET report=public.progressive_report_compact_header(report),
      archive_bundle_id=${bundle}::uuid,archived_at=clock_timestamp()
      WHERE sim_job_id=${report.executionId}::uuid AND sequence=${report.sequence}`);
  };
  const progress = (report: Row, sequence: number) => ({...report,sequence,
    status:{...report.status,state:"running",completed_cases:0},result:null,stopProof:null});
  for (const [index,item] of originals.entries()) {
    const req = request(item.job,item.remaining,index===2);
    req.expected_engine=logical;req.solver={...req.solver,flow_solver_family:index===0?"simpleFoam":"pimpleFoam",
      force_transient:index!==0,transient_fallback:index!==0};
    if(index===0) delete req.solver.urans_fidelity;
    const owned = {...scope(item.job,item.token,item.remaining,index===2),recipeId:item.recipe};
    const promiseId=randomUUID();
    await insert("sync_sweep_promises",{id:promiseId,registered_solver_id:id.solver,status:"cancelled"});
    const envelope=sealProgressiveRemoteExecution({solverId:id.solver,promiseId,request:req,scope:owned});
    const job={id:item.job,engine_job_id:item.job,campaign_id:id.campaign,parent_job_id:index===0?null:originals[index-1].job,
      airfoil_id:id.airfoil,simulation_preset_revision_id:item.revision,status:index===0?"done":"failed",engine_state:item.state,
      ingestedAt:"2026-01-07T00:00:00Z",completed_cases:1,error:index===0?null:"All cases failed",
      request_payload:{engineRequest:req,progressive:owned}};
    if(index===0) await insert("sim_jobs",job);
    else await db.execute(sql`UPDATE sim_jobs SET parent_job_id=${job.parent_job_id}::uuid,completed_cases=1,error='All cases failed',
      request_payload=${JSON.stringify(job.request_payload)}::jsonb WHERE id=${item.job}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_attempts SET sim_job_id=${item.job}::uuid,active_seconds=${item.seconds},
      execution_recipe_id=${item.recipe} WHERE token=${item.token}::uuid`);
    if(index===0) await insert("progressive_cfd_execution_stops",{sim_job_id:item.job,engine_job_id:item.job,
      epoch_id:id.epoch,proof:stop(item.job),proof_signature:analysisContentHash(stop(item.job))});
    await insert("progressive_remote_dispatches",{sim_job_id:item.job,solver_id:id.solver,promise_id:promiseId,envelope,content_signature:envelope.contentSignature});
    const polar={chord:1,speed:90,reynolds:1000000,mach:0.2,points:[item.point],attempts:[]};
    const projected=projectSignedProgressivePoint(item.point as any,polar,envelope,runtime,3);
    const signature=analysisContentHash(projected.evidencePayload);
    if(index===0) firstSignature=signature;
    const raw={id:item.raw,sim_job_id:item.job,engine_job_id:item.job,airfoil_id:id.airfoil,
      simulation_preset_revision_id:item.revision,engine_case_slug:item.point.case_slug,aoa_deg:0,
      status:index===0?"done":"failed",valid_for_polar:index===0,regime:projected.regime,
      error:item.point.error,evidence_payload:projected.evidencePayload};
    if(index===1){
      await db.execute(sql`UPDATE result_attempts SET result_id=${id.raw}::uuid,error=${raw.error},evidence_payload=${JSON.stringify(raw.evidence_payload)}::jsonb
        WHERE id=${id.raw}::uuid`);
      await db.execute(sql`UPDATE progressive_cfd_evidence SET evidence_signature=${signature} WHERE attempt_token=${id.source}::uuid`);
      await db.execute(sql`UPDATE progressive_cfd_budget_extensions SET source_evidence_signature=${signature},
        policy_version='progressive-precise-budget-legacy-recovery-v1'`);
    } else {
      await insert("result_attempts",raw);
      await insert("progressive_cfd_evidence",{attempt_token:item.token,result_attempt_id:item.raw,evidence_signature:signature});
    }
    if(index===0) await insert("result_classifications",{id:randomUUID(),result_attempt_id:firstRaw,state:"needs_urans"});
    if(index===1) await insert("progressive_cfd_recovery_plans",{id:planId,unit_id:id.unit,ordinal:1,reason:"needs_urans",
      parent_job_id:firstJob,parent_attempt_token:id.older,diagnostic_attempt_id:firstRaw,
      diagnostic_signature:firstSignature,recipe:sourceRecipe});
    const sequence = scenario === "single-terminal" ? 1 : randomInt(100,10000);
    const report={version:1,solverId:id.solver,promiseId,executionId:item.job,assignmentSignature:envelope.contentSignature,sequence,
      status:{job_id:item.job,state:item.state,total_cases:1,completed_cases:1,engine:runtime},
      result:{job_id:item.job,state:item.state,engine:runtime,mesh_recovery_version:3,polars:[polar]},stopProof:stop(item.job)};
    terminals.set(item.job,report);
    if(scenario !== "single-terminal" && (index === 0 || (index === 1 && scenario !== "sparse-terminal-only") || scenario === "extra-child-report"))
      await archiveReport(progress(report,sequence-7));
    await archiveReport(report);
    if(scenario === "newer-progress" && index === 1) await archiveReport(progress(report,sequence+11));
  }
  await insert("progressive_cfd_recovery_claims",{attempt_token:id.source,recovery_plan_id:planId});
  const upload=randomUUID(),artifact=randomUUID(),archive=randomUUID(),blob=randomUUID();
  const archiveFields={bucket:"isolated-ordinary",object_key:"solver-evidence/v1/sha256/aa/"+"a".repeat(64)+".tar.zst",
    generation:"1793123873666597",crc32c:"AAAAAA=="};
  await insert("solver_evidence_artifacts",{id:artifact,result_attempt_id:id.raw,result_id:id.raw,sim_job_id:id.sourceJob,
    engine_job_id:id.sourceJob,engine_case_slug:sourceCase,kind:"engine_bundle",mime_type:"application/zstd",sha256:"a".repeat(64),byte_size:123,
    metadata:{evidenceBase:"a0/evidence",manifestSha256:"b".repeat(64),manifestByteSize:456}});
  await insert("solver_evidence_blobs",{id:blob,...archiveFields,backend:"gcs",compression:"zstd",mime_type:"application/zstd",sha256:"a".repeat(64),byte_size:123,
    uncompressed_tar_sha256:"c".repeat(64),uncompressed_tar_byte_size:789,verifiedAt:"2026-01-07T00:00:00Z"});
  await insert("solver_evidence_archives",{id:archive,result_attempt_id:id.raw,result_id:id.raw,source_artifact_id:artifact,blob_id:blob,state:"current"});
  const [dispatch]=await db.execute(sql`SELECT promise_id FROM progressive_remote_dispatches WHERE sim_job_id=${id.sourceJob}::uuid`);
  await insert("sync_brokered_evidence_uploads",{id:upload,...archiveFields,solver_id:id.solver,source_instance_id:instanceId,promise_id:dispatch.promise_id,
    engine_job_id:id.sourceJob,engine_case_slug:sourceCase,remote_result_attempt_id:randomUUID(),remote_result_id:randomUUID(),canonical_result_id:id.raw,canonical_result_attempt_id:id.raw,canonical_artifact_id:artifact,
    state:"bound",stored_sha256:"a".repeat(64),stored_byte_size:123,tar_sha256:"c".repeat(64),tar_byte_size:789,
    manifest_sha256:"b".repeat(64),manifest_byte_size:456,bundled_file_count:3,verified_at:"2026-01-07T00:00:00Z",bound_at:"2026-01-07T00:00:00Z"});
  const selection={...chosen,recoveryKind:LEGACY_CHECKPOINT_REARM,expectedDeployment:deployment,expectedOrdinaryMemberSetSha256:"9".repeat(64)};
  const [allocation]=await db.execute(sql`SELECT source_evidence_signature FROM progressive_cfd_budget_extensions`);
  const manual={...confirmation,checkedAt:new Date().toISOString(),sourceSolverId:id.solver,
    sourceEvidenceSignature:allocation.source_evidence_signature,readerBuildId:runtime.build_id};
  let released: string[]=[];
  const verifier=vi.fn(async (q: LegacyCheckpointLiveRequest) => {
    // Live proof runs after preparation and before the mutation transaction.
    await observeSettings(restoredSettings);
    const response={version:1,kind:"ordinary-archive-local-usability",state:"already-present",nonce:q.nonce,checkedAt:new Date().toISOString(),deployment:q.expectedDeployment,
      source:{solverId:id.solver,jobId:id.sourceJob,resultAttemptId:q.ordinaryArchive.sourceResultAttemptId,canonicalResultAttemptId:id.raw,sourceInstanceId:instanceId,setupRevisionId:workerRevision,
        canonicalSetup:q.canonicalSetup,setupSnapshotSha256:analysisContentHash(workerSnapshot),assignmentSignature:"",caseSlug:sourceCase,evidenceBase:"a0/evidence",transientSubdir:transient,
        restoredArchivePath:`/data/airfoilfoam/jobs/${id.sourceJob}/cases/${sourceCase}/a0/evidence/engine_evidence.tar.zst`,
        manifestPostPath:`/data/airfoilfoam/jobs/${id.sourceJob}/cases/${sourceCase}/${transient}`},archive:q.ordinaryArchive,
      verification:{...q.ordinaryArchive,memberSetSha256:q.ordinaryArchive.memberSetSha256,sourceRequestSha256:"",
        checkpointReader:"stage_continuation_case",stagedTransientSubdir:"transient",ranCfd:false,missingMemberCount:0,
        authenticatedMemberCount:q.ordinaryArchive.bundledFileCount+1,sourceRequestFileSha256:"7".repeat(64),transientStart:600,resumeFrom:600.5},owner:{jobs:{device:1,inode:10},job:{device:1,inode:11},lock:{device:1,inode:12}},proofRef:"isolated:live-readback"};
    const [source]=await db.execute(sql`SELECT j.request_payload->'engineRequest' AS request,d.content_signature
      FROM sim_jobs j JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id WHERE j.id=${id.sourceJob}::uuid`);
    response.source.assignmentSignature=String(source.content_signature);
    response.verification.sourceRequestSha256=analysisContentHash(source.request);
    if(scenario==="terminal-drift") {
      const terminal=terminals.get(id.sourceJob)!;
      await archiveReport({...terminal,sequence:Number(terminal.sequence)+1});
    }
    if(scenario==="setup-catalog-drift") await db.execute(sql`UPDATE simulation_preset_revisions
      SET snapshot=jsonb_set(snapshot,'{solver,transientMaxCourant}','0.4'::jsonb) WHERE id=${id.executionRevision}::uuid`);
    if(scenario==="wrong-canonical-setup")response.source.canonicalSetup={...q.canonicalSetup,revisionId:randomUUID()};
    if(scenario==="changed-setup-values")response.source.canonicalSetup={...q.canonicalSetup,snapshotSha256:"0".repeat(64)};
    if(scenario==="missing-setup-proof")delete (response.source as Row).canonicalSetup;
    if(scenario==="bad-worker-setup-id")(response.source as Row).setupRevisionId="not-a-revision";
    if(scenario==="unrestored-proof")response.state="verified-only";
    if(scenario==="wrong-canonical-result")response.source.canonicalResultAttemptId=randomUUID();
    if(scenario==="changed-member-set")response.verification.memberSetSha256="0".repeat(64);
    if(scenario==="replayed-live-proof")response.nonce=randomUUID();
    if(scenario==="changed-deployment")response.deployment={...response.deployment,sourceIdentitySha256:"0".repeat(64)};
    return {proof:response,assertActive:()=>{if(scenario==="lost-live-lease")throw new Error("isolated lost native lease");},release:async(outcome:"committed"|"refused")=>{released.push(outcome);}};
  });
  const read=vi.fn(async (identity: Parameters<typeof readProgressiveReportArchiveText>[1]) => {
    // The real multiway custody queries and canonical archive reads must share
    // bounded planning/timeout settings, even before the admission lock.
    await observeSettings(guardedSettings);
    const bytes=objects.get(identity.objectKey)!;
    const body=scenario==="corrupt-member"?Buffer.from(bytes.subarray(0,bytes.length-1)):bytes;
    return readProgressiveReportArchiveText(Readable.from([body]),scenario==="replayed-archive-aad"
      ?{...identity,executionId:randomUUID()}:identity);
  });
  installProgressiveReportArchiveReader({read});
  try {
    if(scenario==="changed-stop-epoch")await db.execute(sql`UPDATE progressive_cfd_execution_stops SET epoch_id=${randomUUID()}::uuid WHERE sim_job_id=${firstJob}::uuid`);
    if(scenario==="changed-terminal-counter")await db.execute(sql`UPDATE sim_jobs SET completed_cases=2 WHERE id=${id.failedJob}::uuid`);
    if(scenario==="changed-generation")await db.execute(sql`UPDATE sync_brokered_evidence_uploads SET generation='9'`);
    if(scenario==="wrong-archive-attempt")await db.execute(sql`UPDATE solver_evidence_archives SET result_attempt_id=${randomUUID()}::uuid`);
    if(scenario==="wrong-archive-result")await db.execute(sql`UPDATE solver_evidence_archives SET result_id=${randomUUID()}::uuid`);
    if(scenario==="wrong-archive-artifact")await db.execute(sql`UPDATE solver_evidence_archives SET source_artifact_id=${randomUUID()}::uuid`);
    if(scenario==="source-owner-changed")await db.execute(sql`UPDATE progressive_remote_dispatches SET solver_id=${randomUUID()}::uuid WHERE sim_job_id=${id.sourceJob}::uuid`);
    if(scenario==="accepted-history")await db.execute(sql`UPDATE result_classifications SET state='accepted'`);
    if(scenario==="newer-claim")await db.execute(sql`UPDATE progressive_cfd_units SET attempts=4`);
    if(scenario==="diagnostic-has-work")await db.execute(sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE token=${id.failed}::uuid`);
    if(scenario==="different-destination")await db.execute(sql`UPDATE result_attempts SET evidence_payload=jsonb_set(evidence_payload,'{error}','"different error"') WHERE sim_job_id=${id.failedJob}::uuid`);
    if(scenario==="extra-diagnostic")await insert("result_attempts",{id:randomUUID(),sim_job_id:id.failedJob});
    if(scenario==="archive-row-only")installProgressiveReportArchiveReader(null);
    if(scenario==="active-sibling")await insert("progressive_cfd_units",{id:randomUUID(),work_id:id.work,aoa_deg:0,state:"leased",lease_token:randomUUID()});
    const preview=async()=>{
      try { return await rearmUnusedProgressiveCheckpoint(db,selection); }
      finally { await observeSettings(restoredSettings); }
    };
    const refusing=["corrupt-member","replayed-archive-aad","changed-generation","source-owner-changed","accepted-history","newer-claim","diagnostic-has-work","different-destination","extra-diagnostic","archive-row-only","active-sibling","changed-stop-epoch","changed-terminal-counter","newer-progress","extra-child-report",
      "wrong-archive-attempt","wrong-archive-result","wrong-archive-artifact"].includes(scenario);
    if(refusing){
      await expect(preview()).rejects.toThrow(scenario.startsWith("wrong-archive-") ? /exact ordinary bound GCS custody/ : undefined);
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_budget_extensions`)).toEqual([{state:"exhausted"}]);
      return;
    }
    const preserve=async()=>Promise.all(["progressive_cfd_attempts","sim_jobs","result_attempts","progressive_cfd_evidence",
      "progressive_remote_reports","progressive_remote_dispatches","progressive_cfd_execution_stops","progressive_cfd_execution_recipes",
      "solver_evidence_artifacts","solver_evidence_archives","solver_evidence_blobs","sync_brokered_evidence_uploads","simulation_preset_revisions"]
      .map(table=>db.execute(sql`SELECT to_jsonb(e) AS row FROM ${sql.identifier(table)} e ORDER BY to_jsonb(e)::text`)));
    const before=await preserve();
    const result=await preview();
    expect(result).toMatchObject({outcome:"eligible",remainingActiveSeconds:43200,checkpointUsabilityVerified:false});
    expect(read).toHaveBeenCalled();
    const apply=async()=>{
      try { return await rearmUnusedProgressiveCheckpoint(db,selection,{apply:true,manifest:result.manifest,checkpoint:manual,
        ...(scenario==="missing-live-proof"?{}:{verifyLegacyCheckpoint:verifier})}); }
      finally { await observeSettings(restoredSettings); }
    };
    if(["replayed-live-proof","changed-deployment","missing-live-proof","lost-live-lease", "wrong-canonical-result", "changed-member-set", "active-sibling", "unrestored-proof", "terminal-drift", "wrong-canonical-setup", "changed-setup-values",
      "missing-setup-proof", "bad-worker-setup-id", "setup-catalog-drift"].includes(scenario)){
      await expect(apply()).rejects.toThrow();
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_budget_extensions`)).toEqual([{state:"exhausted"}]);
      expect(await db.execute(sql`SELECT attempts,active_seconds FROM progressive_cfd_units WHERE id=${id.unit}::uuid`))
        .toEqual([{attempts:3,active_seconds:312}]);
      return;
    }
    if(scenario==="rollback"){
      await db.execute(sql`CREATE FUNCTION refuse_legacy_rearm() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'legacy rollback proof'; END $$`);
      await db.execute(sql`CREATE TRIGGER refuse_legacy_rearm BEFORE UPDATE ON progressive_work FOR EACH ROW EXECUTE FUNCTION refuse_legacy_rearm()`);
      await expect(apply()).rejects.toThrow(/legacy rollback proof/);
      expect(released).toEqual(["refused"]);
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_budget_extensions`)).toEqual([{state:"exhausted"}]);
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_units WHERE id=${id.unit}::uuid`)).toEqual([{state:"gap"}]);return;
    }
    const applied=await apply();
    expect(applied.outcome).toBe("rearmed");expect(released).toEqual(["committed"]);
    expect(workerRevision).not.toBe(id.executionRevision);
    expect(verifier.mock.calls[0][0].canonicalSetup).toEqual({revisionId:id.executionRevision,
      signatureHash:setupSignature,snapshotSha256:analysisContentHash(setupSnapshot)});
    expect(applied).toMatchObject({authenticatedLiveProof:{source:{setupRevisionId:workerRevision,
      canonicalSetup:{revisionId:id.executionRevision},setupSnapshotSha256:analysisContentHash(workerSnapshot)}}});
    expect(await preserve()).toEqual(before);
    expect((await apply()).outcome).toBe("already_rearmed");
    const [unit]=await db.execute(sql`SELECT attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units WHERE id=${id.unit}::uuid`);
    expect(unit).toEqual({attempts:3,active_seconds:312,active_budget_seconds:43200});
    await db.execute(sql`UPDATE sim_campaigns SET status='active'`);
    const fast=randomUUID();
    await insert("progressive_work",{id:fast,generation_id:id.generation,target_id:ctx.target,stage:2,state:"complete"});
    await insert("progressive_cfd_units",{id:randomUUID(),work_id:fast,state:"complete",purpose:"initial",aoa_deg:0});
    const input={owner:"isolated-legacy",leaseSeconds:120,solverBudgetVersion:2,localTimeStepVersion:1};
    expect(await claimProgressiveCfdUnit(db,input)).toBeNull();
    const lease=await claimProgressiveCfdUnit(db,{...input,remoteSolverId:id.solver});
    expect(lease).toMatchObject({id:id.unit,stage:3,remainingActiveSeconds:43200,budgetExtension:{sourceResultAttemptId:id.raw,engineJobId:id.sourceJob}});
    expect([id.older,id.source,id.failed]).not.toContain(lease!.token);
    expect(await db.execute(sql`SELECT state FROM result_classifications WHERE result_attempt_id=${firstRaw}::uuid`)).toEqual([{state:"needs_urans"}]);
    await expect(apply()).rejects.toThrow();
  } finally {
    installProgressiveReportArchiveReader(null);
    // Keep these assertions outside expected product refusals so a settings
    // failure cannot satisfy a deliberately broad rejects.toThrow assertion.
    for (const observed of restoredSettings) expect(await observed).toEqual(callerSettings);
    for (const observed of guardedSettings) expect(await observed).toEqual(recoverySettings);
  }
}
