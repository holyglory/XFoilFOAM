import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import { execFile, execFileSync, spawnSync } from "node:child_process";
import { promisify } from "node:util";
import { mkdtemp, mkdir, readFile, rm, writeFile, utimes } from "node:fs/promises";
import { existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { compileFunction } from "node:vm";
import { retentionTick, resetRetentionMemory, stripTerminalJobs, DEFAULT_STRIP_MIN_AGE_MS } from "../src/retention";
import { createRequire } from "node:module";
import { preflightProgressiveArchive } from "../src/progressive-archive-reclaim";
import {
  installProgressiveArchiveReadbackReader,
  recheckDeferredProgressiveArchive,
} from "../src/progressive-archive-readback-retry";
import { archiveReportFixture } from "../../../packages/db/test-support/progressive-report-archive-fixture";
import { afterAll, afterEach, expect, it, vi } from "vitest";
import {
  canonicalAnalysisJson,
  createClient,
  analysisContentHash,
  readProgressiveCancelledPartialAuthority,
  syncApiSettings,
  signProgressiveEvidenceCustodyReceipt,
  sealProgressiveRemoteExecution,
  validateProgressiveRemoteReport,
  type DB,
  type ProgressiveEvidenceCustodyReceipt,
} from "@aerodb/db";
import { EngineError, OPENCFD_2606_ENGINE, type EngineClient, type JobResult, type Polar, type PolarPoint } from "@aerodb/engine-client";
import type { FrameImageCustodyReceipt } from "@aerodb/core/frame-image-custody";
import { sql } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { CHECKPOINT_RETENTION_CAPABILITY, CHECKPOINT_RETENTION_HEADER } from "@aerodb/db/progressive-checkpoint-authority";
import {
  CLOSED_WORKING_FILE_REVERIFICATION_OWNERS,
  type ClosedProgressiveBackend,
  type ClosedProgressiveReclaimResponse,
  ClosedWorkerRetentionBusy,
  closedProgressiveJob,
  closedProgressiveFirstAttemptIndexesReady,
  closedProgressiveFirstAttemptQuery,
  registerClosedWorkingFileRead,
  registeredMediaIds,
  reverifyClosedWorkingFileRead,
  stripClosedProgressiveJobs,
  withClosedWorkerRetentionLease,
  withClosedProgressiveArchiveAdmissionRetry,
} from "../src/closed-progressive-retention";
import { ArchiveAdmissionBusy } from "../src/registered-retention-owner";
import {
  knownTerminalRankForeignOwner,
  normalizedTerminalRankIndexExpression,
  terminalRankInventoryIndexes,
  terminalRankReferenceIndexes,
  rankIndexBuildWindow,
} from "../src/terminal-rank-reference-contracts";
import {
  heldUnpackedCustody,
  type HeldUnpackedCustodyInput,
  type HeldUnpackedScope,
  type HeldUnpackedRemoved,
} from "../src/held-unpacked-custody";
import { runHeldUnpackedPeer } from "../src/held-unpacked-peer";
import { progressiveReportedPointSignature } from "@aerodb/db/progressive-remote-report";
import {
  installProgressiveReportArchiveReader,
  readProgressiveReport,
} from "@aerodb/db/progressive-report-reader";
import { retireCancelledWorkers, retireClosedWorkerJob, retireNextWorkerJob, retireUnstartedWorkers } from "../src/worker-retirement";
import { workerRetentionTiming } from "../src/worker-retirement-diagnostics";
import { workerOriginalMediaSource, workerOriginalMediaSources } from "../src/original-media-custody-client";
import { retireLegacyClosedRansJob } from "../src/legacy-closed-rans-retirement";
import {
  applyLegacyClosedRansList,
  legacyRansScopeSha256,
  prepareLegacyClosedRansList,
} from "../src/legacy-closed-rans-list-retirement";
import { databaseUrl } from "../../../packages/db/src/env";
import { prepareClosedProgressiveFirstAttemptIndexes } from "@aerodb/db/online-partial-indexes";
import { retireCancelledPartialJob } from "../src/cancelled-partial-retirement";
import { findNextClosedWorkingFileReverification } from "../src/closed-working-file-reverification-lane";
import { HUB_TIME_PREVIEW_JOB,HubTimePreviewRefused,hubTimePreviewCommand,readHubTimePreviewScope,previewHubProgressiveTimeDuplicates } from "../src/hub-progressive-time-preview";

const client = createClient();
afterAll(() => client.sql.end());

it("previews exact HUB archived time duplicates read-only through migrated PG and native full restore", async () => {
  const volume=await mkdtemp(join(tmpdir(),"hub-time-preview-"));
  const repo=fileURLToPath(new URL("../../../",import.meta.url));
  const python=process.env.AIRFOILFOAM_RETENTION_PYTHON || join(repo,".venv/bin/python");
  const bridge=fileURLToPath(new URL("../test-support/hub-time-preview.py",import.meta.url));
  const env={...process.env,PYTHONPATH:join(repo,"src"),PYTHONDONTWRITEBYTECODE:"1"};
  const generated=JSON.parse((await promisify(execFile)(python,["-B",bridge,volume,"prepare"],{env,timeout:20_000,maxBuffer:2*1024*1024})).stdout);
  const schema="hub_time_preview_"+randomUUID().replaceAll("-","");
  const connection=createClient({max:1,connection:{search_path:schema+",public"}});
  const writer=createClient({max:1,connection:{search_path:schema+",public"}});
  const db=connection.db,job="c29af5ef-e8db-4db0-9105-11cc23ab4c0e";
  const epoch=randomUUID(),generation=randomUUID(),campaign=randomUUID(),work=randomUUID(),recipe="b".repeat(64);
  const tables=["sync_api_settings","sim_jobs","progressive_remote_dispatches","progressive_cfd_execution_stops",
    "progressive_cfd_attempts","progressive_cfd_units","progressive_work","progressive_generations",
    "progressive_cfd_evidence","result_attempts","result_classifications","progressive_cfd_budget_extensions",
    "progressive_cfd_recovery_plans","progressive_cfd_recovery_claims","progressive_publication_recovery_claims",
    "progressive_diagnostic_retry_reviews","progressive_publication_recoveries","progressive_ambiguous_rans_retry_authorizations",
    "result_media","field_render_cache","result_media_repairs","result_review_verdicts","sim_urans_requests",
    "sim_urans_verify_queue","sim_precalc_obligation_attempts","solver_evidence_archives","solver_evidence_blobs",
    "solver_evidence_artifacts","solver_evidence_artifact_members"];
  try {
    await client.db.execute(sql`CREATE SCHEMA ${sql.identifier(schema)}`);
    // Actual migrated column names/types, private rows, no canonical fixture
    // registry writes. This catches timestamp/owner-schema discrepancies.
    for (const table of tables) await db.execute(sql`CREATE TABLE ${sql.identifier(table)} AS
      SELECT * FROM public.${sql.identifier(table)} WITH NO DATA`);
    await db.execute(sql`INSERT INTO sync_api_settings(id,remote_solver_enabled) VALUES(1,false)`);
    const progressive={executionContract:"progressive-cfd-v1",executionId:job,epochId:epoch,generationId:generation,
      targetId:"reviewed-target",stage:3,recipeId:recipe,tokens:generated.archives.map((a: {token:string})=>a.token),
      units:generated.archives.map((a: {unitId:string;token:string;alpha:number})=>({unitId:a.unitId,token:a.token,alpha:a.alpha}))};
    await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,campaign_id,status,engine_state,request_payload,"ingestedAt")
      VALUES(${job}::uuid,${job},${campaign}::uuid,'failed','failed',${JSON.stringify({progressive,engineRequest:{execution_id:job}})}::jsonb,now())`);
    await db.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,status)
      VALUES(${generation}::uuid,${epoch}::uuid,${campaign}::uuid,'active')`);
    await db.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage,state)
      VALUES(${work}::uuid,${generation}::uuid,'reviewed-target',3,'pending')`);
    const stopped=(id:string)=>({version:1,job_id:id,execution_stopped:true,producer_stopped:true,namespace_verified:true,
      remaining:[],error:null,fence:"terminal_result",ownership_basis:"recorded_execution_namespace",observed_at:"2026-12-19T00:00:00Z"});
    await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature)
      VALUES(${job}::uuid,${job},${epoch}::uuid,${JSON.stringify(stopped(job))}::jsonb,${analysisContentHash(stopped(job))})`);
    for (const a of generated.archives) {
      await db.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg,state,attempts,active_seconds,active_budget_seconds)
        VALUES(${a.unitId}::uuid,${work}::uuid,${a.alpha},'gap',2,900,900)`);
      await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,status,engine_state)
        VALUES(${a.previousJob}::uuid,${a.previousJob},'failed','failed')`);
      await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature)
        VALUES(${a.previousJob}::uuid,${a.previousJob},${epoch}::uuid,${JSON.stringify(stopped(a.previousJob))}::jsonb,${analysisContentHash(stopped(a.previousJob))})`);
      await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,execution_recipe_id,sim_job_id,outcome,active_seconds,started_at,finished_at)
        VALUES(${a.previousToken}::uuid,${a.unitId}::uuid,${recipe},${a.previousJob}::uuid,'failed',100,now()-interval '2 hours',now()-interval '1 hour'),
          (${a.token}::uuid,${a.unitId}::uuid,${recipe},${job}::uuid,'failed',800,now()-interval '1 hour',now())`);
      await db.execute(sql`INSERT INTO result_attempts(id,result_id,sim_job_id,engine_job_id,engine_case_slug,status,source,regime,aoa_deg)
        VALUES(${a.resultAttemptId}::uuid,${a.resultId}::uuid,${job}::uuid,${job},'c0p05_u166','failed','queued','urans',${a.alpha})`);
      await db.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature)
        VALUES(${a.token}::uuid,${a.resultAttemptId}::uuid,${"d".repeat(64)})`);
      const recovery=randomUUID();
      await db.execute(sql`INSERT INTO progressive_cfd_recovery_plans(id,unit_id,ordinal,parent_attempt_token,parent_job_id,reason)
        VALUES(${recovery}::uuid,${a.unitId}::uuid,1,${a.previousToken}::uuid,${a.previousJob}::uuid,'needs_urans')`);
      await db.execute(sql`INSERT INTO progressive_cfd_recovery_claims(attempt_token,recovery_plan_id) VALUES(${a.token}::uuid,${recovery}::uuid)`);
      const r=a.remote;
      await db.execute(sql`INSERT INTO solver_evidence_blobs(id,backend,bucket,object_key,generation,compression,mime_type,sha256,byte_size,crc32c,
        uncompressed_tar_sha256,uncompressed_tar_byte_size,"verifiedAt") VALUES(${a.blobId}::uuid,'gcs',${r.bucket},${r.objectKey},${r.generation},
          'zstd','application/zstd',${r.storedSha256},${r.storedSize},${r.crc32c},${r.tarSha256},${r.tarSize},now())`);
      await db.execute(sql`INSERT INTO solver_evidence_artifacts(id,result_id,result_attempt_id,kind,storage_key,sha256,byte_size)
        VALUES(${a.sourceArtifactId}::uuid,${a.resultId}::uuid,${a.resultAttemptId}::uuid,'engine_bundle','jobs/source-engine-bundle',${r.storedSha256},${r.storedSize})`);
      await db.execute(sql`INSERT INTO solver_evidence_archives(id,result_id,result_attempt_id,source_artifact_id,blob_id,state)
        VALUES(${a.archiveId}::uuid,${a.resultId}::uuid,${a.resultAttemptId}::uuid,${a.sourceArtifactId}::uuid,${a.blobId}::uuid,'current')`);
      for (const member of a.members) {
        const id=randomUUID();
        await db.execute(sql`INSERT INTO solver_evidence_artifacts(id,result_id,result_attempt_id,kind,storage_key,sha256,byte_size)
          VALUES(${id}::uuid,${a.resultId}::uuid,${a.resultAttemptId}::uuid,${member.kind},
            ${member.kind==="manifest"?a.manifestKey:"jobs/archive-member"},${member.sha256},${member.byteSize})`);
        await db.execute(sql`INSERT INTO solver_evidence_artifact_members(archive_id,artifact_id,member_path)
          VALUES(${a.archiveId}::uuid,${id}::uuid,${member.path})`);
      }
    }
    expect(HUB_TIME_PREVIEW_JOB).toBe(job);
    const program=await readFile(join(repo,"scripts/deploy/preview-hub-progressive-time-duplicates.py"),"utf8");
    const retention=await readFile(join(repo,"src/airfoilfoam/retention.py"),"utf8");
    const command=hubTimePreviewCommand("app-worker-1",program,retention);
    expect(command.slice(0,7)).toEqual(["docker","exec","-i","app-worker-1","python3","-B","-c"]);
    expect(command).toHaveLength(9);
    expect(() => hubTimePreviewCommand("app-worker-1",program+"\n",retention)).toThrow("preview-bundle-drift");
    expect(() => hubTimePreviewCommand("app-worker-1",program,retention.replace("def _full_strip_manifest_members(", "def missing("))).toThrow("preview-bundle-drift");
    const nativeCommand=(fault="")=>[python,"-B",bridge,volume,"preview",fault,command[7]!,
      command[8]!+(fault==="mapper-drift"?"\n":"")];
    const preview=(fault="",signal=AbortSignal.timeout(30_000))=>previewHubProgressiveTimeDuplicates(db,{nativeCommand:nativeCommand(fault),signal});
    const inventory=async()=>JSON.parse((await promisify(execFile)(python,["-B","-c",
      "import pathlib,hashlib,json,sys; p=pathlib.Path(sys.argv[1]); print(json.dumps([(str(f.relative_to(p)),hashlib.sha256(f.read_bytes()).hexdigest(),f.stat().st_mtime_ns) for f in sorted(p.rglob('*')) if f.is_file()]))",
      join(volume,"data/jobs",job)],{timeout:10_000})).stdout);
    const original=await inventory();
    const cli=join(repo,"apps/sweeper/src/hub-progressive-time-preview-cli.ts");
    const {scopeSha256,...body}=await readHubTimePreviewScope(db);
    expect(scopeSha256).toBe(analysisContentHash(body));
    for (const other of ["5754e2ff-fcfd-4e93-95df-f3346d90ddcb", randomUUID()]) {
      await expect(promisify(execFile)(process.execPath,["--import","tsx",cli,
        "--job",other,"--worker-container","preview-test-worker"],{cwd:join(repo,"apps/sweeper"),timeout:20_000}))
        .rejects.toMatchObject({code:1,stdout:"",stderr:expect.stringContaining(`Expected --job ${job}`)});
      await expect(readHubTimePreviewScope(db,other)).rejects.toThrow("outside-reviewed-pilot");
      expect(() => hubTimePreviewCommand("app-worker-1",program.replace(job,other),retention))
        .toThrow("preview-bundle-drift");
      // Recompute the digest so the worker must reject the job itself.
      const changedScope={...body,jobId:other};
      const refused=spawnSync(python,nativeCommand().slice(1),{env,encoding:"utf8",timeout:20_000,
        input:JSON.stringify({...changedScope,scopeSha256:analysisContentHash(changedScope)})+"\n"});
      expect(refused.status).toBe(1);
      expect(JSON.parse(refused.stdout)).toMatchObject({kind:"refused",reason:"scope",errorClass:"PreviewRefused"});
      expect(await readFile(join(volume,"last-download-count"),"utf8")).toBe("0");
    }
    expect(await inventory()).toEqual(original);
    const first=await preview();
    const native=first.native as {files:Array<{path:string;allocatedBytes:string}>;inventorySha256:string;allocatedBytes:string};
    expect(first.activationAuthorized).toBe(false);
    expect(native.files).toHaveLength(16);
    expect(native.files.every(f=>/\/0\.00241547159105\/(T|U)$/.test(f.path))).toBe(true);
    expect(native.files.some(f=>/processor|frames|metadata|\/time$/.test(f.path))).toBe(false);
    expect(Number(native.allocatedBytes)).toBeGreaterThan(0);
    expect(await readFile(join(volume,"last-download-count"),"utf8")).toBe("8");
    const second=await preview();
    expect((second.native as typeof native).inventorySha256).toBe(native.inventorySha256);
    expect(second.scopeSha256).toBe(first.scopeSha256);
    expect(await readFile(join(volume,"last-download-count"),"utf8")).toBe("8");
    const mapped=await preview("852182f7");
    expect(mapped.scopeSha256).toBe(first.scopeSha256);
    expect(mapped.native).toEqual(first.native);
    expect(await readFile(join(volume,"last-download-count"),"utf8")).toBe("8");
    expect(await inventory()).toEqual(original);
    // The local R105 config includes finite D. It is not a reviewed HUB reader.
    for (const [fault,reason] of [["current","worker-reader-drift"],["reader-drift","worker-reader-drift"],
      ["mapper-drift","manifest-mapper-drift"]] as const) {
      await expect(preview(fault)).rejects.toThrow("native/"+reason);
      expect(await readFile(join(volume,"last-download-count"),"utf8")).toBe("0");
    }
    // These failure paths execute the real generation-pinned all-members
    // verifier; no upload/cleanup path is involved in the product preview.
    await expect(preview("generation")).rejects.toThrow("native/verification-failed");
    await expect(preview("generation-race")).rejects.toThrow("native/verification-failed");
    expect(existsSync(join(volume,"conditional-get"))).toBe(true);
    expect(await readFile(join(volume,"last-download-count"),"utf8")).toBe("0");
    await expect(preview("tail")).rejects.toThrow("native/verification-failed");
    const privateError=await preview("private").catch(error=>error);
    expect(privateError).toBeInstanceOf(HubTimePreviewRefused);
    expect(privateError.diagnostic.errorClass).toMatch(/^[A-Za-z][A-Za-z0-9_]{0,79}$/);
    expect(JSON.stringify(privateError)).not.toContain("fixture-private-value");
    expect(await inventory()).toEqual(original);
    await expect(preview("lock")).rejects.toThrow("execution-lock-held");
    const aborted=new AbortController();aborted.abort();
    await expect(preview("",aborted.signal)).rejects.toThrow();
    const activeAbort=new AbortController();
    const interrupted=preview("wait",activeAbort.signal);
    await vi.waitFor(()=>expect(existsSync(join(volume,"cloud-entered"))).toBe(true),{timeout:10_000,interval:25});
    activeAbort.abort();
    await expect(interrupted).rejects.toThrow();
    await expect(preview()).resolves.toMatchObject({activationAuthorized:false});
    const a=generated.archives[0];
    await db.execute(sql`UPDATE progressive_cfd_execution_stops SET proof_signature=${"0".repeat(64)} WHERE sim_job_id=${job}::uuid`);
    await expect(readHubTimePreviewScope(db)).rejects.toThrow("recorded-stop-owner");
    await db.execute(sql`UPDATE progressive_cfd_execution_stops SET proof_signature=${analysisContentHash(stopped(job))} WHERE sim_job_id=${job}::uuid`);
    const extra=randomUUID();
    await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,sim_job_id,outcome,finished_at)
      VALUES(${extra}::uuid,${randomUUID()}::uuid,${job}::uuid,'failed',now())`);
    await expect(readHubTimePreviewScope(db)).rejects.toThrow("exact-eight-attempts");
    await db.execute(sql`DELETE FROM progressive_cfd_attempts WHERE token=${extra}::uuid`);
    const claimed=await db.execute(sql`DELETE FROM progressive_cfd_recovery_claims WHERE attempt_token=${a.token}::uuid RETURNING recovery_plan_id`);
    await expect(readHubTimePreviewScope(db)).rejects.toThrow("authority-unspent_recovery");
    await db.execute(sql`INSERT INTO progressive_cfd_recovery_claims(attempt_token,recovery_plan_id)
      VALUES(${a.token}::uuid,${claimed[0]!.recovery_plan_id}::uuid)`);
    const transactionForAbort=db.transaction.bind(db),duringQuery=new AbortController();
    let queries=0;
    const abortSpy=vi.spyOn(db,"transaction").mockImplementation(async (callback,config)=>
      transactionForAbort(async tx=>callback(new Proxy(tx,{get(target,key,receiver){
        if (key==="execute") return async (query:Parameters<DB["execute"]>[0])=>{
          const rows=await target.execute(query);queries++;duringQuery.abort();return rows;
        };
        return Reflect.get(target,key,receiver);
      }})),config));
    try {await expect(readHubTimePreviewScope(db,job,duringQuery.signal)).rejects.toThrow();}
    finally {abortSpy.mockRestore();}
    expect(queries).toBe(1);
    // A real independent writer can change the unit while the native child
    // holds the execution lock. The post-read snapshot must refuse that race.
    const transaction=db.transaction.bind(db);
    let snapshots=0;
    const spy=vi.spyOn(db,"transaction").mockImplementation(async (callback,config)=>{
      if (++snapshots===2) await writer.db.execute(sql`UPDATE progressive_cfd_units SET state='pending' WHERE id=${a.unitId}::uuid`);
      return transaction(callback,config);
    });
    try { await expect(preview()).rejects.toThrow("failed-attempt-owner-or-history"); }
    finally {spy.mockRestore();}
    await db.execute(sql`UPDATE progressive_cfd_units SET state='gap' WHERE id=${a.unitId}::uuid`);
    await expect(preview()).resolves.toMatchObject({scopeSha256:first.scopeSha256});
    expect(await inventory()).toEqual(original);
    const classification=randomUUID();
    await db.execute(sql`INSERT INTO result_classifications(id,result_id,result_attempt_id,state)
      VALUES(${classification}::uuid,${a.resultId}::uuid,${a.resultAttemptId}::uuid,'accepted')`);
    await expect(readHubTimePreviewScope(db)).rejects.toThrow("failed-attempt-owner-or-history");
    await db.execute(sql`DELETE FROM result_classifications WHERE id=${classification}::uuid`);
    // Two attempts with remaining completion authority must still hold. The
    // new pilot has three settled attempts and an explicitly rejected result.
    await db.execute(sql`UPDATE progressive_cfd_units SET active_budget_seconds=1200,
      error='precise evidence remains unresolved' WHERE work_id=${work}::uuid`);
    await expect(preview()).rejects.toThrow("authority-completion_authority");
    for (const item of generated.archives) {
      const earlier=randomUUID();
      await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,status,engine_state)
        VALUES(${earlier}::uuid,${earlier},'failed','failed')`);
      await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature)
        VALUES(${earlier}::uuid,${earlier},${epoch}::uuid,${JSON.stringify(stopped(earlier))}::jsonb,${analysisContentHash(stopped(earlier))})`);
      await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,execution_recipe_id,sim_job_id,outcome,active_seconds,started_at,finished_at)
        VALUES(${randomUUID()}::uuid,${item.unitId}::uuid,${recipe},${earlier}::uuid,'failed',100,now()-interval '3 hours',now()-interval '150 minutes')`);
      await db.execute(sql`INSERT INTO result_classifications(id,result_id,result_attempt_id,state)
        VALUES(${randomUUID()}::uuid,${item.resultId}::uuid,${item.resultAttemptId}::uuid,'rejected')`);
    }
    await db.execute(sql`UPDATE progressive_cfd_units SET attempts=3,active_seconds=1000 WHERE work_id=${work}::uuid`);
    const rejected=await preview();
    expect(rejected).toMatchObject({jobId:job,activationAuthorized:false,native:{files:native.files}});
    expect(rejected.scopeSha256).not.toBe(first.scopeSha256);
    expect(await readFile(join(volume,"last-download-count"),"utf8")).toBe("8");
    expect(await inventory()).toEqual(original);
    await db.execute(sql`UPDATE progressive_cfd_units SET error='terminal execution has no measured case evidence'
      WHERE id=${a.unitId}::uuid`);
    await expect(preview()).rejects.toThrow("authority-bounded_authority");
    await db.execute(sql`UPDATE progressive_cfd_units SET error='precise evidence remains unresolved'
      WHERE id=${a.unitId}::uuid`);
    const local=join(volume,"data/jobs",job,"cases/c0p05_u166/transient_a0/0.00241547159105/T");
    const bytes=await readFile(local),changed=Buffer.from(bytes);changed[changed.length-1]^=1;
    await writeFile(local,changed);
    const badLocal=await inventory();
    await expect(preview()).rejects.toThrow("time-file-hash");
    expect(await inventory()).toEqual(badLocal);
    await writeFile(local,bytes);
    const r=JSON.parse((await promisify(execFile)(python,["-B",bridge,volume,"missing-member"],{env,timeout:20_000})).stdout);
    await db.execute(sql`UPDATE solver_evidence_blobs SET object_key=${r.objectKey},generation=${r.generation},sha256=${r.storedSha256},
      byte_size=${r.storedSize},crc32c=${r.crc32c},uncompressed_tar_sha256=${r.tarSha256},uncompressed_tar_byte_size=${r.tarSize}
      WHERE id=${a.blobId}::uuid`);
    await db.execute(sql`UPDATE solver_evidence_artifacts SET sha256=${r.storedSha256},byte_size=${r.storedSize} WHERE id=${a.sourceArtifactId}::uuid`);
    await expect(readHubTimePreviewScope(db)).resolves.toBeTruthy();
    const missingBefore=await inventory();
    await expect(preview()).rejects.toThrow("native/verification-failed");
    expect(await inventory()).toEqual(missingBefore);
  } finally {
    await connection.sql.end();await writer.sql.end();
    await client.db.execute(sql`DROP SCHEMA IF EXISTS ${sql.identifier(schema)} CASCADE`);
    await rm(volume,{recursive:true,force:true});
  }
},120_000);

const sha = (value: string) => createHash("sha256").update(value).digest("hex");
const promiseId = randomUUID(),
  solver = randomUUID(),
  root = "https://hub.example/api/sync/v1",
  token = "fixture-token";
const clock = new Date("2031-01-01");
const assignmentSignatures = new Map<string, string>();
// Every case owns its temporary schema and mocks. Also restore process-wide
// instrumentation on assertion failure before another case can observe it.
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  assignmentSignatures.clear();
  resetRetentionMemory();
});

it("coordinates closed-worker operations across independent one-slot connections", async () => {
  const first = createClient({max:1,connection:{application_name:"closed-retention-lease-first"}});
  const second = createClient({max:1,connection:{application_name:"closed-retention-lease-second"}});
  const sameJob = randomUUID();
  let releaseFirst!: () => void;
  const firstReady = new Promise<void>(resolve => { releaseFirst = resolve; });
  let firstEntered!: () => void;
  const entered = new Promise<void>(resolve => { firstEntered = resolve; });
  try {
    const firstOperation = withClosedWorkerRetentionLease(
      first.sql,
      sameJob,
      AbortSignal.timeout(10_000),
      async () => {
        firstEntered();
        await firstReady;
        return "first";
      },
    );
    await entered;
    let secondRan = false;
    await expect(withClosedWorkerRetentionLease(
      second.sql,
      sameJob,
      AbortSignal.timeout(10_000),
      async () => {
        secondRan = true;
        return "second";
      },
    )).rejects.toBeInstanceOf(ClosedWorkerRetentionBusy);
    expect(secondRan).toBe(false);
    releaseFirst();
    await expect(firstOperation).resolves.toBe("first");

    let active = 0;
    let maximum = 0;
    const overlap = async () => {
      active++;
      maximum = Math.max(maximum, active);
      await new Promise(resolve => setTimeout(resolve, 25));
      active--;
    };
    await Promise.all([
      withClosedWorkerRetentionLease(first.sql, randomUUID(), AbortSignal.timeout(10_000), overlap),
      withClosedWorkerRetentionLease(second.sql, randomUUID(), AbortSignal.timeout(10_000), overlap),
    ]);
    expect(maximum).toBe(2);

    const aborted = new AbortController();
    await expect(withClosedWorkerRetentionLease(
      first.sql,
      sameJob,
      aborted.signal,
      async () => {
        aborted.abort();
        throw Error("caller aborted");
      },
    )).rejects.toThrow("caller aborted");
    await expect(withClosedWorkerRetentionLease(
      second.sql,
      sameJob,
      AbortSignal.timeout(10_000),
      async () => "after-failure",
    )).resolves.toBe("after-failure");
  } finally {
    releaseFirst?.();
    await Promise.all([first.sql.end(), second.sql.end()]);
  }
});
function checkpointOwnerResponse(input: unknown, checkpoint?: { assignmentSignature: string; historicalRaw: boolean }) {
  const id = new URL(String(input)).pathname.match(/^\/api\/sync\/v1\/progressive-executions\/([a-f0-9-]+)\/historical-raw-archives\/retention-owner$/)?.[1];
  return id ? Response.json({ version: 1, executionId: id, solverId: solver, promiseId,
    ...(checkpoint ?? { assignmentSignature: assignmentSignatures.get(id), historicalRaw: false }) },
  { headers: { [CHECKPOINT_RETENTION_HEADER]: CHECKPOINT_RETENTION_CAPABILITY } }) : undefined;
}
const tableDefinitions = [
  'sim_jobs(id uuid primary key,status text,engine_job_id text,request_payload jsonb,stripped_at timestamptz,strip_report jsonb,"finishedAt" timestamptz,"ingestedAt" timestamptz,"updatedAt" timestamptz,"createdAt" timestamptz,ingest_lease_token uuid,ingest_lease_expires_at timestamptz,parent_job_id uuid)',
  "progressive_cfd_attempts(sim_job_id uuid,outcome text,token uuid,unit_id uuid,active_seconds float8,started_at timestamptz,finished_at timestamptz)",
  "progressive_worker_reports(sim_job_id uuid,acknowledged_at timestamptz,stopped_engine_job_id text)",
  "sim_urans_requests(continue_from_result_id uuid,state text)",
  "results(id uuid,sim_job_id uuid,current_result_attempt_id uuid,engine_job_id text,engine_case_slug text)",
  "sim_precalc_obligation_attempts(obligation_id uuid,result_attempt_id uuid)",
  "sim_precalc_obligations(id uuid,state text)",
  "sim_urans_verify_queue(latest_result_attempt_id uuid,state text,last_outcome text)",
  "result_attempts(id uuid,result_id uuid,sim_job_id uuid,engine_job_id text,engine_case_slug text,aoa_deg double precision,cl double precision,cd double precision,cm double precision,status text,regime text,evidence_payload jsonb DEFAULT '{}',airfoil_id uuid)",
  "result_media(id uuid,result_attempt_id uuid,storage_key text,sha256 text,byte_size bigint,mime_type text,result_id uuid,engine_url text,field text,kind text,role text,evidence_sha256 text,color_scale_id uuid,scale_vmin float8,scale_vmax float8,color_scale_version int,scale_policy text)",
  "result_media_storage_bindings(result_media_id uuid,blob_id uuid,local_storage_key text)",
  'result_media_blobs(id uuid,backend text,"verifiedAt" timestamptz,sha256 text,byte_size bigint,mime_type text)',
  "progressive_worker_evidence_attempts(sim_job_id uuid,result_attempt_id uuid,point_content_signature text)",
  "progressive_worker_hub_receipts(sim_job_id uuid,result_attempt_id uuid,point_content_signature text,receipt jsonb)",
  "progressive_worker_archive_receipts(sim_job_id uuid,point_content_signature text,brokered_upload_id uuid,receipt jsonb)",
  "progressive_worker_archive_reclaims(sim_job_id uuid,point_content_signature text,completed_at timestamptz)",
  "solver_evidence_artifacts(id uuid,kind text,result_id uuid,result_attempt_id uuid,engine_job_id text,storage_key text,metadata jsonb,sha256 text,byte_size bigint,mime_type text,field text,role text)",
  "registered_worker_frame_images(remote_frame_artifact_id uuid,execution_id uuid,source_sha256 text,source jsonb,object_identity jsonb)",
  "remote_asset_references(local_row_id uuid,local_kind text,result_attempt_id uuid,result_id uuid,local_storage_key text,sha256 text,byte_size bigint,mime_type text,availability text,metadata jsonb,remote_result_id text,remote_artifact_id text,remote_download_url text,cached_storage_key text)",
  "airfoils(id uuid,slug text)",
  "field_color_scales(id uuid,vmin float8,vmax float8,scale_policy text,version int,status text)",
  "field_render_cache(storage_key text)",
  "result_media_storage_uploads(result_media_id uuid)",
  "sweeper_state(id int primary key,closed_progressive_retention_after_id uuid,disk_admission_blocked boolean,closed_progressive_retention_prefer_first_attempt boolean NOT NULL DEFAULT true)",
  "sync_api_settings(id int,remote_solver_registered_id uuid,remote_solver_auth_token text,upstream_base_url text,instance_id uuid NOT NULL)",
  "sync_sweep_promises(id uuid,source_base_url text,registered_solver_id uuid)",
];

// Migration 0261 reuses these four complete leading-key indexes. LIKE fixtures
// omit indexes, so recreate their original unique contracts for bounded reads.
const preexistingRankReferenceIndexes = [
  { table: "solver_evidence_orphan_quarantines", name: "solver_evidence_orphan_quarantines_job_evidence_uq", key: "engine_job_id,evidence_path" },
  { table: "solver_evidence_orphan_quarantines", name: "solver_evidence_orphan_quarantines_source_artifact_uq", key: "source_artifact_id" },
  { table: "solver_evidence_incomplete_quarantines", name: "solver_evidence_incomplete_quarantines_job_evidence_uq", key: "engine_job_id,evidence_path" },
  { table: "solver_evidence_incomplete_quarantines", name: "solver_evidence_incomplete_quarantines_blob_uq", key: "blob_id" },
] as const;

/** The rank proof reads typed ownership columns. Keep this isolated fixture's
 * old compact tables compatible with the real schema without changing the
 * positional INSERTs used by the ordinary-retention fixtures above. */
async function prepareRankReferenceTables(db: DB) {
  for (const [table, columns] of Object.entries({
    results: "engine_job_id text,engine_case_slug text,frame_track jsonb,steady_history jsonb,frame_track_archive_id uuid,steady_history_archive_id uuid,frame_track_subtree_id uuid,steady_history_subtree_id uuid",
    result_attempts: "evidence_archive_id uuid,evidence_storage_event_id uuid",
    solver_evidence_artifacts: "sim_job_id uuid,engine_case_slug text,engine_url text",
    field_render_cache: "id uuid,result_id uuid,engine_url text,params jsonb",
    remote_asset_references: "id uuid,remote_render_url text",
    result_media_blobs: "object_key text",
    progressive_worker_reports: "sequence bigint,report jsonb",
    sim_urans_requests: "id uuid,sim_job_id uuid,continue_from_result_attempt_id uuid",
    sim_urans_verify_queue: "id uuid,sim_job_id uuid,precalc_result_id uuid,verify_result_id uuid,precalc_result_attempt_id uuid",
    sim_precalc_obligation_attempts: "id uuid,sim_job_id uuid",
  })) {
    await db.execute(sql`ALTER TABLE ${sql.identifier(table)} ${sql.join(columns.split(",").map(column =>
      sql`ADD COLUMN IF NOT EXISTS ${sql.raw(column)}`),sql`, `)}`);
  }
  for (const table of ["progressive_worker_archive_deliveries","progressive_worker_delivery_failures",
    "progressive_worker_delivery_points","progressive_worker_delivery_order"])
    await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} (LIKE public.${sql.identifier(table)}) ON COMMIT DROP`);
  await db.execute(sql`UPDATE results r SET engine_job_id=a.engine_job_id,engine_case_slug=a.engine_case_slug
    FROM result_attempts a WHERE a.id=r.current_result_attempt_id AND a.result_id=r.id AND a.sim_job_id=r.sim_job_id`);
}

/** Build indexes before updating these temp rows. A new index built over a
 * HOT chain can have indcheckxmin set and be unusable by this transaction
 * even when valid, ready and live. The other tables get their full shape later. */
async function prepareRankReferenceIndexes(db: DB, phase: "beforeUpdates" | "remaining") {
  const include = (table: string) => ["sim_jobs","progressive_worker_reports","results","result_attempts"]
    .includes(table) === (phase === "beforeUpdates");
  for (const spec of terminalRankReferenceIndexes.filter(spec => include(spec.table)))
    await db.execute(sql`CREATE INDEX ${sql.identifier(spec.name)} ON pg_temp.${sql.identifier(spec.table)}
      ((${sql.raw(spec.key)})) ${spec.predicate ? sql`WHERE ${sql.raw(spec.predicate)}` : sql``}`);
  for (const [table, columns] of Object.entries({
    sim_jobs: ["engine_job_id", "parent_job_id"],
    results: ["id", "sim_job_id", "engine_job_id", "current_result_attempt_id"],
    result_attempts: ["id", "result_id", "sim_job_id"],
    result_media: ["id", "result_id", "result_attempt_id"],
    solver_evidence_artifacts: ["id", "sim_job_id", "engine_job_id", "result_id", "result_attempt_id"],
    field_render_cache: ["id", "result_id"],
    remote_asset_references: ["id", "result_id", "result_attempt_id"],
    solver_evidence_orphan_quarantines: ["id"],
    solver_evidence_incomplete_quarantines: ["id"],
    progressive_worker_reports: ["sim_job_id"],
  })) {
    if (!include(table)) continue;
    for (const column of columns)
      await db.execute(sql`CREATE INDEX ${sql.identifier(`rank_fixture_${table}_${column}_idx`)}
        ON pg_temp.${sql.identifier(table)} (${sql.identifier(column)})`);
  }
  if (phase === "beforeUpdates") return;
  for (const spec of preexistingRankReferenceIndexes)
    await db.execute(sql`CREATE UNIQUE INDEX ${sql.identifier(spec.name)} ON pg_temp.${sql.identifier(spec.table)}
      (${sql.raw(spec.key)})`);
  for (const [table, column, disagreeingOwner] of [
    ["result_media", "storage_key", false],
    ["solver_evidence_artifacts", "storage_key", true],
    ["field_render_cache", "storage_key", false],
    ["remote_asset_references", "local_storage_key", false],
    ["remote_asset_references", "cached_storage_key", false],
  ] as const)
    await db.execute(sql`CREATE INDEX ${sql.identifier(`rank_fixture_${table}_${column}_path_idx`)}
      ON pg_temp.${sql.identifier(table)} (split_part(${sql.identifier(column)},'/',2))
      WHERE starts_with(${sql.identifier(column)},'jobs/') ${disagreeingOwner
        ? sql`AND engine_job_id IS DISTINCT FROM split_part(${sql.identifier(column)},'/',2)` : sql``}`);
}

async function insertWorkerSettings(db: DB, upstreamBaseUrl = root) {
  await db.execute(sql`INSERT INTO sync_api_settings
    (id,instance_id,remote_solver_registered_id,remote_solver_auth_token,upstream_base_url)
    SELECT id,instance_id,${solver}::uuid,${token},${upstreamBaseUrl} FROM public.sync_api_settings WHERE id=1`);
}

async function fixture(db: DB, id: string, points: number, opts: {
  remote?: ProgressiveEvidenceCustodyReceipt["remote"]; remotes?: ProgressiveEvidenceCustodyReceipt["remote"][];
  base?: string; reportedResult?: JobResult; fast?: boolean;
  owner?: {promise:string; epoch:string; generation:string};
} = {}) {
  const promise = opts.owner?.promise ?? promiseId;
  const unit = {unitId:randomUUID(),token:randomUUID(),alpha:0,activeBudgetSeconds:900};
  const assignment = opts.base ? sealProgressiveRemoteExecution({solverId:solver,promiseId:promise,
    scope:{executionContract:"progressive-cfd-v1",executionId:id,epochId:opts.owner?.epoch ?? randomUUID(),generationId:opts.owner?.generation ?? randomUUID(),
      targetId:opts.fast ? sha(id) : "a".repeat(64),recipeId:"b".repeat(64),stage:2,units:[unit],tokens:[unit.token]},
    request:{execution_id:id,expected_engine:{...OPENCFD_2606_ENGINE},expected_execution_pool:"test-pool",
      expected_solver_budget_version:2,expected_mesh_recovery_version:1,airfoil:{name:"normal retention fixture"},
      chord_lengths:[1],speeds:[30],aoa:{angles:[0]},solver:{warm_start:true,...(opts.fast ? {flow_solver_family:"simpleFoam" as const} : {})},
      resources:{case_concurrency:1,case_solver_budget_seconds:900}}}) : undefined;
  const req = {remoteSolver:true,remoteProgressiveExecution:assignment ?? {},syncPromiseId:promise,upstreamBaseUrl:opts.base ?? root};
  assignmentSignatures.set(id, assignment?.contentSignature ?? sha(id));
  await db.execute(
    sql`INSERT INTO sim_jobs(id,engine_job_id,status,request_payload,"finishedAt") VALUES(${id},${id},'done',${JSON.stringify(req)}::jsonb,'2025-01-01')`,
  );
  await db.execute(
    sql`INSERT INTO progressive_worker_reports VALUES(${id},now(),${id})`,
  );
  const objects = [];
  for (let n = 0; n < points; n++) {
    const attempt = randomUUID(),
      result = randomUUID(),
      upload = randomUUID(),
      bundle = randomUUID(),
      caseSlug = "foil",
      base = `a${n}/evidence`;
    const remote = opts.remotes?.[n] ?? opts.remote ?? {
      bucket: "bucket",
      objectKey: `evidence/${upload}`,
      generation: "18446744073709551614",
      crc32c: "AAAAAA==",
      storedSha256: sha(upload),
      storedByteSize: upload.length,
      tarSha256: sha("tar"),
      tarByteSize: 1024,
      manifestSha256: sha("manifest" + n),
      manifestByteSize: 32,
      zstdLevel: 12,
      bundledFileCount: 3,
    };
    const signature = opts.reportedResult ? progressiveReportedPointSignature(opts.reportedResult,
      opts.reportedResult.polars[0]!,opts.reportedResult.polars[0]!.points[n]!) : sha(attempt);
    const receipt: ProgressiveEvidenceCustodyReceipt = {
      schemaVersion: 1,
      kind: "hub-progressive-evidence-custody",
      source: {
        solverId: solver,
        promiseId:promise,
        engineJobId: id,
        aoaDeg: n,
        engineCaseSlug: caseSlug,
        progressiveEvidence: {
          sequence: 1,
          reportContentSignature: sha("r"),
          pointContentSignature: signature,
        },
        remoteResultId: result,
        remoteResultAttemptId: attempt,
      },
      brokeredUploadId: upload,
      remote,
      canonical: {
        resultId: randomUUID(),
        resultAttemptId: randomUUID(),
        artifactId: randomUUID(),
        archiveId: randomUUID(),
      },
      boundAt: new Date().toISOString(),
    };
    const signed = signProgressiveEvidenceCustodyReceipt(receipt, token),
      storage = `jobs/${id}/cases/${caseSlug}/${base}/engine_evidence.tar.zst`;
    await db.execute(
      sql`INSERT INTO result_attempts VALUES(${attempt},${result},${id},${id},${caseSlug})`,
    );
    await db.execute(
      sql`INSERT INTO progressive_worker_evidence_attempts VALUES(${id},${attempt},${signature})`,
    );
    await db.execute(
      sql`INSERT INTO progressive_worker_hub_receipts VALUES(${id},${attempt},${signature},${JSON.stringify(receipt.canonical)}::jsonb)`,
    );
    await db.execute(
      sql`INSERT INTO progressive_worker_archive_receipts VALUES(${id},${signature},${upload},${JSON.stringify(signed)}::jsonb)`,
    );
    await db.execute(
      sql`INSERT INTO progressive_worker_archive_reclaims VALUES(${id},${signature},now())`,
    );
    await db.execute(sql`INSERT INTO solver_evidence_artifacts VALUES(${bundle},'engine_bundle',${result},${attempt},${id},${storage},${JSON.stringify({ evidenceBase: base })}::jsonb,${remote.storedSha256},${remote.storedByteSize},'application/zstd',NULL,NULL),
      (${randomUUID()},'manifest',${result},${attempt},${id},${storage.replace("engine_evidence.tar.zst", "evidence_manifest.json")},'{}',${remote.manifestSha256},${remote.manifestByteSize},'application/json',NULL,NULL)`);
    await db.execute(
      sql`INSERT INTO remote_asset_references VALUES(${bundle},'evidence_artifact',${attempt},${result},${storage},${remote.storedSha256},${remote.storedByteSize},'application/zstd','remote_only',${JSON.stringify({ ...remote, brokeredUploadId: upload })}::jsonb,${receipt.canonical.resultId},${receipt.canonical.artifactId},${(opts.base ?? root) + "/evidence-uploads/" + upload + "/download"})`,
    );
    objects.push({ attempt, upload, remote, signed, assignment });
  }
  return objects;
}

it("uses prepared 0261 indexes and classifies only exact public foreign-key tuples from PostgreSQL", async () => {
  const session = await client.sql.reserve();
  const timeout = async () => Number((await session`SELECT
    extract(epoch FROM current_setting('lock_timeout')::interval) * 1000 AS ms`)[0]!.ms);
  try {
    for (const [setting, ms] of [["0", 60000], ["3min", 60000], ["750ms", 750]] as const) {
      await session`SELECT set_config('lock_timeout',${setting},false)`;
      const build = await rankIndexBuildWindow(session);
      await session`SET lock_timeout='5s'`;
      expect(await build(timeout)).toBe(ms);
      expect(await timeout()).toBe(5000);
      await expect(build(() => session`SELECT 1 / 0`)).rejects.toMatchObject({code:"22012"});
      expect(await timeout()).toBe(5000);
    }
  } finally {
    await session`RESET lock_timeout`;
    session.release();
  }
  const journal = JSON.parse(await readFile(new URL("../../../packages/db/migrations/meta/_journal.json",import.meta.url),"utf8"));
  expect(journal.entries.filter((entry: {tag:string}) => entry.tag.endsWith("_terminal_rank_reader_indexes"))
    .map((entry: {tag:string}) => entry.tag)).toEqual(["0261_terminal_rank_reader_indexes"]);
  for (const spec of [
    ...terminalRankReferenceIndexes.map(spec => ({ ...spec, unique: false })),
    ...preexistingRankReferenceIndexes.map(spec => ({ ...spec, predicate: undefined, unique: true })),
  ]) {
    const [index] = await client.db.execute(sql`SELECT pg_get_indexdef(c.oid) AS definition,
      i.indisvalid AND i.indisready AND i.indislive AS usable
      FROM pg_class c JOIN pg_index i ON i.indexrelid=c.oid
      WHERE c.relnamespace='public'::regnamespace AND c.relname=${spec.name}`);
    expect(index, spec.name).toBeDefined();
    expect(index!.usable, spec.name).toBe(true);
    const expected = `CREATE ${spec.unique ? "UNIQUE " : ""}INDEX ${spec.name} ON public.${spec.table} USING btree ((${spec.key}))` +
      (spec.predicate === undefined ? "" : ` WHERE ${spec.predicate}`);
    expect(normalizedTerminalRankIndexExpression(String(index!.definition)),spec.name)
      .toBe(normalizedTerminalRankIndexExpression(expected));
  }
  const foreignKeys = await client.db.execute<{
    owner_schema:string;owner_table:string;target:string;local_keys:string[];target_keys:string[];
  }>(sql`SELECT ns.nspname AS owner_schema,c.relname AS owner_table,target.relname AS target,
      array_agg(local_attr.attname::text ORDER BY pair.ordinality) AS local_keys,
      array_agg(remote_attr.attname::text ORDER BY pair.ordinality) AS target_keys
    FROM pg_constraint fk JOIN pg_class c ON c.oid=fk.conrelid
    JOIN pg_namespace ns ON ns.oid=c.relnamespace JOIN pg_class target ON target.oid=fk.confrelid
    CROSS JOIN LATERAL unnest(fk.conkey,fk.confkey) WITH ORDINALITY pair(local_key,remote_key,ordinality)
    JOIN pg_attribute local_attr ON local_attr.attrelid=fk.conrelid AND local_attr.attnum=pair.local_key
    JOIN pg_attribute remote_attr ON remote_attr.attrelid=fk.confrelid AND remote_attr.attnum=pair.remote_key
    WHERE fk.contype='f' AND ns.nspname='public' AND target.relnamespace='public'::regnamespace
      AND c.relname IN ('result_media','force_history','polar_compatibility_fit_members','result_field_extents')
      AND target.relname IN ('results','result_attempts')
    GROUP BY fk.oid,ns.nspname,c.relname,target.relname`);
  expect(foreignKeys.some(fk => fk.owner_table === "result_media" && fk.target === "result_attempts" &&
    fk.local_keys.join(",") === "result_attempt_id,result_id" && fk.target_keys.join(",") === "id,result_id")).toBe(true);
  expect(foreignKeys.some(fk => fk.owner_table === "force_history" && fk.target === "results")).toBe(true);
  expect(foreignKeys.some(fk => fk.owner_table === "polar_compatibility_fit_members")).toBe(true);
  for (const fk of foreignKeys) {
    expect(knownTerminalRankForeignOwner(fk),JSON.stringify(fk)).toBe(true);
    for (const changed of [
      {...fk,owner_schema:"pg_temp_123"}, {...fk,owner_schema:"rank_foreign_schema"},
      {...fk,owner_table:fk.owner_table+"_reader"}, {...fk,target:"sim_jobs"},
      {...fk,local_keys:["unexpected_reader_id",...fk.local_keys.slice(1)]},
      {...fk,local_keys:[...fk.local_keys,"extra_id"],target_keys:[...fk.target_keys,"id"]},
      ...(fk.local_keys.length > 1 ? [
        {...fk,local_keys:[...fk.local_keys].reverse()}, {...fk,target_keys:[...fk.target_keys].reverse()},
        {...fk,local_keys:fk.local_keys.slice(0,1),target_keys:fk.target_keys.slice(0,1)},
      ] : []),
    ]) expect(knownTerminalRankForeignOwner(changed),JSON.stringify(changed)).toBe(false);
  }
});

it("migrates 0268 fresh and copied schemas twice and selects ready first attempts without reading backlog JSON", async () => {
  for (let pass=0;pass<2;pass++)
    expect((await prepareClosedProgressiveFirstAttemptIndexes(client.sql)).indexes.map(i=>i.action)).toEqual(["existing","existing"]);
  const migration=await readFile(new URL("../../../packages/db/migrations/0268_closed_progressive_first_attempt.sql",import.meta.url),"utf8");
  for (const copied of [false,true]) await client.db.transaction(async transaction => {
    const db=transaction as unknown as DB;
    for (const table of ["sim_jobs","progressive_worker_archive_reclaims","sweeper_state"]) {
      const definition=tableDefinitions.find(def=>def.startsWith(table+"("))!;
      await db.execute(sql.raw(copied ? `CREATE TEMP TABLE ${table} (LIKE public.${table} INCLUDING DEFAULTS) ON COMMIT DROP`
        : "CREATE TEMP TABLE "+definition+" ON COMMIT DROP"));
    }
    // Both paths start with the pre-0268 state, including a durable UUID cursor.
    await db.execute(sql`ALTER TABLE sweeper_state DROP COLUMN closed_progressive_retention_prefer_first_attempt`);
    const cursor=randomUUID();
    await db.execute(sql`INSERT INTO sweeper_state(id,closed_progressive_retention_after_id) VALUES(1,${cursor}::uuid)`);
    expect(await closedProgressiveFirstAttemptIndexesReady(db)).toBe(false); // public indexes cannot authorize a copy.
    for (let pass=0;pass<2;pass++) {
      for (const statement of migration.split("--> statement-breakpoint"))
        if(statement.trim())await db.execute(sql.raw(statement));
      expect(await closedProgressiveFirstAttemptIndexesReady(db)).toBe(true);
      expect((await db.execute(sql`SELECT closed_progressive_retention_after_id AS cursor,
        closed_progressive_retention_prefer_first_attempt AS fresh FROM sweeper_state WHERE id=1`))[0])
        .toEqual({cursor,fresh:pass===0});
      await db.execute(sql`UPDATE sweeper_state SET closed_progressive_retention_prefer_first_attempt=false WHERE id=1`);
    }
    if(copied)return;
    // 28,012 old holds, 2,048 newer never-ready owners and one older ready job.
    // The logical 32 KiB request is intentionally toasted: eligibility must use
    // the partial-index membership, not detoast it again during the scan.
    await db.execute(sql`WITH payload AS (SELECT string_agg(md5(n::text),'') AS body FROM generate_series(1,1024) n)
      INSERT INTO sim_jobs(id,status,engine_job_id,request_payload,strip_report,"finishedAt","ingestedAt",ingest_lease_token,ingest_lease_expires_at)
      SELECT md5('first-attempt:'||n)::uuid,'cancelled',md5('first-attempt:'||n)::uuid::text,
        jsonb_build_object('remoteProgressiveExecution',jsonb_build_object('body',CASE WHEN n>28012 THEN payload.body ELSE '' END)),
        CASE WHEN n<=28012 THEN '{"closedProgressiveScan":{"reason":"held"}}'::jsonb END,
        ${clock.toISOString()}::timestamptz-interval '2 hours',
        ${clock.toISOString()}::timestamptz-CASE WHEN n<=28012 THEN interval '30 days' WHEN n=30061 THEN interval '121 minutes' ELSE interval '40 minutes' END,
        CASE WHEN n>28012 AND n<30061 AND n%2=0 THEN md5('lease:'||n)::uuid END,
        CASE WHEN n>28012 AND n<30061 AND n%2=0 THEN clock_timestamp()+interval '1 hour' END
      FROM generate_series(1,30061) n CROSS JOIN payload`);
    await db.execute(sql`INSERT INTO progressive_worker_archive_reclaims(sim_job_id,point_content_signature,completed_at)
      SELECT id,'point',CASE WHEN id IN (SELECT md5('first-attempt:'||n)::uuid FROM generate_series(28013,30060) n WHERE n%2=1)
        THEN NULL ELSE clock_timestamp() END FROM sim_jobs`);
    await db.execute(sql`ANALYZE sim_jobs`);await db.execute(sql`ANALYZE progressive_worker_archive_reclaims`);
    const query=closedProgressiveFirstAttemptQuery(clock,30*60_000);
    const ready=(await db.execute(query)).map(row=>String(row.id));
    const expected=(await db.execute(sql`SELECT md5('first-attempt:30061')::uuid AS id`))[0]!.id;
    expect(ready).toEqual([expected]);
    const checkPlan = async (label: string, selection: typeof query, count: number) => {
      const [explain]=await db.execute(sql`EXPLAIN (ANALYZE,BUFFERS,VERBOSE,FORMAT JSON) ${selection}`);
      const report=explain!["QUERY PLAN"] as unknown as {Plan:Record<string,unknown>;"Execution Time":number;"Planning Time":number}[];
      const nodes:Record<string,unknown>[]=[];
      const visit=(node:Record<string,unknown>)=>{nodes.push(node);for(const child of (node.Plans??[]) as Record<string,unknown>[])visit(child);};
      visit(report[0]!.Plan);
      const jobs=nodes.find(node=>node["Index Name"]==="sim_jobs_closed_progressive_first_attempt_idx");
      expect(jobs).toBeDefined();
      expect(Number(jobs!["Actual Rows"])).toBeLessThanOrEqual(4096);
      expect(nodes.some(node=>node["Index Name"]==="progressive_worker_archive_reclaims_completed_owner_idx")).toBe(true);
      expect(nodes.some(node=>node["Node Type"]==="Sort" || node["Node Type"]==="Seq Scan")).toBe(false);
      expect(nodes.map(node=>String(node.Filter??"")).join(" ")).not.toMatch(/request_payload|strip_report/);
      expect(Number(report[0]!.Plan["Actual Rows"])).toBe(count);
      console.info("Closed first-attempt plan",JSON.stringify({label,owners:30061,unready:2048,logicalRequestBytes:32768,
        scanned:jobs!["Actual Rows"],selected:count,executionMs:report[0]!["Execution Time"],planningMs:report[0]!["Planning Time"],
        sharedHits:report[0]!.Plan["Shared Hit Blocks"],sharedReads:report[0]!.Plan["Shared Read Blocks"],
        localHits:report[0]!.Plan["Local Hit Blocks"],localReads:report[0]!.Plan["Local Read Blocks"]}));
    };
    await checkPlan("single behind 2048 exclusions",query,1);
    // Both ends can contain a mix of NULL and unrelated reports. Oldest
    // and newest ties use the same UUID index key in opposite directions.
    await db.execute(sql`UPDATE sim_jobs j SET strip_report=CASE WHEN n%2=0 THEN '{"other":true}'::jsonb END,
      "ingestedAt"=${clock.toISOString()}::timestamptz-interval '42 hours'+(n/2)*interval '1 minute'
      FROM generate_series(1,623) n WHERE j.id=md5('first-attempt:'||n)::uuid`);
    await db.execute(sql`ANALYZE sim_jobs`);
    const eligible=await db.execute(sql`SELECT id FROM sim_jobs WHERE "ingestedAt"<=${clock.toISOString()}::timestamptz-interval '121 minutes'
      AND (strip_report IS NULL OR strip_report ? 'other') ORDER BY "ingestedAt",id`);
    expect(eligible).toHaveLength(624);
    await checkPlan("single on mixed backlog",query,1);
    for (const end of ["oldest","newest"] as const) {
      const slice=closedProgressiveFirstAttemptQuery(clock,30*60_000,end,4);
      expect((await db.execute(slice)).map(r=>r.id)).toEqual(
        (end==="oldest" ? eligible.slice(0,4) : eligible.slice(-4).reverse()).map(r=>r.id));
      await checkPlan(end,slice,4);
    }
    // A long prefix of excluded jobs must stop the walk even if more
    // eligible owners exist beyond the window. UUID backfill remains intact.
    await db.execute(sql`UPDATE sim_jobs j SET strip_report=NULL,ingest_lease_token=j.id,
      ingest_lease_expires_at=clock_timestamp()+interval '1 hour'
      FROM generate_series(624,4720) n WHERE j.id=md5('first-attempt:'||n)::uuid`);
    await db.execute(sql`ANALYZE sim_jobs`);
    await checkPlan("oldest bounded behind 4097 leases",closedProgressiveFirstAttemptQuery(clock,30*60_000,"oldest",4),0);
  });
},60000);

it("selects registered media by exact attempt or job-path identity, deduplicates the sources, and keeps the 257-row cap indexed", async () => {
  await client.db.transaction(async transaction => {
    const db = transaction as unknown as DB;
    for (const definition of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
    const job = randomUUID(), noiseJob = randomUUID(), foreignJob = randomUUID();
    const ownedAttempt = randomUUID(), foreignAttempt = randomUUID();
    await db.execute(sql`INSERT INTO result_attempts(id,sim_job_id,engine_job_id)
      VALUES(${ownedAttempt},${job},${job}),(${foreignAttempt},${foreignJob},${foreignJob})`);
    // Keep the asserted rows below the deterministic overflow rows. The query
    // intentionally caps by UUID, so random identities make this regression
    // flaky even when the ownership predicate is correct.
    const ownedWithoutPath = "00000000-0000-4000-8000-000000000001";
    const ownedWithPath = "00000000-0000-4000-8000-000000000002";
    const foreignPath = "00000000-0000-4000-8000-000000000003";
    const suffix = "ffffffff-ffff-4fff-8fff-fffffffffff0";
    await db.execute(sql`INSERT INTO result_media(id,result_attempt_id,storage_key) VALUES
      (${ownedWithoutPath},${ownedAttempt},${`sync-imports/${job}/owned.png`}),
      (${ownedWithPath},${ownedAttempt},${`jobs/${job}/owned.png`}),
      (${foreignPath},${foreignAttempt},${`jobs/${job}/foreign.png`}),
      (${suffix},${foreignAttempt},${`jobs/${job}-suffix/wrong.png`})`);
    await db.execute(sql`INSERT INTO result_media(id,result_attempt_id,storage_key)
      SELECT ('ffffffff-ffff-4fff-8fff-'||lpad(to_hex(g),12,'0'))::uuid,${foreignAttempt},'jobs/'||${job}||'/bulk-'||g::text
      FROM generate_series(1,260) AS g`);
    await db.execute(sql`INSERT INTO result_media(id,result_attempt_id,storage_key)
      SELECT gen_random_uuid(),${foreignAttempt},'jobs/'||${noiseJob}||'/noise-'||g::text
      FROM generate_series(1,10000) AS g`);
    await db.execute(sql`CREATE INDEX registered_media_attempt_idx ON result_media(result_attempt_id)`);
    await db.execute(sql`CREATE INDEX result_media_path_job_idx ON result_media(split_part(storage_key,'/',2))
      WHERE starts_with(storage_key,'jobs/')`);
    await db.execute(sql`CREATE INDEX registered_media_id_idx ON result_media(id)`);
    await db.execute(sql`ANALYZE result_media`);
    await db.execute(sql`SET LOCAL jit=off`);
    await db.execute(sql`SET LOCAL join_collapse_limit=1`);
    await db.execute(sql`SET LOCAL from_collapse_limit=1`);
    await db.execute(sql`SET LOCAL enable_seqscan=off`);

    const selected = registeredMediaIds(job);
    const legacyAll = await db.execute<{id:string}>(sql`SELECT m.id FROM result_media m
      WHERE m.result_attempt_id IN (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job})
         OR m.storage_key LIKE ${`jobs/${job}/%`}
      ORDER BY m.id`);
    const legacy = await db.execute<{id:string}>(sql`SELECT m.id FROM result_media m
      WHERE m.result_attempt_id IN (SELECT id FROM result_attempts WHERE sim_job_id=${job}::uuid OR engine_job_id=${job})
         OR m.storage_key LIKE ${`jobs/${job}/%`}
      ORDER BY m.id LIMIT 257`);
    const all = await db.execute<{id:string}>(sql`SELECT m.id FROM ${selected} owned_ids
      JOIN result_media m ON m.id=owned_ids.id ORDER BY m.id`);
    const capped = await db.execute<{id:string}>(sql`SELECT m.id FROM ${selected} owned_ids
      JOIN result_media m ON m.id=owned_ids.id ORDER BY m.id LIMIT 257`);
    expect(all).toEqual(legacyAll);
    expect(capped).toEqual(legacy);
    expect(all).toHaveLength(263);
    expect(new Set(all.map(row => row.id)).size).toBe(all.length);
    expect(all.map(row => row.id)).toContain(ownedWithoutPath);
    expect(all.map(row => row.id)).toContain(ownedWithPath);
    expect(all.map(row => row.id)).toContain(foreignPath);
    expect(all.map(row => row.id)).not.toContain(suffix);
    expect(capped).toHaveLength(257);
    expect(new Set(capped.map(row => row.id)).size).toBe(capped.length);
    expect(capped.map(row => row.id)).toContain(ownedWithoutPath);
    expect(capped.map(row => row.id)).toContain(ownedWithPath);
    expect(capped.map(row => row.id)).toContain(foreignPath);
    expect(capped.map(row => row.id)).not.toContain(suffix);

    expect(all.slice(0,257)).toEqual(capped);

    const plan = await db.execute(sql`EXPLAIN (FORMAT JSON, COSTS OFF)
      SELECT m.id FROM ${selected} owned_ids JOIN result_media m ON m.id=owned_ids.id
      ORDER BY m.id LIMIT 257`);
    expect(JSON.stringify(plan)).toContain("result_media_path_job_idx");
  });
});

it("checks the original supplied science before returning an already-settled receipt without native removal", async () => {
  // Exercise the executable shortcut itself with real PG receipts. The peer's
  // boot checks and native transport have their own integration contracts;
  // extracting this branch avoids inventing installed-package/secret state.
  const source = await readFile(new URL("../../../scripts/deploy/hz-closed-job-node.mjs",import.meta.url),"utf8");
  const start = source.indexOf("    if (!inspect && !terminalRanks && !postCloseRanks) {");
  const end = source.indexOf("    const backend = createNativeBackend(scope, token, next);",start);
  expect(start).toBeGreaterThan(0);
  expect(end).toBeGreaterThan(start);
  const shortcut = compileFunction(`return (async () => {
    const inspect=false,terminalRanks=false,postCloseRanks=false;
    const startupOnly = scope.startupOnly === true;
    ${source.slice(start,end)}
    return nativeRemoval();
  })();`,["scope","client","require","digest","dependenciesSha256","nodePackagesSha256","nativeRemoval"]);
  await client.db.transaction(async transaction => {
    const db = transaction as unknown as DB, id = randomUUID();
    await db.execute(sql`CREATE TEMP TABLE sim_jobs(id uuid PRIMARY KEY,strip_report jsonb) ON COMMIT DROP`);
    const receipt = {complete:true,planSha256:sha("settled plan"),scientificSha256:sha("original science"),mediaSha256:sha("kept media")};
    await db.execute(sql`INSERT INTO sim_jobs VALUES(${id},${JSON.stringify({closedProgressiveFiles:receipt})}::jsonb)`);
    const nativeRemoval = vi.fn(() => { throw Error("Unexpected native removal"); });
    const query = vi.fn(async (_text:string,params:[string,string]) => db.execute(sql`SELECT strip_report->${params[1]}::text AS receipt
      FROM sim_jobs WHERE id=${params[0]}::uuid`));
    const scope = {id,plan:receipt.planSha256,keepMedia:true,expectedScience:receipt.scientificSha256,expectedMedia:receipt.mediaSha256};
    const invoke = (input: Record<string,unknown>) => shortcut(input,{sql:{unsafe:query}},
      createRequire(import.meta.url),sha,sha("dependencies"),sha("node packages"),nativeRemoval);
    expect(await invoke(scope)).toMatchObject({status:"already-settled",record:receipt,bytesFreedThisRun:0});
    for (const expectedScience of [sha("another generation"),"",null,17])
      await expect(invoke({...scope,expectedScience})).rejects.toThrow("A different plan is already complete");
    expect(scope.expectedScience).toBe(receipt.scientificSha256);
    for (const science of [undefined,null,"",sha("mixed science")]) {
      await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify({closedProgressiveFiles:{...receipt,scientificSha256:science}})}::jsonb`);
      await expect(invoke(scope)).rejects.toThrow("A different plan is already complete");
    }
    const preserveSolver = "cases/foil/transient_a1";
    const sibling = {...receipt,preservedSolver:{directory:preserveSolver}};
    await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify({closedProgressiveSiblingFiles:sibling})}::jsonb`);
    expect(await invoke({...scope,preserveSolver})).toMatchObject({status:"already-settled",record:sibling,bytesFreedThisRun:0});
    for (const missing of [{expectedScience:undefined},{expectedMedia:undefined}])
      await expect(invoke({...scope,preserveSolver,...missing})).rejects.toThrow("A different plan is already complete");
    expect(nativeRemoval).not.toHaveBeenCalled();
    expect(query).toHaveBeenCalled();
    expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report)
      .toEqual({closedProgressiveSiblingFiles:sibling});
  });
});

it("rotates blocked and 409 jobs, authenticates every object before reclaim and keeps a partial receipt distinct from a full strip", async () => {
  await client.db.transaction(async (transaction) => {
    const db = transaction as unknown as DB;
    for (const def of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + def + " ON COMMIT DROP"));
    await insertWorkerSettings(db);
    await db.execute(
      sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver})`,
    );
    await db.execute(sql`INSERT INTO sweeper_state(id) VALUES(1)`);
    const id = (n: number) =>
      "00000000-0000-4000-8000-" + String(n).padStart(12, "0");
    const objects = new Map<
      string,
      { generation: string; storedSha256: string }
    >();
    for (let n = 0; n < 13; n++) {
      const group = await fixture(db, id(n), n >= 10 ? 2 : 1);
      for (const e of group) objects.set(e.upload, e.remote);
      if (n < 8)
        await db.execute(
          sql`INSERT INTO result_media(id,result_attempt_id,storage_key) VALUES(${randomUUID()},${group[0]!.attempt},'local-without-checksum')`,
        );
    }
    const calls: string[] = [],
      applied: string[] = [],
      fetched: string[] = [];
    const engine = {
      deleteJob: vi.fn(),
      stripJob: vi.fn(),
      reclaimClosedProgressiveFiles: vi.fn(
        async (job: string, _proofs: unknown[], plan?: string) => {
          calls.push(job);
          if (job === id(8)) throw new EngineError("locked", 409);
          if (plan) applied.push(job);
          return {
            job_id: job,
            state: plan ? "reclaimed" : "planned",
            plan: "a".repeat(64),
            files: 1,
            bytes: 64,
          };
        },
      ),
    };
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockImplementation(async (url) => {
        const owner = checkpointOwnerResponse(url);
        if (owner) return owner;
        const upload = new URL(String(url)).pathname.split("/").at(-2)!;
        const obj = objects.get(upload)!;
        fetched.push(upload);
        return new Response(upload, {
          headers: {
            "content-type": "application/zstd",
            "content-length": String(upload.length),
            "x-content-sha256": obj.storedSha256,
            "x-gcs-generation": obj.generation,
          },
        });
      });
    try {
      // No orphan, media row, or immutable receipt is fixed up to pass the gate.
      await db.execute(
        sql`INSERT INTO result_attempts VALUES(${randomUUID()},${randomUUID()},${id(9)},${id(9)},'extra')`,
      );
      expect(
        await stripClosedProgressiveJobs(
          db,
          engine as unknown as ClosedProgressiveBackend,
          clock,
          1,
          1,
          3000,
        ),
      ).toBe(0);
      expect(calls).toEqual([id(8)]);
      const restarted = Object.create(db) as DB;
      expect(
        await stripClosedProgressiveJobs(
          restarted,
          engine as unknown as ClosedProgressiveBackend,
          clock,
          1,
          1,
          3000,
        ),
      ).toBe(0);
      expect(calls).toEqual([id(8)]);
      expect(
        await stripClosedProgressiveJobs(
          restarted,
          engine as unknown as ClosedProgressiveBackend,
          clock,
          1,
          1,
          3000,
        ),
      ).toBe(1);
      expect(applied).toEqual([id(10)]);
      expect(new Set(fetched).size).toBe(2);
      fetchSpy.mockResolvedValueOnce(new Response("bad", { status: 409 }));
      expect(
        await stripClosedProgressiveJobs(
          restarted,
          engine as unknown as ClosedProgressiveBackend,
          clock,
          1,
          1,
          3000,
        ),
      ).toBe(0);
      expect(applied).toEqual([id(10)]);
      const [ok] = await db.execute(
        sql`SELECT stripped_at,strip_report FROM sim_jobs WHERE id=${id(10)}`,
      );
      expect(ok).toMatchObject({
        stripped_at: null,
        strip_report: {
          closedProgressiveFiles: {
            complete: true,
            bytes: 64,
            files: 1,
            planSha256: "a".repeat(64),
            verifiedArchives: 2,
          },
        },
      });
      const options = { now: clock, ageMs: 1, timeoutMs: 3000 };
      const api = engine as unknown as ClosedProgressiveBackend;
      const before = await closedProgressiveJob(db, api, id(12), {
        ...options,
        inspect: true,
      });
      expect(before.settled).toBe(false);
      expect(before.readbacks).toHaveLength(2);
      for (const expectedScientificSha256 of ["", sha("other science")])
        await expect(closedProgressiveJob(db, api, id(12), { ...options, expectedScientificSha256 }))
          .rejects.toThrow(/^Scientific point evidence differs from the pinned proof$/);
      await expect(closedProgressiveJob(db, api, id(12), { ...options, expectedMediaSha256: sha("no keep set") }))
        .rejects.toThrow(/^Kept media differ from the pinned proof$/);
      await expect(
        closedProgressiveJob(db, api, id(12), {
          ...options,
          expectedPlan: "b".repeat(64),
        }),
      ).rejects.toThrow("canary plan");
      expect(applied).toEqual([id(10)]);
      const originalFetch = fetchSpy.getMockImplementation()!;
      fetchSpy.mockImplementationOnce(async (...args) => {
        await db.execute(
          sql`INSERT INTO sim_jobs (id,status,parent_job_id) VALUES(${randomUUID()},'running',${id(12)}::uuid)`,
        );
        return originalFetch(...args);
      });
      const retained = await closedProgressiveJob(db, api, id(12), options);
      expect(retained.settled).toBe(false);
      expect(retained.plan.state).toBe("planned");
      expect(applied).toEqual([id(10)]);
      // One entire bounded page can be ineligible without hiding a later job.
      await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,status,"finishedAt")
        SELECT ('00000000-0000-4000-8000-'||lpad(i::text,12,'0'))::uuid,'00000000-0000-4000-8000-'||lpad(i::text,12,'0'),'done','2025-01-01'
        FROM generate_series(20,90) i`);
      await db.execute(sql`INSERT INTO progressive_worker_archive_reclaims (sim_job_id,point_content_signature,completed_at)
        SELECT id,'ineligible',now() FROM sim_jobs WHERE status='done' AND request_payload IS NULL`);
      const late = await fixture(db, id(100), 1);
      objects.set(late[0]!.upload, late[0]!.remote);
      expect(
        await stripClosedProgressiveJobs(restarted, api, clock, 1, 8, 3000),
      ).toBe(0);
      expect(
        await stripClosedProgressiveJobs(restarted, api, clock, 1, 8, 3000),
      ).toBe(1);
      expect(applied).toEqual([id(10), id(100)]);
      expect(engine.deleteJob).not.toHaveBeenCalled();
      expect(engine.stripJob).not.toHaveBeenCalled();
    } finally {
      fetchSpy.mockRestore();
    }
  });
}, 30000);

it("runs the default sweeper past eight held jobs, restores every member, and resumes post-read verification", async () => {
  const volume = await mkdtemp(join(tmpdir(),"automatic-closed-retention-"));
  const jobs = join(volume,"jobs");
  await mkdir(jobs);
  const schema = "auto_retention_" + randomUUID().replaceAll("-","");
  const originalRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
  const open = () => createClient({max:1,connection:{search_path:schema+",public",application_name:"automatic-retention-fixture"}});
  let connection = open();
  const owned = (i: number) => "00000000-0000-4000-a000-"+String(i).padStart(12,"0");
  let readFault: "wrong-generation" | "bad-bytes" | "busy" | "historical-owner" | null = null;
  const original = new Map<string, { path: string; remote: ProgressiveEvidenceCustodyReceipt["remote"]; hits: number; failPost: boolean }>();
  const historicalOwner=owned(9), bad=owned(10), good=owned(11), transferred=owned(12), oldHub=owned(13);
  const assignments=new Map<string,string>(), protectedJobs=new Set([historicalOwner]), ownerProbes=new Map<string,number>();
  const server = createServer(async (req,res) => {
    if (req.headers["x-xfoilfoam-solver-token"]!==token) {res.writeHead(403).end();return;}
    const owner = new URL(req.url!, "http://hub.fixture").pathname.match(/^\/api\/sync\/v1\/progressive-executions\/([a-f0-9-]+)\/historical-raw-archives\/retention-owner$/)?.[1];
    if (owner) {
      ownerProbes.set(owner,(ownerProbes.get(owner)??0)+1);
      res.writeHead(200,{"content-type":"application/json",
        ...(owner===oldHub ? {} : { [CHECKPOINT_RETENTION_HEADER]: CHECKPOINT_RETENTION_CAPABILITY })}).end(JSON.stringify({version:1,executionId:owner,solverId:solver,promiseId,
        assignmentSignature:assignments.get(owner),historicalRaw:protectedJobs.has(owner) || readFault==="historical-owner"}));
      return;
    }
    const source = original.get(req.url?.split("/").at(-2) ?? "");
    if (!source || req.headers["x-xfoilfoam-solver-token"] !== token) { res.writeHead(403).end(); return; }
    source.hits++;
    if (source.path.endsWith(transferred+".tar.zst")) protectedJobs.add(transferred);
    if (source.failPost && source.hits===2) {res.writeHead(503).end("unavailable");return;}
    if (readFault==="busy") {res.writeHead(503).end("unavailable");return;}
    const bytes=await readFile(source.path);
    if (readFault==="bad-bytes") bytes[0]^=1;
    res.writeHead(200,{"content-type":"application/zstd","content-length":bytes.length,
      "x-content-sha256":source.remote.storedSha256,"x-gcs-generation":readFault==="wrong-generation"?"123":source.remote.generation}).end(bytes);
  });
  server.listen(0,"127.0.0.1");await once(server,"listening");
  const address=server.address();
  if (!address || typeof address==="string") throw Error("Archive server has no address");
  const upstream=`http://127.0.0.1:${address.port}/api/sync/v1`;
  const rootPath=fileURLToPath(new URL("../../../",import.meta.url));
  const python=process.env.AIRFOILFOAM_RETENTION_PYTHON || join(rootPath,".venv/bin/python");
  const sourceFixture=fileURLToPath(new URL("../test-support/automatic-retention-source.py",import.meta.url));
  const generate = (job: string,action: string,signed?: unknown) => JSON.parse(execFileSync(python,
    ["-B",sourceFixture,volume,job,action],{cwd:rootPath,env:{...process.env,PYTHONPATH:join(rootPath,"src")},input:signed?JSON.stringify(signed):""}).toString());
  const scratch="orphan-closed-scratch",historical="orphan-unreported-source",referenced="orphan-path-owner";
  const sourceFile=(job: string) => join(jobs,job,"cases/foil/transient_a0/log.pimpleFoam");
  const engine = {maintenanceJobs:vi.fn(async () => ({items:[scratch,historical,referenced].map(job_id=>({job_id,mtime_epoch:1,bytes:null}))})),
    maintenanceDisk:vi.fn(async()=>({used_pct:31})),deleteJob:vi.fn(()=>{throw Error("raw directory deletion was called")}),
    stripJob:vi.fn(()=>{throw Error("raw engine strip was called")})} as unknown as EngineClient;
  const captureErrors=vi.spyOn(console,"error");
  const tick=async (index:number,cap:number) => {
    await retentionTick(connection.db,engine,{mediaDir:volume,now:new Date(clock.getTime()+index*3600_000),
      stripMinAgeMs:1,stripMaxPerTick:cap,orphanMinAgeMs:1000});
  };
  try {
    await client.db.execute(sql.raw("CREATE SCHEMA "+schema));
    for (const def of tableDefinitions) await connection.db.execute(sql.raw("CREATE TABLE "+def));
    await connection.db.execute(sql`CREATE TABLE progressive_historical_raw_archives(sim_job_id uuid)`);
    // Keep the fixture's positional columns while supplying other real columns
    // consulted by generic retention on the very same normal tick.
    for (const def of tableDefinitions) {
      const name=def.slice(0,def.indexOf("("));
      const missing=await connection.db.execute(sql`SELECT p.attname AS name,format_type(p.atttypid,p.atttypmod) AS type
        FROM pg_attribute p WHERE p.attrelid=to_regclass(${"public."+name}) AND p.attnum>0 AND NOT p.attisdropped AND NOT EXISTS(
          SELECT FROM pg_attribute f WHERE f.attrelid=to_regclass(${schema+"."+name}) AND f.attnum>0 AND NOT f.attisdropped AND f.attname=p.attname)`);
      for (const col of missing) await connection.db.execute(sql`ALTER TABLE ${sql.identifier(name)} ADD COLUMN ${sql.identifier(String(col.name))} ${sql.raw(String(col.type))}`);
    }
    await connection.db.execute(sql`INSERT INTO sweeper_state(id,disk_admission_blocked) VALUES(1,false)`);
    await insertWorkerSettings(connection.db, upstream);
    await connection.db.execute(sql`INSERT INTO sync_sweep_promises(id,source_base_url,registered_solver_id) VALUES(${promiseId},${upstream},${solver})`);
    for (let i=1;i<=8;i++) {
      const [point]=await fixture(connection.db,owned(i),1,{base:upstream});
      await connection.db.execute(sql`INSERT INTO result_media(id,result_attempt_id,storage_key) VALUES(${randomUUID()},${point!.attempt},${`jobs/${owned(i)}/unique.png`})`);
      await mkdir(join(jobs,owned(i)),{recursive:true});await writeFile(join(jobs,owned(i),"unique.png"),"locally retained bytes");
    }
    for (const id of [historicalOwner,bad,good,transferred,oldHub]) {
      const remote=generate(id,id===bad?"bad-member":"good") as ProgressiveEvidenceCustodyReceipt["remote"];
      const [point]=await fixture(connection.db,id,1,{remote,base:upstream});assignments.set(id,point!.assignment!.contentSignature);
      if (id!==historicalOwner) generate(id,"bind",point!.signed);
      await connection.db.execute(sql`UPDATE result_attempts SET regime='urans',status='failed',valid_for_polar=false,aoa_deg=0,
        converged=false,cl=0.43,cd=0.018,cm=-0.03,evidence_payload='{"force_history":{"t":[0.01,0.02],"cl":[0.42,0.43],"cd":[0.02,0.018]}}'::jsonb WHERE id=${point!.attempt}`);
      original.set(point!.upload,{path:join(volume,id+".tar.zst"),remote,hits:0,failPost:id===good});
    }
    for (const id of [scratch,historical,referenced]) {
      await mkdir(join(jobs,id));await writeFile(join(jobs,id,"request.json"),"{}");
      await writeFile(join(jobs,id,"status.json"),JSON.stringify({job_id:id,state:"cancelled",completed_cases:0}));
      await writeFile(join(jobs,id,".execute.lock"),"");
    }
    await mkdir(join(jobs,historical,"cases/foil"),{recursive:true});
    await writeFile(join(jobs,historical,"cases/foil/coefficient.dat"),"unique finite coefficient history");
    await connection.db.execute(sql`INSERT INTO field_render_cache(storage_key) VALUES(${`jobs/${referenced}/status.json`})`);
    for(const id of [scratch,historical,referenced])await utimes(join(jobs,id),new Date(0),new Date(0));
    const science=async()=>connection.db.execute(sql`SELECT id,result_id,status,valid_for_polar,cl,cd,cm,evidence_payload::text AS original FROM result_attempts WHERE sim_job_id=${good}::uuid`);
    const initial=await science();
    const savedPython=process.env.AIRFOILFOAM_RETENTION_PYTHON;
    process.env.AIRFOILFOAM_RETENTION_PYTHON=join(volume,"uninstalled-verifier");
    try {
      resetRetentionMemory();await tick(0,8);
      expect(existsSync(join(jobs,scratch,"status.json"))).toBe(true);
      expect((await connection.db.execute(sql`SELECT closed_progressive_retention_after_id AS cursor FROM sweeper_state WHERE id=1`))[0]!.cursor).toBeNull();
      expect(engine.deleteJob).not.toHaveBeenCalled();expect(engine.stripJob).not.toHaveBeenCalled();
    } finally {
      if(savedPython===undefined)delete process.env.AIRFOILFOAM_RETENTION_PYTHON;else process.env.AIRFOILFOAM_RETENTION_PYTHON=savedPython;
    }
    resetRetentionMemory();await tick(0,8);
    expect((await connection.db.execute(sql`SELECT closed_progressive_retention_after_id AS cursor FROM sweeper_state WHERE id=1`))[0]!.cursor).toBe(owned(8));
    expect([...original.values()].every(x=>x.hits===0)).toBe(true);
    for(let i=1;i<=8;i++)expect(await readFile(join(jobs,owned(i),"unique.png"),"utf8")).toBe("locally retained bytes");
    expect(existsSync(join(jobs,scratch))).toBe(false);
    expect(existsSync(join(jobs,referenced,"status.json"))).toBe(true);
    expect(await readFile(join(jobs,historical,"cases/foil/coefficient.dat"),"utf8")).toBe("unique finite coefficient history");
    await connection.sql.end();connection=open();resetRetentionMemory();
    await tick(1,2);
    expect(await readFile(join(jobs,historicalOwner,"cases/foil/a0/evidence/engine_evidence.tar.zst"))).toEqual(await readFile(join(volume,historicalOwner+".tar.zst")));
    expect((await connection.db.execute(sql`SELECT strip_report#>>'{closedProgressiveScan,reason}' AS held FROM sim_jobs WHERE id=${historicalOwner}`))[0]!.held).toBe("historical-raw-owner");
    expect(existsSync(sourceFile(bad))).toBe(true);
    expect((await connection.db.execute(sql`SELECT strip_report#>>'{closedProgressiveScan,reason}' AS held FROM sim_jobs WHERE id=${bad}`))[0]!.held).toBe("archive-restore");
    await tick(2,1);
    const receipt=async()=> (await connection.db.execute(sql`SELECT stripped_at,strip_report->'closedProgressiveFiles' AS files FROM sim_jobs WHERE id=${good}::uuid`))[0]!;
    expect(existsSync(sourceFile(good))).toBe(false);
    expect(await receipt()).toMatchObject({stripped_at:null,files:{complete:false,files:2,automaticVerification:{state:"awaiting-readback"}}});
    // A different process can finish the outstanding post-read after the normal retry is due.
    await connection.sql.end();connection=open();resetRetentionMemory();
    await connection.db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{closedProgressiveScan,retryAfter}',to_jsonb((clock_timestamp()-interval '1 second')::text)) WHERE id=${good}`);
    await tick(3,2);
    expect(existsSync(sourceFile(transferred))).toBe(true);
    expect(existsSync(sourceFile(oldHub))).toBe(true);
    expect((await connection.db.execute(sql`SELECT strip_report#>>'{closedProgressiveScan,reason}' AS held FROM sim_jobs WHERE id=${oldHub}`))[0]!.held).toBe("registered-owner-unavailable");
    expect(ownerProbes.get(transferred)).toBe(3);
    await tick(4,1); // genuinely empty tail wraps the persisted cursor
    await tick(5,1);
    expect(await receipt()).toMatchObject({stripped_at:null,files:{complete:true,files:2,verifiedArchives:1,automaticVerification:{state:"verified"}}});
    expect(await science()).toEqual(initial);
    expect(await readFile(join(jobs,good,"cases/foil/transient_a0/0.5/U"),"utf8")).toBe("unarchived original field");
    expect(await readFile(join(jobs,good,"cases/foil/transient_a0/1/p"),"utf8")).toBe("latest pressure");
    expect([...original.values()].map(x=>x.hits)).toEqual([0,1,3,1,0]);
    const { verifyClosedWorkingFileRead } = await import("../../api/test/closed-working-file-read-fixture");
    await connection.db.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}::uuid`);
    await connection.db.execute(sql`UPDATE progressive_worker_reports SET sequence=1,content_signature=${sha("r")},
      assignment_signature=${assignments.get(good)!} WHERE sim_job_id=${good}::uuid`);
    await verifyClosedWorkingFileRead(connection.db,good,rootPath,volume,python,assignments.get(good)!,mode=>{readFault=mode;});
    // A future closed execution can sort before the current durable cursor.
    const future=owned(0), remote=generate(future,"retiring") as ProgressiveEvidenceCustodyReceipt["remote"];
    const [late]=await fixture(connection.db,future,1,{remote,base:upstream});
    assignments.set(future,late!.assignment!.contentSignature);generate(future,"bind",late!.signed);
    await connection.db.execute(sql`UPDATE result_attempts SET regime='urans',status='failed',valid_for_polar=false WHERE id=${late!.attempt}`);
    original.set(late!.upload,{path:join(volume,future+".tar.zst"),remote,hits:0,failPost:false});
    await tick(6,1);await tick(7,1);await tick(8,1);
    expect(original.get(late!.upload)?.hits).toBe(2);
    expect(existsSync(sourceFile(future))).toBe(false);
    expect((await connection.db.execute(sql`SELECT stripped_at,strip_report->'closedProgressiveFiles' AS receipt FROM sim_jobs WHERE id=${future}`))[0])
      .toMatchObject({stripped_at:null,receipt:{complete:true,automaticVerification:{state:"verified"}}});
    // The old partial strip left the processor tree indefinitely. Test the final
    // disposition through real SQL, the registered HTTP peer and a process restart.
    const directory=join(jobs,future), registration=join(volume,"submissions",future);
    const rankFile=join(directory,"cases/foil/transient_a0/processor0/1/U");
    const antiReplay=join(registration,".submission-accepted.json");
    const fence=await readFile(antiReplay);
    // Let the real archive readers shut down before the test runner can
    // abandon this fixture with its temporary deployment role still set.
    const options={signal:AbortSignal.timeout(150_000),volume,timeoutMs:10_000};
    const inspect=()=>retireClosedWorkerJob(connection.db,future,{...options,action:"preview"});
    await expect(inspect()).rejects.toThrow(/settled/);
    await connection.db.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_state='failed',"ingestedAt"=now()
      WHERE id=${future}`);
    await connection.db.execute(sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=false WHERE id=1`);
    await connection.db.execute(sql`UPDATE progressive_worker_reports SET sequence=1,content_signature=${sha("stopped")},
      assignment_signature=${assignments.get(future)!} WHERE sim_job_id=${future}::uuid`);
    const saved=async()=>connection.db.execute(sql`SELECT status,regime,id,evidence_payload::text FROM result_attempts
      WHERE sim_job_id=${future}::uuid`);
    const recorded=await saved();
    expect(recorded).toMatchObject([{status:"failed",regime:"urans"}]);
    protectedJobs.add(future);
    await expect(inspect()).rejects.toThrow(/Historical raw/);
    protectedJobs.delete(future);
    readFault="bad-bytes";
    await expect(inspect()).rejects.toThrow();
    readFault=null;
    expect(existsSync(rankFile)).toBe(true);
    const diagnostic=join(directory,"cases/foil/transient_a0/urans_impulse_recovery.json");
    const diagnosticBytes=await readFile(diagnostic);
    // Same size, different bytes. A familiar name cannot make this disposable.
    await writeFile(diagnostic,Buffer.alloc(diagnosticBytes.length));
    await expect(inspect()).rejects.toThrow();
    expect(await readFile(rankFile,"utf8")).toBe("rank-local field");
    await writeFile(diagnostic,diagnosticBytes);
    // A partition with an identical filename outside the authenticated case
    // must not be discarded along with the initial and transient partitions.
    const unrelated=join(directory,"cases/other/processor0/constant/polyMesh");
    await mkdir(unrelated,{recursive:true});
    await writeFile(join(unrelated,"faceZones"),"partitioned initial mesh");
    await expect(inspect()).rejects.toThrow();
    expect(await readFile(join(unrelated,"faceZones"),"utf8")).toBe("partitioned initial mesh");
    await rm(join(directory,"cases/other"),{recursive:true});
    const planned=await inspect();
    expect(planned).toMatchObject({job:future,status:"planned"});
    expect(planned.allocatedBytes).toBeGreaterThan(0);
    await connection.sql.end();connection=open();
    const finish=(plan:string)=>retireClosedWorkerJob(connection.db,future,{...options,action:"apply",plan});
    await expect(finish(sha("different plan"))).rejects.toThrow(/plan changed/);
    await connection.db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sim_job_id=${future}::uuid`);
    await expect(finish(planned.plan)).rejects.toThrow(/settled/);
    await connection.db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=now() WHERE sim_job_id=${future}::uuid`);
    expect(await readFile(rankFile,"utf8")).toBe("rank-local field");
    // The verified native process keeps the file locks throughout. Another
    // database session can write before and after the atomic rename, even
    // when the process has not finished deleting the detached directory.
    const observer = open();
    const blocker = open();
    const finalBlocker = open();
    let releaseBlocker: (() => void) | undefined;
    let blocked: Promise<unknown> | undefined;
    let releaseFinalBlocker: (() => void) | undefined;
    let finalBlocked: Promise<unknown> | undefined;
    let applied: Promise<Awaited<ReturnType<typeof finish>>> | undefined;
    let ended: Promise<never> | undefined;
    const phases = ["verified","detaching","unlinking"];
    const beforePython = process.env.AIRFOILFOAM_RETENTION_PYTHON;
    const observerScript = join(rootPath,"apps/sweeper/test-support/observe-retirement-fence.py");
    const wrapper = join(volume,"observe-peer");
    const peerCount = join(volume,"worker-peer-count");
    const quote = (path: string) => "'" + path.replaceAll("'", "'\\''") + "'";
    const archiveHitsBeforeRetirement = original.get(late!.upload)?.hits;
    try {
      await writeFile(wrapper, `#!/bin/sh
case "$3" in
  *airfoilfoam.worker_retirement*) printf x >> ${quote(peerCount)}; exec ${quote(python)} -IB ${quote(observerScript)} "$@" ;;
  *) exec ${quote(python)} "$@" ;;
esac
`, {mode:0o700});
      process.env.AIRFOILFOAM_RETENTION_PYTHON = wrapper;
      let readyResolve!: () => void;
      let readyReject!: (error: unknown) => void;
      const ready = new Promise<void>((resolve, reject) => {
        readyResolve = resolve;
        readyReject = reject;
      });
      let releaseResolve!: () => void;
      const release = new Promise<void>(resolve => { releaseResolve = resolve; });
      releaseBlocker = () => releaseResolve();
      blocked = blocker.db.transaction(async raw => {
        try {
          const tx = raw as unknown as DB;
          await tx.execute(sql`LOCK TABLE ${sql.identifier("progressive_worker_evidence_delivery_claims")} IN ROW EXCLUSIVE MODE`);
          readyResolve();
          await release;
        } catch (error) {
          readyReject(error);
          throw error;
        }
      });
      await ready;
      applied = finish(planned.plan);
      let settled = false;
      void applied.then(() => { settled = true; }, () => { settled = true; });
      const expectedArchiveHits = archiveHitsBeforeRetirement! + 1;
      const archiveReadDeadline = Date.now() + 15_000;
      while ((original.get(late!.upload)?.hits ?? 0) < expectedArchiveHits) {
        if (Date.now() > archiveReadDeadline) throw Error("retirement peer did not perform its bounded archive read");
        await new Promise(resolve => setTimeout(resolve,25));
      }
      await new Promise(resolve => setTimeout(resolve,100));
      expect(settled).toBe(false);
      expect(existsSync(directory)).toBe(true);
      expect((await observer.db.execute(sql`SELECT strip_report ? 'workerRetirement' AS retired
        FROM sim_jobs WHERE id=${future}::uuid`))[0]?.retired).toBe(false);
      releaseBlocker();
      await blocked;
      ended = applied.then(() => { throw Error("peer finished before lock probe"); });
      for (const phase of phases) {
        const marker = join(volume,phase);
        const until = Date.now()+60_000;
        while (!existsSync(marker)) {
          if (Date.now() > until) throw Error("retirement peer missed " + phase);
          await Promise.race([ended, new Promise(resolve => setTimeout(resolve,25))]);
        }
        const witness = await observer.db.execute(sql`SELECT id FROM sim_jobs
          WHERE id=${future}::uuid FOR UPDATE SKIP LOCKED`);
        expect(witness.length,phase).toBe(phase === "detaching" ? 0 : 1);
        expect(existsSync(directory)).toBe(phase !== "unlinking");
        expect(existsSync(join(registration,".retiring"))).toBe(phase === "unlinking");
        let finalReady: Promise<void> | undefined;
        if (phase === "unlinking") {
          let finalReadyResolve!: () => void;
          let finalReadyReject!: (error: unknown) => void;
          finalReady = new Promise<void>((resolve, reject) => {
            finalReadyResolve = resolve;
            finalReadyReject = reject;
          });
          let finalReleaseResolve!: () => void;
          const finalRelease = new Promise<void>(resolve => { finalReleaseResolve = resolve; });
          releaseFinalBlocker = () => finalReleaseResolve();
          finalBlocked = finalBlocker.db.transaction(async raw => {
            try {
              const tx = raw as unknown as DB;
              await tx.execute(sql`LOCK TABLE ${sql.identifier("progressive_worker_evidence_delivery_claims")} IN ROW EXCLUSIVE MODE`);
              finalReadyResolve();
              await finalRelease;
            } catch (error) {
              finalReadyReject(error);
              throw error;
            }
          });
        }
        await writeFile(marker+".continue","");
        if (phase === "unlinking") {
          await finalReady;
          expect(existsSync(directory)).toBe(false);
          expect((await observer.db.execute(sql`SELECT strip_report#>>'{workerRetirement,state}' AS state
            FROM sim_jobs WHERE id=${future}::uuid`))[0]?.state).toBe("authorized");
          await new Promise(resolve => setTimeout(resolve,650));
          expect(settled).toBe(false);
          releaseFinalBlocker?.();
          await finalBlocked;
        }
      }
      expect(await applied).toEqual({...planned,status:"removed"});
      expect(await readFile(peerCount,"utf8")).toBe("xx");
    } finally {
      if (beforePython === undefined) delete process.env.AIRFOILFOAM_RETENTION_PYTHON;
      else process.env.AIRFOILFOAM_RETENTION_PYTHON = beforePython;
      for (const phase of phases) await writeFile(join(volume,phase+".continue"),"");
      releaseFinalBlocker?.();
      await finalBlocked?.catch(() => {});
      releaseBlocker?.();
      await blocked?.catch(() => {});
      await ended?.catch(() => {});
      await applied?.catch(() => {});
      await observer.sql.end();
      await finalBlocker.sql.end();
      await blocker.sql.end();
    }
    expect(existsSync(directory)).toBe(false);
    expect(existsSync(join(registration,".retiring"))).toBe(false);
    expect(existsSync(join(registration,".retirement-intent"))).toBe(false);
    expect(await readFile(antiReplay)).toEqual(fence);
    expect(await saved()).toEqual(recorded);
    expect(createHash("sha256").update(await readFile(join(volume,future+".tar.zst"))).digest("hex")).toBe(remote.storedSha256);
    expect(original.get(late!.upload)?.hits).toBe(archiveHitsBeforeRetirement! + 1);
    expect(existsSync(join(jobs,good))).toBe(true);
    expect((await connection.db.execute(sql`SELECT strip_report#>>'{workerRetirement,state}' AS state,
      strip_report#>>'{closedProgressiveFiles,complete}' AS earlier FROM sim_jobs WHERE id=${future}`))[0])
      .toEqual({state:"removed",earlier:"true"});
    await expect(finish(planned.plan)).rejects.toThrow(/settled/);

    // R75: new closed jobs can sort behind a long-lived UUID cursor. Use the
    // same registered hub, actual native files and full archive restore path.
    const migration = await readFile(new URL("../../../packages/db/migrations/0268_closed_progressive_first_attempt.sql",import.meta.url),"utf8");
    for (let pass=0;pass<2;pass++) for (const statement of migration.split("--> statement-breakpoint"))
      if (statement.trim()) await connection.db.execute(sql.raw(statement));
    const fresh = (n:number) => "00000000-0000-4000-9000-"+String(n).padStart(12,"0");
    const rollbackJob=fresh(1),freshGood=fresh(2),freshBad=fresh(3);
    const freshObjects = new Map<string,{attempt:string;upload:string}>();
    const seedFresh = async (id:string, minutes:number, kind:"good"|"bad-member"|"protected") => {
      const archive=kind==="protected" ? undefined : generate(id,kind) as ProgressiveEvidenceCustodyReceipt["remote"];
      const [point]=await fixture(connection.db,id,1,{remote:archive,base:upstream});
      assignments.set(id,point!.assignment!.contentSignature);
      freshObjects.set(id,point!);
      if (archive) {
        generate(id,"bind",point!.signed);
        original.set(point!.upload,{path:join(volume,id+".tar.zst"),remote:archive,hits:0,failPost:false});
      } else protectedJobs.add(id);
      await connection.db.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_state=${id===freshGood?"completed":"failed"},
        "finishedAt"=${new Date(clock.getTime()-(minutes+10)*60_000).toISOString()}::timestamptz,
        "ingestedAt"=${new Date(clock.getTime()-minutes*60_000).toISOString()}::timestamptz WHERE id=${id}::uuid`);
      await connection.db.execute(sql`UPDATE result_attempts SET regime='urans',status='failed',valid_for_polar=false,aoa_deg=0,
        converged=false,cl=0.43,cd=0.018,cm=-0.03,evidence_payload='{"force_history":{"t":[0.01,0.02],"cl":[0.42,0.43],"cd":[0.02,0.018]}}'::jsonb WHERE id=${point!.attempt}::uuid`);
    };
    for (const [id,minutes] of [[rollbackJob,110],[freshGood,100],[freshBad,120]] as const)
      await seedFresh(id,minutes,id===freshBad?"bad-member":"good");
    const unready:string[]=[];
    for (let n=0;n<12;n++) {
      const id=fresh(100+n);unready.push(id);
      await fixture(connection.db,id,1,{base:upstream});
      await connection.db.execute(sql`UPDATE sim_jobs SET "finishedAt"=${new Date(clock.getTime()-70*60_000).toISOString()}::timestamptz,
        "ingestedAt"=${new Date(clock.getTime()-60*60_000).toISOString()}::timestamptz,
        ingest_lease_token=${n%3===0?randomUUID():null}::uuid,
        ingest_lease_expires_at=${n%3===0?new Date(Date.now()+3600_000).toISOString():null}::timestamptz WHERE id=${id}::uuid`);
      if(n%3===1)await connection.db.execute(sql`UPDATE progressive_worker_archive_reclaims SET completed_at=NULL WHERE sim_job_id=${id}::uuid`);
      if(n%3===2)await connection.db.execute(sql`UPDATE sim_jobs SET "finishedAt"=${new Date(clock.getTime()+15*3600_000).toISOString()}::timestamptz WHERE id=${id}::uuid`);
    }
    await connection.db.execute(sql`UPDATE sweeper_state SET closed_progressive_retention_after_id=${owned(8)}::uuid,
      closed_progressive_retention_prefer_first_attempt=true WHERE id=1`);
    const turn=async()=> (await connection.db.execute(sql`SELECT closed_progressive_retention_after_id AS cursor,
      closed_progressive_retention_prefer_first_attempt AS fresh FROM sweeper_state WHERE id=1`))[0]!;
    const freshScience=()=>connection.db.execute(sql`SELECT id,result_id,status,valid_for_polar,cl,cd,cm,evidence_payload::text AS original
      FROM result_attempts WHERE sim_job_id IN (${rollbackJob}::uuid,${freshGood}::uuid,${freshBad}::uuid) ORDER BY id`);
    const beforeFresh=await freshScience();
    const singleStart=performance.now();
    await tick(9,1);
    const singleMs=performance.now()-singleStart;
    expect(await turn()).toEqual({cursor:owned(8),fresh:false});
    expect(original.get(freshObjects.get(freshGood)!.upload)?.hits).toBe(2);
    expect(existsSync(sourceFile(freshGood))).toBe(false);
    expect((await connection.db.execute(sql`SELECT strip_report#>>'{closedProgressiveFiles,complete}' AS complete FROM sim_jobs WHERE id=${freshGood}::uuid`))[0])
      .toEqual({complete:"true"});
    expect((await connection.db.execute(sql`SELECT count(*)::int AS n FROM sim_jobs WHERE id IN (${sql.join(unready.map(id=>sql`${id}::uuid`),sql`,`)}) AND strip_report IS NOT NULL`))[0]).toEqual({n:0});
    await connection.sql.end();connection=open();resetRetentionMemory();
    await tick(10,1);
    expect(await turn()).toEqual({cursor:oldHub,fresh:true});
    expect(original.get(freshObjects.get(rollbackJob)!.upload)?.hits).toBe(0);

    // Fail the SQL receipt after native unlink. The durable turn must survive
    // that rollback; recovery still restores/authenticates every archive.
    await connection.db.execute(sql`CREATE SEQUENCE first_attempt_rollback`);
    await connection.db.execute(sql.raw(`CREATE FUNCTION fail_first_attempt_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN IF NEW.id='${rollbackJob}'::uuid AND NEW.strip_report ? 'closedProgressiveFiles'
        AND nextval('first_attempt_rollback')=1 THEN RAISE EXCEPTION 'fixture receipt rollback'; END IF; RETURN NEW; END $$`));
    await connection.db.execute(sql`CREATE TRIGGER first_attempt_rollback BEFORE UPDATE ON sim_jobs FOR EACH ROW EXECUTE FUNCTION fail_first_attempt_receipt()`);
    await tick(11,1);
    expect(await turn()).toEqual({cursor:oldHub,fresh:false});
    expect(existsSync(sourceFile(rollbackJob))).toBe(false);
    expect((await connection.db.execute(sql`SELECT strip_report ? 'closedProgressiveFiles' AS recorded FROM sim_jobs WHERE id=${rollbackJob}::uuid`))[0]).toEqual({recorded:false});
    await connection.sql.end();connection=open();resetRetentionMemory();
    await tick(12,1);
    expect(await turn()).toEqual({cursor:null,fresh:true});
    await tick(13,1);
    expect(existsSync(sourceFile(freshBad))).toBe(true);
    expect((await connection.db.execute(sql`SELECT strip_report#>>'{closedProgressiveScan,reason}' AS reason FROM sim_jobs WHERE id=${freshBad}::uuid`))[0]).toEqual({reason:"archive-restore"});
    await connection.db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{closedProgressiveScan,retryAfter}',to_jsonb((clock_timestamp()-interval '1 second')::text)) WHERE id=${rollbackJob}::uuid`);
    await tick(14,1);
    expect(original.get(freshObjects.get(rollbackJob)!.upload)?.hits).toBeGreaterThanOrEqual(3);
    expect((await connection.db.execute(sql`SELECT strip_report#>>'{closedProgressiveFiles,complete}' AS complete,
      strip_report#>>'{closedProgressiveFiles,automaticVerification,state}' AS verified FROM sim_jobs WHERE id=${rollbackJob}::uuid`))[0])
      .toEqual({complete:"true",verified:"verified"});
    expect(await freshScience()).toEqual(beforeFresh);

    // R76: heavy native reads, a corrupt archive and protected owners share
    // one bounded first turn. Existing leased, too-young and unreclaimed
    // jobs still cannot enter, even with a NULL report and capacity to spare.
    const batch=(n:number)=>fresh(200+n);
    for (let n=0;n<12;n++)
      await seedFresh(batch(n),600-n,n===0 || n===4 || n===10 ? "good" : n===11 ? "bad-member" : "protected");
    const skipToEnd=async()=>connection.db.execute(sql`UPDATE sweeper_state
      SET closed_progressive_retention_after_id=${oldHub}::uuid WHERE id=1`);
    await skipToEnd();
    const observed=()=>[...ownerProbes.keys()].filter(id=>id>=batch(0) && id<=batch(12));
    const pageStart=performance.now();
    await tick(14.25,64);
    const pageMs=performance.now()-pageStart;
    expect(await turn()).toEqual({cursor:oldHub,fresh:false});
    expect(observed()).toEqual([0,11,1,10,2,9,3,8].map(batch));
    const firstResults=await connection.db.execute(sql`SELECT id,strip_report#>>'{closedProgressiveFiles,complete}' AS done,
      strip_report#>>'{closedProgressiveScan,reason}' AS hold,strip_report IS NULL AS untouched FROM sim_jobs
      WHERE id BETWEEN ${batch(0)}::uuid AND ${batch(11)}::uuid ORDER BY id`);
    for (const n of [0,10]) {
      expect(firstResults[n]!.done).toBe("true");
      expect(original.get(freshObjects.get(batch(n))!.upload)?.hits).toBe(2);
      expect(existsSync(sourceFile(batch(n)))).toBe(false);
    }
    expect(firstResults[11]!.hold).toBe("archive-restore");
    expect(firstResults.filter(row=>row.hold==="historical-raw-owner")).toHaveLength(5);
    expect(firstResults.filter(row=>row.untouched).map(row=>row.id)).toEqual([4,5,6,7].map(batch));
    expect(existsSync(sourceFile(batch(11)))).toBe(true);
    expect((await connection.db.execute(sql`SELECT count(*)::int AS n FROM sim_jobs WHERE id IN
      (${sql.join(unready.map(id=>sql`${id}::uuid`),sql`,`)}) AND strip_report IS NOT NULL`))[0]).toEqual({n:0});
    console.info("Closed first-attempt turns",JSON.stringify({singleMs,pageMs,singleOwners:1,pageOwners:observed().length,
      pageVerified:2,pageHeld:6}));

    const {RetentionFiles} = await import("../src/retention-files");
    const sweep=(limit:number,windowMs?:number)=>stripClosedProgressiveJobs(connection.db,
      new RetentionFiles(volume,AbortSignal.timeout(120_000)),clock,1,limit,10_000,undefined,undefined,client.sql,windowMs);
    await connection.sql.end();connection=open();resetRetentionMemory();
    expect(await sweep(64)).toBe(0);
    expect(await turn()).toEqual({cursor:null,fresh:true});
    // An exhausted additional-start window cannot interrupt the oldest
    // owner's native operation, post-read or the next durable UUID turn.
    expect(await sweep(3,0)).toBe(1);
    expect(observed().slice(8)).toEqual([batch(4)]);
    expect(original.get(freshObjects.get(batch(4))!.upload)?.hits).toBe(2);
    expect(await turn()).toEqual({cursor:null,fresh:false});
    await skipToEnd();
    expect(await sweep(64)).toBe(0);
    // During the oldest proof another owner defers both newest jobs. One
    // stays leased and one is free. Neither stale copy can spend the hold.
    await seedFresh(batch(12),588,"protected");
    await connection.db.execute(sql.raw(`CREATE FUNCTION defer_next_first_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN UPDATE sim_jobs SET strip_report='{"closedProgressiveScan":{"reason":"other","retryAfter":"2099-01-01","progressFiles":3}}'
        WHERE id IN ('${batch(7)}'::uuid,'${batch(12)}'::uuid); RETURN NEW; END $$`));
    await connection.db.execute(sql.raw(`CREATE TRIGGER defer_other AFTER UPDATE OF strip_report ON sim_jobs
      FOR EACH ROW WHEN (NEW.id='${batch(5)}'::uuid) EXECUTE FUNCTION defer_next_first_attempt()`));
    const peer=open();
    try {
      expect(await withClosedWorkerRetentionLease(peer.sql,batch(12),AbortSignal.timeout(30_000),()=>sweep(6))).toBe(0);
    } finally { await peer.sql.end(); }
    expect(observed().slice(9)).toEqual([batch(5),batch(6)]);
    expect(await connection.db.execute(sql`SELECT strip_report#>>'{closedProgressiveScan,reason}' AS reason,
      strip_report#>>'{closedProgressiveScan,progressFiles}' AS progress FROM sim_jobs
      WHERE id IN (${batch(7)}::uuid,${batch(12)}::uuid)`)).toEqual(Array(2).fill({reason:"other",progress:"3"}));
    expect(ownerProbes.get(batch(6))).toBe(1);
    expect(engine.deleteJob).not.toHaveBeenCalled();expect(engine.stripJob).not.toHaveBeenCalled();
    expect(captureErrors.mock.calls.flat().map(String).filter(v=>v.includes("Failed query")||v.includes("strip reaper failed"))).toEqual([]);
  } finally {
    captureErrors.mockRestore();resetRetentionMemory();
    if(originalRole===undefined)delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE=originalRole;
    server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));await connection.sql.end();
    await client.db.execute(sql.raw("DROP SCHEMA IF EXISTS "+schema+" CASCADE"));await rm(volume,{recursive:true,force:true});
  }
},180_000);

it.each(["read","release","automatic","first-read-legacy","first-read-automatic","excluded-frames","custodied-frames","prepared-frames"] as const)("reverifies historical working-file receipts through the real hub, database and native archive reader (%s)", async mode => {
  const firstRead = mode.startsWith("first-read-");
  const volume = await mkdtemp(join(tmpdir(),"historical-working-file-reverification-"));
  const schema = "reverification_" + randomUUID().replaceAll("-","");
  const connection = createClient({max:1,connection:{search_path:schema+",public"}});
  const db = connection.db, id = randomUUID(), campaign = randomUUID(), revision = randomUUID();
  const originalRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
  const rootPath = fileURLToPath(new URL("../../../",import.meta.url));
  const python = process.env.AIRFOILFOAM_RETENTION_PYTHON || join(rootPath,".venv/bin/python");
  const Fastify = createRequire(new URL("../../api/package.json",import.meta.url))("fastify");
  const app = Fastify();
  const {registerRetentionOwnerRead} = await import("../../api/src/registered-retention-owner");
  const {RetentionFiles} = await import("../src/retention-files");
  let fault: "generation" | "bytes" | "truncated" | "response" | "stale" | null = null;
  let onDownload: (() => Promise<void>) | undefined;
  let archiveReads = 0;
  try {
    await client.db.execute(sql.raw("CREATE SCHEMA " + schema));
    for (const def of tableDefinitions) await db.execute(sql.raw("CREATE TABLE " + def));
    // Keep the existing ordinary fixture's positional INSERTs, then supply the
    // real additional typed columns used by the hub and re-verifier.
    for (const def of tableDefinitions) {
      const name = def.slice(0,def.indexOf("("));
      const columns = await db.execute(sql`SELECT p.attname AS name,format_type(p.atttypid,p.atttypmod) AS type
        FROM pg_attribute p WHERE p.attrelid=to_regclass(${"public."+name}) AND p.attnum>0 AND NOT p.attisdropped
          AND NOT EXISTS(SELECT FROM pg_attribute f WHERE f.attrelid=to_regclass(${schema+"."+name})
            AND f.attnum>0 AND NOT f.attisdropped AND f.attname=p.attname)`);
      for (const col of columns) await db.execute(sql`ALTER TABLE ${sql.identifier(name)} ADD COLUMN
        ${sql.identifier(String(col.name))} ${sql.raw(String(col.type))}`);
    }
    for (const table of ["progressive_worker_evidence_delivery_claims","solver_evidence_orphan_quarantines",
      "solver_evidence_incomplete_quarantines","progressive_historical_raw_archives","progressive_cfd_budget_extensions",
      "progressive_cfd_evidence","result_media_repairs","result_interpretation_recovery_actions",
      "legacy_urans_archive_gap_recovery_actions","progressive_cfd_recovery_plans","progressive_cfd_units",
      "progressive_work","progressive_generations","calculation_epochs","sim_campaigns","progressive_cfd_execution_stops",
      "progressive_remote_dispatches","registered_remote_solvers"])
      await db.execute(sql`CREATE TABLE ${sql.identifier(table)} (LIKE public.${sql.identifier(table)} INCLUDING DEFAULTS)`);
    const [instance] = await db.execute(sql`SELECT instance_id FROM public.sync_api_settings WHERE id=1`);
    registerRetentionOwnerRead(app,db,async (req,reply) => {
      if (req.headers["x-xfoilfoam-solver-token"] !== token) { reply.code(401).send(); return null; }
      return {id:solver,instanceId:String(instance!.instance_id),authTokenHash:sha(token)};
    });
    app.addHook("onSend",async (_req: unknown,_reply: unknown,payload: string) => {
      if (!payload?.includes('"workingFileReverification"')) return payload;
      const value = JSON.parse(payload);
      if (fault === "response") value.workingFileReverification.unrequested = true;
      if (fault === "stale") value.workingFileReverification.checkedAt = "2025-01-01T00:00:00.000Z";
      return JSON.stringify(value);
    });
    app.get("/api/sync/v1/evidence-uploads/:upload/download",async (_req: unknown,reply: {header:(...a:unknown[])=>unknown;send:(v:unknown)=>unknown}) => {
      archiveReads++;
      await onDownload?.();
      const original = await readFile(join(volume,id+".tar.zst"));
      const bytes = Buffer.from(original);
      if (fault === "bytes") bytes[0] ^= 1;
      reply.header("content-type","application/zstd"); reply.header("content-length",bytes.length);
      reply.header("x-content-sha256",remote.storedSha256);
      reply.header("x-gcs-generation",fault === "generation" ? "17" : remote.generation);
      if (fault === "truncated") reply.header("connection","close");
      return reply.send(fault === "truncated" ? bytes.subarray(0,bytes.length-1) : bytes);
    });
    const base = await app.listen({host:"127.0.0.1",port:0}) + "/api/sync/v1";
    await insertWorkerSettings(db,base);
    await db.execute(sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=false`);
    await db.execute(sql`INSERT INTO sync_sweep_promises(id,source_base_url,registered_solver_id,status)
      VALUES(${promiseId},${base},${solver},'cancelled')`);
    const generate = (action: string,signed?: unknown) => JSON.parse(execFileSync(python,["-B",
      fileURLToPath(new URL("../test-support/automatic-retention-source.py",import.meta.url)),volume,id,action],
      {cwd:rootPath,env:{...process.env,PYTHONPATH:join(rootPath,"src")},input:signed?JSON.stringify(signed):""}).toString());
    const remote = generate(mode === "excluded-frames" || mode === "custodied-frames" || mode === "prepared-frames" ? "excluded-frames" : mode === "release" || firstRead ? "retiring" : "good") as ProgressiveEvidenceCustodyReceipt["remote"];
    // The historical non-media plan predates the named-URANS uniform-link
    // contract. Keep that legacy fixture representable without weakening the
    // native reader's refusal of unaccounted links. Both rank trees remain.
    if (mode === "release") await rm(join(volume,"jobs",id,"cases/foil/transient_a0/processor0/1/uniform"));
    const solverLog = join(volume,"jobs",id,"cases/foil/transient_a0/log.pimpleFoam");
    const solverLogBytes = await readFile(solverLog);
    const [point] = await fixture(db,id,1,{remote,base});
    if (mode === "excluded-frames" || mode === "custodied-frames" || mode === "prepared-frames") {
      const generated = JSON.parse(await readFile(join(volume,"jobs",id,"result.json"),"utf8"));
      const result = (await db.execute(sql`SELECT result_id FROM result_attempts WHERE id=${point!.attempt}`))[0]!.result_id;
      for (const [frameIndex, artifact] of generated.polars[0].attempts[0].evidence_artifacts
        .filter((a: {kind:string}) => a.kind === "frame_image").entries()) {
        await db.execute(sql`INSERT INTO solver_evidence_artifacts(id,kind,result_id,result_attempt_id,engine_job_id,storage_key,field,role,metadata,sha256,byte_size,mime_type)
          VALUES(${randomUUID()},'frame_image',${result},${point!.attempt},${id},${`jobs/${id}/cases/foil/${artifact.path}`},'pressure','frame_image',
            ${JSON.stringify({frameIndex,evidenceBase:"a0/evidence"})}::jsonb,${artifact.sha256},${artifact.byte_size},'image/png')`);
      }
    }
    generate("bind",point!.signed);
    const envelope = point!.assignment!;
    await db.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_state='failed',"ingestedAt"=clock_timestamp(),
      campaign_id=${campaign}::uuid,request_payload=request_payload || ${JSON.stringify({progressive:envelope.scope,engineRequest:envelope.request})}::jsonb`);
    await db.execute(sql`UPDATE result_attempts SET regime='urans',status='failed',valid_for_polar=false,aoa_deg=0,
      cl=0.43,cd=0.018,cm=-0.03,evidence_payload='{"force_history":{"t":[0.01,0.02],"cl":[0.42,0.43]}}'::jsonb`);
    await db.execute(sql`INSERT INTO calculation_epochs(id,current,reason) VALUES(${envelope.scope.epochId},true,'test-only')`);
    await db.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,current_plan_revision_id)
      VALUES(${campaign},'reverification','reverification',${id},${revision})`);
    await db.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature)
      VALUES(${envelope.scope.generationId},${envelope.scope.epochId},${campaign},${revision},'test',${sha("scope")})`);
    await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,auth_token_hash,cpu_capacity)
      VALUES(${solver},${instance!.instance_id},'reverification',${sha(token)},1)`);
    await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
      VALUES(${id},${promiseId},${solver},1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
    const nativePilot: ClosedProgressiveBackend = {async reclaimClosedProgressiveFiles(job,manifests,plan,readbacks) {
      return JSON.parse(execFileSync(python,["-B","-c",`import json,sys
from pathlib import Path
from airfoilfoam.closed_progressive_retention import reclaim_closed_progressive_files
p=json.load(sys.stdin)
print(json.dumps(reclaim_closed_progressive_files(Path(sys.argv[1])/"jobs"/p["job"],p["manifests"],p.get("plan"),p.get("readbacks"),include_working_paths=True)))`,volume],
      {cwd:rootPath,env:{...process.env,PYTHONPATH:join(rootPath,"src")},input:JSON.stringify({job,manifests,plan,readbacks})}).toString());
    }};
    const automatic = mode === "first-read-automatic";
    if (mode === "excluded-frames") {
      await db.execute(sql`INSERT INTO sweeper_state(id) VALUES(1)`);
      const peer = new RetentionFiles(volume,AbortSignal.timeout(150_000));
      const science = await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`);
      const artifacts = await db.execute(sql`SELECT * FROM solver_evidence_artifacts ORDER BY id`);
      const statusBefore = await readFile(join(volume,"jobs",id,"status.json"));
      const frame = join(volume,"jobs",id,"cases/foil/a0/evidence/frames/pressure/f0000.png");
      const frameBytes = await readFile(frame);
      const before = archiveReads;
      await expect(closedProgressiveJob(db,peer,id,{now:new Date(),ageMs:0,timeoutMs:10000,automatic:true,keepMedia:true}))
        .rejects.toThrow(/registered-frame-protection-gap:.*"artifacts":3.*"excluded-from-bundle":3/);
      expect(await stripClosedProgressiveJobs(db,peer,new Date(),0,1,10000)).toBe(0);
      expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report)
        .toMatchObject({closedProgressiveScan:{reason:"registered-frame-protection-gap"}});
      expect(archiveReads).toBe(before);
      expect(await readFile(frame)).toEqual(frameBytes);
      expect(await readFile(solverLog)).toEqual(solverLogBytes);
      expect(await readFile(join(volume,"jobs",id,"status.json"))).toEqual(statusBefore);
      expect(await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`)).toEqual(science);
      expect(await db.execute(sql`SELECT * FROM solver_evidence_artifacts ORDER BY id`)).toEqual(artifacts);
      expect(existsSync(join(volume,"jobs",id,"closed_progressive_files.intent.json"))).toBe(false);
      return;
    }
    if (mode === "custodied-frames" || mode === "prepared-frames") {
      const frameRows = await db.execute(sql`SELECT a.id,a.result_id,a.result_attempt_id,a.storage_key,a.sha256,a.byte_size,a.field,a.metadata,m.sha256 AS manifest_sha256
        FROM solver_evidence_artifacts a JOIN solver_evidence_artifacts m ON m.result_attempt_id=a.result_attempt_id AND m.result_id=a.result_id
          AND m.engine_job_id=${id} AND m.kind='manifest'
        WHERE a.engine_job_id=${id} AND a.kind='frame_image' ORDER BY a.id`);
      const [binding] = await db.execute<{ point_content_signature: string }>(sql`SELECT point_content_signature
        FROM progressive_worker_evidence_attempts WHERE sim_job_id=${id}::uuid AND result_attempt_id=${point!.attempt}::uuid`);
      const frameCustody: FrameImageCustodyReceipt[] = frameRows.map((row) => {
        const metadata = row.metadata as Record<string, unknown>;
        const source = {
          version: 1 as const, solverId: solver, sourceInstanceId: "fixture-instance", promiseId,
          executionId: id, assignmentSignature: sha("assignment"), sequence: 1, reportSignature: sha("report"),
          pointSignature: String(binding!.point_content_signature), remoteResultId: String(row.result_id), remoteAttemptId: String(row.result_attempt_id),
          artifactId: String(row.id), caseSlug: "foil", aoaDeg: 0, manifestSha256: String(row.manifest_sha256),
          path: String(row.storage_key), field: String(row.field), frameIndex: Number(metadata.frameIndex), role: "frame_image" as const,
          mimeType: "image/png" as const, sha256: String(row.sha256), byteSize: Number(row.byte_size),
        };
        const object = { backend: "gcs" as const, bucket: "fixture-bucket", objectKey: `worker-frame-images/v1/sha256/${source.sha256.slice(0,2)}/${source.sha256}`,
          generation: "1", mimeType: "image/png" as const, sha256: source.sha256, byteSize: source.byteSize, crc32c: "AAAAAA==", verifiedAt: new Date().toISOString() };
        return { version: 1, sourceSha256: analysisContentHash(source), source, object };
      });
      const artifactsBefore = await db.execute(sql`SELECT * FROM solver_evidence_artifacts ORDER BY id`);
      const resultBefore = await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`);
      const removed = await closedProgressiveJob(db,new RetentionFiles(volume,AbortSignal.timeout(150_000)),id,
        mode === "prepared-frames"
          ? {
              now:new Date(),ageMs:0,timeoutMs:10000,automatic:true,keepMedia:true,
              prepareFrameCustody: async (_job, points) => {
                expect(points).toEqual([{
                  attemptId: String(point!.attempt),
                  resultId: String(frameRows[0]!.result_id),
                  pointSignature: String(binding!.point_content_signature),
                }]);
                return frameCustody;
              },
            }
          : {now:new Date(),ageMs:0,timeoutMs:10000,automatic:true,keepMedia:true,frameCustody});
      expect(removed.settled).toBe(true);
      expect(frameRows).toHaveLength(3);
      for (const row of frameRows) expect(existsSync(join(volume,id,"cases/foil",String(row.storage_key).split("/cases/foil/")[1]))).toBe(false);
      expect(await db.execute(sql`SELECT * FROM solver_evidence_artifacts ORDER BY id`)).toEqual(artifactsBefore);
      expect(await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`)).toEqual(resultBefore);
      return;
    }
    await closedProgressiveJob(db,automatic ? new RetentionFiles(volume,AbortSignal.timeout(150_000)) : nativePilot,id,
      {now:new Date(),ageMs:0,timeoutMs:10000,...(firstRead ? {keepMedia:true,automatic} : {})});
    const report = async () => (await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report;
    if (firstRead) {
      if (automatic) {
        await db.execute(sql`INSERT INTO sweeper_state(id) VALUES(1)`);
        expect(await stripClosedProgressiveJobs(db,new RetentionFiles(volume,AbortSignal.timeout(150_000)),new Date(),0,1,10000)).toBe(1);
      }
      // Reproduce the historical gap after a genuine completed ordinary proof.
      await db.execute(sql`UPDATE sim_jobs SET engine_state='completed',strip_report=strip_report-'closedWorkingFileRead' WHERE id=${id}`);
      const original = await report() as {closedProgressiveFiles:{planSha256:string;automaticVerification?:unknown}};
      expect(original.closedProgressiveFiles).toMatchObject({complete:true,outcome:"duplicate-files",mediaSha256:expect.stringMatching(/^[a-f0-9]{64}$/)});
      if (automatic) expect(original.closedProgressiveFiles.automaticVerification).toMatchObject({state:"verified"});
      else expect(original.closedProgressiveFiles).not.toHaveProperty("automaticVerification");
      const stateFile = join(volume,"jobs",id,"status.json");
      const filesBefore = await readFile(stateFile);
      const science = await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`);
      const request = (await db.execute(sql`SELECT request_payload FROM sim_jobs WHERE id=${id}`))[0]!.request_payload;
      // Cheaply rejected ownership must not spend an archive read or create retry metadata.
      const before = archiveReads;
      if (automatic) {
        // A timeout happens during selection, before any candidate is returned.
        // Each kind of work must still receive its turn on subsequent ticks.
        const dialect = new PgDialect();
        const lookups: string[] = [];
        const timedOutDb = new Proxy(db, {get(target,key) {
          if (key !== "transaction") return Reflect.get(target,key);
          return (fn: Parameters<DB["transaction"]>[0]) => target.transaction(tx => fn(new Proxy(tx, {
            get(client,prop) {
              if (prop !== "execute") return Reflect.get(client,prop);
              return (query: Parameters<DB["execute"]>[0]) => {
                const text = typeof query === "string" ? query : dialect.sqlToQuery(query.getSQL()).sql;
                if (text.startsWith("SELECT set_config")) return client.execute(query);
                lookups.push(text);
                throw Object.assign(Error("candidate statement timeout"), {code:"57014"});
              };
            },
          })));
        }});
        for (let tick = 0; tick < 3; tick++) {
          await expect(retireNextWorkerJob(timedOutDb, AbortSignal.timeout(10_000), volume))
            .rejects.toThrow("candidate statement timeout");
        }
        expect(new Set(lookups).size).toBe(3);
        const reads = lookups.filter(t => t.includes("closedWorkingFileReadRetry"));
        expect(reads).toHaveLength(1);
        expect(reads[0]).toContain("live_edges AS MATERIALIZED");
      }
      // Protect either kind of link, even when the other key is absent.
      const childId = randomUUID();
      await db.execute(sql`INSERT INTO sim_jobs(id,status,parent_job_id,request_payload)
        VALUES(${childId},'running',${id},'{}')`);
      expect(await retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume)).toBeNull();
      await db.execute(sql`UPDATE sim_jobs SET parent_job_id=NULL,
        request_payload=${JSON.stringify({engineRequest:{continue_from:{engine_job_id:id}}})}::jsonb WHERE id=${childId}`);
      expect(await retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume)).toBeNull();
      expect(archiveReads).toBe(before);
      expect(await report()).toEqual(original);
      await db.execute(sql`DELETE FROM sim_jobs WHERE id=${childId}`);
      await db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sim_job_id=${id}`);
      expect(await retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume)).toBeNull();
      expect(archiveReads).toBe(before);
      expect(await report()).toEqual(original);
      await db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=now() WHERE sim_job_id=${id}`);
      // An old plan's cooldown must not postpone a new exact receipt.
      await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report || ${JSON.stringify({closedWorkingFileReadRetry:{
        plan:sha("old plan"),attempts:6,after:"2099-01-01T00:00:00Z"}})}::jsonb WHERE id=${id}`);
      await db.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
        '{remoteProgressiveExecution,contentSignature}',${JSON.stringify(sha("changed assignment"))}::jsonb) WHERE id=${id}`);
      expect(await retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume)).toBeNull();
      expect(await report()).toMatchObject({closedWorkingFileReadRetry:{phase:"proof",attempts:1}});
      expect(archiveReads).toBe(before);
      await db.execute(sql`UPDATE sim_jobs SET request_payload=${JSON.stringify(request)}::jsonb WHERE id=${id}`);
      expect(await retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume)).toBeNull();
      expect(archiveReads).toBe(before);
      await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
        '{closedWorkingFileReadRetry,after}','"2001-01-01T00:00:00Z"') WHERE id=${id}`);
      fault = "generation";
      expect(await retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume)).toBeNull();
      expect(await report()).toMatchObject({closedWorkingFileReadRetry:{phase:"read",attempts:2}});
      expect(archiveReads).toBe(before+1);
      const [cooldown] = await db.execute(sql`SELECT
        (strip_report#>>'{closedWorkingFileReadRetry,after}')::timestamptz-
        (strip_report#>>'{closedWorkingFileReadRetry,attemptedAt}')::timestamptz BETWEEN interval '59 minutes' AND interval '61 minutes' AS bounded
        FROM sim_jobs WHERE id=${id}`);
      expect(cooldown!.bounded).toBe(true);
      // Saturated retry history still has a finite delay and counter.
      await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(jsonb_set(strip_report,
        '{closedWorkingFileReadRetry,after}','"2001-01-01T00:00:00Z"'),'{closedWorkingFileReadRetry,attempts}','999') WHERE id=${id}`);
      expect(await retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume)).toBeNull();
      expect(await report()).toMatchObject({closedWorkingFileReadRetry:{phase:"read",attempts:6}});
      const [capped] = await db.execute(sql`SELECT
        (strip_report#>>'{closedWorkingFileReadRetry,after}')::timestamptz-
        (strip_report#>>'{closedWorkingFileReadRetry,attemptedAt}')::timestamptz BETWEEN interval '959 minutes' AND interval '961 minutes' AS bounded
        FROM sim_jobs WHERE id=${id}`);
      expect(capped!.bounded).toBe(true);
      fault = null;
      await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
        '{closedWorkingFileReadRetry,after}','"2001-01-01T00:00:00Z"') WHERE id=${id}`);
      expect(await retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume)).toMatchObject({
        kind:"closed-working-file-read",job:id,status:"registered",plan:original.closedProgressiveFiles.planSha256,sources:1});
      expect(archiveReads).toBe(before+3);
      const registered = await report() as Record<string,unknown>;
      expect(registered.closedProgressiveFiles).toEqual(original.closedProgressiveFiles);
      expect(registered.closedWorkingFileRead).toMatchObject({plan:original.closedProgressiveFiles.planSha256,sources:expect.any(Array)});
      expect(registered).not.toHaveProperty("closedWorkingFileReadRetry");
      expect(registered).not.toHaveProperty("closedWorkingFileReverification");
      expect(registered).not.toHaveProperty("workerRetirement");
      expect(await readFile(stateFile)).toEqual(filesBefore);
      expect(await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`)).toEqual(science);
      if (automatic) {
        // Keep another unread job pending while retirement is ready. This
        // deliberately lacks its local tree; a failed read must get its own
        // turn without starving retirement or running a parallel exchange.
        const queued = randomUUID();
        const [waiting] = await fixture(db,queued,1,{remote,base});
        await db.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_state='completed',"ingestedAt"=clock_timestamp(),
          campaign_id=${campaign}::uuid,strip_report=${JSON.stringify(original)}::jsonb,
          request_payload=request_payload || ${JSON.stringify({progressive:waiting!.assignment!.scope,engineRequest:waiting!.assignment!.request})}::jsonb
          WHERE id=${queued}`);
        const outcomes = await Promise.all([
          retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume),
          retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume),
        ]);
        expect(outcomes).toEqual([expect.objectContaining({job:id,status:"removed"}),null]);
        expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${queued}`))[0]!.strip_report)
          .toMatchObject({closedWorkingFileReadRetry:{attempts:1}});
        // Retirement independently restores the original once more; the held
        // queued proof spends no archive download of its own.
        expect(archiveReads).toBe(before+4);
        expect(existsSync(join(volume,"jobs",id))).toBe(false);
        expect(await report()).toMatchObject({workerRetirement:{state:"removed",queueLane:"new"}});
        // Include the unread fixture's real attempt in the conservation proof.
        const queuedScience = await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`);

        // Continue this real registration/native-retirement journey with the
        // observed queue shape. These candidates deliberately lack scientific
        // custody: selection must rotate, but the normal gate must retain them.
        // A bounded transfer's next ready turn is represented only by its
        // existing durable retry metadata, never by new files or weaker proof.
        const fresh = Array.from({length:2039},() => randomUUID());
        const recovery = randomUUID(), preparation = [randomUUID(),randomUUID()], failures =
          Array.from({length:5},() => randomUUID()), deferred = randomUUID();
        const handedOff = [randomUUID(),randomUUID()];
        const candidates = [...fresh,recovery,...preparation,...failures,deferred,...handedOff];
        const indexedReport = {closedProgressiveFiles:original.closedProgressiveFiles,
          closedWorkingFileRead:registered.closedWorkingFileRead};
        await db.execute(sql`INSERT INTO sim_jobs(id,status,engine_state,engine_job_id,request_payload,"ingestedAt",strip_report)
          SELECT candidate::uuid,'cancelled','completed',candidate,${JSON.stringify(request)}::jsonb,
            clock_timestamp(),${JSON.stringify(indexedReport)}::jsonb
          FROM jsonb_array_elements_text(${JSON.stringify(candidates)}::jsonb) rows(candidate)`);
        await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
          '{closedProgressiveFiles,bytes}',to_jsonb(40000000000::bigint-ordinality))
          FROM jsonb_array_elements_text(${JSON.stringify(fresh)}::jsonb) WITH ORDINALITY rows(candidate,ordinality)
          WHERE id=candidate::uuid`);
        for (const [index,job] of failures.entries()) {
          await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report || jsonb_build_object(
            'workerRetirementRetry',jsonb_build_object('reason',${index===3 ? "bounded frame image transfer" : "timeout"}::text,
              'queueLane','retry','progressFiles',0,'progressBytes',0,
              'attemptedAt',clock_timestamp()-(${10-index}::int*interval '1 day'),
              'after',clock_timestamp()-interval '1 second')) WHERE id=${job}`);
          await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{closedProgressiveFiles,bytes}',
            to_jsonb(${index===4 ? 41000000000 : (index+1)*1000000000}::bigint)) WHERE id=${job}`);
        }
        // Small FAST candidates would lose every bytes-first turn to the
        // historical backlog. They are queue hints only and lack real custody.
        for (const [index,job] of handedOff.entries())
          await db.execute(sql`UPDATE sim_jobs SET status='done',"ingestedAt"=now()-(${2-index}::int*interval '1 minute'),
            request_payload=jsonb_set(request_payload,
              '{remoteProgressiveExecution,request,solver,flow_solver_family}','"simpleFoam"')
            WHERE id=${job}`);
        // Existing retry records need no new marker to earn a progress turn.
        for (const [index,job] of preparation.entries())
          await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report || jsonb_build_object(
            'workerRetirementRetry',jsonb_build_object('reason',${index ? "bounded frame image transfer" : "bounded original media transfer"}::text,
              'progressFiles',8,'progressBytes',1024,
              'attemptedAt',clock_timestamp()-(${5-index}::int*interval '1 day'),
              'after',clock_timestamp()-interval '1 second')) WHERE id=${job}`);
        await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report || jsonb_build_object('workerRetirement',
          jsonb_build_object('state','authorized','plan',${sha("recovery-first")}::text,'queueLane','new',
            'authorizedAt',clock_timestamp()-interval '2 days')) WHERE id=${recovery}`);
        await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report || jsonb_build_object('workerRetirementRetry',
          jsonb_build_object('reason','bounded original media transfer','progressFiles',0,'progressBytes',0,
            'queueLane','retry','attemptedAt',clock_timestamp()-interval '1 day',
            'after',clock_timestamp()+interval '1 hour')) WHERE id=${deferred}`);

        const selected: string[] = [], dialect = new PgDialect();
        let selectorStatement = "";
        const observeQueue = new Proxy(db,{get(target,key) {
          if (key!=="transaction") return Reflect.get(target,key);
          return (fn: Parameters<DB["transaction"]>[0]) => target.transaction(tx => fn(new Proxy(tx,{get(connection,prop) {
            if (prop!=="execute") return Reflect.get(connection,prop);
            return async (query: Parameters<DB["execute"]>[0]) => {
              const statement = typeof query==="string" ? query : dialect.sqlToQuery(query.getSQL()).sql;
              const rows = await connection.execute(query);
              if (statement.startsWith("WITH queued AS MATERIALIZED")) {
                expect(statement.match(/FROM sim_jobs\b/g)).toHaveLength(1);
                selectorStatement = statement;
                if (rows[0]) selected.push(String(rows[0].id));
              }
              return rows;
            };
          }})));
        }});
        const dispatch = async (expected: string) => {
          const count = selected.length;
          expect(await retireNextWorkerJob(observeQueue,AbortSignal.timeout(150_000),volume)).toBeNull();
          expect(selected.slice(count)).toEqual([expected]);
          const [row] = await db.execute(sql`SELECT strip_report->'workerRetirementRetry' AS retry FROM sim_jobs WHERE id=${expected}`);
          expect(row!.retry).toMatchObject({queueLane:expect.stringMatching(/^(new|preparation|retry)$/)});
          return row!.retry as {queueLane:string};
        };
        expect((await dispatch(recovery)).queueLane).toBe("new");
        for (let turn=0;turn<5;turn++) {
          const progress = preparation[turn%2]!;
          expect((await dispatch(progress)).queueLane).toBe("preparation");
          // A later bounded wave is due; preserve its actual last-selection
          // timestamp so fairness is obtained from the database, not memory.
          await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{workerRetirementRetry}',
            strip_report->'workerRetirementRetry' || jsonb_build_object('reason',${turn%2 ? "bounded frame image transfer" : "bounded original media transfer"}::text,
              'progressFiles',8,'progressBytes',1024,'after',clock_timestamp()-interval '1 second')) WHERE id=${progress}`);
          expect((await dispatch(failures[turn]!)).queueLane).toBe("retry");
          // Even if a failure becomes due immediately, its new timestamp must
          // move it behind older failures, including the 41-GB timeout.
          await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{workerRetirementRetry,after}',
            to_jsonb((clock_timestamp()-interval '1 second')::text)) WHERE id=${failures[turn]!}`);
          if (turn < handedOff.length) expect((await dispatch(handedOff[turn]!)).queueLane).toBe("new");
          expect((await dispatch(fresh[turn]!)).queueLane).toBe("new");
        }
        expect(selected).not.toContain(deferred);
        expect(archiveReads).toBe(before+4);

        // Compare the actual selector's unchanged eligibility predicate before
        // and after the index/detoast fence, including SQL/JSON null, scalar,
        // array, unknown and malformed nested input. None is sent to removal.
        const malformed = [undefined,null,false,true,0,"closedWorkingFileRead","processorRegistered",[],
          ["closedWorkingFileRead","processorRegistered","remoteProgressiveExecution"],[request,indexedReport],{}];
        const requestVariants = [
          ...malformed.map(value => ({value,eligible:false})),
          {value:request,eligible:true},
          {value:{...(request as Record<string,unknown>),unknown:{nested:[null,"future"]}},eligible:true},
          {value:{remoteSolver:true,remoteProgressiveExecution:null},eligible:true},
          {value:{remoteSolver:"true",remoteProgressiveExecution:[]},eligible:true},
          {value:{remoteSolver:false,remoteProgressiveExecution:{}},eligible:false},
          {value:{remoteSolver:[true],remoteProgressiveExecution:{}},eligible:false},
          {value:{remoteSolver:true},eligible:false},
        ];
        const withoutRead = {...indexedReport} as Record<string,unknown>;
        delete withoutRead.closedWorkingFileRead;
        const reportVariants = [
          ...malformed.map(value => ({value,eligible:false})),
          {value:indexedReport,eligible:true},
          {value:{...indexedReport,unknown:{nested:[null,"future"]}},eligible:true},
          {value:{...indexedReport,closedWorkingFileRead:null},eligible:true},
          {value:{...withoutRead,closedProcessorFileRead:{},processorRegistered:true},eligible:false},
          {value:{...indexedReport,closedProgressiveFiles:[]},eligible:false},
          {value:{...indexedReport,closedProgressiveFiles:{...original.closedProgressiveFiles,complete:1}},eligible:false},
          {value:{...indexedReport,closedProgressiveFiles:{...original.closedProgressiveFiles,
            automaticVerification:{state:"unknown"}}},eligible:false},
        ];
        const semanticCases = requestVariants.flatMap(req => reportVariants.map(rep => ({id:randomUUID(),
          request:req.value,report:rep.value,eligible:req.eligible && rep.eligible})));
        await db.execute(sql`INSERT INTO sim_jobs(id,status,engine_state,engine_job_id,request_payload,"ingestedAt",strip_report)
          SELECT (v->>'id')::uuid,'cancelled','completed',v->>'id',v->'request',clock_timestamp(),v->'report'
          FROM jsonb_array_elements(${JSON.stringify(semanticCases)}::jsonb) rows(v)`);
        const endOfQueue = selectorStatement.indexOf("), classified AS MATERIALIZED");
        expect(endOfQueue).toBeGreaterThan(0);
        const fencedQuery = selectorStatement.slice(0,endOfQueue+1)+" SELECT * FROM queued ORDER BY id";
        expect(fencedQuery).not.toMatch(/\$\d+/);
        const fencedSource = fencedQuery.match(/FROM \(SELECT id,status,engine_state[\s\S]*?OFFSET 0\) j/)?.[0];
        expect(fencedSource).toContain("request_payload || '{}'::jsonb AS request_payload");
        expect(fencedSource).toContain("strip_report || '{}'::jsonb AS strip_report");
        const originalQuery = fencedQuery.replace(fencedSource!,"FROM sim_jobs j");
        const fencedRows = await db.execute(sql.raw(fencedQuery));
        expect(fencedRows).toEqual(await db.execute(sql.raw(originalQuery)));
        // The real removed owner still advances the durable turn without
        // spooling its full receipt through both materialized queues.
        const removed = fencedRows.find(row => row.id===id);
        expect(removed).toMatchObject({has_retirement:true,retirement_state:"removed",retirement_lane:"new",
          authorization:(await report() as {workerRetirement:{plan:string}}).workerRetirement.plan});
        expect(removed).not.toHaveProperty("retirement");
        const semanticIds = new Set<string>(semanticCases.map(v => v.id));
        expect(fencedRows.filter(v => semanticIds.has(String(v.id))).map(v => String(v.id)).sort())
          .toEqual(semanticCases.filter(v => v.eligible).map(v => v.id).sort());
        // Bad numeric proof on an otherwise eligible row must still fail closed.
        const malformedProof = semanticCases.find(v => v.eligible)!;
        await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
          '{closedProgressiveFiles,bytes}',to_jsonb('malformed'::text)) WHERE id=${malformedProof.id}::uuid`);
        await expect(db.execute(sql.raw(fencedQuery))).rejects.toMatchObject({code:"22P02"});
        await expect(db.execute(sql.raw(originalQuery))).rejects.toMatchObject({code:"22P02"});
        expect(await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`)).toEqual(queuedScience);
        expect((await db.execute(sql`SELECT count(*)::int AS count FROM sim_jobs
          WHERE id IN (SELECT value::uuid FROM jsonb_array_elements_text(${JSON.stringify(candidates)}::jsonb))
            AND strip_report#>>'{workerRetirement,state}'='removed'`))[0]!.count).toBe(0);
      } else {
        // An empty legacy media proof does not grant historical retirement.
        expect(await retireNextWorkerJob(db,AbortSignal.timeout(150_000),volume)).toBeNull();
        expect(await report()).toMatchObject({workerRetirementRetry:{reason:"custody or checkpoint"}});
        expect(existsSync(join(volume,"jobs",id))).toBe(true);
      }
      return;
    }
    const old = await report() as {closedProgressiveFiles:{planSha256:string}};
    expect(old.closedProgressiveFiles).toMatchObject({complete:true,outcome:"duplicate-files"});
    expect(old.closedProgressiveFiles).not.toHaveProperty("automaticVerification");
    expect(old.closedProgressiveFiles).not.toHaveProperty("mediaSha256");
    const sourceFile = join(volume,"jobs",id,"cases/foil/transient_a0/postProcessing/forceCoeffs/0/coefficient.dat");
    expect(existsSync(sourceFile)).toBe(false);
    const signal = AbortSignal.timeout(150_000);
    const expected = {plan:old.closedProgressiveFiles.planSha256,epochId:envelope.scope.epochId,campaignId:campaign};
    if (mode === "read") {
      const beforeSelectionReport = await report();
      await expect(findNextClosedWorkingFileReverification(db)).resolves.toMatchObject({
        job:id,plan:expected.plan,epochId:expected.epochId,campaignId:campaign,
      });
      const owners = Object.fromEntries(CLOSED_WORKING_FILE_REVERIFICATION_OWNERS.map(owner => [
        owner, owner === "processorRegistered" ? true : {state:"authorized"},
      ]));
      await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report || ${JSON.stringify(owners)}::jsonb WHERE id=${id}`);
      await expect(findNextClosedWorkingFileReverification(db)).resolves.toBeNull();
      const beforeRejected = archiveReads;
      await expect(reverifyClosedWorkingFileRead(db,new RetentionFiles(volume,signal),id,expected,signal,false,10000,true))
        .rejects.toThrow(/No eligible historical completed working-file receipt/);
      expect(archiveReads).toBe(beforeRejected);
      await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(beforeSelectionReport)}::jsonb WHERE id=${id}`);
    }
    const verify = (preview = false) => reverifyClosedWorkingFileRead(db,new RetentionFiles(volume,signal),id,expected,signal,preview,10000);
    const retirementOptions = {signal,volume,timeoutMs:10000};
    const release = () => retireClosedWorkerJob(db,id,{...retirementOptions,action:"apply",ordinaryPlan:expected.plan});
    await expect(release()).rejects.toThrow(/settled/);
    const science = await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`);
    const route = `/api/sync/v1/progressive-executions/${id}/historical-raw-archives/retention-owner`;
    const request = (suffix = "") => app.inject({method:"GET",url:route+suffix,headers:{"x-xfoilfoam-solver-token":token}});
    expect((await request()).json()).toEqual({version:1,executionId:id,solverId:solver,promiseId,
      assignmentSignature:envelope.contentSignature,historicalRaw:false});
    expect((await request("?workingFileReverification=v1")).statusCode).toBe(400);
    expect((await request("?checkpoint=v1&workingFileReverification=v2")).statusCode).toBe(400);
    let registered: Awaited<ReturnType<typeof verify>> | undefined;
    if (mode === "automatic") {
      fault = "response";
      expect(await retireNextWorkerJob(db, AbortSignal.timeout(150_000), volume)).toBeNull();
      expect(await report()).toMatchObject({closedWorkingFileReverificationRetry:{reason:"custody or checkpoint"}});
      expect(await retireNextWorkerJob(db, AbortSignal.timeout(150_000), volume)).toBeNull();
      fault = null;
      await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report-'closedWorkingFileReverificationRetry' WHERE id=${id}`);
      const before = archiveReads;
      const receipt = await retireNextWorkerJob(db, AbortSignal.timeout(150_000), volume);
      expect(receipt).toMatchObject({kind:"closed-working-file-reverification",job:id,status:"registered",plan:expected.plan});
      expect(archiveReads).toBe(before+1);
      const saved = await report() as {closedProgressiveFiles:unknown;closedWorkingFileRead:{plan:string;assignment:string;sources:unknown[]};closedWorkingFileReverification:{kind:string;planSha256:string;hub:{epochId:string;campaignId:string;generationId:string}}};
      expect(saved.closedProgressiveFiles).toEqual(old.closedProgressiveFiles);
      expect(saved.closedWorkingFileRead.plan).toBe(expected.plan);
      expect(saved.closedWorkingFileRead.sources).toHaveLength(1);
      expect(saved.closedWorkingFileReverification).toMatchObject({kind:"closed-working-file-reverification",planSha256:expected.plan,
        hub:{epochId:expected.epochId,campaignId:campaign,generationId:envelope.scope.generationId}});
    } else {
      const preview = await verify(true);
      expect(preview.registered).toBe(false);
      expect(preview.receipt).toMatchObject({kind:"closed-working-file-reverification",planSha256:expected.plan,
        hub:{epochId:expected.epochId,campaignId:campaign,generationId:envelope.scope.generationId}});
      expect(await report()).toEqual(old);
      for (const bad of ["generation","bytes","truncated","response","stale"] as const) {
        fault = bad;
        await expect(verify()).rejects.toThrow();
        expect(await report()).toEqual(old);
      }
      fault = null;
      for (const [change,restore] of [
        [sql`UPDATE calculation_epochs SET current=false`,sql`UPDATE calculation_epochs SET current=true`],
        [sql`UPDATE progressive_generations SET benchmark_only=true`,sql`UPDATE progressive_generations SET benchmark_only=false`],
        [sql`UPDATE progressive_generations SET status='complete'`,sql`UPDATE progressive_generations SET status='active'`],
        [sql`UPDATE sim_campaigns SET current_plan_revision_id=${randomUUID()}`,sql`UPDATE sim_campaigns SET current_plan_revision_id=${revision}`],
        [sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL`,sql`UPDATE progressive_worker_reports SET acknowledged_at=now()`],
        [sql`UPDATE progressive_worker_archive_reclaims SET completed_at=NULL`,sql`UPDATE progressive_worker_archive_reclaims SET completed_at=now()`],
        [sql`UPDATE result_attempts SET status='done'`,sql`UPDATE result_attempts SET status='failed'`],
        [sql`UPDATE result_attempts SET regime='rans'`,sql`UPDATE result_attempts SET regime='urans'`],
        [sql`UPDATE result_attempts SET valid_for_polar=true`,sql`UPDATE result_attempts SET valid_for_polar=false`],
      ]) {
        await db.execute(change!); await expect(verify()).rejects.toThrow(); await db.execute(restore!);
        expect(await report()).toEqual(old);
      }
      onDownload = async () => {onDownload=undefined; await db.execute(sql`UPDATE calculation_epochs SET current=false`);};
      await expect(verify()).rejects.toThrow(); await db.execute(sql`UPDATE calculation_epochs SET current=true`);
      onDownload = async () => {onDownload=undefined; await db.execute(sql`INSERT INTO field_render_cache(storage_key)
        VALUES(${`jobs/${id}/cases/foil/transient_a0/postProcessing/forceCoeffs/0/coefficient.dat`})`);};
      await expect(verify()).rejects.toThrow(/reference/); await db.execute(sql`DELETE FROM field_render_cache`);
      onDownload = async () => {onDownload=undefined; throw Error("interrupted restore");};
      await expect(verify()).rejects.toThrow();
      expect(await report()).toEqual(old);
      const before = archiveReads;
      registered = await verify();
      expect(archiveReads).toBe(before+1);
      const saved = await report();
      expect(saved).toEqual({...old,closedWorkingFileRead:registered.read,closedWorkingFileReverification:registered.receipt});
      expect(registered.receipt.ordinaryReceiptSha256).toBe(sha(canonicalAnalysisJson(old.closedProgressiveFiles)));
      expect(await verify()).toEqual(registered);
      expect(archiveReads).toBe(before+2);
    }
    expect(await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`)).toEqual(science);
    expect(existsSync(sourceFile)).toBe(false);
    expect(await readFile(join(volume,"jobs",id,"cases/foil/transient_a0/0.5/U"),"utf8")).toBe("unarchived original field");
    expect(await readFile(join(volume,id+".tar.zst"))).toHaveLength(remote.storedByteSize);
    if (mode === "release") {
      const directory = join(volume,"jobs",id), rank = join(directory,"cases/foil/transient_a0/processor0/1/U");
      const fence = join(volume,"submissions",id,".submission-accepted.json");
      const fenceBytes = await readFile(fence);
      const previewRetirement = () => retireClosedWorkerJob(db,id,{...retirementOptions,action:"preview"});
      const retained = await report();
      await writeFile(solverLog,Buffer.alloc(solverLogBytes.length));
      await expect(release()).rejects.toThrow(/unidentified job output/);
      expect(await readFile(solverLog)).toEqual(Buffer.alloc(solverLogBytes.length));
      expect(await report()).toEqual(retained);
      await writeFile(solverLog,solverLogBytes);
      for (const [field,value] of [["restoreSha256",sha("wrong restore")],["ordinaryReceiptSha256",sha("different original")],
        ["workingReadSha256",sha("wrong read")],["scientificSha256",sha("different science")]] as const) {
        await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
          ARRAY['closedWorkingFileReverification',${field}]::text[],${JSON.stringify(value)}::jsonb) WHERE id=${id}`);
        await expect(release()).rejects.toThrow();
        expect(await readFile(rank,"utf8")).toBe("rank-local field");
        await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(retained)}::jsonb WHERE id=${id}`);
      }
      await db.execute(sql`UPDATE calculation_epochs SET current=false`);
      await expect(release()).rejects.toThrow(/epoch affirmation/);
      await db.execute(sql`UPDATE calculation_epochs SET current=true`);
      fault = "bytes";
      await expect(release()).rejects.toThrow();
      fault = null;
      await db.execute(sql`INSERT INTO progressive_cfd_budget_extensions
        (unit_id,source_attempt_token,source_result_attempt_id,source_evidence_signature,source_engine_job_id,
          source_engine_case_slug,extension_seconds,policy_version,state)
        VALUES(${randomUUID()},${randomUUID()},${point!.attempt},${sha("held checkpoint")},${id},'foil',900,
          'progressive-precise-budget-extension-v1','pending')`);
      await expect(release()).rejects.toThrow(/settled/);
      await db.execute(sql`DELETE FROM progressive_cfd_budget_extensions`);
      onDownload = async () => {onDownload=undefined; await db.execute(sql`UPDATE calculation_epochs SET current=false`);};
      await expect(release()).rejects.toThrow(/epoch affirmation/);
      await db.execute(sql`UPDATE calculation_epochs SET current=true`);
      expect(await report()).toEqual(retained);
      onDownload = async () => {onDownload=undefined; await db.execute(sql`INSERT INTO field_render_cache(storage_key)
        VALUES(${`jobs/${id}/cases/foil/transient_a0/postProcessing/forceCoeffs/0/coefficient.dat`})`);};
      await expect(release()).rejects.toThrow(/reference/);
      await db.execute(sql`DELETE FROM field_render_cache`);
      // Rejection may follow a committed intent; its exact authority remains
      // recoverable and is reused only after a fresh archive read.
      const planned = await previewRetirement();
      expect(planned).toMatchObject({job:id,status:"planned"});
      expect(planned.files).toBeGreaterThan(0);
      expect(planned.allocatedBytes).toBeGreaterThan(0);
      // Simulate process loss immediately after the genuine durable authority
      // commits. A retry must reuse it after another full archive read.
      let interrupted = false;
      const crashDb = new Proxy(db,{get(target,key) {
        if (key !== "transaction") return Reflect.get(target,key);
        return async (...args: Parameters<DB["transaction"]>) => {
          const value = await target.transaction(...args);
          const state = await report() as {workerRetirement?:{state:string}};
          if (!interrupted && state.workerRetirement?.state === "authorized") {
            interrupted = true; throw Error("interrupted after durable authorization");
          }
          return value;
        };
      }});
      await expect(retireClosedWorkerJob(crashDb,id,{...retirementOptions,action:"apply",ordinaryPlan:expected.plan}))
        .rejects.toThrow(/interrupted after durable authorization/);
      expect(interrupted).toBe(true);
      expect(await readFile(rank,"utf8")).toBe("rank-local field");
      expect((await report() as {workerRetirement:{state:string}}).workerRetirement.state).toBe("authorized");
      const readCount = archiveReads;
      const removed = await release();
      expect(archiveReads).toBe(readCount+1);
      expect(removed).toEqual({...planned,status:"removed"});
      expect(existsSync(directory)).toBe(false);
      expect(await readFile(fence)).toEqual(fenceBytes);
      const completed = await report() as {closedProgressiveFiles:unknown;closedWorkingFileReverification:unknown;workerRetirement:{state:string}};
      expect(completed.closedProgressiveFiles).toEqual(old.closedProgressiveFiles);
      expect(completed.closedWorkingFileReverification).toEqual(registered!.receipt);
      expect(completed.workerRetirement.state).toBe("removed");
      expect(await db.execute(sql`SELECT * FROM result_attempts ORDER BY id`)).toEqual(science);
      await expect(release()).rejects.toThrow(/already settled/);
    }
  } finally {
    await app.close(); await connection.sql.end();
    await client.db.execute(sql.raw("DROP SCHEMA IF EXISTS " + schema + " CASCADE"));
    await rm(volume,{recursive:true,force:true});
    if (originalRole===undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE=originalRole;
  }
},180000);

it("keeps exact-list legacy RANS review identities ordered, sequential and fail-closed", async () => {
  const jobs = [randomUUID(),randomUUID()];
  const scope = {version:1 as const,kind:"legacy-rans-exact-list-scope" as const,jobs};
  const timing = {elapsedMs:1,requests:2,responses:2,busy:0,
    routes:{owner:1,"original-media":0,evidence:1,other:0} as const};
  const preview = (job:string) => ({version:1 as const,kind:"legacy-closed-rans-retirement",job,status:"planned" as const,
    plan:"1".repeat(64),files:2,allocatedBytes:20,inventorySha256:"2".repeat(64)});
  const prepareCalls:string[] = [];
  let active=0,maxActive=0;
  const prepared = await prepareLegacyClosedRansList(scope,async job => {
    prepareCalls.push(job); ++active; maxActive=Math.max(maxActive,active);
    await Promise.resolve(); --active;
    return {receipt:preview(job),timing};
  });
  expect(prepareCalls).toEqual(jobs);
  expect(maxActive).toBe(1);
  expect(prepared.jobs.map(item=>item.job)).toEqual(jobs);
  expect(prepared.reviewSha256).toMatch(/^[a-f0-9]{64}$/);

  const applyCalls:string[] = [];
  const applied = await applyLegacyClosedRansList(prepared,prepared.scope.scopeSha256,prepared.reviewSha256,
    async (job,plan) => {
      applyCalls.push(`${job}:${plan}`);
      return {receipt:{version:1,kind:"legacy-closed-rans-retirement",job,status:"removed",plan,files:2,allocatedBytes:20,
        inventorySha256:"2".repeat(64)},timing};
    });
  expect(applyCalls).toEqual(jobs.map(job=>`${job}:${"1".repeat(64)}`));
  expect(applied.jobs).toHaveLength(2);

  const changed = JSON.parse(JSON.stringify(prepared));
  changed.jobs[0].preview.plan = "3".repeat(64);
  await expect(applyLegacyClosedRansList(changed,prepared.scope.scopeSha256,prepared.reviewSha256,
    async () => { throw Error("must not run"); })).rejects.toThrow(/prepared job identity changed/);
  await expect(prepareLegacyClosedRansList({ ...scope,jobs:[jobs[0],jobs[0]] },async () => {
    throw Error("must not run");
  })).rejects.toThrow(/exact-list scope/);

  const heldPrepare:string[] = [];
  await expect(prepareLegacyClosedRansList(scope,async job => {
    heldPrepare.push(job);
    if (job===jobs[1]) throw Error("held by current owner");
    return {receipt:preview(job),timing};
  })).rejects.toMatchObject({failedJob:jobs[1]});
  expect(heldPrepare).toEqual(jobs);

  const heldApply:string[] = [];
  await expect(applyLegacyClosedRansList(prepared,prepared.scope.scopeSha256,prepared.reviewSha256,
    async (job,plan) => {
      heldApply.push(job);
      if (job===jobs[1]) throw Error("ambiguous fence");
      return {receipt:{version:1,job,status:"removed",plan,files:2,allocatedBytes:20,inventorySha256:"2".repeat(64),
        kind:"legacy-closed-rans-retirement"},timing};
    })).rejects.toMatchObject({failedJob:jobs[1],completedJobs:[{job:jobs[0]}]});
  expect(heldApply).toEqual(jobs);
});

it.each([false,true])("runs the default sweeper past eight held jobs to retire a newly handed-off FAST angle (noncurrent worker mirror %s)", async (noncurrent) =>
  exerciseRansRetirement({count:1,staleMirror:false,dual:false,selectedMissing:false,noncurrent}), 240000);

it.each([{count:2,staleMirror:false,dual:false,selectedMissing:false},
  {count:8,staleMirror:false,dual:false,selectedMissing:false},
  {count:8,staleMirror:true,dual:false,selectedMissing:false},
  {count:8,staleMirror:false,dual:true,selectedMissing:false},
  {count:8,staleMirror:false,dual:true,selectedMissing:true},
  {count:8,staleMirror:false,dual:true,selectedMissing:true,unbundled:true},
  {count:8,staleMirror:false,dual:true,selectedMissing:false,archiveMismatch:true}])(
"keeps closed stripped RANS evidence until explicit adoption verifies every survivor ($count complete RANS attempts, stale mirror $staleMirror, dual v8 $dual, selected missing $selectedMissing, unbundled $unbundled, mismatch $archiveMismatch)", exerciseRansRetirement, 240000);

async function exerciseRansRetirement({count,staleMirror,dual,selectedMissing,unbundled,archiveMismatch,noncurrent=false}: {
  count:number; staleMirror:boolean; dual:boolean; selectedMissing:boolean; unbundled?:boolean; archiveMismatch?:boolean; noncurrent?:boolean;
}) {
  const fast = count === 1;
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE","remote-solver");
  const volume = await mkdtemp(join(tmpdir(),"legacy-rans-adoption-"));
  const schema = "legacy_adoption_"+randomUUID().replaceAll("-","");
  const connection = createClient({max:2,connection:{search_path:schema+",public"}});
  const readOnly = createClient({max:2,connection:{search_path:schema+",public",default_transaction_read_only:"on"}});
  const lease = createClient({max:1,connection:{default_transaction_read_only:"on"}});
  const db = connection.db, job = randomUUID(), campaign = randomUUID(), revision = randomUUID();
  const rootPath = fileURLToPath(new URL("../../../",import.meta.url));
  const python = process.env.AIRFOILFOAM_RETENTION_PYTHON || join(rootPath,".venv/bin/python");
  const source = fileURLToPath(new URL("../test-support/automatic-retention-source.py",import.meta.url));
  const generate = (action:string,input?:unknown,id:string=job) => JSON.parse(execFileSync(python,["-B",source,volume,id,action,String(count)],
    {cwd:rootPath,env:{...process.env,PYTHONPATH:join(rootPath,"src")},input:input?JSON.stringify(input):""}).toString());
  const Fastify = createRequire(new URL("../../api/package.json",import.meta.url))("fastify");
  const app = Fastify();
  const {registerRetentionOwnerRead} = await import("../../api/src/registered-retention-owner");
  const {originalMediaCloudFixture} = await import("../../api/test/original-media-cloud-fixture");
  const {ResultMediaObjectStore} = await import("../src/media-object-store");
  const {parseOriginalMediaSourceHeader,ORIGINAL_MEDIA_SOURCE_HEADER} = await import("@aerodb/core/original-media-custody");
  const cloud = originalMediaCloudFixture();
  const store = new ResultMediaObjectStore("isolated-original-media","worker-original-media/v1",cloud.storage);
  const receipts = new Map<string,import("@aerodb/core/original-media-custody").OriginalMediaCustodyReceipt>();
  const challenges: {id:string;nonce:string}[] = [];
  const fastPuts: string[] = [];
  let busyPut = 0;
  const archiveIndex = new Map<string,{job:string;index:number;remote:ProgressiveEvidenceCustodyReceipt["remote"]}>();
  let archiveReads = 0;
  let archiveFault: "generation" | "corrupt" | null = null;
  let afterArchive: (() => Promise<void>) | undefined;
  let restoreFastRoutes: (() => void) | undefined;
  try {
    await client.db.execute(sql.raw("CREATE SCHEMA "+schema));
    for (const def of tableDefinitions) await db.execute(sql.raw("CREATE TABLE "+def));
    for (const def of tableDefinitions) {
      const table = def.slice(0,def.indexOf("("));
      const columns = await db.execute(sql`SELECT p.attname AS name,format_type(p.atttypid,p.atttypmod) AS type
        FROM pg_attribute p WHERE p.attrelid=to_regclass(${"public."+table}) AND p.attnum>0 AND NOT p.attisdropped
        AND NOT EXISTS(SELECT FROM pg_attribute f WHERE f.attrelid=to_regclass(${schema+"."+table})
          AND f.attnum>0 AND NOT f.attisdropped AND f.attname=p.attname)`);
      for (const column of columns) await db.execute(sql`ALTER TABLE ${sql.identifier(table)} ADD COLUMN
        ${sql.identifier(String(column.name))} ${sql.raw(String(column.type))}`);
    }
    for (const table of ["result_classifications","progressive_worker_evidence_delivery_claims","solver_evidence_orphan_quarantines",
      "solver_evidence_incomplete_quarantines","progressive_historical_raw_archives","progressive_cfd_budget_extensions",
      "progressive_cfd_evidence","result_media_repairs","result_interpretation_recovery_actions",
      "legacy_urans_archive_gap_recovery_actions","progressive_cfd_recovery_plans","progressive_cfd_units",
      "progressive_work","progressive_generations","calculation_epochs","sim_campaigns","progressive_cfd_execution_stops",
      "progressive_remote_dispatches","registered_remote_solvers","sync_sweep_promise_points"])
      await db.execute(sql`CREATE TABLE ${sql.identifier(table)} (LIKE public.${sql.identifier(table)} INCLUDING DEFAULTS)`);
    const [instance] = await db.execute(sql`SELECT instance_id FROM public.sync_api_settings WHERE id=1`);
    registerRetentionOwnerRead(app,db,async (req,reply) => {
      if (req.headers["x-xfoilfoam-solver-token"] !== token) { reply.code(401).send();return null; }
      return {id:solver,instanceId:String(instance!.instance_id),authTokenHash:sha(token)};
    });
    app.addContentTypeParser("application/octet-stream",{parseAs:"buffer"},(_req:unknown,body:Buffer,done:(e:Error|null,b:Buffer)=>void)=>done(null,body));
    const route = "/api/sync/v1/progressive-executions/:job/original-media/:media";
    // Transport fixture only: the production object store does create-only
    // upload and full generation-pinned byte readback; native verifies it again.
    app.put(route,async (req:any,reply:any) => {
      if (req.headers["x-xfoilfoam-solver-token"] !== token) return reply.code(401).send();
      const value = parseOriginalMediaSourceHeader(req.headers[ORIGINAL_MEDIA_SOURCE_HEADER]);
      if (value.executionId !== req.params.job || value.mediaId !== req.params.media) return reply.code(400).send();
      if (fast && fastPuts.push(value.mediaId) === busyPut)
        return reply.code(503).send({message:"private provider detail"});
      const path = join(volume,"hub-originals",req.params.media);
      await mkdir(join(volume,"hub-originals"),{recursive:true});
      await writeFile(path,req.body);
      const object = await store.putFile({localPath:path,mimeType:value.mimeType,sha256:value.sha256,byteSize:value.byteSize,private:true});
      const receipt = {version:1 as const,source:value,sourceSha256:analysisContentHash(value),
        object:{...object,verifiedAt:object.verifiedAt.toISOString()}};
      receipts.set(value.mediaId,receipt);
      return receipt;
    });
    // Closed workers can prove a specific upload without download privileges.
    const matchingUpload = (req:any) => {
      const source = parseOriginalMediaSourceHeader(req.headers[ORIGINAL_MEDIA_SOURCE_HEADER]);
      const receipt = receipts.get(req.params.media);
      return source.executionId === req.params.job && source.mediaId === req.params.media &&
        receipt && analysisContentHash(source) === receipt.sourceSha256 && req.body.sourceSha256 === receipt.sourceSha256
        ? receipt : undefined;
    };
    app.post(route+"/upload/receipt",async (req:any,reply:any) => {
      if (req.headers["x-xfoilfoam-solver-token"] !== token) return reply.code(401).send();
      return matchingUpload(req) ?? reply.code(409).send();
    });
    app.post(route+"/upload/verify",async (req:any,reply:any) => {
      if (req.headers["x-xfoilfoam-solver-token"] !== token) return reply.code(401).send();
      const receipt = matchingUpload(req);
      if (!receipt || req.body.generation !== receipt.object.generation || !req.body.challengeId)
        return reply.code(409).send();
      const object = await store.verifyObject({...receipt.object,verifiedAt:new Date(receipt.object.verifiedAt)});
      if (unbundled) challenges.push({id:receipt.source.mediaId,nonce:req.body.challengeId});
      return {...receipt,object:{...object,verifiedAt:object.verifiedAt.toISOString()},challengeId:req.body.challengeId};
    });
    app.get("/api/sync/v1/evidence-uploads/:upload/download",async (req:any,reply:any) => {
      archiveReads++;
      await afterArchive?.();
      const {job,index,remote} = archiveIndex.get(req.params.upload)!;
      const bytes = await readFile(join(volume,`${job}-a${index}.tar.zst`));
      if (archiveFault === "corrupt") bytes[bytes.length-1]^=1;
      return reply.header("content-type","application/zstd").header("content-length",bytes.length)
        .header("x-content-sha256",remote.storedSha256)
        .header("x-gcs-generation",archiveFault === "generation"?"17":remote.generation).send(bytes);
    });
    const base = await app.listen({host:"127.0.0.1",port:0})+"/api/sync/v1";
    await insertWorkerSettings(db,base);
    await db.execute(sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=false`);
    const epoch=randomUUID(),generation=randomUUID();
    await db.execute(sql`INSERT INTO calculation_epochs(id,current,reason) VALUES(${epoch},true,'test-only')`);
    await db.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,current_plan_revision_id)
      VALUES(${campaign},'legacy-adoption','legacy-adoption',${job},${revision})`);
    await db.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature)
      VALUES(${generation},${epoch},${campaign},${revision},'test',${sha("scope")})`);
    await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,auth_token_hash,cpu_capacity)
      VALUES(${solver},${instance!.instance_id},'legacy-adoption',${sha(token)},1)`);
    const seedRans = async (job:string,promiseId:string) => {
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,source_base_url,registered_solver_id,status)
        VALUES(${promiseId},${base},${solver},'cancelled')`);
      const generated = generate(fast ? "fast-create" : archiveMismatch ? "legacy-create-dual-mismatch" : unbundled ? "legacy-create-dual-unbundled"
        : dual ? "legacy-create-dual" : "legacy-create",undefined,job) as {remotes:ProgressiveEvidenceCustodyReceipt["remote"][];
        originals:Array<{index:number;field:string;path:string;sha256:string;byteSize:number}>;
        selected?:Array<{index:number;field:string;path:string;sha256:string;byteSize:number}>};
      const reportedResult = JSON.parse(await readFile(join(volume,"jobs",job,"result.json"),"utf8")) as JobResult;
      const points = await fixture(db,job,count,{remotes:generated.remotes,base,reportedResult,fast,owner:{promise:promiseId,epoch,generation}});
      for (const [index,p] of points.entries()) archiveIndex.set(p.upload,{job,index,remote:p.remote});
      generate("legacy-bind",points.map(p=>p.signed),job);
      const envelope = points[0]!.assignment!;
      const old = {job_id:job,no_op:false,kept_case_state:false,marker_path:`/data/airfoilfoam/jobs/${job}/.stripped.json`,
        unknown_entries_count:24,unknown_entries:["original historical observation"],bytes_freed:0,
        closedProgressiveScan:{reason:"media-ownership",attemptedAt:"2025-01-03T00:00:00Z"}};
      await db.execute(sql`UPDATE sim_jobs SET engine_state='completed',"ingestedAt"=clock_timestamp(),
        ${fast ? sql`status='done',"finishedAt"=clock_timestamp()-interval '2 minutes',total_cases=1,completed_cases=1` :
          sql`status='cancelled',stripped_at='2025-01-02T00:00:00Z',strip_report=${JSON.stringify(old)}::jsonb`},
        campaign_id=${campaign}::uuid,
        request_payload=request_payload || ${JSON.stringify({progressive:envelope.scope,engineRequest:envelope.request})}::jsonb WHERE id=${job}`);
      await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
        VALUES(${job},${promiseId},${solver},1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
      await db.execute(sql`UPDATE progressive_worker_reports SET sequence=1,content_signature=${sha("r")},assignment_signature=${envelope.contentSignature} WHERE sim_job_id=${job}`);
      const foil = randomUUID(), scale = randomUUID(), bc = randomUUID();
      await db.execute(sql`INSERT INTO airfoils(id,slug) VALUES(${foil},${fast ? 'fast-'+job : 'legacy-rans-adoption'})`);
      await db.execute(sql`INSERT INTO field_color_scales(id,vmin,vmax,scale_policy,version,status) VALUES(${scale},-1,1,'linear',1,'active')`);
      await db.execute(sql`UPDATE sim_jobs SET airfoil_id=${foil},simulation_preset_revision_id=${revision},
        bc_ids=${JSON.stringify([bc])}::jsonb WHERE id=${job}`);
      await db.execute(sql`UPDATE sync_sweep_promises SET airfoil_id=${foil},simulation_preset_revision_id=${revision},
        "expiresAt"=clock_timestamp()-interval '1 hour',
        request_payload=${JSON.stringify({remoteSolver:true,progressiveExecutionId:job})}::jsonb WHERE id=${promiseId}`);
      for (const [index,p] of points.entries()) {
        const result = p.signed.receipt.source.remoteResultId;
        await db.execute(sql`UPDATE result_attempts SET regime='rans',status='done',valid_for_polar=true,converged=true,
          source='solved',method_key='openfoam.rans',stalled=false,unsteady=false,error=NULL,airfoil_id=${foil},bc_id=${bc},
          simulation_preset_revision_id=${revision},aoa_deg=${index},cl=0.43,cd=0.018,cm=-0.03,
          evidence_payload='{"fidelity":"rans"}'::jsonb WHERE id=${p.attempt}`);
        await db.execute(sql`INSERT INTO results(id,sim_job_id,current_result_attempt_id,engine_job_id,engine_case_slug,status,
          source,error,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,regime,fidelity,cl,cd,cm,
          converged,stalled,unsteady,method_key)
          VALUES(${result},${job},${p.attempt},${job},'foil','done','solved',NULL,${foil},${bc},${revision},${index},
            'rans','rans',0.43,0.018,-0.03,true,false,false,'openfoam.rans')`);
        await db.execute(sql`INSERT INTO result_classifications(id,result_id,result_attempt_id,airfoil_id,
          simulation_preset_revision_id,aoa_deg,regime,classifier_version,state)
          VALUES(${randomUUID()},${result},${count===8 ? null : p.attempt},${foil},${revision},${index},'rans','legacy-adoption-fixture','accepted')`);
        if (count===8) {
          await db.execute(sql`UPDATE result_attempts SET simulation_preset_revision_id=${revision} WHERE id=${p.attempt}`);
          await db.execute(sql`INSERT INTO result_classifications(id,result_id,result_attempt_id,airfoil_id,
            simulation_preset_revision_id,aoa_deg,regime,classifier_version,state)
            VALUES(${randomUUID()},NULL,${p.attempt},${foil},${revision},${index},'rans','legacy-adoption-fixture','accepted')`);
        }
        if (noncurrent) {
          // HZ retains the executed calculation but cannot classify its order
          // from the hub-owned archive catalogue. The hub's custody receipt
          // must never turn this local scientific rejection into acceptance.
          await db.execute(sql`UPDATE result_classifications SET result_id=NULL,state='rejected',
            reasons=ARRAY['rans-unverified-momentum-scheme'] WHERE result_attempt_id=${p.attempt}`);
          await db.execute(sql`UPDATE results SET current_result_attempt_id=NULL,status='failed',source='queued',
            error='solver evidence rejected: rans-unverified-momentum-scheme' WHERE id=${result}`);
          // Production also classifies the now empty result. It has no RANS
          // generation and cannot replace the separate rejected attempt.
          await db.execute(sql`INSERT INTO result_classifications(id,result_id,result_attempt_id,airfoil_id,
            simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,reasons)
            VALUES(${randomUUID()},${result},NULL,${foil},${revision},${index},NULL,'legacy-adoption-fixture',
              'rejected',ARRAY['not-solved','missing-coefficients','not-converged'])`);
        }
        await db.execute(sql`UPDATE progressive_worker_evidence_attempts SET sequence=1 WHERE result_attempt_id=${p.attempt}`);
        await db.execute(sql`UPDATE progressive_worker_hub_receipts SET sequence=1,receipt=receipt || ${JSON.stringify({version:1,
          kind:"retained-progressive-attempt",executionId:job,sequence:1,pointContentSignature:p.signed.receipt.source.progressiveEvidence.pointContentSignature,
          remoteResultId:result,remoteResultAttemptId:p.attempt,storageOnly:false})}::jsonb WHERE result_attempt_id=${p.attempt}`);
        const media = dual && generated.selected?.some(f=>f.index===index)
          ? generated.selected.filter(f=>f.index===index) : generated.originals.filter(f=>f.index===index);
        for (const image of media)
          await db.execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,storage_key,kind,role,field,mime_type,
            sha256,byte_size,evidence_sha256,color_scale_id) VALUES(${randomUUID()},${result},${p.attempt},${`jobs/${job}/${image.path}`},
            'image','instantaneous',${image.field},'image/png',${image.sha256},${image.byteSize},${p.remote.manifestSha256},${scale})`);
      }
      const mirror = {registeredTerminalMirror:{executionId:job,engineJobId:job,solverId:solver,sequence:1,
        assignmentSignature:envelope.contentSignature,reportSignature:sha("r"),stopProofSignature:sha("stop"),completedReportBinding:sha("binding")}};
      if (fast) await db.execute(sql`UPDATE sync_sweep_promises SET "cancelledAt"=clock_timestamp(),
        response_payload=${JSON.stringify(mirror)}::jsonb WHERE id=${promiseId}`);
      return {generated,points,envelope,old,foil,bc,scale,mirror};
    };
    const {generated,points,envelope,old,foil,bc,scale,mirror} = await seedRans(job,promiseId);
    if (dual && !selectedMissing) {
      const {putWorkerOriginalMediaCustody} = await import("../src/original-media-custody-client");
      const selectedRows = await db.execute<{id:string}>(sql`SELECT id FROM result_media
        WHERE storage_key LIKE ${`jobs/${job}/%/evidence/scaled_media/default_v1_zoom2/v8/%`} ORDER BY id`);
      for (const row of selectedRows) {
        const source = await workerOriginalMediaSource(db,job,String(row.id));
        await putWorkerOriginalMediaCustody(db,volume,job,source.mediaId);
      }
    }
    // Each invocation is a separate operator call. A deliberate failure or
    // earlier transfer wave must not consume the next call's abort signal.
    // The test itself still has its own wall-clock deadline.
    const opts = {volume,timeoutMs:10000,get signal() { return AbortSignal.timeout(180000); }};
    const preparePreview = (signal = opts.signal) => retireLegacyClosedRansJob(readOnly.db,job,{
      ...opts,signal,action:"prepare-preview",retentionSql:lease.sql,
    });
    const snapshot = async () => (await db.execute(sql`SELECT stripped_at::text AS at,strip_report AS report FROM sim_jobs WHERE id=${job}`))[0]!;
    const original = await snapshot();
    if (fast) {
      // Exercise the real automatic first attempt, full registered replay and
      // independent retirement on the same one-angle RANS archive and 8 PNGs.
      const migration = await readFile(new URL("../../../packages/db/migrations/0268_closed_progressive_first_attempt.sql",import.meta.url),"utf8");
      for (const statement of migration.split("--> statement-breakpoint"))
        if (statement.trim()) await db.execute(sql.raw(statement));
      expect(await closedProgressiveFirstAttemptIndexesReady(db)).toBe(true);
      await db.execute(sql`INSERT INTO sweeper_state(id,disk_admission_blocked) VALUES(1,false)`);
      await db.execute(sql`UPDATE sync_api_settings SET remote_solver_enabled=true`);
      await db.execute(sql`WITH historical AS (
        INSERT INTO sim_jobs(id,status,engine_state,engine_job_id,"finishedAt","ingestedAt",request_payload,strip_report)
        SELECT old_id,'cancelled','failed',old_id::text,now()-interval '1 day',now()-interval '1 day',
          '{"remoteSolver":true,"remoteProgressiveExecution":{}}',
          '{"closedProgressiveScan":{"reason":"archive-restore","retryAfter":"2099-01-01T00:00:00Z"}}'
        FROM (SELECT gen_random_uuid() AS old_id FROM generate_series(1,8)) ids RETURNING id)
        INSERT INTO progressive_worker_archive_reclaims(sim_job_id,point_content_signature,completed_at)
        SELECT id,${sha("old")},now() FROM historical`);
      const directory = join(volume,"jobs",job);
      const duplicate = join(directory,"cases/foil/postProcessing/forceCoeffs/0/coefficient.dat");
      const source = await readFile(duplicate);
      const science = await db.execute(sql`SELECT * FROM result_attempts WHERE sim_job_id=${job}`);
      const localVerdict = async () => ({
        results:await db.execute(sql`SELECT * FROM results WHERE sim_job_id=${job} ORDER BY id`),
        classifications:await db.execute(sql`SELECT * FROM result_classifications WHERE result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=${job})
          OR result_id IN (SELECT id FROM results WHERE sim_job_id=${job}) ORDER BY id`),
      });
      const originalVerdict = await localVerdict();
      const {RetentionFiles} = await import("../src/retention-files");
      const peer = new RetentionFiles(volume,opts.signal);
      const tick = () => stripTerminalJobs(db,{} as EngineClient,{mediaDir:volume,
        signal:opts.signal,closedWorkerRetentionSql:lease.sql});
      // Even explicitly setting the usual age keeps the configured quiet period.
      vi.stubEnv("SWEEPER_STRIP_MIN_AGE_MS",String(DEFAULT_STRIP_MIN_AGE_MS));
      vi.stubEnv("SWEEPER_STRIP_MAX_PER_TICK","6");
      vi.stubEnv("SWEEPER_STRIP_INTERVAL_MS","30000");
      expect(await tick()).toBe(0);
      vi.stubEnv("SWEEPER_STRIP_MIN_AGE_MS",undefined);
      vi.stubEnv("SWEEPER_STRIP_MAX_PER_TICK","0");
      expect(await tick()).toBe(0);
      const pass = async (limit=1) => {
        await db.execute(sql`UPDATE sweeper_state SET closed_progressive_retention_prefer_first_attempt=true WHERE id=1`);
        return stripClosedProgressiveJobs(db,peer,new Date(),DEFAULT_STRIP_MIN_AGE_MS,limit,10000,
          opts.signal,undefined,lease.sql,30_000,true);
      };
      for (const [hold,release] of [
        [sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`,
          sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=false`],
        [sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL`,sql`UPDATE progressive_worker_reports SET acknowledged_at=now()`],
        [sql`UPDATE sync_sweep_promises SET response_payload='{}'`,
          sql`UPDATE sync_sweep_promises SET response_payload=${JSON.stringify(mirror)}::jsonb`],
        [sql`UPDATE progressive_worker_hub_receipts SET receipt=receipt||'{"remoteResultAttemptId":"foreign"}'::jsonb`,
          sql`UPDATE progressive_worker_hub_receipts SET receipt=receipt||jsonb_build_object('remoteResultAttemptId',result_attempt_id)`],
        [sql`UPDATE progressive_worker_hub_receipts SET receipt=receipt||'{"storageOnly":true}'::jsonb`,
          sql`UPDATE progressive_worker_hub_receipts SET receipt=receipt||'{"storageOnly":false}'::jsonb`],
        [sql`UPDATE progressive_worker_archive_reclaims SET completed_at=NULL WHERE sim_job_id=${job}`,
          sql`UPDATE progressive_worker_archive_reclaims SET completed_at=now() WHERE sim_job_id=${job}`],
        [sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=now()+interval '1 hour' WHERE id=${job}`,
          sql`UPDATE sim_jobs SET ingest_lease_token=NULL,ingest_lease_expires_at=NULL WHERE id=${job}`],
        [sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{remoteProgressiveExecution,scope,stage}','3') WHERE id=${job}`,
          sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{remoteProgressiveExecution,scope,stage}','2') WHERE id=${job}`],
      ] as const) {
        await db.execute(hold);
        expect(await pass()).toBe(0);
        await db.execute(release);
      }
      if (noncurrent) {
        // A hub-selected point alone is insufficient. Real failed attempts,
        // scientific withdrawals, foreign identities and selected projections
        // cannot borrow the exact noncurrent custody alternative.
        for (const [hold,release] of [
          [sql`UPDATE result_classifications SET reasons=ARRAY['rans-stale-terminal-fields']
             WHERE result_id IN (SELECT id FROM results WHERE sim_job_id=${job})`,
            sql`UPDATE result_classifications SET reasons=ARRAY['not-solved','missing-coefficients','not-converged']
             WHERE result_id IN (SELECT id FROM results WHERE sim_job_id=${job})`],
          [sql`UPDATE result_classifications SET regime='rans' WHERE result_id IN (SELECT id FROM results WHERE sim_job_id=${job})`,
            sql`UPDATE result_classifications SET regime=NULL WHERE result_id IN (SELECT id FROM results WHERE sim_job_id=${job})`],
          [sql`UPDATE result_classifications SET state='accepted' WHERE result_id IN (SELECT id FROM results WHERE sim_job_id=${job})`,
            sql`UPDATE result_classifications SET state='rejected' WHERE result_id IN (SELECT id FROM results WHERE sim_job_id=${job})`],
          [sql`UPDATE result_attempts SET status='failed',valid_for_polar=false WHERE sim_job_id=${job}`,
            sql`UPDATE result_attempts SET status='done',valid_for_polar=true WHERE sim_job_id=${job}`],
          [sql`UPDATE result_classifications SET reasons=ARRAY['rans-stale-terminal-fields'] WHERE result_attempt_id=${points[0]!.attempt}`,
            sql`UPDATE result_classifications SET reasons=ARRAY['rans-unverified-momentum-scheme'] WHERE result_attempt_id=${points[0]!.attempt}`],
          [sql`UPDATE result_classifications SET state='accepted' WHERE result_attempt_id=${points[0]!.attempt}`,
            sql`UPDATE result_classifications SET state='rejected' WHERE result_attempt_id=${points[0]!.attempt}`],
          [sql`UPDATE result_classifications SET aoa_deg=17 WHERE result_attempt_id=${points[0]!.attempt}`,
            sql`UPDATE result_classifications SET aoa_deg=0 WHERE result_attempt_id=${points[0]!.attempt}`],
          [sql`UPDATE results SET current_result_attempt_id=gen_random_uuid() WHERE sim_job_id=${job}`,
            sql`UPDATE results SET current_result_attempt_id=NULL WHERE sim_job_id=${job}`],
          [sql`UPDATE results SET current_canonical_selection_id=gen_random_uuid() WHERE sim_job_id=${job}`,
            sql`UPDATE results SET current_canonical_selection_id=NULL WHERE sim_job_id=${job}`],
          [sql`UPDATE results SET error='solver evidence rejected: rans-stale-terminal-fields' WHERE sim_job_id=${job}`,
            sql`UPDATE results SET error='solver evidence rejected: rans-unverified-momentum-scheme' WHERE sim_job_id=${job}`],
          [sql`UPDATE results SET engine_case_slug='foreign' WHERE sim_job_id=${job}`,
            sql`UPDATE results SET engine_case_slug='foil' WHERE sim_job_id=${job}`],
        ] as const) {
          await db.execute(hold);
          expect(await pass()).toBe(0);
          await db.execute(release);
        }
        expect(await localVerdict()).toEqual(originalVerdict);
      }
      expect(archiveReads).toBe(0);
      expect(await snapshot()).toEqual(original);
      // Six distinct positive assignments and one whose mirror changes during
      // restore. The latter must stop the priority batch without touching peers.
      const blocked=randomUUID(), blockedPromise=randomUUID();
      const blockedOwner=await seedRans(blocked,blockedPromise);
      await db.execute(sql`UPDATE sim_jobs SET "ingestedAt"=now()-interval '1 minute' WHERE id=${blocked}`);
      const extras=Array.from({length:5},()=>randomUUID());
      for (const id of extras) await seedRans(id,randomUUID());
      // Only the isolated registered hub, native files and the three local
      // media routes are reachable. Resolve every route against its real PNG.
      vi.stubEnv("ENGINE_URL","http://engine.test");
      const rows = await db.execute<{id:string;result_id:string;field:string;storage_key:string;slug:string}>(sql`
        SELECT m.id,m.result_id,m.field,m.storage_key,f.slug FROM result_media m
        JOIN result_attempts a ON a.id=m.result_attempt_id JOIN airfoils f ON f.id=a.airfoil_id`);
      // Initial discovery authenticates one assignment and one exact join for
      // all eight. Compare to the real, still per-request source checks.
      const ids = rows.filter(row => row.storage_key.startsWith("jobs/"+job+"/")).map(row => row.id).reverse();
      const foreign = rows.find(row => !ids.includes(row.id))!.id;
      expect(ids).toHaveLength(8);
      let statements = 0;
      const observedDb = new Proxy(db,{get(target,key) {
        if (key !== "execute") return Reflect.get(target,key);
        return (query: Parameters<DB["execute"]>[0]) => { statements++; return target.execute(query); };
      }});
      const sources = await workerOriginalMediaSources(observedDb,job,ids,opts.signal);
      expect(statements).toBe(2);
      statements = 0;
      for (const [index,id] of ids.entries())
        expect(sources[index]).toEqual(await workerOriginalMediaSource(observedDb,job,id));
      expect(statements).toBe(16);
      await expect(workerOriginalMediaSources(db,job,[...ids,foreign],opts.signal)).rejects.toThrow("No exact");
      await expect(workerOriginalMediaSources(db,job,[...ids,ids[0]!],opts.signal)).rejects.toThrow("inventory");
      await expect(workerOriginalMediaSources(db,job,ids,AbortSignal.abort())).rejects.toMatchObject({name:"AbortError"});
      // This fixture allows a duplicate retained association. Even two
      // returned rows cannot cover one local plus one foreign media ID.
      const [copy] = await db.execute(sql`INSERT INTO progressive_worker_hub_receipts
        SELECT * FROM progressive_worker_hub_receipts WHERE sim_job_id=${job} RETURNING ctid::text AS location`);
      await expect(workerOriginalMediaSources(db,job,[ids[0]!,foreign],opts.signal)).rejects.toThrow("No exact");
      await db.execute(sql`DELETE FROM progressive_worker_hub_receipts WHERE ctid=${copy!.location}::tid`);
      const routes = new Map<string,string>();
      for (const row of rows) {
        routes.set("http://node-api:4000/api/result-media/"+row.id,row.storage_key);
        routes.set("http://node-api:4000/api/media/"+row.storage_key,row.storage_key);
        routes.set("http://engine.test/"+row.storage_key.replace(/^(jobs\/[^/]+)\//,"$1/files/"),row.storage_key);
      }
      const realFetch=globalThis.fetch;
      const fetcher=vi.spyOn(globalThis,"fetch").mockImplementation(async (input,init) => {
        const url=new URL(String(input));
        if (url.origin===new URL(base).origin) return realFetch(input,init);
        const key=routes.get(url.href);
        if (key) {
          const value=await readFile(join(volume,key));
          return new Response(value,{headers:{"content-type":"image/png","content-length":String(value.length)}});
        }
        const resultId=url.searchParams.get("resultId");
        if (noncurrent && rows.some(row=>row.result_id===resultId) &&
            url.pathname.endsWith("/sim") && url.searchParams.has("resultAttemptId"))
          return Response.json({error:"no solved OpenFOAM result for this point"},{status:404});
        const media=rows.filter(row=>row.result_id===resultId && url.href===
          `http://node-api:4000/api/airfoils/${row.slug}/sim?resultId=${resultId}`);
        if (!media.length) throw Error("Unexpected FAST media route");
        return Response.json({resultId,media:Object.fromEntries(media.map(row=>[row.field,
          {kind:"image",url:"/api/result-media/"+row.id,scale:{mode:"track",vmin:-1,vmax:1,policy:"linear",version:1,status:"active"}}]))});
      });
      restoreFastRoutes=()=>fetcher.mockRestore();
      afterArchive=async () => {await db.execute(sql`UPDATE sync_sweep_promises SET response_payload='{}'
        WHERE id=${blockedPromise}`);};
      expect(await pass(6)).toBe(0);
      expect(await readFile(duplicate)).toEqual(source);
      const held=async () => (await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${blocked}`))[0]!.strip_report;
      const hold=await held();
      expect(hold).toMatchObject({closedProgressiveScan:{reason:"owner-changed"}});
      expect(archiveReads).toBe(1);
      afterArchive=undefined;
      await db.execute(sql`UPDATE sync_sweep_promises SET response_payload=${JSON.stringify(blockedOwner.mirror)}::jsonb
        WHERE id=${blockedPromise}`);
      // The next turn must visit an eligible old owner before borrowing any
      // spare slots. Its missing archive remains held. No cursor rewind for FAST.
      const [oldOwner]=await db.execute(sql`UPDATE sim_jobs SET strip_report=NULL WHERE id=(
        SELECT id FROM sim_jobs WHERE status='cancelled' ORDER BY id LIMIT 1) RETURNING id`);
      await db.execute(sql`UPDATE sweeper_state SET closed_progressive_retention_after_id=NULL WHERE id=1`);
      vi.stubEnv("SWEEPER_STRIP_MAX_PER_TICK","6");
      const stripStarted=performance.now();
      const stripped = await tick();
      const stripMs=Math.round(performance.now()-stripStarted);
      // Keep the measured tick even if a time-limited pass exits before retirement.
      console.info("FAST workspace strip", JSON.stringify({noncurrent, stripped, stripMs, archiveReads}));
      const verified=await snapshot();
      expect(verified.report).toMatchObject({closedProgressiveFiles:{complete:true,automaticVerification:{state:"verified"}},
        closedWorkingFileRead:{assignment:envelope.contentSignature}});
      expect(stripped).toBe(5);
      expect(archiveReads).toBe(11);
      expect(await held()).toEqual(hold);
      expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${oldOwner!.id}`))[0]!.strip_report)
        .toHaveProperty("closedProgressiveScan");
      expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${extras[4]!}`))[0]!.strip_report).toBeNull();
      expect(existsSync(duplicate)).toBe(false);
      expect(existsSync(directory)).toBe(true);
      if (noncurrent) {
        // The second consumer must enforce the same local noncurrent verdict
        // before any further archive/media I/O or native authorization.
        const readsBeforeRetirement = archiveReads;
        for (const [hold,release] of [
          [sql`UPDATE result_classifications SET reasons=ARRAY['rans-stale-terminal-fields'] WHERE result_attempt_id=${points[0]!.attempt}`,
            sql`UPDATE result_classifications SET reasons=ARRAY['rans-unverified-momentum-scheme'] WHERE result_attempt_id=${points[0]!.attempt}`],
          [sql`UPDATE results SET current_result_interpretation_id=gen_random_uuid() WHERE sim_job_id=${job}`,
            sql`UPDATE results SET current_result_interpretation_id=NULL WHERE sim_job_id=${job}`],
          [sql`UPDATE result_attempts SET status='failed',valid_for_polar=false WHERE sim_job_id=${job}`,
            sql`UPDATE result_attempts SET status='done',valid_for_polar=true WHERE sim_job_id=${job}`],
        ] as const) {
          await db.execute(hold);
          await expect(retireClosedWorkerJob(db,job,{...opts,action:"preview",retentionSql:lease.sql}))
            .rejects.toThrow("No settled worker retirement authority");
          await db.execute(release);
          expect(existsSync(directory)).toBe(true);
          expect(await snapshot()).toEqual(verified);
          expect(archiveReads).toBe(readsBeforeRetirement);
        }
        expect(await localVerdict()).toEqual(originalVerdict);
      }
      // A large historical queue entry competes with the verified cohort.
      // It deliberately has no custody and must only collect a paced hold.
      const large = randomUUID();
      await db.execute(sql`INSERT INTO sim_jobs(id,status,engine_state,engine_job_id,"ingestedAt",request_payload,strip_report)
        SELECT ${large}::uuid,'cancelled','completed',${large}::text,now()-interval '1 day',request_payload,
          jsonb_set(strip_report,'{closedProgressiveFiles,bytes}',to_jsonb(40000000000::bigint))
        FROM sim_jobs WHERE id=${job}`);
      const finalMs: number[]=[];
      const turns = [];
      for (const id of [job,...extras.slice(0,3)]) {
        const started=performance.now();
        const timing = workerRetentionTiming();
        expect(await retireNextWorkerJob(db,opts.signal,volume,lease.sql,timing)).toMatchObject({job:id,status:"removed"});
        finalMs.push(Math.round(performance.now()-started));
        turns.push(timing.snapshot());
        expect(timing.snapshot().steps).toMatchObject({selectRetire:{calls:1},releaseCheck:{calls:3},
          archiveReplay:{calls:1},inventory:{calls:1},upload:{calls:8},challenge:{calls:8},
          preview:{calls:1},authorize:{calls:1},remove:{calls:1}});
        expect(existsSync(join(volume,"jobs",id))).toBe(false);
        expect(existsSync(join(volume,"submissions",id,".submission-accepted.json"))).toBe(true);
      }
      expect(await retireNextWorkerJob(db,opts.signal,volume,lease.sql)).toBeNull();
      expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${large}`))[0]!.strip_report)
        .toHaveProperty("workerRetirementRetry");
      expect(existsSync(join(volume,"jobs",extras[3]!))).toBe(true);
      expect(archiveReads).toBe(15);
      expect(receipts.size).toBe(32);
      expect((await snapshot()).report).toMatchObject({workerRetirement:{state:"removed",queueLane:"new"}});
      expect(await db.execute(sql`SELECT * FROM result_attempts WHERE sim_job_id=${job}`)).toEqual(science);
      expect(await localVerdict()).toEqual(originalVerdict);
      console.info("FAST workspace retention", JSON.stringify({stripped,stripMs,finalMs,turns,originals:receipts.size,archiveReads}));

      // A 503 during the fourth serialized PUT cannot authorize removal,
      // repeat the PUT in this turn, or become bounded preparation progress.
      const pending = extras[3]!;
      busyPut = fastPuts.length + 4;
      const warn = vi.spyOn(console,"warn").mockImplementation(() => {});
      try {
        expect(await retireNextWorkerJob(db,opts.signal,volume,lease.sql)).toBeNull();
        expect(warn).toHaveBeenCalledTimes(1);
        const logged = String(warn.mock.calls[0]![0]);
        expect(logged).not.toContain("private provider detail");
        expect(JSON.parse(logged)).toMatchObject({job:pending,
          diagnostic:{phase:"upload",code:"http-503",httpStatus:503},
          timing:{steps:{inventory:{calls:1},upload:{calls:4}}}});
      } finally { warn.mockRestore(); }
      expect(fastPuts).toHaveLength(busyPut);
      expect(receipts.size).toBe(35);
      const [pendingState] = await db.execute(sql`SELECT strip_report ? 'workerRetirement' AS authorized,
        (strip_report#>>'{workerRetirementRetry,after}')::timestamptz -
        (strip_report#>>'{workerRetirementRetry,attemptedAt}')::timestamptz > interval '29 minutes' AS paced
        FROM sim_jobs WHERE id=${pending}`);
      expect(pendingState).toEqual({authorized:false,paced:true});
      expect(existsSync(join(volume,"jobs",pending))).toBe(true);
      expect(await retireNextWorkerJob(db,opts.signal,volume,lease.sql)).toBeNull();
      expect(archiveReads).toBe(16);
      // Simulate cooldown expiry. Rediscover the three immutable uploads,
      // restore the archive again and challenge all eight before one detach.
      await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{workerRetirementRetry,after}',
        to_jsonb((clock_timestamp()-interval '1 second')::text)) WHERE id=${pending}`);
      const retryTiming = workerRetentionTiming();
      expect(await retireNextWorkerJob(db,opts.signal,volume,lease.sql,retryTiming)).toMatchObject({job:pending,status:"removed"});
      expect(retryTiming.snapshot().steps).toMatchObject({upload:{calls:5},challenge:{calls:8},remove:{calls:1}});
      expect(archiveReads).toBe(17);
      expect(receipts.size).toBe(40);
      expect(fastPuts).toHaveLength(41);
      expect(new Set(fastPuts.slice(32)).size).toBe(8);
      expect(existsSync(join(volume,"jobs",pending))).toBe(false);
      return;
    }
    if (unbundled) {
      expect(generated.originals).toHaveLength(64);
      expect(generated.selected).toHaveLength(16);
      for (let index=0;index<count;index++) expect(await readFile(join(volume,"jobs",job,"cases/foil",`a${index}/evidence/evidence_manifest.json`),"utf8"))
        .not.toContain('scaled_media');
      for (const selected of generated.selected!) expect(selected.sha256)
        .not.toBe(generated.originals.find(native=>native.index===selected.index && native.field===selected.field)!.sha256);
    }
    if (archiveMismatch) {
      const uploads=cloud.state.uploads;
      await expect(preparePreview()).rejects.toThrow('scaled legacy media has no exact archived byte proof');
      expect(cloud.state.uploads).toBe(uploads);
      expect(await snapshot()).toEqual(original);
      expect(existsSync(join(volume,"jobs",job))).toBe(true);
      expect(existsSync(join(volume,"submissions",job,".retirement-intent"))).toBe(false);
      for (const image of [...generated.originals,...generated.selected!])
        expect(createHash("sha256").update(await readFile(join(volume,"jobs",job,image.path))).digest("hex")).toBe(image.sha256);
      return;
    }
    if (dual) {
      const missing = generated.selected?.[0];
      if (!missing) throw Error("Missing dual selected fixture");
      const sourceId = (await db.execute<{id:string}>(sql`SELECT id FROM result_media
        WHERE storage_key=${`jobs/${job}/${missing.path}`}`))[0]?.id;
      const missingReceipt = sourceId ? receipts.get(sourceId) : undefined;
      if (!sourceId || (!selectedMissing && !missingReceipt)) throw Error("Missing dual selected custody fixture");
      if (!selectedMissing) receipts.delete(sourceId);
      await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/409/);
      expect(await snapshot()).toEqual(original);
      if (!selectedMissing) receipts.set(sourceId,missingReceipt!);
    }
    for (const [bad,restore] of [
      ...(count===8 ? [
        [sql`UPDATE result_classifications SET state='needs_urans' WHERE result_attempt_id=${points[0]!.attempt}`,
          sql`UPDATE result_classifications SET state='accepted' WHERE result_attempt_id=${points[0]!.attempt}`],
        [sql`UPDATE result_classifications SET state='needs_urans' WHERE result_attempt_id IS NULL`,
          sql`UPDATE result_classifications SET state='accepted' WHERE result_attempt_id IS NULL`],
        [sql`UPDATE result_classifications SET state='rejected' WHERE result_attempt_id=${points[0]!.attempt}`,
          sql`UPDATE result_classifications SET state='accepted' WHERE result_attempt_id=${points[0]!.attempt}`],
        [sql`UPDATE result_classifications SET state='rejected' WHERE result_attempt_id IS NULL`,
          sql`UPDATE result_classifications SET state='accepted' WHERE result_attempt_id IS NULL`],
        [sql`UPDATE result_classifications SET classifier_version='other' WHERE result_attempt_id IS NULL`,
          sql`UPDATE result_classifications SET classifier_version='legacy-adoption-fixture' WHERE result_attempt_id IS NULL`],
        [sql`UPDATE result_classifications SET aoa_deg=41 WHERE result_attempt_id=${points[0]!.attempt}`,
          sql`UPDATE result_classifications SET aoa_deg=0 WHERE result_attempt_id=${points[0]!.attempt}`],
        [sql`UPDATE result_classifications SET simulation_preset_revision_id=${randomUUID()} WHERE result_attempt_id IS NULL`,
          sql`UPDATE result_classifications SET simulation_preset_revision_id=${revision} WHERE result_attempt_id IS NULL`],
      ] : []),
      [sql`UPDATE sim_jobs SET engine_state='running' WHERE id=${job}`,sql`UPDATE sim_jobs SET engine_state='completed' WHERE id=${job}`],
      [sql`UPDATE result_attempts SET status='failed' WHERE id=${points[count-1]!.attempt}`,sql`UPDATE result_attempts SET status='done' WHERE id=${points[count-1]!.attempt}`],
      [sql`UPDATE result_attempts SET stalled=true WHERE id=${points[count-1]!.attempt}`,sql`UPDATE result_attempts SET stalled=false WHERE id=${points[count-1]!.attempt}`],
      [sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL`,sql`UPDATE progressive_worker_reports SET acknowledged_at=now()`],
      [sql`UPDATE sync_sweep_promises SET status='active'`,sql`UPDATE sync_sweep_promises SET status='cancelled'`],
    ]) {
      const before = archiveReads;
      await db.execute(bad!);
      await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/settled/);
      expect(archiveReads).toBe(before);
      await db.execute(restore!);
    }
    await expect(retireClosedWorkerJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/settled/);
    expect(await retireNextWorkerJob(db,opts.signal,volume)).toBeNull();
    await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/409/);
    expect(await snapshot()).toEqual(original);
    const beforeCombined = archiveReads;
    await expect(retireLegacyClosedRansJob(readOnly.db,job,{...opts,action:"prepare-preview"}))
      .rejects.toThrow("Combined legacy preview requires its retention lease");
    await expect(preparePreview(AbortSignal.abort(Error("cancel combined preview"))))
      .rejects.toThrow("cancel combined preview");
    await withClosedWorkerRetentionLease(connection.sql,job,opts.signal,async () => {
      await expect(preparePreview()).rejects.toBeInstanceOf(ClosedWorkerRetentionBusy);
    });
    expect(archiveReads).toBe(beforeCombined);
    const combinedPreparation = count === 2 || selectedMissing;
    const preparation = combinedPreparation ? preparePreview() : retireLegacyClosedRansJob(db,job,{...opts,action:"prepare"});
    let combined: Awaited<ReturnType<typeof retireLegacyClosedRansJob>> | undefined;
    if (selectedMissing) {
      await expect(preparation).rejects.toThrow(/transfer budget/);
      expect(archiveReads-beforeCombined).toBe(count);
      expect(cloud.state.uploads).toBe(64);
      expect(await snapshot()).toEqual(original);
      const beforeTail = archiveReads;
      combined = await preparePreview();
      expect(archiveReads-beforeTail).toBe(count);
      expect(combined).toMatchObject({status:"planned"});
    } else if (combinedPreparation) {
      combined = await preparation;
      expect(combined).toMatchObject({status:"planned"});
      expect(archiveReads-beforeCombined).toBe(count);
    } else {
      expect(await preparation).toMatchObject({status:"prepared",originals:count*8});
    }
    expect(cloud.state.uploads).toBe(count*8 + (dual ? 16 : 0));
    expect(await snapshot()).toEqual(original);
    const expectFreshWave = (offset:number) => {
      if (!unbundled) return;
      expect(receipts.size).toBe(80);
      expect(challenges.slice(offset).map(c=>c.id).sort()).toEqual([...receipts.keys()].sort());
      expect(new Set(challenges.map(c=>c.nonce)).size).toBe(challenges.length);
    };
    // Keep the new eight-angle case on its actual accepted classifications.
    // It exercises missing uploads, then fresh proof at preview, apply and
    // recovery. The existing archived cases cover the full fault matrix.
    let preview = combined;
    if (unbundled) {
      expectFreshWave(0);
      const selectedRows = await db.execute(sql`SELECT id,field,storage_key FROM result_media
        WHERE storage_key LIKE ${`jobs/${job}/%/evidence/scaled_media/default_v1_zoom2/v8/%`}`);
      expect(selectedRows).toHaveLength(16);
      for (const image of generated.selected!) {
        const path = `jobs/${job}/${image.path}`;
        const row = selectedRows.find(r=>r.storage_key===path && r.field===image.field)!;
        const signed = points[image.index]!.signed.receipt.source;
        expect(receipts.get(String(row.id))?.source).toMatchObject({mediaId:row.id,path,
          sha256:image.sha256,byteSize:image.byteSize,remoteResultId:signed.remoteResultId,
          remoteAttemptId:signed.remoteResultAttemptId,pointSignature:signed.progressiveEvidence.pointContentSignature});
      }
    } else {
      archiveFault="generation";
      await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow();
      await expect(preparePreview()).rejects.toThrow();
      archiveFault=null;
      cloud.state.failTail=true;
      await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow();
      await expect(preparePreview()).rejects.toThrow();
      cloud.state.failTail=false;
      preview = await retireLegacyClosedRansJob(db,job,{...opts,action:"preview"});
      if (combined) expect(combined).toEqual(preview);
      expect(await preparePreview()).toEqual(preview);
    }
    expect(preview).toMatchObject({kind:"legacy-closed-rans-retirement",status:"planned"});
    if (!preview || !("plan" in preview)) throw Error("Missing legacy preview plan");
    expect(await snapshot()).toEqual(original);
    expect(existsSync(join(volume,"submissions",job,".retirement-intent"))).toBe(false);
    expect(existsSync(join(volume,"submissions",job,".retiring"))).toBe(false);
    if (count === 2) {
      // Exercise the real CLI against this exact isolated schema and HTTP peer.
      const url = new URL(databaseUrl());
      url.searchParams.set("search_path",schema+",public");
      const beforeCli = archiveReads;
      const scopeFile = join(volume,"legacy-rans-scope.json");
      const scope = {version:1 as const,kind:"legacy-rans-exact-list-scope" as const,jobs:[job]};
      await writeFile(scopeFile,JSON.stringify(scope));
      const scopeSha256 = legacyRansScopeSha256(scope);
      const result = await promisify(execFile)(process.execPath,["--import","tsx",
        fileURLToPath(new URL("../src/retire-worker-job.ts",import.meta.url)),"--legacy-rans-list-prepare",scopeFile,scopeSha256],{
        cwd:rootPath,env:{...process.env,DATABASE_URL:url.toString(),MEDIA_DIR:volume,
          AIRFOILFOAM_RETENTION_PYTHON:python},timeout:180000,
      });
      const prepared = JSON.parse(result.stdout.trim().split("\n").at(-1)!);
      expect(prepared.scope.scopeSha256).toBe(scopeSha256);
      expect(prepared.jobs).toHaveLength(1);
      expect(prepared.jobs[0].preview).toEqual(preview);
      expect(archiveReads-beforeCli).toBe(count);
      expect(await snapshot()).toEqual(original);
      const peer = await import("../src/worker-retirement");
      const originalNative = peer.callNative;
      const reference = `jobs/${job}/cases/foil/a0/images/pressure.png`;
      const afterNative = vi.spyOn(peer,"callNative").mockImplementation(async (...args) => {
        const result = await originalNative(...args);
        await db.execute(sql`INSERT INTO field_render_cache(storage_key) VALUES(${reference})`);
        return result;
      });
      try {
        await expect(preparePreview()).rejects.toThrow("Legacy files have independent live references");
        expect(afterNative).toHaveBeenCalledOnce();
        expect(await snapshot()).toEqual(original);
      } finally {
        afterNative.mockRestore();
        await db.execute(sql`DELETE FROM field_render_cache WHERE storage_key=${reference}`);
      }
    }
    if (count === 8 && !unbundled) {
      const nativeResult = await readFile(join(volume,"jobs",job,"result.json"));
      await db.execute(sql`UPDATE result_classifications SET state='needs_urans'`);
      const beforeOrdinary = archiveReads;
      await expect(retireClosedWorkerJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/settled/);
      expect(await retireNextWorkerJob(db,opts.signal,volume)).toBeNull();
      expect(archiveReads).toBe(beforeOrdinary);
      // Classification does not make failed, stalled, incomplete or ambiguously
      // paired evidence disposable. These refusals must precede remote IO.
      for (const [bad,restore] of [
        [sql`UPDATE result_classifications SET result_id=${points[0]!.signed.receipt.source.remoteResultId}::uuid
          WHERE result_attempt_id=${points[0]!.attempt}`,sql`UPDATE result_classifications SET result_id=NULL WHERE result_attempt_id=${points[0]!.attempt}`],
        [sql`UPDATE result_classifications SET state='rejected'`,sql`UPDATE result_classifications SET state='needs_urans'`],
        [sql`UPDATE result_classifications SET state='superseded_by_urans'`,sql`UPDATE result_classifications SET state='needs_urans'`],
        [sql`UPDATE result_attempts SET status='failed' WHERE id=${points[0]!.attempt}`,sql`UPDATE result_attempts SET status='done' WHERE id=${points[0]!.attempt}`],
        [sql`UPDATE result_attempts SET stalled=true WHERE id=${points[0]!.attempt}`,sql`UPDATE result_attempts SET stalled=false WHERE id=${points[0]!.attempt}`],
        [sql`UPDATE result_attempts SET converged=false WHERE id=${points[0]!.attempt}`,sql`UPDATE result_attempts SET converged=true WHERE id=${points[0]!.attempt}`],
        [sql`UPDATE result_attempts SET valid_for_polar=false WHERE id=${points[0]!.attempt}`,sql`UPDATE result_attempts SET valid_for_polar=true WHERE id=${points[0]!.attempt}`],
        [sql`UPDATE result_attempts SET unsteady=true WHERE id=${points[0]!.attempt}`,sql`UPDATE result_attempts SET unsteady=false WHERE id=${points[0]!.attempt}`],
        [sql`UPDATE result_attempts SET error='solver failure' WHERE id=${points[0]!.attempt}`,sql`UPDATE result_attempts SET error=NULL WHERE id=${points[0]!.attempt}`],
      ]) {
        const reads = archiveReads;
        await db.execute(bad!);
        await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/settled/);
        expect(archiveReads).toBe(reads);
        await db.execute(restore!);
      }
      const provisional = await retireLegacyClosedRansJob(db,job,{...opts,action:"preview"});
      expect(provisional).toMatchObject({status:"planned",plan:preview.plan});
      // Also admit a genuine accepted/provisional mixture, without changing
      // the original signed point bytes, physical inventory or native plan.
      await db.execute(sql`UPDATE result_classifications SET state='accepted'
        WHERE result_attempt_id=${points[0]!.attempt} OR result_id=${points[0]!.signed.receipt.source.remoteResultId}::uuid`);
      expect(await retireLegacyClosedRansJob(db,job,{...opts,action:"preview"}))
        .toMatchObject({status:"planned",plan:preview.plan});
      await db.execute(sql`UPDATE result_classifications SET state='needs_urans'`);
      expect(await readFile(join(volume,"jobs",job,"result.json"))).toEqual(nativeResult);
      preview = provisional;
      if (!("plan" in preview)) throw Error("Missing provisional preview plan");
      if (staleMirror) {
        // The real release mirror changes only result status/source/error;
        // the selected done attempt and its exact paired classification stay.
        await db.execute(sql`UPDATE result_classifications SET classifier_version='v9',reasons=ARRAY['post-stall RANS needs URANS']`);
        const immutable = () => db.execute(sql`SELECT
          (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a) AS attempts,
          (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.id) FROM result_classifications c) AS classifications`);
        const beforeRelease = await immutable();
        await db.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${promiseId}`);
        for (let index=0;index<count;index++) await db.execute(sql`INSERT INTO sync_sweep_promise_points
          (promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
          VALUES(${promiseId},${foil},${revision},${index},'active')`);
        const {releaseUnacceptedPromiseResults} = await import("../src/remote-solver");
        const [settings] = await db.select().from(syncApiSettings);
        await releaseUnacceptedPromiseResults(db,settings!);
        expect(await db.execute(sql`SELECT status,source,error FROM results ORDER BY aoa_deg`))
          .toEqual(Array.from({length:count},()=>({status:"stale",source:"queued",error:null})));
        expect(await immutable()).toEqual(beforeRelease);
        await db.execute(sql`UPDATE sync_sweep_promises SET status='expired' WHERE id=${promiseId}`);
        await db.execute(sql`UPDATE sync_sweep_promise_points SET status='expired' WHERE promise_id=${promiseId}`);
        // The shared predicate also serves terminal settlement. Both modes
        // must parse with this text-attempt/enum-result fixture, and neither
        // may grant active pre-archive authority to an expired ownership.
        const {retainedCompletedWorkerResult} = await import("../src/progressive-terminal-result");
        for (const allowProvisionalSteady of [false,true]) {
          const [retained] = await db.execute(sql`SELECT count(*)::int AS n FROM results r
            WHERE ${retainedCompletedWorkerResult(sql`r`,{allowProvisionalSteady})}`);
          expect(retained!.n).toBe(0);
        }
        const row = points[0]!.signed.receipt.source.remoteResultId, attempt = points[0]!.attempt;
        for (const [bad,restore] of [
          [sql`UPDATE results SET status='failed' WHERE id=${row}`,sql`UPDATE results SET status='stale' WHERE id=${row}`],
          [sql`UPDATE results SET source='solved' WHERE id=${row}`,sql`UPDATE results SET source='queued' WHERE id=${row}`],
          [sql`UPDATE results SET error='failure' WHERE id=${row}`,sql`UPDATE results SET error=NULL WHERE id=${row}`],
          [sql`UPDATE results SET current_result_attempt_id=${randomUUID()} WHERE id=${row}`,sql`UPDATE results SET current_result_attempt_id=${attempt} WHERE id=${row}`],
          [sql`UPDATE results SET sim_job_id=${randomUUID()} WHERE id=${row}`,sql`UPDATE results SET sim_job_id=${job} WHERE id=${row}`],
          [sql`UPDATE results SET engine_job_id=${randomUUID()} WHERE id=${row}`,sql`UPDATE results SET engine_job_id=${job} WHERE id=${row}`],
          [sql`UPDATE results SET engine_case_slug='other' WHERE id=${row}`,sql`UPDATE results SET engine_case_slug='foil' WHERE id=${row}`],
          [sql`UPDATE results SET airfoil_id=${randomUUID()} WHERE id=${row}`,sql`UPDATE results SET airfoil_id=${foil} WHERE id=${row}`],
          [sql`UPDATE results SET bc_id=${randomUUID()} WHERE id=${row}`,sql`UPDATE results SET bc_id=${bc} WHERE id=${row}`],
          [sql`UPDATE results SET simulation_preset_revision_id=${randomUUID()} WHERE id=${row}`,sql`UPDATE results SET simulation_preset_revision_id=${revision} WHERE id=${row}`],
          [sql`UPDATE results SET aoa_deg=41 WHERE id=${row}`,sql`UPDATE results SET aoa_deg=0 WHERE id=${row}`],
          [sql`UPDATE results SET cl=0.44 WHERE id=${row}`,sql`UPDATE results SET cl=0.43 WHERE id=${row}`],
          [sql`UPDATE results SET cd=0.02 WHERE id=${row}`,sql`UPDATE results SET cd=0.018 WHERE id=${row}`],
          [sql`UPDATE results SET cm=-0.04 WHERE id=${row}`,sql`UPDATE results SET cm=-0.03 WHERE id=${row}`],
          [sql`UPDATE results SET fidelity='urans_full' WHERE id=${row}`,sql`UPDATE results SET fidelity='rans' WHERE id=${row}`],
          [sql`UPDATE results SET converged=false WHERE id=${row}`,sql`UPDATE results SET converged=true WHERE id=${row}`],
          [sql`UPDATE results SET unsteady=true WHERE id=${row}`,sql`UPDATE results SET unsteady=false WHERE id=${row}`],
          [sql`UPDATE results SET stalled=true WHERE id=${row}`,sql`UPDATE results SET stalled=false WHERE id=${row}`],
          [sql`WITH changed AS (UPDATE result_attempts SET cl='NaN' WHERE id=${attempt} RETURNING result_id)
            UPDATE results SET cl='NaN' WHERE id IN (SELECT result_id FROM changed)`,
           sql`WITH changed AS (UPDATE result_attempts SET cl=0.43 WHERE id=${attempt} RETURNING result_id)
            UPDATE results SET cl=0.43 WHERE id IN (SELECT result_id FROM changed)`],
          [sql`UPDATE sim_jobs SET bc_ids='[]'::jsonb WHERE id=${job}`,sql`UPDATE sim_jobs SET bc_ids=${JSON.stringify([bc])}::jsonb WHERE id=${job}`],
          [sql`UPDATE sim_jobs SET airfoil_id=${randomUUID()} WHERE id=${job}`,sql`UPDATE sim_jobs SET airfoil_id=${foil} WHERE id=${job}`],
          [sql`UPDATE sim_jobs SET simulation_preset_revision_id=${randomUUID()} WHERE id=${job}`,sql`UPDATE sim_jobs SET simulation_preset_revision_id=${revision} WHERE id=${job}`],
          [sql`UPDATE result_attempts SET evidence_payload='{}'::jsonb WHERE id=${attempt}`,sql`UPDATE result_attempts SET evidence_payload='{"fidelity":"rans"}'::jsonb WHERE id=${attempt}`],
          [sql`UPDATE result_classifications SET reasons=ARRAY['different'] WHERE result_attempt_id=${attempt}`,sql`UPDATE result_classifications SET reasons=ARRAY['post-stall RANS needs URANS'] WHERE result_attempt_id=${attempt}`],
          [sql`UPDATE result_classifications SET classifier_version='other' WHERE result_attempt_id=${attempt}`,sql`UPDATE result_classifications SET classifier_version='v9' WHERE result_attempt_id=${attempt}`],
          [sql`UPDATE result_classifications SET classifier_version=''`,sql`UPDATE result_classifications SET classifier_version='v9'`],
          [sql`UPDATE result_classifications SET state='accepted'`,sql`UPDATE result_classifications SET state='needs_urans'`],
          [sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}`,sql`UPDATE sync_sweep_promises SET status='expired' WHERE id=${promiseId}`],
          [sql`UPDATE sync_sweep_promises SET request_payload='{}'::jsonb WHERE id=${promiseId}`,sql`UPDATE sync_sweep_promises SET request_payload=${JSON.stringify({remoteSolver:true,progressiveExecutionId:job})}::jsonb WHERE id=${promiseId}`],
          [sql`UPDATE progressive_worker_hub_receipts SET receipt=jsonb_set(receipt,'{storageOnly}','true') WHERE result_attempt_id=${attempt}`,sql`UPDATE progressive_worker_hub_receipts SET receipt=jsonb_set(receipt,'{storageOnly}','false') WHERE result_attempt_id=${attempt}`],
          [sql`UPDATE result_media SET role='mean' WHERE result_attempt_id=${attempt}`,sql`UPDATE result_media SET role='instantaneous' WHERE result_attempt_id=${attempt}`],
        ]) {
          const reads = archiveReads;
          await db.execute(bad!);
          await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/settled/);
          expect(archiveReads).toBe(reads);
          await db.execute(restore!);
        }
        for (const continued of [
          sql`INSERT INTO sim_jobs(id,status,parent_job_id) VALUES(${randomUUID()},'running',${job})`,
          sql`INSERT INTO sim_jobs(id,status,request_payload) VALUES(${randomUUID()},'pending',${JSON.stringify({engineRequest:{continue_from:{engine_job_id:job}}})}::jsonb)`,
          sql`INSERT INTO sim_urans_requests(continue_from_result_id,state) VALUES(${row},'pending')`,
        ]) {
          const reads = archiveReads;
          await db.execute(continued);
          await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/settled/);
          expect(archiveReads).toBe(reads);
          await db.execute(sql`DELETE FROM sim_jobs WHERE id<>${job}`);
          await db.execute(sql`DELETE FROM sim_urans_requests`);
        }
        const active = randomUUID();
        const claim = async () => {
          await db.execute(sql`INSERT INTO sync_sweep_promises(id,status,source_base_url,registered_solver_id,airfoil_id,
            simulation_preset_revision_id) VALUES(${active},'active',${base},${solver},${foil},${revision})`);
          await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
            VALUES(${active},${foil},${revision},0,'active')`);
        };
        const release = async () => {
          await db.execute(sql`DELETE FROM sync_sweep_promise_points WHERE promise_id=${active}`);
          await db.execute(sql`DELETE FROM sync_sweep_promises WHERE id=${active}`);
        };
        await claim();
        const reads = archiveReads;
        await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/settled/);
        expect(archiveReads).toBe(reads);
        await release();
        await expect(retireClosedWorkerJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/settled/);
        expect(await retireNextWorkerJob(db,opts.signal,volume)).toBeNull();
        expect(await retireLegacyClosedRansJob(db,job,{...opts,action:"prepare"})).toMatchObject({status:"prepared",originals:64});
        archiveFault="generation";
        await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow();
        archiveFault=null;
        afterArchive=async () => {afterArchive=undefined;await claim();};
        await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"preview"})).rejects.toThrow(/settled/);
        expect(existsSync(join(volume,"jobs",job))).toBe(true);
        await release();
        const stale = await retireLegacyClosedRansJob(db,job,{...opts,action:"preview"});
        expect(stale).toMatchObject({status:"planned",plan:preview.plan});
        preview=stale;
        if (!("plan" in preview)) throw Error("Missing stale mirror plan");
      }
    }
    expect(await snapshot()).toEqual(original);
    expect(existsSync(join(volume,"jobs",job,".stripped.json"))).toBe(false);
    const reads = archiveReads;
    afterArchive = async () => {
      afterArchive=undefined;
      // Both states are eligible, but a classification change must invalidate
      // the exact DB binding even when the scientific source stays identical.
      await db.execute(count===8 ? sql`UPDATE result_classifications SET state=${unbundled ? "needs_urans" : "accepted"}` :
        sql`UPDATE result_attempts SET converged=false WHERE id=${points[count-1]!.attempt}`);
    };
    await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"apply",plan:preview.plan})).rejects.toThrow();
    expect(await snapshot()).toEqual(original);
    expect(existsSync(join(volume,"jobs",job))).toBe(true);
    await db.execute(count===8 ? sql`UPDATE result_classifications SET state=${unbundled ? "accepted" : "needs_urans"}` :
      sql`UPDATE result_attempts SET converged=true WHERE id=${points[count-1]!.attempt}`);
    const scientificRows = () => db.execute(sql`SELECT
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a) AS attempts,
      (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r) AS results,
      (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.id) FROM result_classifications c) AS classifications`);
    const preservedScience = await scientificRows();
    {
      // Exercise the same atomic rollback and recovery with both the original
      // accepted records and the eight paired needs_urans classifications.
      let transactions = 0;
      const crashDb = new Proxy(db,{get(target,key) {
        if (key !== "transaction") return Reflect.get(target,key);
        return (callback:(tx:DB)=>Promise<unknown>) => target.transaction(async raw => {
          const number = ++transactions;
          const result = await callback(raw as unknown as DB);
          const held = await raw.execute(sql`SELECT mode FROM pg_locks WHERE pid=pg_backend_pid() AND granted
            AND locktype='relation' AND mode IN ('ShareLock','ShareRowExclusiveLock','ExclusiveLock','AccessExclusiveLock')`);
          expect(held).toEqual([]);
          if (number === 3) throw Error("interrupted after native unlink");
          return result;
        });
      }});
      const beforeApply = challenges.length;
      await expect(retireLegacyClosedRansJob(crashDb,job,{...opts,action:"apply",plan:preview.plan}))
        .rejects.toThrow("interrupted after native unlink");
      expectFreshWave(beforeApply);
      expect(existsSync(join(volume,"jobs",job))).toBe(false);
      expect((await snapshot()).report).toMatchObject({legacyClosedRansRetirement:{state:"authorized",originalStrip:{report:old}}});
      const beforeAuthorized = archiveReads;
      await expect(preparePreview()).rejects.toThrow("Legacy retirement already authorized, use explicit apply or recover");
      expect(archiveReads).toBe(beforeAuthorized);
      if (unbundled) {
        const image = generated.selected![0]!;
        const key = `jobs/${job}/${image.path}`;
        await db.execute(sql`UPDATE result_media SET sha256=${sha("changed")} WHERE storage_key=${key}`);
        await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"recover",plan:preview.plan}))
          .rejects.toThrow(/authority changed/);
        expect((await snapshot()).report).toMatchObject({legacyClosedRansRetirement:{state:"authorized"}});
        await db.execute(sql`UPDATE result_media SET sha256=${image.sha256} WHERE storage_key=${key}`);
      } else if (count === 8) {
        const reads = archiveReads;
        await db.execute(sql`UPDATE result_classifications SET state='accepted'`);
        await expect(retireLegacyClosedRansJob(db,job,{...opts,action:"recover",plan:preview.plan}))
          .rejects.toThrow(staleMirror ? /No settled legacy RANS adoption authority/ : /authority changed/);
        expect(archiveReads).toBe(reads);
        expect((await snapshot()).report).toMatchObject({legacyClosedRansRetirement:{state:"authorized"}});
        await db.execute(sql`UPDATE result_classifications SET state='needs_urans'`);
      }
      const beforeRecovery = challenges.length;
      expect(await retireLegacyClosedRansJob(db,job,{...opts,action:"recover",plan:preview.plan})).toMatchObject({status:"removed",plan:preview.plan});
      expectFreshWave(beforeRecovery);
    }
    const removed = await snapshot() as {at:string;report:Record<string,unknown>};
    expect(removed.at).toBe(original.at);
    const {legacyClosedRansRetirement:receipt,...history} = removed.report;
    expect(history).toEqual(old);
    expect(receipt).toMatchObject({kind:"legacy-closed-rans-retirement",state:"removed",originalStrip:{report:old},
      inventory:{kind:"legacy-closed-rans-inventory",files:expect.any(Array)}});
    expect(existsSync(join(volume,"jobs",job))).toBe(false);
    expect(existsSync(join(volume,"submissions",job,".submission-accepted.json"))).toBe(true);
    expect(archiveReads).toBeGreaterThan(reads);
    expect((await db.execute(sql`SELECT count(*)::int AS n FROM result_attempts WHERE sim_job_id=${job}`))[0]!.n).toBe(count);
    expect((await db.execute(sql`SELECT count(*)::int AS n FROM result_media WHERE storage_key LIKE ${`jobs/${job}/%`}`))[0]!.n).toBe(count*8);
    expect(await scientificRows()).toEqual(preservedScience);
  } finally {
    restoreFastRoutes?.();
    vi.unstubAllEnvs();
    await app.close();await readOnly.sql.end();await lease.sql.end();await connection.sql.end();
    await client.db.execute(sql.raw("DROP SCHEMA IF EXISTS "+schema+" CASCADE"));
    await rm(volume,{recursive:true,force:true});
  }
}

it("reverifies historical working-file lane selects a legacy remote envelope without requiring worker-local progressive mirrors", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  const job = randomUUID(), epochId = randomUUID(), plan = sha("legacy-plan");
  const statements: string[] = [];
  const dialect = new PgDialect();
  const db = {
    transaction: async <T>(run: (tx: DB) => Promise<T>) => run({
      execute: async (query: unknown) => {
        const statement = dialect.sqlToQuery((query as { getSQL: () => ReturnType<typeof sql> }).getSQL()).sql;
        statements.push(statement);
        return statement.startsWith("SELECT j.id")
          ? [{job, plan, epochId, campaignId: null}]
          : [];
      },
    } as unknown as DB),
  } as unknown as DB;
  await expect(findNextClosedWorkingFileReverification(db)).resolves.toEqual({
    job, plan, epochId, campaignId: null,
  });
  const selection = statements.find(statement => statement.startsWith("SELECT j.id"))!;
  expect(selection).toContain("remoteProgressiveExecution");
  expect(selection).toContain("engineRequest");
  expect(selection).not.toContain("progressive_remote_dispatches");
  expect(selection).not.toContain("progressive_generations");
  expect(selection).not.toContain("sim_campaigns");
  expect(selection).not.toContain("request_payload->'progressive'");
  for (const owner of CLOSED_WORKING_FILE_REVERIFICATION_OWNERS)
    expect(selection).toContain(owner);
});

it("operates the manual cancelled partial retirement path through signed PG custody, cloud media, and recovery", async () => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  const volume = await mkdtemp(join(tmpdir(), "cancelled-partial-retirement-"));
  const schema = "cancelled_partial_" + randomUUID().replaceAll("-", "");
  const hubSchema = "cancelled_partial_hub_" + randomUUID().replaceAll("-", "");
  const connection = createClient({ max: 2, connection: { search_path: schema + ",public" } });
  const hubConnection = createClient({ max: 2, connection: { search_path: hubSchema + ",public" } });
  const db = connection.db, job = randomUUID(), campaign = randomUUID(), revision = randomUUID();
  const hubDb = hubConnection.db;
  const rootPath = fileURLToPath(new URL("../../../", import.meta.url));
  const python = process.env.AIRFOILFOAM_RETENTION_PYTHON || join(rootPath, ".venv/bin/python");
  const source = fileURLToPath(new URL("../test-support/automatic-retention-source.py", import.meta.url));
  const generate = (action: string, input?: unknown) => JSON.parse(execFileSync(
    python, ["-B", source, volume, job, action, "3"],
    { cwd: rootPath, env: { ...process.env, PYTHONPATH: join(rootPath, "src") }, input: input ? JSON.stringify(input) : "" },
  ).toString());
  const Fastify = createRequire(new URL("../../api/package.json", import.meta.url))("fastify");
  const app = Fastify();
  const { registerRetentionOwnerRead } = await import("../../api/src/registered-retention-owner");
  const { originalMediaCloudFixture } = await import("../../api/test/original-media-cloud-fixture");
  const { ResultMediaObjectStore } = await import("../src/media-object-store");
  const { parseOriginalMediaSourceHeader, ORIGINAL_MEDIA_SOURCE_HEADER } = await import("@aerodb/core/original-media-custody");
  const cloud = originalMediaCloudFixture();
  const store = new ResultMediaObjectStore("isolated-original-media", "worker-original-media/v1", cloud.storage);
  const custody = new Map<string, import("@aerodb/core/original-media-custody").OriginalMediaCustodyReceipt>();
  const archiveIndex = new Map<string, number>();
  const archiveRoot = join(volume, "jobs", job);
  let archiveReads = 0;
  let base = "";
  let generated: { remotes: ProgressiveEvidenceCustodyReceipt["remote"][]; originals: Array<{ index:number; field:string; path:string; sha256:string; byteSize:number }> };
  let executionEnvelope: ReturnType<typeof sealProgressiveRemoteExecution>;
  const broadLocks = async () => {
    const locks = await db.execute(sql`SELECT mode FROM pg_locks WHERE pid=pg_backend_pid() AND granted
      AND relation IS NOT NULL AND mode IN ('ShareLock','ShareRowExclusiveLock','ExclusiveLock','AccessExclusiveLock')`);
    expect(locks).toEqual([]);
  };
  try {
    await client.db.execute(sql.raw("CREATE SCHEMA " + schema));
    for (const def of tableDefinitions) await db.execute(sql.raw("CREATE TABLE " + def));
    for (const def of tableDefinitions) {
      const table = def.slice(0, def.indexOf("("));
      const columns = await db.execute(sql`SELECT p.attname AS name,format_type(p.atttypid,p.atttypmod) AS type
        FROM pg_attribute p WHERE p.attrelid=to_regclass(${"public." + table}) AND p.attnum>0 AND NOT p.attisdropped
        AND NOT EXISTS(SELECT FROM pg_attribute f WHERE f.attrelid=to_regclass(${schema + "." + table})
          AND f.attnum>0 AND NOT f.attisdropped AND f.attname=p.attname)`);
      for (const column of columns) await db.execute(sql`ALTER TABLE ${sql.identifier(table)} ADD COLUMN
        ${sql.identifier(String(column.name))} ${sql.raw(String(column.type))}`);
    }
    for (const table of ["result_classifications", "progressive_worker_evidence_delivery_claims", "solver_evidence_orphan_quarantines",
      "solver_evidence_incomplete_quarantines", "progressive_historical_raw_archives", "progressive_cfd_budget_extensions",
      "progressive_cfd_evidence", "result_media_repairs", "result_interpretation_recovery_actions",
      "legacy_urans_archive_gap_recovery_actions", "progressive_cfd_recovery_plans", "progressive_cfd_units",
      "progressive_work", "progressive_generations", "calculation_epochs", "sim_campaigns", "progressive_cfd_execution_stops",
      "progressive_remote_dispatches", "registered_remote_solvers"])
      await db.execute(sql`CREATE TABLE ${sql.identifier(table)} (LIKE public.${sql.identifier(table)} INCLUDING DEFAULTS)`);
    await client.db.execute(sql.raw("CREATE SCHEMA " + hubSchema));
    for (const def of tableDefinitions) await hubDb.execute(sql.raw("CREATE TABLE " + def));
    for (const def of tableDefinitions) {
      const table = def.slice(0, def.indexOf("("));
      const columns = await hubDb.execute(sql`SELECT p.attname AS name,format_type(p.atttypid,p.atttypmod) AS type
        FROM pg_attribute p WHERE p.attrelid=to_regclass(${"public." + table}) AND p.attnum>0 AND NOT p.attisdropped
        AND NOT EXISTS(SELECT FROM pg_attribute f WHERE f.attrelid=to_regclass(${hubSchema + "." + table})
          AND f.attnum>0 AND NOT f.attisdropped AND f.attname=p.attname)`);
      for (const column of columns) await hubDb.execute(sql`ALTER TABLE ${sql.identifier(table)} ADD COLUMN
        ${sql.identifier(String(column.name))} ${sql.raw(String(column.type))}`);
    }
    for (const table of ["progressive_generations", "calculation_epochs", "sim_campaigns", "progressive_historical_raw_archives",
      "progressive_cfd_execution_stops", "progressive_remote_dispatches", "progressive_remote_reports",
      "registered_remote_solvers"])
      await hubDb.execute(sql`CREATE TABLE ${sql.identifier(table)} (LIKE public.${sql.identifier(table)} INCLUDING DEFAULTS)`);
    const [instance] = await db.execute(sql`SELECT instance_id FROM public.sync_api_settings WHERE id=1`);
    registerRetentionOwnerRead(app, hubDb, async (req, reply) => {
      if (req.headers["x-xfoilfoam-solver-token"] !== token) { reply.code(401).send(); return null; }
      return { id: solver, instanceId: String(instance!.instance_id), authTokenHash: sha(token) };
    });
    app.addContentTypeParser("application/octet-stream", { parseAs: "buffer" },
      (_req: unknown, body: Buffer, done: (e: Error | null, b: Buffer) => void) => done(null, body));
    const mediaRoute = "/api/sync/v1/progressive-executions/:execution/original-media/:media";
    app.put(mediaRoute, async (req: any, reply: any) => {
      if (req.headers["x-xfoilfoam-solver-token"] !== token) return reply.code(401).send();
      const source = parseOriginalMediaSourceHeader(req.headers[ORIGINAL_MEDIA_SOURCE_HEADER]);
      if (source.executionId !== req.params.execution || source.mediaId !== req.params.media) return reply.code(400).send();
      const path = join(volume, "hub-originals", req.params.media);
      await mkdir(join(volume, "hub-originals"), { recursive: true });
      await writeFile(path, req.body);
      const object = await store.putFile({ localPath: path, mimeType: source.mimeType, sha256: source.sha256, byteSize: source.byteSize, private: true });
      const receipt = { version: 1 as const, source, sourceSha256: analysisContentHash(source), object: { ...object, verifiedAt: object.verifiedAt.toISOString() } };
      custody.set(source.mediaId, receipt);
      return receipt;
    });
    const matchingUpload = (req: any) => {
      const source = parseOriginalMediaSourceHeader(req.headers[ORIGINAL_MEDIA_SOURCE_HEADER]);
      const receipt = custody.get(req.params.media);
      return source.executionId === req.params.execution && source.mediaId === req.params.media && receipt &&
        analysisContentHash(source) === receipt.sourceSha256 && req.body.sourceSha256 === receipt.sourceSha256 ? receipt : undefined;
    };
    app.post(mediaRoute + "/upload/receipt", async (req: any, reply: any) => {
      if (req.headers["x-xfoilfoam-solver-token"] !== token) return reply.code(401).send();
      return matchingUpload(req) ?? reply.code(409).send();
    });
    app.post(mediaRoute + "/upload/verify", async (req: any, reply: any) => {
      if (req.headers["x-xfoilfoam-solver-token"] !== token) return reply.code(401).send();
      const receipt = matchingUpload(req);
      if (!receipt || req.body.generation !== receipt.object.generation || !req.body.challengeId) return reply.code(409).send();
      const object = await store.verifyObject({ ...receipt.object, verifiedAt: new Date(receipt.object.verifiedAt) });
      return { ...receipt, object: { ...object, verifiedAt: object.verifiedAt.toISOString() }, challengeId: req.body.challengeId };
    });
    app.get("/api/sync/v1/progressive-executions/:execution", async (req: any, reply: any) => {
      if (!executionEnvelope) return reply.code(409).send({ error: "missing fixture assignment" });
      const authority = await readProgressiveCancelledPartialAuthority(hubDb, {
        solverId: solver,
        executionId: req.params.execution,
        envelope: executionEnvelope,
      });
      if (!authority) return reply.code(409).send({ error: "hub authority unavailable" });
      return {
        assignment: {
          envelope: executionEnvelope,
          receivedSequence: authority.terminal.sequence,
          executionStopped: true,
          terminalReceipt: {
            reportSignature: authority.terminal.reportSignature,
            stopProofSignature: authority.terminal.stopProofSignature,
          },
          job: { status: "cancelled", engineState: "cancelled" },
          promise: { id: promiseId, status: "cancelled" },
        },
        continuation: { kind: "stop" },
        cancelledPartial: authority,
      };
    });
    app.get("/api/sync/v1/evidence-uploads/:upload/download", async (req: any, reply: any) => {
      archiveReads++;
      await broadLocks();
      const index = archiveIndex.get(req.params.upload)!;
      const bytes = await readFile(join(volume, `${job}-a${index}.tar.zst`));
      return reply.header("content-type", "application/zstd").header("content-length", String(bytes.length))
        .header("x-content-sha256", generated.remotes[index]!.storedSha256)
        .header("x-gcs-generation", generated.remotes[index]!.generation).send(bytes);
    });
    base = await app.listen({ host: "127.0.0.1", port: 0 }) + "/api/sync/v1";
    await insertWorkerSettings(db, base);
    await db.execute(sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=false`);
    await db.execute(sql`INSERT INTO sync_sweep_promises(id,source_base_url,registered_solver_id,status)
      VALUES(${promiseId},${base},${solver},'cancelled')`);
    generated = generate("cancelled-partial-create") as {
      remotes: ProgressiveEvidenceCustodyReceipt["remote"][];
      originals: Array<{ index: number; field: string; path: string; sha256: string; byteSize: number }>;
    };
    const reportedResult = JSON.parse(await readFile(join(archiveRoot, "result.json"), "utf8")) as JobResult;
    const points = await fixture(db, job, 3, { remotes: generated.remotes, base, reportedResult });
    for (const [index, point] of points.entries()) archiveIndex.set(point.upload, index);
    generate("legacy-bind", points.map(point => point.signed));
    const envelope = points[0]!.assignment!;
    executionEnvelope = envelope;
    const epoch = envelope.scope.epochId, generation = envelope.scope.generationId;
    await db.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_state='cancelled',total_cases=5,completed_cases=3,
      "finishedAt"=now(),"ingestedAt"=now(),campaign_id=NULL,strip_report='{}'::jsonb,
      request_payload=request_payload || ${JSON.stringify({ solverId: envelope.solverId, engineRequest: envelope.request })}::jsonb WHERE id=${job}`);
    // Match progressive-remote-jobs.ts on HZ, and the independent dispatch
    // record on the hub. Neither host has a copy of the other host's row.
    const [workerShape] = await db.execute(sql`SELECT request_payload ? 'progressive' AS hub_scope,
      request_payload#>'{remoteProgressiveExecution,scope}'=${JSON.stringify(envelope.scope)}::jsonb AS signed_scope
      FROM sim_jobs WHERE id=${job}`);
    expect(workerShape).toEqual({ hub_scope: false, signed_scope: true });
    await hubDb.execute(sql`INSERT INTO sync_sweep_promises(id,source_base_url,registered_solver_id,status)
      VALUES(${promiseId},${base},${solver},'cancelled')`);
    await hubDb.execute(sql`INSERT INTO calculation_epochs(id,current,reason) VALUES(${epoch},true,'cancelled-partial-test')`);
    await hubDb.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,current_plan_revision_id,status)
      VALUES(${campaign},'cancelled-partial','cancelled-partial',${job},${revision},'active')`);
    await hubDb.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,status,benchmark_only)
      VALUES(${generation},${epoch},${campaign},${revision},'cancelled-partial',${sha("cancelled-partial-scope")},'active',false)`);
    await hubDb.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,auth_token_hash,cpu_capacity)
      VALUES(${solver},${instance!.instance_id},'cancelled-partial',${sha(token)},1)`);
    await hubDb.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
      VALUES(${job},${promiseId},${solver},1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
    await hubDb.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,status,engine_state,request_payload,total_cases,completed_cases,
      "finishedAt","ingestedAt",campaign_id,strip_report)
      VALUES(${job},${job},'cancelled','cancelled',${JSON.stringify({
        progressive:envelope.scope, engineRequest:envelope.request,
      })}::jsonb,5,3,now(),now(),${campaign},'{}'::jsonb)`);
    await hubDb.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
      VALUES(${job},${job},${epoch},${JSON.stringify({ execution_stopped:true })}::jsonb,${sha("stop")},now())`);
    await hubDb.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
      VALUES(${job},1,${sha("r")},${JSON.stringify({ version:1, executionId:job, sequence:1 })}::jsonb)`);
    await db.execute(sql`UPDATE progressive_worker_reports SET sequence=1,content_signature=${sha("r")},
      assignment_signature=${envelope.contentSignature},stopped_engine_job_id=${job},acknowledged_at=now() WHERE sim_job_id=${job}`);
    await db.execute(sql`UPDATE progressive_worker_evidence_attempts SET sequence=1 WHERE sim_job_id=${job}`);
    const foil = randomUUID(), scale = randomUUID();
    await db.execute(sql`INSERT INTO airfoils(id,slug) VALUES(${foil},'cancelled-partial-fixture')`);
    await db.execute(sql`INSERT INTO field_color_scales(id,vmin,vmax,scale_policy,version,status) VALUES(${scale},-1,1,'linear',1,'active')`);
    for (const [index, point] of points.entries()) {
      const result = point.signed.receipt.source.remoteResultId;
      const success = index === 0;
      await db.execute(sql`UPDATE result_attempts SET regime='urans',status=${success ? "done" : "failed"},valid_for_polar=${success},
        converged=${success},source='solved',method_key='openfoam.urans',stalled=false,unsteady=true,
        error=${success ? null : "time budget exhausted"},airfoil_id=${foil},aoa_deg=${index},cl=0.43,cd=0.018,cm=-0.03,
        evidence_payload='{}'::jsonb WHERE id=${point.attempt}`);
      await db.execute(sql`INSERT INTO results(id,sim_job_id,current_result_attempt_id,engine_job_id,engine_case_slug,status)
        VALUES(${result},${job},${point.attempt},${job},'foil',${success ? "done" : "failed"})`);
      await db.execute(sql`UPDATE progressive_worker_hub_receipts SET sequence=1,receipt=receipt ||
        ${JSON.stringify({ version:1,kind:"retained-progressive-attempt",executionId:job,sequence:1,
          pointContentSignature:point.signed.receipt.source.progressiveEvidence.pointContentSignature,
          remoteResultId:result,remoteResultAttemptId:point.attempt,storageOnly:false })}::jsonb WHERE result_attempt_id=${point.attempt}`);
      if (success) for (const image of generated.originals.filter(item => item.index === index))
        await db.execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,storage_key,kind,role,field,mime_type,
          sha256,byte_size,evidence_sha256,color_scale_id) VALUES(${randomUUID()},${result},${point.attempt},${`jobs/${job}/${image.path}`},
          'image','instantaneous',${image.field},'image/png',${image.sha256},${image.byteSize},${point.remote.manifestSha256},${scale})`);
    }
    const mediaRows = await db.execute<{id:string;result_id:string;result_attempt_id:string;storage_key:string;field:string;sha256:string;byte_size:number}>(
      sql`SELECT id,result_id,result_attempt_id,storage_key,field,sha256,byte_size FROM result_media WHERE result_attempt_id IN
        (SELECT id FROM result_attempts WHERE sim_job_id=${job}) ORDER BY id`);
    const mediaBytes = new Map<string, Buffer>();
    for (const row of mediaRows)
      mediaBytes.set(String(row.id), await readFile(join(volume, "jobs", job, row.storage_key.slice(`jobs/${job}/`.length))));
    const fileBytes = new Map<string, Buffer>();
    for (const item of generated.originals)
      fileBytes.set(item.path, await readFile(join(volume, "jobs", job, item.path)));
    const mediaDetails = new Map<string, { resultId:string; field:string; id:string }>();
    for (const row of mediaRows) mediaDetails.set(String(row.id), { resultId:String(row.result_id), field:String(row.field), id:String(row.id) });
    const realFetch = globalThis.fetch;
    const fetcher = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input));
      if (url.hostname === "engine.test") {
        const prefix = `/jobs/${job}/files/`;
        if (url.pathname.startsWith(prefix)) {
          const value = fileBytes.get(decodeURIComponent(url.pathname.slice(prefix.length)));
          return value ? new Response(value, { headers: { "content-type": "image/png", "content-length": String(value.length) } }) : new Response("missing", { status:404 });
        }
      }
      if (url.hostname === "node-api") {
        const mediaPrefix = `/api/media/jobs/${job}/`;
        if (url.pathname.startsWith(mediaPrefix)) {
          const value = fileBytes.get(decodeURIComponent(url.pathname.slice(mediaPrefix.length)));
          return value ? new Response(value, { headers: { "content-type": "image/png", "content-length": String(value.length) } }) : new Response("missing", { status:404 });
        }
        const resultMedia = /^\/api\/result-media\/([^/]+)$/.exec(url.pathname);
        if (resultMedia) {
          const value = mediaBytes.get(resultMedia[1]!);
          return value ? new Response(value, { headers: { "content-type": "image/png", "content-length": String(value.length) } }) : new Response("missing", { status:404 });
        }
        if (url.pathname.startsWith("/api/airfoils/") && url.pathname.endsWith("/sim")) {
          const resultId = url.searchParams.get("resultId");
          const media = Object.fromEntries([...mediaRows].filter(row => String(row.result_id) === resultId).map(row => [String(row.field),
            { kind:"image", url:`/api/result-media/${row.id}`, scale:{mode:"track",vmin:-1,vmax:1,policy:"linear",version:1,status:"active"} }]));
          return Response.json({ resultId, media });
        }
      }
      return realFetch(input, init);
    });
    vi.stubEnv("ENGINE_URL", "http://engine.test");
    const snapshot = async () => ({
      job: (await db.execute(sql`SELECT status,engine_state,total_cases,completed_cases,"finishedAt","ingestedAt",stripped_at,strip_report FROM sim_jobs WHERE id=${job}`))[0],
      attempts: await db.execute(sql`SELECT id,result_id,status,valid_for_polar,converged,method_key,unsteady,error,cl,cd,cm,evidence_payload::text AS evidence_payload
        FROM result_attempts WHERE sim_job_id=${job} ORDER BY id`),
      results: await db.execute(sql`SELECT id,current_result_attempt_id,status FROM results WHERE sim_job_id=${job} ORDER BY id`),
      media: await db.execute(sql`SELECT id,result_id,result_attempt_id,storage_key,sha256,byte_size,field FROM result_media
        WHERE storage_key LIKE ${`jobs/${job}/%`} ORDER BY id`),
    });
    const fileSnapshot = async () => ({
      status: await readFile(join(archiveRoot, "status.json")),
      result: await readFile(join(archiveRoot, "result.json")),
      mesh: await readFile(join(archiveRoot, "cases/foil/constant/polyMesh/points")),
    });
    const options = { volume, timeoutMs: 10_000, signal: AbortSignal.timeout(180_000) };
    const before = await snapshot(), filesBefore = await fileSnapshot();
    await expect(retireCancelledPartialJob(db, job, {
      ...options, signal: AbortSignal.abort(), action:"preview",
    })).rejects.toThrow(/aborted|cancelled/i);
    expect(await snapshot()).toEqual(before);
    expect(await fileSnapshot()).toEqual(filesBefore);
    await expect(retireCancelledPartialJob(db, job, { ...options, action:"preview" })).rejects.toThrow(/409|acknowledgement|original media|custody/);
    expect(cloud.state.uploads).toBe(0);
    const prepared = await retireCancelledPartialJob(db, job, { ...options, action:"prepare" });
    expect(prepared).toMatchObject({ kind:"cancelled-partial-retirement", status:"prepared", originals:8 });
    expect(cloud.state.uploads).toBe(8);
    expect(await snapshot()).toEqual(before);
    expect(await fileSnapshot()).toEqual(filesBefore);
    const readsBeforePreview = archiveReads;
    const preview = await retireCancelledPartialJob(db, job, { ...options, action:"preview" });
    expect(preview).toMatchObject({ kind:"cancelled-partial-retirement", status:"planned" });
    if (!("plan" in preview)) throw Error("Missing cancelled partial plan");
    expect(archiveReads - readsBeforePreview).toBe(3);
    expect(await snapshot()).toEqual(before);
    expect(await fileSnapshot()).toEqual(filesBefore);
    const refuse = async (change: () => Promise<void>, restore: () => Promise<void>, pattern: RegExp) => {
      await change();
      const reads = archiveReads;
      await expect(retireCancelledPartialJob(db, job, { ...options, action:"preview" })).rejects.toThrow(pattern);
      expect(archiveReads).toBe(reads);
      await restore();
      expect(await snapshot()).toEqual(before);
      expect(await fileSnapshot()).toEqual(filesBefore);
    };
    await refuse(
      async () => { await db.execute(sql`UPDATE sim_jobs SET status='failed' WHERE id=${job}`); },
      async () => { await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${job}`); }, /active ownership/,
    );
    for (const duplicate of [null, { ...envelope.scope, epochId: randomUUID() }]) {
      await refuse(
        async () => { await db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload ||
          ${JSON.stringify({ progressive: duplicate })}::jsonb WHERE id=${job}`); },
        async () => { await db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload-'progressive'
          WHERE id=${job}`); }, /active ownership/,
      );
    }
    await refuse(
      async () => { await db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload ||
        ${JSON.stringify({ solverId: randomUUID() })}::jsonb WHERE id=${job}`); },
      async () => { await db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload ||
        ${JSON.stringify({ solverId: envelope.solverId })}::jsonb WHERE id=${job}`); }, /active ownership/,
    );
    const [archiveGap] = await db.execute(sql`SELECT point_content_signature,brokered_upload_id,receipt FROM progressive_worker_archive_receipts
      WHERE sim_job_id=${job} ORDER BY point_content_signature LIMIT 1`);
    await refuse(
      async () => { await db.execute(sql`DELETE FROM progressive_worker_archive_receipts WHERE sim_job_id=${job} AND point_content_signature=${archiveGap!.point_content_signature}`); },
      async () => { await db.execute(sql`INSERT INTO progressive_worker_archive_receipts(sim_job_id,point_content_signature,brokered_upload_id,receipt)
        VALUES(${job},${archiveGap!.point_content_signature},${archiveGap!.brokered_upload_id},${JSON.stringify(archiveGap!.receipt)}::jsonb)`); }, /completed archive custody/,
    );
    const reference = `jobs/${job}/cases/foil/transient_a0/postProcessing/forceCoeffs/0/coefficient.dat`;
    await refuse(
      async () => { await db.execute(sql`INSERT INTO field_render_cache(storage_key) VALUES(${reference})`); },
      async () => { await db.execute(sql`DELETE FROM field_render_cache WHERE storage_key=${reference}`); }, /live artifact|reference/,
    );
    await refuse(
      async () => { await db.execute(sql`UPDATE progressive_worker_reports SET assignment_signature=${sha("changed ownership")} WHERE sim_job_id=${job}`); },
      async () => { await db.execute(sql`UPDATE progressive_worker_reports SET assignment_signature=${envelope.contentSignature} WHERE sim_job_id=${job}`); }, /acknowledged stop|ownership/,
    );
    const [hubJob] = await hubDb.execute(sql`SELECT request_payload FROM sim_jobs WHERE id=${job}`);
    const hubPayload = hubJob!.request_payload as Record<string, unknown>;
    await refuse(
      async () => { await hubDb.execute(sql`UPDATE progressive_remote_dispatches SET envelope=${JSON.stringify({
        ...envelope, request:{...envelope.request, expected_execution_pool:"changed-scope"},
      })}::jsonb WHERE sim_job_id=${job}`); },
      async () => { await hubDb.execute(sql`UPDATE progressive_remote_dispatches SET envelope=${JSON.stringify(envelope)}::jsonb WHERE sim_job_id=${job}`); }, /409|authority|ownership|unavailable/,
    );
    await refuse(
      async () => { await hubDb.execute(sql`UPDATE sim_jobs SET request_payload=${JSON.stringify({
        ...hubPayload, engineRequest:{...(hubPayload.engineRequest as Record<string, unknown>), expected_execution_pool:"changed-scope"},
      })}::jsonb WHERE id=${job}`); },
      async () => { await hubDb.execute(sql`UPDATE sim_jobs SET request_payload=${JSON.stringify(hubPayload)}::jsonb WHERE id=${job}`); }, /409|authority|ownership|unavailable/,
    );
    await refuse(
      async () => { await hubDb.execute(sql`UPDATE calculation_epochs SET current=false WHERE id=${epoch}`); },
      async () => { await hubDb.execute(sql`UPDATE calculation_epochs SET current=true WHERE id=${epoch}`); }, /409|authority|ownership|unavailable/,
    );
    await refuse(
      async () => { await hubDb.execute(sql`UPDATE sim_campaigns SET status='archived' WHERE id=${campaign}`); },
      async () => { await hubDb.execute(sql`UPDATE sim_campaigns SET status='active' WHERE id=${campaign}`); }, /409|authority|ownership|unavailable/,
    );
    const [claimSource] = await db.execute(sql`SELECT result_attempt_id,point_content_signature
      FROM progressive_worker_evidence_attempts WHERE sim_job_id=${job} LIMIT 1`);
    await refuse(
      async () => { await db.execute(sql`INSERT INTO progressive_worker_evidence_delivery_claims
        (sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
        VALUES(${job},1,${claimSource!.result_attempt_id},${claimSource!.point_content_signature},${randomUUID()},now()+interval '10 minutes')`); },
      async () => { await db.execute(sql`DELETE FROM progressive_worker_evidence_delivery_claims WHERE sim_job_id=${job}`); }, /claim|hold|ownership|retention/i,
    );
    const stablePreview = await retireCancelledPartialJob(db, job, { ...options, action:"preview" });
    if (!("plan" in stablePreview)) throw Error("Missing stable cancelled partial plan");
    let crashed = false;
    const crashDb = new Proxy(db, { get(target, key, receiver) {
      if (key !== "transaction") return Reflect.get(target, key, receiver);
      return (callback: (tx: DB) => Promise<unknown>) => target.transaction(async raw => {
        const value = await callback(raw as unknown as DB);
        if (!crashed && !existsSync(archiveRoot)) { crashed = true; throw Error("simulated crash after native detach"); }
        return value;
      });
    } }) as unknown as DB;
    await expect(retireCancelledPartialJob(crashDb, job, { ...options, action:"apply", plan:stablePreview.plan })).rejects.toThrow(/simulated crash/);
    expect(crashed).toBe(true);
    expect(existsSync(archiveRoot)).toBe(false);
    const [authorized] = await db.execute(sql`SELECT strip_report#>>'{cancelledPartialRetirement,state}' AS state FROM sim_jobs WHERE id=${job}`);
    expect(authorized?.state).toBe("authorized");
    const recovered = await retireCancelledPartialJob(db, job, { ...options, action:"recover", plan:stablePreview.plan });
    expect(recovered).toMatchObject({ kind:"cancelled-partial-retirement", status:"removed", plan:stablePreview.plan });
    const after = await snapshot();
    expect(after.attempts).toEqual(before.attempts);
    expect(after.results).toEqual(before.results);
    expect(after.media).toEqual(before.media);
    expect(after.job).toMatchObject({ status:"cancelled", engine_state:"cancelled", total_cases:5, completed_cases:3, stripped_at:null });
    expect((after.job!.strip_report as Record<string,unknown>).cancelledPartialRetirement).toMatchObject({kind:"cancelled-partial-retirement",state:"removed"});
    expect(after.attempts.map(row => row.status)).toEqual(expect.arrayContaining(["done","failed","failed"]));
    expect(cloud.state.uploads).toBe(8);
    expect(cloud.objects.size).toBe(8);
    fetcher.mockRestore();
  } finally {
    await app.close();
    await connection.sql.end();
    await hubConnection.sql.end();
    await client.db.execute(sql.raw("DROP SCHEMA IF EXISTS " + schema + " CASCADE"));
    await client.db.execute(sql.raw("DROP SCHEMA IF EXISTS " + hubSchema + " CASCADE"));
    await rm(volume, { recursive:true, force:true });
    vi.unstubAllEnvs();
  }
}, 240000);

it.each(["legacy-strip", "historical-raw"] as const)("keeps closed stripped RANS evidence and all 48 original media without a current retirement proof (%s)", async mode => {
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  await client.db.transaction(async transaction => {
    const db = transaction as unknown as DB;
    for (const def of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + def + " ON COMMIT DROP"));
    await insertWorkerSettings(db);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver})`);
    const job = randomUUID(), foil = randomUUID(), scale = randomUUID();
    const points = await fixture(db, job, 8);
    await prepareCompletedScienceFixture(db);
    await db.execute(sql`ALTER TABLE sim_jobs ADD engine_state text`);
    await db.execute(sql`ALTER TABLE sync_sweep_promises ADD status text`);
    await db.execute(sql`ALTER TABLE results ADD status text`);
    await db.execute(sql`ALTER TABLE result_attempts ADD valid_for_polar boolean, ADD converged boolean,
      ADD source text, ADD method_key text, ADD stalled boolean, ADD unsteady boolean, ADD error text`);
    await db.execute(sql`CREATE TEMP TABLE result_classifications (LIKE public.result_classifications) ON COMMIT DROP`);
    await db.execute(sql`INSERT INTO airfoils VALUES(${foil},'closed-stripped-rans-fixture')`);
    await db.execute(sql`INSERT INTO field_color_scales VALUES(${scale},-1,1,'linear',1,'active')`);
    await db.execute(sql`UPDATE sync_sweep_promises SET status='cancelled'`);
    await db.execute(sql`INSERT INTO sweeper_state VALUES(1,NULL,false)`);
    const fields = ["vorticity", "turbulent_viscosity", "turbulent_kinetic_energy", "velocity_x",
      "velocity_y", "pressure", "pressure_coefficient", "velocity_magnitude"];
    for (const [index, point] of points.entries()) {
      const accepted = index < 6;
      await db.execute(sql`UPDATE result_attempts SET regime='rans',status=${accepted ? "done" : "failed"},
        valid_for_polar=${accepted},converged=${accepted},source='solved',method_key='openfoam.rans',
        stalled=false,unsteady=false,airfoil_id=${foil},aoa_deg=${index} WHERE id=${point.attempt}`);
      if (!accepted) continue;
      const [attempt] = await db.execute(sql`SELECT result_id FROM result_attempts WHERE id=${point.attempt}`);
      const result = String(attempt!.result_id);
      await db.execute(sql`INSERT INTO results(id,sim_job_id,current_result_attempt_id,engine_job_id,engine_case_slug,status)
        VALUES(${result},${job},${point.attempt},${job},'foil','done')`);
      for (const field of fields)
        await db.execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,storage_key,kind,role,field,
          mime_type,sha256,byte_size,evidence_sha256,color_scale_id)
          VALUES(${randomUUID()},${result},${point.attempt},${`jobs/${job}/cases/foil/a${index}/images/${field}.png`},
            'image','instantaneous',${field},'image/png',${sha("original:" + index + ":" + field)},32,
            ${point.remote.manifestSha256},${scale})`);
    }
    const old = {job_id:job,bytes_freed:4096,dirs_removed:1,files_removed:2,kept_case_state:false,
      marker_path:`/work/jobs/${job}/.stripped.json`,no_op:false,unknown_entries:[],unknown_entries_count:0,
      closedProgressiveScan:{reason:"media-ownership"},
      ...(mode === "historical-raw" ? {historicalRawFiles:{complete:true,outcome:"historical-raw-files"}} : {})};
    await db.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_state='completed',
      "ingestedAt"='2025-01-01',stripped_at='2025-01-02',strip_report=${JSON.stringify(old)}::jsonb WHERE id=${job}`);
    const snapshot = async () => (await db.execute(sql`SELECT to_jsonb(j) AS job,
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.sim_job_id=j.id) AS attempts,
      (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.sim_job_id=j.id) AS results,
      (SELECT jsonb_agg(to_jsonb(m) ORDER BY m.id) FROM result_media m WHERE m.storage_key LIKE ${`jobs/${job}/%`}) AS media,
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM solver_evidence_artifacts a WHERE a.engine_job_id=j.engine_job_id) AS artifacts,
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.point_content_signature) FROM progressive_worker_archive_receipts a WHERE a.sim_job_id=j.id) AS archives,
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.point_content_signature) FROM progressive_worker_hub_receipts a WHERE a.sim_job_id=j.id) AS hub
      FROM sim_jobs j WHERE j.id=${job}`))[0]!;
    const before = await snapshot();
    expect(before.attempts).toHaveLength(8);
    expect(before.results).toHaveLength(6);
    expect(before.media).toHaveLength(48);
    expect(before.archives).toHaveLength(8);
    const fetch = vi.spyOn(globalThis,"fetch").mockImplementation(async () => { throw Error("No unproven network work"); });
    const engine = {reclaimClosedProgressiveFiles:vi.fn(),restoreArchive:vi.fn()} as ClosedProgressiveBackend;
    const options = {now:clock,ageMs:0,timeoutMs:10000,signal:AbortSignal.timeout(30000)};
    await expect(closedProgressiveJob(db,engine,job,{...options,automatic:true,inspect:true}))
      .rejects.toThrow(/active ownership, a retention refusal, unbound media or an existing completion/);
    expect(await stripClosedProgressiveJobs(db,engine,clock,0,1,10000)).toBe(0);
    for (const action of ["preview","apply"] as const)
      await expect(retireClosedWorkerJob(db,job,{...options,volume:tmpdir(),action}))
        .rejects.toThrow("No settled worker retirement authority");
    for (const action of ["preview","apply"] as const)
      await expect(retireLegacyClosedRansJob(db,job,{...options,volume:tmpdir(),action,
        ...(action === "apply" ? {plan:sha("unproved legacy plan")} : {})}))
        .rejects.toThrow("No settled legacy RANS adoption authority");
    expect(fetch).not.toHaveBeenCalled();
    expect(engine.reclaimClosedProgressiveFiles).not.toHaveBeenCalled();
    expect(engine.restoreArchive).not.toHaveBeenCalled();
    expect(await snapshot()).toEqual(before);
  });
},30000);

it.each(["rans", "rans-original", "urans", "superseded-urans", "superseded-rans"])("keeps %s point-owned images and checks every route, legend and working-file reference", async (scenario) => {
  const superseded = scenario.startsWith("superseded-");
  const regime = scenario === "superseded-rans" ? "rans" : superseded ? "urans" : scenario === "rans-original" ? "rans" : scenario;
  await client.db.transaction(async (transaction) => {
    const db = transaction as unknown as DB;
    for (const def of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + def + " ON COMMIT DROP"));
    await insertWorkerSettings(db);
    await db.execute(
      sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver})`,
    );
    const id = randomUUID(),
      media = randomUUID(),
      foil = randomUUID(),
      scale = randomUUID();
    const [item] = await fixture(db, id, 1);
    const [owner] = await db.execute(
      sql`SELECT result_id FROM result_attempts WHERE id=${item!.attempt}::uuid`,
    );
    const rid = String(owner!.result_id);
    await db.execute(
      sql`UPDATE result_attempts SET airfoil_id=${foil},regime=${regime},status='done' WHERE id=${item!.attempt}`,
    );
    await db.execute(
      sql`INSERT INTO results(id,sim_job_id,current_result_attempt_id) VALUES(${rid},${id},${item!.attempt})`,
    );
    await db.execute(sql`INSERT INTO airfoils VALUES(${foil},'real-foil')`);
    const field = "pressure",
      nativePath = "cases/foil/a0/images/pressure.png",
      scaledPath = "cases/foil/a0/evidence/scaled_media/default_v1_zoom2/v8/pressure.png";
    const original = regime === "urans" || scenario === "rans-original";
    const registered = original ? nativePath : scaledPath;
    const registeredBytes = original ? "engine" : "scaled";
    const locals = [
      { path: nativePath, sha256: sha("engine"), byteSize: 6 },
      { path: scaledPath, sha256: sha("scaled"), byteSize: 6 },
    ];
    if (regime === "urans")
      locals.push({ path: scaledPath.replace("/v8/", "/v7/"), sha256: sha("oldpng"), byteSize: 6 });
    const candidate = "cases/foil/postProcessing/forceCoeffs/0/coefficient.dat";
    const workingPaths = regime === "urans"
      ? [...Array.from({ length: 4112 }, (_, i) => `cases/foil/transient_a0/${i + 1}/U`), candidate]
      : [candidate];
    const legend = {
      mode: "track",
      vmin: -1,
      vmax: 1,
      policy: "linear",
      version: 1,
      status: "active",
    };
    const expectedLegend = scenario === "superseded-rans" ? null : legend;
    await db.execute(
      sql`INSERT INTO field_color_scales VALUES(${scale},-1,1,'linear',1,'active')`,
    );
    await db.execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,storage_key,kind,role,field,mime_type,sha256,byte_size,evidence_sha256,color_scale_id)
      VALUES(${media},${rid},${item!.attempt},${`jobs/${id}/${registered}`},'image','instantaneous',${field},'image/png',${sha(registeredBytes)},6,${item!.remote.manifestSha256},${scenario === "superseded-rans" ? null : scale})`);
    const pickedAttempt = randomUUID(), pickedJob = randomUUID(), pickedMedia = randomUUID();
    if (superseded) {
      await db.execute(sql`INSERT INTO result_attempts(id,result_id,sim_job_id,engine_job_id,airfoil_id,regime)
        VALUES(${pickedAttempt},${rid},${pickedJob},${pickedJob},${foil},'urans')`);
      await db.execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,storage_key,kind,role,field,mime_type,sha256,byte_size,color_scale_id)
        VALUES(${pickedMedia},${rid},${pickedAttempt},${`jobs/${pickedJob}/${nativePath}`},'image','instantaneous',${field},'image/png',${sha("newpng")},6,${scenario === "superseded-rans" ? null : scale})`);
      await db.execute(sql`UPDATE results SET current_result_attempt_id=${pickedAttempt} WHERE id=${rid}`);
    }
    let priorStatus = 404, wrongPriorError = false, pickedUsesOldMedia = false, corruptPicked = false;
    let applied = 0,
      brokenPath = false,
      wrongLegend = false,
      swapped = false,
      missingOriginal = false;
    const routes: string[] = [];
    const native: ClosedProgressiveBackend = {
      async reclaimClosedProgressiveFiles(job, manifests, plan, readbacks) {
        expect(job).toBe(id);
        expect(manifests[0]?.keepMedia?.map((row) => row.id)).toEqual([media]);
        expect(manifests[0]?.regime).toBe(regime === "urans" ? "urans" : undefined);
        if (plan) {
          expect(readbacks?.[0]?.brokeredUploadId).toBe(item!.upload);
          applied++;
        }
        return {
          job_id: id,
          state: plan ? "reclaimed" : "planned",
          replayed: !plan && applied > 0,
          plan: "c".repeat(64),
          files: workingPaths.length,
          bytes: 32,
          mediaFiles: missingOriginal ? locals.slice(1) : locals,
          workingPaths,
          plannedAllocatedBytes: 4096,
        };
      },
    };
    const spy = vi
      .spyOn(globalThis, "fetch")
      .mockImplementation(async (input) => {
        const owner = checkpointOwnerResponse(input);
        if (owner) return owner;
        const u = new URL(String(input));
        const path = u.pathname;
        routes.push(path);
        if (path.endsWith("/download"))
          return new Response(item!.upload, {
            headers: {
              "content-type": "application/zstd",
              "content-length": String(item!.upload.length),
              "x-content-sha256": item!.remote.storedSha256,
              "x-gcs-generation": item!.remote.generation,
            },
          });
        const prior = u.searchParams.get("resultAttemptId") === item!.attempt;
        if (path.endsWith("/sim") && prior && priorStatus !== 200)
          return Response.json({error: wrongPriorError ? "unknown route" : "no solved OpenFOAM result for this point"}, {status: priorStatus});
        if (path.endsWith("/sim"))
          return Response.json({
            resultId: rid,
            media: {
              [swapped ? "vorticity" : "pressure"]: {
                kind: "image",
                url: `/api/result-media/${superseded && !prior && !pickedUsesOldMedia ? pickedMedia : media}`,
                scale: wrongLegend ? { ...legend, vmax: 2 } : expectedLegend,
              },
            },
          });
        const value = path === `/api/result-media/${pickedMedia}` ? (corruptPicked ? "broken" : "newpng") :
          path === `/api/result-media/${media}` ? registeredBytes :
          path.endsWith(nativePath) ? "engine" : path.includes("/v7/") ? "oldpng" : "scaled";
        if (brokenPath && path.startsWith("/api/media/"))
          return new Response("broken", {
            headers: { "content-type": "image/png", "content-length": "6" },
          });
        return new Response(value, {
          headers: { "content-type": "image/png", "content-length": "6" },
        });
      });
    const opts = { now: clock, ageMs: 1, timeoutMs: 3000, keepMedia: true };
    try {
      await expect(
        closedProgressiveJob(db, native, id, {
          ...opts,
          keepMedia: false,
          inspect: true,
        }),
      ).rejects.toThrow(/unbound|eligibility|ownership/);
      const preview = await closedProgressiveJob(db, native, id, {
        ...opts,
        inspect: true,
      });
      expect(preview.mediaSha256).toMatch(/^[0-9a-f]{64}$/);
      // Reconstruct the original PNG-only proof independently. Adding support
      // for other roles must not insert default keys or change old receipts.
      const [row] = await db.execute(sql`SELECT encode(sha256(convert_to(to_jsonb(m)::text,'UTF8')),'hex') AS sha
        FROM result_media m WHERE id=${media}::uuid`);
      const legacyMedia = [{ id: media, resultId: rid, attemptId: item!.attempt,
        slug: "real-foil", path: registered, field, evidenceSha256: item!.remote.manifestSha256,
        sha256: sha(registeredBytes), byteSize: 6, rowSha256: String(row!.sha), engineUrl: null, legend: expectedLegend,
        ...(regime === "urans" ? { regime: "urans" } : {}),
        ...(superseded ? { currentImage: { id: pickedMedia, attemptId: pickedAttempt,
          path: `jobs/${pickedJob}/${nativePath}`, sha256: sha("newpng"), byteSize: 6, legend: expectedLegend } } : {}),
      }];
      expect(preview.keptMediaRows).toEqual(legacyMedia);
      expect(preview.mediaSha256).toBe(sha(canonicalAnalysisJson({ media: legacyMedia, files: locals,
        ...(superseded ? { priorVisibility: { [item!.attempt]: false } } : {}),
      })));
      for (const expected of [
        `/api/result-media/${media}`,
        `/jobs/${id}/files/${nativePath}`,
        `/api/media/jobs/${id}/${scaledPath}`,
        "/api/airfoils/real-foil/sim",
      ])
        expect(routes).toContain(expected);
      if (regime === "urans") {
        expect(routes).toContain(`/api/media/jobs/${id}/${scaledPath.replace("/v8/", "/v7/")}`);
        locals.push({ path: scaledPath.replace("pressure.png", "foreign.png"), sha256: sha("scaled"), byteSize: 6 });
        await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(/incomplete/);
        locals.pop();
      }
      if (superseded) {
        expect(routes).toContain(`/api/result-media/${pickedMedia}`);
        pickedUsesOldMedia = true;
        await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(/link or color legend/);
        pickedUsesOldMedia = false;
        corruptPicked = true;
        await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(/different bytes/);
        corruptPicked = false;
        wrongPriorError = true;
        await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(/changed owner/);
        wrongPriorError = false;
        priorStatus = 403;
        await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(/unavailable/);
        priorStatus = 200;
        await expect(closedProgressiveJob(db, native, id, { ...opts, expectedMediaSha256: preview.mediaSha256 })).rejects.toThrow(/differ from the pinned proof/);
        priorStatus = 404;
        await db.execute(sql`UPDATE result_media SET result_id=${randomUUID()} WHERE id=${pickedMedia}`);
        await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(/exact current-job/);
        await db.execute(sql`UPDATE result_media SET result_id=${rid} WHERE id=${pickedMedia}`);
        await db.execute(sql`UPDATE result_media SET result_attempt_id=${randomUUID()} WHERE id=${pickedMedia}`);
        await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(/exact current-job/);
        await db.execute(sql`UPDATE result_media SET result_attempt_id=${pickedAttempt} WHERE id=${pickedMedia}`);
      }
      missingOriginal = true;
      await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(
        /inventory is incomplete/,
      );
      missingOriginal = false;
      brokenPath = true;
      await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(
        /different bytes/,
      );
      brokenPath = false;
      swapped = true;
      await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(
        /legend|field/,
      );
      swapped = false;
      wrongLegend = true;
      await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(
        /legend/,
      );
      wrongLegend = false;
      await db.execute(
        sql`INSERT INTO field_render_cache VALUES(${`jobs/${id}/${candidate}`})`,
      );
      await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(
        /reference/,
      );
      await db.execute(sql`DELETE FROM field_render_cache`);
      await db.execute(
        sql`INSERT INTO result_media(id,storage_key) VALUES(${randomUUID()},${`jobs/${id}/foreign.png`})`,
      );
      await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(
        /exact current-job/,
      );
      await db.execute(
        sql`DELETE FROM result_media WHERE result_attempt_id IS NULL`,
      );
      expect(applied).toBe(0);
      const result = await closedProgressiveJob(db, native, id, {
        ...opts,
        expectedPlan: preview.plan.plan!,
        expectedMediaSha256: preview.mediaSha256,
      });
      expect(result.settled).toBe(true);
      expect(applied).toBe(1);
      const post = await closedProgressiveJob(db, native, id, {
        ...opts,
        inspect: true,
        verifyCompleted: true,
        expectedPlan: preview.plan.plan!,
        expectedMediaSha256: preview.mediaSha256,
      });
      expect(post.mediaSha256).toBe(preview.mediaSha256);
      expect(post.plan.mediaFiles).toEqual(preview.plan.mediaFiles);
      const [saved] = await db.execute(
        sql`SELECT strip_report->'closedProgressiveFiles' AS receipt FROM sim_jobs WHERE id=${id}`,
      );
      expect(saved!.receipt).toMatchObject({
        mediaSha256: preview.mediaSha256,
        verifiedArchives: 1,
      });
    } finally {
      spy.mockRestore();
    }
  });
}, 30000);

// Separate refusal families from the full positive HTTP journey. Every row
// creates a new volume, server, transaction, assignment and set of mutations.
it.each([
  "complete", "legacy-compact", "asset-0", "asset-1", "asset-2", "inventory", "metadata", "owners",
  "mean-links", "video-links", "image-links", "identity-links", "legend", "archive",
] as const)("keeps all 24 current URANS images, means and movies and authenticates every HTTP URL before and after apply [%s]", async (scenario) => {
  const volume = await mkdtemp(join(tmpdir(), "closed-retention-media-"));
  try {
    await client.db.transaction(async transaction => {
      const db = transaction as unknown as DB;
      for (const definition of tableDefinitions)
        await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
      await insertWorkerSettings(db);
      await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver})`);
      const id = randomUUID(), foil = randomUUID(), scale = randomUUID();
      const legacy = scenario === "legacy-compact";
      const [point] = await fixture(db, id, 1, legacy ? {base:root} : {});
      const [owner] = await db.execute(sql`SELECT result_id FROM result_attempts WHERE id=${point!.attempt}::uuid`);
      const result = String(owner!.result_id);
      await db.execute(sql`UPDATE result_attempts SET airfoil_id=${foil},regime='urans',status='done',aoa_deg=0,
        cl=0.43,cd=0.018,cm=-0.03,evidence_payload=${JSON.stringify({
          force_history: { t: [0.01, 0.02], cl: [0.42, 0.43], cd: [0.02, 0.018], cm: [-0.03, -0.03] },
          retained_metadata: { source: "isolated retention fixture", averaging_window: [0.01, 0.02] },
        })}::jsonb WHERE id=${point!.attempt}`);
      await db.execute(sql`INSERT INTO results VALUES(${result},${id},${point!.attempt})`);
      await db.execute(sql`INSERT INTO airfoils VALUES(${foil},'all-media-foil')`);
      await db.execute(sql`INSERT INTO field_color_scales VALUES(${scale},-1,1,'linear',7,'active')`);
      if (legacy) {
        await prepareCompletedScienceFixture(db);
        await prepareRankReferenceTables(db);
        await db.execute(sql`ALTER TABLE sim_jobs ADD engine_state text DEFAULT 'completed'`);
        await db.execute(sql`UPDATE progressive_worker_reports SET sequence=1,content_signature=${sha("r")},
          assignment_signature=${point!.assignment!.contentSignature}`);
        await db.execute(sql`UPDATE progressive_worker_hub_receipts SET sequence=1,receipt=receipt||'{"storageOnly":false}'::jsonb`);
      }
      const legend = { mode: "track", vmin: -0.75, vmax: 0.875, policy: "linear", version: 8, status: "active" };
      const engine = new URL(process.env.ENGINE_URL ?? "http://api:8000");
      const fileUrl = (path: string) => new URL(`/jobs/${id}/files/${path}`, engine).href;
      const fields = ["velocity_magnitude", "velocity_x", "velocity_y", "pressure", "pressure_coefficient",
        "vorticity", "turbulent_kinetic_energy", "turbulent_viscosity"];
      const roles = [
        { kind: "image", role: "instantaneous", mimeType: "image/png", suffix: ".png" },
        { kind: "image", role: "mean", mimeType: "image/png", suffix: "_mean.png" },
        { kind: "video", role: "instantaneous", mimeType: "video/mp4", suffix: ".mp4" },
      ] as const;
      const digest = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");
      type File = { path: string; sha256: string; byteSize: number };
      const physical = new Map<string, { bytes: Buffer; mimeType: string }>();
      const assets: (File & { id: string; field: string; kind: "image" | "video";
        role: "instantaneous" | "mean"; mimeType: "image/png" | "video/mp4" })[] = [];
      for (const field of fields) for (const role of roles) {
        const name = field + role.suffix;
        const path = `cases/foil/a0/evidence/scaled_media/default_v1_zoom2/v8/${name}`;
        for (const location of [`cases/foil/a0/images/${name}`, path, path.replace("/v8/", "/v7/")]) {
          // Deliberately distinct binary bytes detect role swaps, text decoding,
          // and replacement of an old scale version with the current version.
          const bytes = Buffer.concat([Buffer.from([0, 255, 137, 1]), Buffer.from(location)]);
          physical.set(location, { bytes, mimeType: role.mimeType });
          await mkdir(join(volume, location.slice(0, location.lastIndexOf("/"))), { recursive: true });
          await writeFile(join(volume, location), bytes);
        }
        const bytes = physical.get(path)!.bytes;
        const asset = { id: randomUUID(), path, field, kind: role.kind, role: role.role,
          mimeType: role.mimeType, sha256: digest(bytes), byteSize: bytes.length };
        assets.push(asset);
        await db.execute(sql`INSERT INTO result_media
          (id,result_id,result_attempt_id,storage_key,engine_url,kind,role,field,mime_type,sha256,byte_size,
           evidence_sha256,color_scale_id,scale_vmin,scale_vmax,color_scale_version,scale_policy)
          VALUES(${asset.id},${result},${point!.attempt},${`jobs/${id}/${path}`},${fileUrl(path)},
            ${role.kind},${role.role},${field},${role.mimeType},${asset.sha256},${asset.byteSize},
            ${point!.remote.manifestSha256},${scale},${legend.vmin},${legend.vmax},${legend.version},${legend.policy})`);
      }
      expect(assets).toHaveLength(24);
      expect(physical.size).toBe(72);
      const files: File[] = [...physical].map(([path, file]) => ({ path, sha256: digest(file.bytes), byteSize: file.bytes.length }));
      let inventory = files;
      const candidate = "cases/foil/transient_a0/log.pimpleFoam";
      let applied = 0, restored = 0;
      const nativeOwner = {jobs:["1","2"] as [string,string],job:["1","3"] as [string,string],lock:["1","4"] as [string,string]};
      const proposals: Parameters<ClosedProgressiveBackend["reclaimClosedProgressiveFiles"]>[1][] = [];
      // This peer isolates the control-plane proof; the registered native
      // retention test above owns authenticated full archive restore/deletion.
      const native: ClosedProgressiveBackend = {
        async reclaimClosedProgressiveFiles(job, manifests, plan, readbacks) {
          proposals.push(manifests);
          if (plan) {
            expect(readbacks).toMatchObject([{ brokeredUploadId: point!.upload, generation: point!.remote.generation,
              storedSha256: point!.remote.storedSha256, storedByteSize: point!.remote.storedByteSize }]);
            applied++;
          }
          return { job_id: job, state: plan ? "reclaimed" : "planned", replayed: !plan && applied > 0,
            plan: "d".repeat(64), files: 1, bytes: 32, mediaFiles: inventory, workingPaths: [candidate],
            ...(legacy ? {nativeOwner,workingFilesSha256:sha(candidate)} : {}) };
        },
        ...(legacy ? {async restoreArchive(_job, manifest, remote, body) {
          // Consume the actual HTTP stream to EOF; corrupt bodies cannot
          // register a read even when the pinned headers remain unchanged.
          const bytes = Buffer.from(await new Response(body).arrayBuffer());
          if (bytes.length !== remote.storedByteSize || digest(bytes) !== remote.storedSha256)
            throw Error("Restored archive differs from its complete byte proof");
          restored++;
          return {manifestSha256:manifest.manifestSha256,memberSetSha256:sha("members"),memberCount:1,
            sample:{path:"openfoam/log.solver",sha256:sha("solver"),byteSize:6}};
        }} satisfies Partial<ClosedProgressiveBackend> : {}),
      };
      const displayed = () => Object.fromEntries(fields.map(field => {
        const rows = assets.filter(asset => asset.field === field);
        const image = rows.find(asset => asset.kind === "image" && asset.role === "instantaneous")!;
        const mean = rows.find(asset => asset.role === "mean")!;
        const video = rows.find(asset => asset.kind === "video")!;
        return [field, { kind: "video", id: video.id, url: `/api/result-media/${video.id}`,
          resultId: result, resultAttemptId: point!.attempt, mimeType: video.mimeType,
          sha256: video.sha256, byteSize: video.byteSize, evidenceSha256: point!.remote.manifestSha256,
          imageId: image.id, imageUrl: `/api/result-media/${image.id}`, imageMimeType: image.mimeType,
          meanId: mean.id, meanUrl: `/api/result-media/${mean.id}`, meanMimeType: mean.mimeType,
          videoId: video.id, videoUrl: `/api/result-media/${video.id}`, videoMimeType: video.mimeType, scale: legend }];
      }));
      let alterDetail: ((media: ReturnType<typeof displayed>) => void) | undefined;
      let fileFault: { path: string; kind: "bytes" | "mime" | "missing" | "size" } | undefined;
      let archiveFault: "bytes" | "generation" | undefined;
      let afterArchiveRead: (() => Promise<void>) | undefined;
      const serverErrors: unknown[] = [];
      const server = createServer(async (req, res) => {
        try {
          const url = new URL(req.url!, "http://retention.fixture");
          const ownerResponse = checkpointOwnerResponse(url);
          if (ownerResponse) {
            res.writeHead(ownerResponse.status, Object.fromEntries(ownerResponse.headers));
            res.end(await ownerResponse.text());
            return;
          }
          if (url.pathname === `/api/sync/v1/evidence-uploads/${point!.upload}/download`) {
            if (req.headers["x-xfoilfoam-solver-token"] !== token) { res.writeHead(403).end(); return; }
            if (afterArchiveRead) { const action = afterArchiveRead; afterArchiveRead = undefined; await action(); }
            const bytes = Buffer.from(point!.upload);
            if (archiveFault === "bytes") bytes[0] ^= 1;
            res.writeHead(200, { "content-type": "application/zstd", "content-length": bytes.length,
              "x-content-sha256": point!.remote.storedSha256,
              "x-gcs-generation": archiveFault === "generation" ? "123" : point!.remote.generation }).end(bytes);
            return;
          }
          if (url.pathname === "/api/airfoils/all-media-foil/sim") {
            const media = displayed();
            alterDetail?.(media);
            res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ resultId: result, media }));
            return;
          }
          const stable = assets.find(asset => url.pathname === `/api/result-media/${asset.id}`);
          const path = stable?.path ?? [ `/jobs/${id}/files/`, `/api/media/jobs/${id}/` ]
            .flatMap(prefix => url.pathname.startsWith(prefix) ? [url.pathname.slice(prefix.length)] : [])[0];
          const file = path ? physical.get(path) : undefined;
          if (!path || !file || fileFault?.path === url.pathname && fileFault.kind === "missing") {
            res.writeHead(404).end();
            return;
          }
          const bytes = await readFile(join(volume, path));
          if (fileFault?.path === url.pathname && fileFault.kind === "bytes") bytes[0] ^= 1;
          res.writeHead(200, { "content-type": fileFault?.path === url.pathname && fileFault.kind === "mime"
            ? "application/octet-stream" : file.mimeType,
          "content-length": bytes.length + (fileFault?.path === url.pathname && fileFault.kind === "size" ? 1 : 0) }).end(bytes);
        } catch (error) {
          serverErrors.push(error);
          if (!res.headersSent) res.writeHead(500);
          res.end();
        }
      });
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      const address = server.address();
      if (!address || typeof address === "string") throw Error("Media fixture server has no address");
      const origin = `http://127.0.0.1:${address.port}`;
      const fetchHttp = globalThis.fetch.bind(globalThis);
      const proofRoutes: string[] = [];
      const serviceOrigins = new Set([new URL(root).origin, "http://node-api:4000", engine.origin]);
      // Redirect the fixed service origins only. The proof still consumes real
      // streamed HTTP responses and the exact binary files on disk.
      const spy = vi.spyOn(globalThis, "fetch").mockImplementation((input, init) => {
        const url = new URL(String(input));
        expect(serviceOrigins.has(url.origin)).toBe(true);
        proofRoutes.push(url.pathname);
        return fetchHttp(new URL(url.pathname + url.search, origin), init);
      });
      const urls = new Map<string, File & { mimeType: string }>();
      for (const file of files) for (const prefix of [`/jobs/${id}/files/`, `/api/media/jobs/${id}/`])
        urls.set(prefix + file.path, { ...file, mimeType: physical.get(file.path)!.mimeType });
      for (const asset of assets) urls.set(`/api/result-media/${asset.id}`, asset);
      async function readEveryUrl() {
        const observed = new Map<string, string>();
        const entries = [...urls];
        const failures: unknown[] = [];
        for (let offset = 0; offset < entries.length; offset += 8) {
          const batch = await Promise.allSettled(entries.slice(offset, offset + 8).map(async ([url, expected]) => {
            const response = await fetchHttp(origin + url);
            expect(response.status, url).toBe(200);
            expect(response.headers.get("content-type"), url).toBe(expected.mimeType);
            expect(response.headers.get("content-length"), url).toBe(String(expected.byteSize));
            const bytes = Buffer.from(await response.arrayBuffer());
            expect(bytes, url).toEqual(physical.get(expected.path)!.bytes);
            expect(digest(bytes), url).toBe(expected.sha256);
            observed.set(url, digest(bytes));
          }));
          for (const result of batch) if (result.status === "rejected") failures.push(result.reason);
        }
        if (failures.length) throw new AggregateError(failures, "Stored media HTTP verification failed");
        return observed;
      }
      async function immutableState() {
        const state: Record<string, unknown> = {};
        for (const table of ["results", "result_attempts", "result_media", "field_color_scales", "solver_evidence_artifacts",
          "remote_asset_references", "progressive_worker_evidence_attempts", "progressive_worker_hub_receipts",
          "progressive_worker_archive_receipts", "progressive_worker_archive_reclaims"])
          state[table] = await db.execute(sql`SELECT to_jsonb(r) AS row FROM ${sql.identifier(table)} r ORDER BY to_jsonb(r)::text`);
        return state;
      }
      const options = { now: clock, ageMs: 1, timeoutMs: 3000, keepMedia: true };
      async function refusedChange(change: (scoped: DB) => Promise<void>) {
        const rollback = new Error("Restore isolated media refusal fixture");
        await expect(db.transaction(async raw => {
          await change(raw as unknown as DB);
          throw rollback;
        })).rejects.toBe(rollback);
        expect(applied).toBe(0);
      }
      try {
        const science = await immutableState();
        const before = scenario === "complete" || legacy ? await readEveryUrl() : undefined;
        await expect(closedProgressiveJob(db, native, id, { ...options, keepMedia: false, inspect: true }))
          .rejects.toThrow(/unbound media/);
        const preview = await closedProgressiveJob(db, native, id, { ...options, inspect: true });
        expect(preview.keptMediaRows).toHaveLength(24);
        expect(preview.plan.mediaFiles).toEqual(files);
        const proposed = proposals.at(-1)![0]!;
        expect(proposed.regime).toBe("urans");
        expect(proposed.keepMedia).toEqual(preview.keptMediaRows);
        for (const asset of assets) {
          const row = preview.keptMediaRows!.find(row => row.id === asset.id)!;
          expect(row).toMatchObject({ resultId: result, attemptId: point!.attempt, field: asset.field,
            path: asset.path, sha256: asset.sha256, byteSize: asset.byteSize,
            evidenceSha256: point!.remote.manifestSha256, engineUrl: fileUrl(asset.path), legend });
          if (asset.role === "mean" || asset.kind === "video")
            expect(row).toMatchObject({ kind: asset.kind, role: asset.role, mimeType: asset.mimeType });
          else expect(["kind", "role", "mimeType"].some(key => Object.hasOwn(row, key))).toBe(false);
        }
        for (const url of urls.keys()) expect(proofRoutes, url).toContain(url);
        const pinned = { ...options, expectedPlan: preview.plan.plan!, expectedMediaSha256: preview.mediaSha256 };
        const mean = assets[1]!, video = assets[2]!;
        if (scenario.startsWith("asset-")) {
          const asset = assets[Number(scenario.slice("asset-".length))]!;
          for (const path of [asset.path, asset.path.replace("/evidence/scaled_media/default_v1_zoom2/v8/", "/images/")]) {
            inventory = files.filter(file => file.path !== path);
            await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/Protected image\/working-file inventory is incomplete or overlaps/);
          }
          inventory = files;
          await refusedChange(async scoped => {
            await scoped.execute(sql`DELETE FROM result_media WHERE id=${asset.id}::uuid`);
            await expect(closedProgressiveJob(scoped, native, id, pinned)).rejects.toThrow(/Protected image\/working-file inventory is incomplete or overlaps/);
          });
          for (const url of [`/jobs/${id}/files/${asset.path}`, `/api/media/jobs/${id}/${asset.path}`, `/api/result-media/${asset.id}`]) {
            fileFault = { path: url, kind: "bytes" };
            await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/different bytes/);
          }
          for (const kind of ["mime", "missing", "size"] as const) {
            fileFault = { path: `/api/result-media/${asset.id}`, kind };
            await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/stored identity/);
          }
          fileFault = undefined;
        }
        if (scenario === "inventory") {
          for (const extra of [files[0]!, { ...files[0]!, path: "cases/foil/a0/images/unregistered.mp4" }]) {
            inventory = [...files, extra];
            await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/Protected image\/working-file inventory is incomplete or overlaps/);
          }
          inventory = Array.from({ length: 513 }, (_, index) => ({ ...files[0]!, path: `cases/foil/a0/images/unknown_${index}.png` }));
          await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/omitted the protected media or working-file inventory/);
          inventory = files.map((file, index) => index ? file : { ...file, byteSize: 128 * 1024 ** 2 });
          await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/bounded byte budget/);
          inventory = files;
        }
        if (scenario === "metadata") {
          for (const [column, value] of [["kind", null], ["role", null], ["mime_type", null], ["kind", "audio"],
            ["role", "unknown"], ["role", "mean"], ["mime_type", "image/png"], ["sha256", null], ["byte_size", 0]] as const) {
            await refusedChange(async scoped => {
              await scoped.execute(sql`UPDATE result_media SET ${sql.identifier(column)}=${value} WHERE id=${video.id}::uuid`);
              await expect(closedProgressiveJob(scoped, native, id, pinned)).rejects.toThrow(/bounded inventory of exact current-job/);
            });
          }
        }
        if (scenario === "owners") {
          await refusedChange(async scoped => {
            await scoped.execute(sql`UPDATE results SET current_result_attempt_id=${randomUUID()} WHERE id=${result}::uuid`);
            await expect(closedProgressiveJob(scoped, native, id, pinned)).rejects.toThrow(/bounded inventory of exact current-job/);
          });
          await refusedChange(async scoped => {
            await scoped.execute(sql`UPDATE result_media SET evidence_sha256=${"f".repeat(64)} WHERE id=${mean.id}::uuid`);
            await expect(closedProgressiveJob(scoped, native, id, pinned)).rejects.toThrow(/exact signed point owner/);
          });
          await refusedChange(async scoped => {
            await scoped.execute(sql`INSERT INTO result_media
              SELECT ${randomUUID()}::uuid,result_attempt_id,replace(storage_key,'/v8/','/v9/'),sha256,byte_size,mime_type,
                result_id,engine_url,field,kind,role,evidence_sha256,color_scale_id,scale_vmin,scale_vmax,color_scale_version,scale_policy
              FROM result_media WHERE id=${mean.id}::uuid`);
            await expect(closedProgressiveJob(scoped, native, id, pinned)).rejects.toThrow(/Overlapping registered point images|Ambiguous registered point media role/);
          });
          await refusedChange(async scoped => {
            await scoped.execute(sql`INSERT INTO result_media
              SELECT gen_random_uuid(),result_attempt_id,storage_key,sha256,byte_size,mime_type,
                result_id,engine_url,field,kind,role,evidence_sha256,color_scale_id,scale_vmin,scale_vmax,color_scale_version,scale_policy
              FROM result_media CROSS JOIN generate_series(1,233) WHERE id=${mean.id}::uuid`);
            await expect(closedProgressiveJob(scoped, native, id, pinned)).rejects.toThrow(/exceeds 256 registered media files/);
          });
        }
        const detailKeys = {
          "mean-links": ["meanUrl", "meanId", "meanMimeType"],
          "video-links": ["videoUrl", "videoId", "videoMimeType"],
          "image-links": ["imageUrl", "imageId", "imageMimeType"],
          "identity-links": ["id", "url", "kind", "resultId", "resultAttemptId", "mimeType", "sha256", "byteSize", "evidenceSha256"],
        } as const;
        for (const key of scenario in detailKeys ? detailKeys[scenario as keyof typeof detailKeys] : []) {
          alterDetail = media => { delete (media[fields[0]!] as Record<string, unknown>)[key]; };
          await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/link or color legend changed/);
        }
        if (scenario === "legend") {
          for (const [key, value] of [["mode", "fixed"], ["vmin", -1], ["vmax", 1], ["policy", "log"], ["version", 7], ["status", "retired"]] as const) {
            alterDetail = media => { media[fields[0]!]!.scale = { ...legend, [key]: value }; };
            await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/link or color legend changed/);
          }
        }
        alterDetail = undefined;
        if (scenario === "archive") {
          for (const fault of ["bytes", "generation"] as const) {
            archiveFault = fault;
            await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(
              fault === "bytes" ? /failed its complete byte proof/ : /changed its immutable headers/,
            );
          }
          archiveFault = undefined;
          await refusedChange(async scoped => {
            afterArchiveRead = async () => { await scoped.execute(sql`UPDATE result_media SET scale_vmax=2 WHERE id=${mean.id}::uuid`); };
            await expect(closedProgressiveJob(scoped, native, id, pinned)).rejects.toThrow(/custody changed during preflight/);
            expect(afterArchiveRead).toBeUndefined();
          });
        }
        expect(applied).toBe(0);
        expect(await immutableState()).toEqual(science);
        if (scenario === "complete" || legacy) {
          const done = await closedProgressiveJob(db, native, id, pinned);
          expect(done.settled).toBe(true);
          expect(applied).toBe(1);
          proofRoutes.length = 0;
          const after = await closedProgressiveJob(db, native, id, { ...pinned, inspect: true, verifyCompleted: true });
          expect(after.mediaSha256).toBe(preview.mediaSha256);
          expect(after.keptMediaRows).toEqual(preview.keptMediaRows);
          expect(after.plan.mediaFiles).toEqual(preview.plan.mediaFiles);
          for (const url of urls.keys()) expect(proofRoutes, url).toContain(url);
          expect(await readEveryUrl()).toEqual(before);
          for (const [path, file] of physical) expect(await readFile(join(volume, path)), path).toEqual(file.bytes);
          expect(await immutableState()).toEqual(science);
          const [saved] = await db.execute(sql`SELECT strip_report->'closedProgressiveFiles' AS receipt FROM sim_jobs WHERE id=${id}`);
          expect(saved!.receipt).toMatchObject({ complete: true, mediaSha256: preview.mediaSha256, verifiedArchives: 1 });
          if (legacy) {
            expect(saved!.receipt).not.toHaveProperty("automaticVerification");
            await compactRetainedPoint(db,point!.attempt,true,true);
            const [hashes] = await db.execute(sql`SELECT ar.source_sha256 AS original,
              encode(sha256(convert_to(a.evidence_payload::text,'UTF8')),'hex') AS compact
              FROM result_attempts a JOIN attempt_evidence_archives ar ON ar.id=a.evidence_archive_id`);
            expect(hashes!.original).toBe(preview.points[0]!.payloadSha256);
            expect(hashes!.compact).not.toBe(hashes!.original);
            const evidence = await immutableState();
            const signal = AbortSignal.timeout(60000);
            const read = (dry = false) => registerClosedWorkingFileRead(db,native,id,preview.plan.plan!,signal,dry,3000);
            const report = async () => (await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report as Record<string,unknown>;
            const originalReport = await report();
            // A plain legacy replay still cannot bypass full native restore.
            await expect(closedProgressiveJob(db,native,id,{...pinned,inspect:true,verifyCompleted:true,
              expectedScientificSha256:preview.scientificSha256})).rejects.toThrow(/pinned proof/);
            await expect(registerClosedWorkingFileRead(db,{...native,restoreArchive:undefined},id,preview.plan.plan!,signal))
              .rejects.toThrow(/verified native archive reader/);
            for (const archiveError of ["generation","bytes"] as const) {
              archiveFault = archiveError;
              await expect(read()).rejects.toThrow();
              expect(await report()).toEqual(originalReport);
            }
            archiveFault = undefined;
            for (const change of [
              sql`UPDATE result_attempts SET cl=1`,
              sql`UPDATE attempt_evidence_storage_events SET completed=false`,
              sql`UPDATE attempt_evidence_storage_events SET created_at=(SELECT (strip_report#>>'{closedProgressiveFiles,checkedAt}')::timestamptz FROM sim_jobs)`,
              sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL`,
              sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{closedProgressiveFiles,files}','2')`,
              sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{closedProgressiveFiles,automaticVerification}','null')`,
            ]) {
              const rollback = new Error("Restore legacy authority refusal");
              await expect(db.transaction(async raw => {
                const tx = raw as unknown as DB;
                await tx.execute(change);
                await expect(registerClosedWorkingFileRead(tx,native,id,preview.plan.plan!,signal)).rejects.toThrow();
                throw rollback;
              })).rejects.toBe(rollback);
              expect(await report()).toEqual(originalReport);
            }
            // Mutate the exact saved receipt during full restore. A fresh
            // comparison must refuse even a change outside the hash fields.
            afterArchiveRead = async () => { await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
              '{closedProgressiveFiles,changedDuringRestore}','true') WHERE id=${id}`); };
            await expect(read()).rejects.toThrow(/pinned proof|changed during completed readback/);
            await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(originalReport)}::jsonb WHERE id=${id}`);
            const restoresBefore = restored;
            const checked = await read(true);
            expect(restored).toBe(restoresBefore+1);
            expect(checked).toMatchObject({plan:preview.plan.plan,files:1,bytes:32,assignment:point!.assignment!.contentSignature});
            expect(await report()).toEqual(originalReport);
            const registered = await read();
            expect(registered).toEqual(checked);
            expect(await report()).toEqual({...originalReport,closedWorkingFileRead:registered});
            expect(await read()).toEqual(registered);
            expect(applied).toBe(1);
            expect(await immutableState()).toEqual(evidence);
            expect(await readEveryUrl()).toEqual(before);
          }
        }
        expect(serverErrors).toEqual([]);
      } finally {
        spy.mockRestore();
        server.closeAllConnections();
        await new Promise<void>(resolve => server.close(() => resolve()));
      }
    });
  } finally {
    await rm(volume, { recursive: true, force: true });
  }
}, 30000);

it("binds an explicitly empty URANS image set to its normal per-job proof", async () => {
  await client.db.transaction(async (tx) => {
    const db = tx as unknown as DB;
    for (const definition of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
    await insertWorkerSettings(db);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver})`);
    const id = randomUUID();
    const [point] = await fixture(db, id, 1);
    const opts = { inspect: true, keepMedia: true, now: clock, ageMs: 1, timeoutMs: 3000 };
    let stray = true;
    const native: ClosedProgressiveBackend = {
      async reclaimClosedProgressiveFiles(job, manifests) {
        expect(manifests).toHaveLength(1);
        expect(manifests[0]).toMatchObject({ regime: "urans", keepMedia: [] });
        return { job_id: job, state: "planned", plan: "e".repeat(64), files: 1, bytes: 32,
          workingPaths: ["cases/foil/transient_a0/log.pimpleFoam"],
          mediaFiles: stray ? [{path: "cases/foil/a0/images/pressure.png", byteSize: 1, sha256: sha("p")}] : [],
        };
      },
    };
    const spy = vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const owner = checkpointOwnerResponse(input);
      if (owner) return owner;
      expect(new URL(String(input)).pathname).toBe(`/api/sync/v1/evidence-uploads/${point!.upload}/download`);
      return new Response(point!.upload, {headers: {"content-type": "application/zstd",
        "content-length": String(point!.upload.length), "x-content-sha256": point!.remote.storedSha256,
        "x-gcs-generation": point!.remote.generation}});
    });
    try {
      await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(/no registered instantaneous/);
      await db.execute(sql`UPDATE result_attempts SET regime='urans' WHERE id=${point!.attempt}`);
      await expect(closedProgressiveJob(db, native, id, opts)).rejects.toThrow(/inventory is incomplete/);
      expect(spy).not.toHaveBeenCalled();
      stray = false;
      const proof = await closedProgressiveJob(db, native, id, opts);
      expect(proof.mediaSha256).toMatch(/^[a-f0-9]{64}$/);
      expect(proof.plan.mediaFiles).toEqual([]);
      expect(proof.readbacks).toHaveLength(1);
    } finally {
      spy.mockRestore();
    }
  });
}, 30000);

async function prepareCompletedScienceFixture(db: DB) {
  await db.execute(sql`ALTER TABLE result_attempts ADD evidence_archive_id uuid,ADD evidence_storage_event_id uuid`);
  await db.execute(sql`ALTER TABLE progressive_worker_reports ADD sequence bigint,ADD content_signature text,ADD assignment_signature text`);
  await db.execute(sql`ALTER TABLE progressive_worker_hub_receipts ADD sequence bigint`);
  // The checkpoint-retention guard reads the receipt's full identity even
  // when this isolated fixture has no CFD receipts.
  for (const name of ["attempt_evidence_archives", "attempt_evidence_storage_events", "attempt_evidence_history_projections", "progressive_cfd_evidence"])
    await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(name)} (LIKE ${sql.identifier("public")}.${sql.identifier(name)}) ON COMMIT DROP`);
  await db.execute(sql`ALTER TABLE sync_api_settings ADD remote_solver_transfer_paused boolean DEFAULT false`);
  for (const name of ["progressive_worker_evidence_delivery_claims","solver_evidence_blobs","solver_evidence_archives",
    "solver_evidence_artifact_members","solver_evidence_orphan_quarantines","solver_evidence_incomplete_quarantines",
    "force_history","solver_history_archives","result_history_archives","result_history_subtree_refs",
    "result_media_recovery_receipts","progressive_historical_raw_archives","progressive_cfd_budget_extensions",
    "result_media_repairs","result_interpretation_recovery_actions","legacy_urans_archive_gap_recovery_actions",
    "progressive_cfd_recovery_plans","progressive_cfd_units","progressive_work","progressive_generations",
    "calculation_epochs","sim_campaigns"])
    await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(name)} (LIKE ${sql.identifier("public")}.${sql.identifier(name)}) ON COMMIT DROP`);
  // Use the real native decoders, including packed proofs. Only this test's
  // isolated tables stand in for storage; no shared fixture rows are changed.
  await db.execute(sql`CREATE TEMP VIEW attempt_evidence_read_events AS
    SELECT e.id,e.result_attempt_id,e.archive_id,e.action,e.completed,e.app_readback_at,e.created_at,
      attempt_evidence_expand_receipt(e.verification,jsonb_populate_record(NULL::public.attempt_evidence_archives,to_jsonb(ar))) AS verification
    FROM attempt_evidence_storage_events e JOIN attempt_evidence_archives ar ON ar.id=e.archive_id AND ar.result_attempt_id=e.result_attempt_id`);
  await db.execute(sql`CREATE TEMP VIEW attempt_evidence_read_projections AS
    SELECT p.result_attempt_id,p.archive_id,p.created_at,
      attempt_evidence_expand_projection(p.projection,jsonb_populate_record(NULL::public.attempt_evidence_archives,to_jsonb(ar))) AS projection
    FROM attempt_evidence_history_projections p JOIN attempt_evidence_archives ar ON ar.id=p.archive_id AND ar.result_attempt_id=p.result_attempt_id`);
}

async function compactRetainedPoint(db: DB, attempt: string, after: boolean, packed: boolean) {
  const archive = randomUUID(), event = randomUUID();
  await db.execute(sql`INSERT INTO attempt_evidence_archives(id,result_attempt_id,result_id,sim_job_id,source_instance,
    source_sha256,source_byte_size,history_series,history_byte_size,envelope_sha256,envelope_byte_size,
    stored_sha256,stored_byte_size,bucket,object_key,generation,crc32c,verified_at)
    SELECT ${archive}::uuid,a.id,a.result_id,a.sim_job_id,cfg.instance_id::text,
      encode(sha256(convert_to(a.evidence_payload::text,'UTF8')),'hex'),octet_length(a.evidence_payload::text),
      attempt_evidence_series_inventory(a.evidence_payload),1,${sha(archive)},512,${sha(event)},64,
      'attempt-bucket',${"attempt/" + archive},'18446744073709551614','AAAAAA==',clock_timestamp()
    FROM result_attempts a CROSS JOIN sync_api_settings cfg WHERE a.id=${attempt}::uuid AND cfg.id=1`);
  await db.execute(sql`INSERT INTO attempt_evidence_history_projections(result_attempt_id,archive_id,projection,created_at)
    SELECT a.id,ar.id,attempt_evidence_make_projection(a.evidence_payload,a.id,ar.id),clock_timestamp()
    FROM result_attempts a JOIN attempt_evidence_archives ar ON ar.result_attempt_id=a.id WHERE ar.id=${archive}::uuid`);
  await db.execute(sql`INSERT INTO attempt_evidence_storage_events(id,result_attempt_id,archive_id,action,verification,
    transaction_id,source_stored_bytes,completed,created_at,app_readback_at)
    SELECT ${event}::uuid,a.id,ar.id,'shorten',jsonb_build_object(
      'direct',jsonb_build_object('attemptId',a.id,'archiveId',ar.id,'bucket',ar.bucket,'objectKey',ar.object_key,
        'generation',ar.generation,'storedSha256',ar.stored_sha256,'storedByteSize',ar.stored_byte_size,
        'crc32c',ar.crc32c,'sourceSha256',ar.source_sha256,'sourceByteSize',ar.source_byte_size,'verifiedAt',clock_timestamp()),
      'app',jsonb_build_object('attemptId',a.id,'archiveId',ar.id,'forceArchive',true,'source','worker-volume',
        'sourceSha256',ar.source_sha256,'sourceByteSize',ar.source_byte_size,'verifiedAt',clock_timestamp()),
      'dependencies',jsonb_build_object('contractVersion',1,'attemptId',a.id,'archiveId',ar.id,'sourceSha256',ar.source_sha256,
        'verifier','server-consumers/hz-settled-receipt-v3','classificationEquivalent',true,'equalityEquivalent',true,
        'scientificEquivalent',true,'readDependenciesSatisfied',true,'applicationSha256',${sha("application")}::text,
        'jobDecisionsSha256',${sha("decisions")}::text,'workerScope',jsonb_build_object('contract','settled-receipt-v3',
          'job',a.sim_job_id,'attempt',a.id,'result',a.result_id,'archive',ar.id,'instance',ar.source_instance,
          'solver',cfg.remote_solver_registered_id,'promise',j.request_payload->>'syncPromiseId',
          'assignment',j.request_payload#>>'{remoteProgressiveExecution,contentSignature}',
          'point',h.point_content_signature,'hubAttempt',h.receipt->>'resultAttemptId','hubResult',h.receipt->>'resultId',
          'storageOnly',h.receipt->'storageOnly','sequence',1,'report',${sha("r")}::text,'stopSequence',1,'stopReport',${sha("r")}::text,
          'selectionSha256',${sha("selection")}::text))),
      pg_current_xact_id()::text,pg_column_size(a.evidence_payload),true,
      CASE WHEN ${after} THEN (j.strip_report#>>'{closedProgressiveFiles,checkedAt}')::timestamptz+interval '1 microsecond'
        ELSE '2001-01-01'::timestamptz END,clock_timestamp()+interval '1 second'
    FROM result_attempts a JOIN attempt_evidence_archives ar ON ar.id=${archive}::uuid AND ar.result_attempt_id=a.id
    JOIN sim_jobs j ON j.id=a.sim_job_id JOIN sync_api_settings cfg ON cfg.id=1
    JOIN progressive_worker_hub_receipts h ON h.sim_job_id=j.id AND h.result_attempt_id=a.id`);
  if (packed) {
    await db.execute(sql`UPDATE attempt_evidence_history_projections p SET projection=attempt_evidence_pack_projection(p.projection,
      jsonb_populate_record(NULL::public.attempt_evidence_archives,to_jsonb(ar))) FROM attempt_evidence_archives ar WHERE ar.id=p.archive_id AND ar.id=${archive}::uuid`);
    await db.execute(sql`UPDATE attempt_evidence_storage_events e SET verification=attempt_evidence_pack_receipt(e.verification,
      jsonb_populate_record(NULL::public.attempt_evidence_archives,to_jsonb(ar))) FROM attempt_evidence_archives ar WHERE ar.id=e.archive_id AND ar.id=${archive}::uuid`);
    const [short] = await db.execute(sql`SELECT p.projection?'shortFacts' AS projection,e.verification?'shortReceipt' AS receipt
      FROM attempt_evidence_history_projections p JOIN attempt_evidence_storage_events e ON e.archive_id=p.archive_id WHERE e.id=${event}::uuid`);
    expect(short).toMatchObject({projection:true,receipt:true});
  }
  await db.execute(sql`UPDATE result_attempts SET evidence_payload=attempt_evidence_compact(evidence_payload),
    evidence_archive_id=${archive}::uuid,evidence_storage_event_id=${event}::uuid WHERE id=${attempt}::uuid`);
  return {archive,event};
}

it("reads an automatic removal's original science across mixed before/after HZ compaction without repinning", async () => {
  await client.db.transaction(async transaction => {
    const db = transaction as unknown as DB;
    for (const definition of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
    await prepareCompletedScienceFixture(db);
    await insertWorkerSettings(db);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver})`);
    await db.execute(sql`INSERT INTO sweeper_state(id) VALUES(1)`);
    const id = randomUUID(), objects = await fixture(db, id, 4, {base: root});
    await db.execute(sql`INSERT INTO results(id,sim_job_id,current_result_attempt_id,engine_job_id,engine_case_slug)
      SELECT result_id,sim_job_id,id,engine_job_id,engine_case_slug FROM result_attempts WHERE sim_job_id=${id}::uuid`);
    await prepareRankReferenceTables(db);
    await db.execute(sql`UPDATE result_attempts SET regime='urans',status='failed',aoa_deg=0,cl=0.43,cd=0.018,cm=-0.03,
      evidence_payload=jsonb_build_object('point',id,'force_history',jsonb_build_object('t',jsonb_build_array(0.01,0.02),
        'cl',jsonb_build_array(0.42,0.43),'cd',jsonb_build_array(0.02,0.018))) WHERE sim_job_id=${id}::uuid`);
    await db.execute(sql`UPDATE progressive_worker_reports SET sequence=1,content_signature=${sha("r")},
      assignment_signature=${objects[0]!.assignment!.contentSignature} WHERE sim_job_id=${id}::uuid`);
    await db.execute(sql`UPDATE progressive_worker_hub_receipts SET sequence=1,receipt=receipt||'{"storageOnly":true}'::jsonb WHERE sim_job_id=${id}::uuid`);

    const compact = (attempt: string, after: boolean, packed: boolean) => compactRetainedPoint(db,attempt,after,packed);
    const early = await compact(objects[0]!.attempt, false, false);
    let removed = false, removes = 0, restores = 0, wrongGeneration = false, changedRestore = false, postCloseApplied = 0;
    let checkpointEnabled = true;
    const ownerReads: boolean[] = [];
    let duringRestore: (() => Promise<void>) | undefined;
    const nativeOwner = { jobs:["1","2"] as [string,string], job:["1","3"] as [string,string], lock:["1","4"] as [string,string] };
    const allocation = {fileAllocatedBytes:4096,netAttributedAllocatedBytes:-4096,filesystemFreeDelta:-8192};
    const backend: ClosedProgressiveBackend = {
      async reclaimClosedProgressiveFiles(job, manifests, expected, readbacks) {
        expect(manifests).toHaveLength(4);
        const replayed = removed;
        if (expected) {
          expect(readbacks).toHaveLength(4);
          expect(readbacks!.every(r => r.restored && r.generation === "18446744073709551614")).toBe(true);
          removed = true; removes++;
        }
        return {job_id:job,state:expected?"reclaimed":"planned",replayed,plan:sha(id),files:1,bytes:64,
          nativeOwner,workingPaths:["cases/foil/transient_a0/log.pimpleFoam"],workingFilesSha256:sha("files"),mediaFiles:[],
          plannedAllocatedBytes:4096,...(removed ? {allocation} : {})};
      },
      async restoreArchive(_job, manifest, remote, body) {
        const restored = await new Response(body).text();
        expect(sha(restored)).toBe(remote.storedSha256);
        expect(Buffer.byteLength(restored)).toBe(remote.storedByteSize);
        restores++;
        await duringRestore?.();
        return {manifestSha256:manifest.manifestSha256,memberSetSha256:sha(manifest.directory),memberCount:1,
          sample:{path:"openfoam/log.solver",sha256:sha(changedRestore ? "changed solver" : "solver"),byteSize:6}};
      },
      async reclaimClosedPostCloseRankScratch(job, manifests, expected, readbacks) {
        expect(manifests).toHaveLength(4);
        expect(manifests.every(manifest => manifest.regime === "urans" && manifest.keepMedia !== undefined)).toBe(true);
        const rankPrefix = "cases/foil/transient_a0/processor0/";
        const rankPaths = [rankPrefix + "0.01/U"];
        const replayed = postCloseApplied > 0;
        if (expected !== undefined) {
          expect(expected).toBe(sha("post-close " + id));
          expect(readbacks).toHaveLength(4);
          postCloseApplied++;
        } else expect(readbacks ?? []).toEqual([]);
        return {version:2,purpose:"closed-hz-post-close-rank-scratch-v1",job_id:job,
          state:expected !== undefined ? "reclaimed" : "planned",status:expected !== undefined ? "reclaimed" : "planned",
          replayed,plan:sha("post-close " + id),ordinaryPlanSha256:sha(id),files:1,bytes:32,
          plannedAllocatedBytes:4096,remainingFiles:postCloseApplied > 0 ? 0 : 1,
          ...(expected !== undefined && !replayed ? {unlinkedAllocatedBytesThisRun:4096} : {}),
          rankScratchPaths:[rankPrefix],workingPaths:rankPaths,workingPathsSha256:sha(JSON.stringify(rankPaths))};
      },
    };
    const fetcher = vi.spyOn(globalThis,"fetch").mockImplementation(async input => {
      const owner = checkpointOwnerResponse(input);
      if (owner) {
        ownerReads.push(new URL(String(input)).searchParams.has("checkpoint"));
        if (!checkpointEnabled) owner.headers.delete(CHECKPOINT_RETENTION_HEADER);
        return owner;
      }
      const upload = new URL(String(input)).pathname.split("/").at(-2);
      const point = objects.find(p => p.upload === upload)!;
      expect(point).toBeDefined();
      return new Response(point.upload,{headers:{"content-type":"application/zstd","content-length":String(point.upload.length),
        "x-content-sha256":point.remote.storedSha256,"x-gcs-generation":wrongGeneration ? "17" : point.remote.generation}});
    });
    const originalRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
    const options = {now:clock,ageMs:1,timeoutMs:3000,automatic:true};
    const savedReceipt = async () => (await db.execute(sql`SELECT strip_report->'closedProgressiveFiles' AS saved FROM sim_jobs WHERE id=${id}::uuid`))[0]!.saved as {
      checkedAt:string; complete:boolean; planSha256:string; scientificSha256:string; mediaSha256?:string;
      automaticVerification:{state:string; owner:typeof nativeOwner; restoreSha256:string};
    };
    try {
      const before = await closedProgressiveJob(db,backend,id,{...options,inspect:true});
      expect(before.plan).not.toHaveProperty("allocation");
      const applied = await closedProgressiveJob(db,backend,id,options);
      expect(applied).toMatchObject({settled:true,allocation,
        plan:{state:"reclaimed",replayed:false,plan:before.plan.plan,plannedAllocatedBytes:4096,allocation}});
      const saved = await savedReceipt();
      expect(saved).toMatchObject({complete:false,allocation,scientificSha256:before.scientificSha256,automaticVerification:{state:"awaiting-readback"}});
      const late = await compact(objects[1]!.attempt, true, true);
      await compact(objects[2]!.attempt, true, false);
      const [timing] = await db.execute(sql`SELECT e.created_at-(j.strip_report#>>'{closedProgressiveFiles,checkedAt}')::timestamptz=interval '1 microsecond' AS exact
        FROM attempt_evidence_storage_events e JOIN sim_jobs j ON j.id=${id}::uuid WHERE e.id=${late.event}::uuid`);
      expect(timing!.exact).toBe(true);
      const pinned = {...options,inspect:true,verifyCompleted:true,expectedPlan:saved.planSha256,
        expectedScientificSha256:saved.scientificSha256,expectedNativeOwner:nativeOwner,
        expectedRestoreSha256:saved.automaticVerification.restoreSha256,expectedMediaSha256:saved.mediaSha256};
      const [snapshot] = await db.execute(sql`SELECT ar.source_sha256 AS original,p.projection,e.verification,
        a.evidence_payload AS compact FROM attempt_evidence_archives ar JOIN attempt_evidence_history_projections p ON p.archive_id=ar.id
        JOIN attempt_evidence_storage_events e ON e.archive_id=ar.id JOIN result_attempts a ON a.id=ar.result_attempt_id WHERE ar.id=${late.archive}::uuid`);
      const evidenceRows = () => db.execute(sql`SELECT id,result_id,sim_job_id,status,regime,aoa_deg,cl,cd,cm,evidence_payload,
        evidence_archive_id,evidence_storage_event_id FROM result_attempts WHERE sim_job_id=${id}::uuid ORDER BY id`);
      const unchangedEvidence = await evidenceRows();
      const fail = async () => {
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/pinned proof|completed scientific readback|custody changed|checkpoint ownership/);
        expect(await savedReceipt()).toEqual(saved);
        expect(removes).toBe(1);
      };
      // Bind each path segment separately; Drizzle expands JS arrays as SQL rows.
      const jsonPath = (path: readonly string[]) => sql`ARRAY[${sql.join(path.map(segment => sql`${segment}`),sql`, `)}]::text[]`;
      // Test each predicate against genuine PG projections/expanded receipts,
      // rather than teaching a mock to accept the new fallback.
      for (const [path,value] of [
        [["dependencies","verifier"],"server-consumers/hz-worker-steady-rans-v1"],
        [["dependencies","verifier"],"server-consumers/hz-retained-original-v2"],
        [["dependencies","verifier"],"server-consumers/hz-closed-undelivered-v1"],
        [["dependencies","verifier"],"server-consumers/receipt-bearing-urans-v1"],
        [["dependencies","verifier"],null],
        [["direct","generation"],"17"],[["direct","sourceByteSize"],1],[["direct","sourceSha256"],sha("wrong source")],
        [["direct","attemptId"],randomUUID()],[["direct","archiveId"],randomUUID()],[["direct","verifiedAt"],null],
        [["app","forceArchive"],false],[["app","source"],"gcs"],[["app","archiveId"],randomUUID()],
        [["app","verifiedAt"],null],[["dependencies","attemptId"],randomUUID()],[["dependencies","archiveId"],randomUUID()],
        [["dependencies","contractVersion"],2],[["dependencies","scientificEquivalent"],false],
        [["dependencies","classificationEquivalent"],false],[["dependencies","equalityEquivalent"],false],
        [["dependencies","readDependenciesSatisfied"],false],[["dependencies","applicationSha256"],"missing"],
        [["dependencies","workerScope","contract"],"retained-original-v2"],
        ...["job","attempt","result","archive","instance","solver","promise","hubAttempt","hubResult"].map(key => [["dependencies","workerScope",key],randomUUID()]),
        ...["assignment","point","report","stopReport"].map(key => [["dependencies","workerScope",key],sha("foreign")]),
        [["dependencies","workerScope","selectionSha256"],"missing"],[["dependencies","workerScope","storageOnly"],false],
      ] as [string[],unknown][]) {
        await db.execute(sql`UPDATE attempt_evidence_storage_events SET verification=jsonb_set(
          (SELECT verification FROM attempt_evidence_read_events WHERE id=${late.event}::uuid),${jsonPath(path)},${JSON.stringify(value)}::jsonb)
          WHERE id=${late.event}::uuid`);
        await fail();
        await db.execute(sql`UPDATE attempt_evidence_storage_events SET verification=${JSON.stringify(snapshot!.verification)}::jsonb WHERE id=${late.event}::uuid`);
      }
      for (const [path,value] of [
        [["compactSha256"],sha("changed compact")],[["sourceByteSize"],1],[["removedLogicalBytes"],1],
        [["values","[]","byteSize"],1],[["values","[]","sourceSha256"],sha("wrong root")],[["removedPaths"],[]],
      ] as [string[],unknown][]) {
        await db.execute(sql`UPDATE attempt_evidence_history_projections SET projection=jsonb_set(
          (SELECT projection FROM attempt_evidence_read_projections WHERE archive_id=${late.archive}::uuid),${jsonPath(path)},${JSON.stringify(value)}::jsonb)
          WHERE archive_id=${late.archive}::uuid`);
        await fail();
        await db.execute(sql`UPDATE attempt_evidence_history_projections SET projection=${JSON.stringify(snapshot!.projection)}::jsonb WHERE archive_id=${late.archive}::uuid`);
      }
      for (const change of [sql`completed=false`,sql`app_readback_at=NULL`,sql`action='restore'`,
        sql`created_at=(SELECT (strip_report#>>'{closedProgressiveFiles,checkedAt}')::timestamptz FROM sim_jobs WHERE id=${id}::uuid)`,
        sql`created_at=(SELECT (strip_report#>>'{closedProgressiveFiles,checkedAt}')::timestamptz-interval '1 microsecond' FROM sim_jobs WHERE id=${id}::uuid)`]) {
        await db.execute(sql`UPDATE attempt_evidence_storage_events SET ${change} WHERE id=${late.event}::uuid`);
        await fail();
        await db.execute(sql`UPDATE attempt_evidence_storage_events SET completed=true,action='shorten',app_readback_at=clock_timestamp()+interval '1 second',
          created_at=(SELECT (strip_report#>>'{closedProgressiveFiles,checkedAt}')::timestamptz+interval '1 microsecond' FROM sim_jobs WHERE id=${id}::uuid) WHERE id=${late.event}::uuid`);
      }
      for (const key of ["result_attempt_id","result_id","sim_job_id"] as const) {
        await db.execute(sql`UPDATE attempt_evidence_archives SET ${sql.identifier(key)}=${randomUUID()}::uuid WHERE id=${late.archive}::uuid`);
        await fail();
        await db.execute(sql`UPDATE attempt_evidence_archives ar SET result_attempt_id=a.id,result_id=a.result_id,sim_job_id=a.sim_job_id
          FROM result_attempts a WHERE ar.id=${late.archive}::uuid AND a.id=${objects[1]!.attempt}::uuid`);
      }
      const [archiveOwner] = await db.execute(sql`SELECT source_instance FROM attempt_evidence_archives WHERE id=${late.archive}::uuid`);
      await db.execute(sql`UPDATE attempt_evidence_archives SET source_instance='foreign-instance' WHERE id=${late.archive}::uuid`);
      await fail();
      await db.execute(sql`UPDATE attempt_evidence_archives SET source_instance=${archiveOwner!.source_instance} WHERE id=${late.archive}::uuid`);
      await db.execute(sql`UPDATE result_attempts SET evidence_archive_id=${early.archive}::uuid WHERE id=${objects[1]!.attempt}::uuid`);
      await fail();
      await db.execute(sql`UPDATE result_attempts SET evidence_archive_id=${late.archive}::uuid WHERE id=${objects[1]!.attempt}::uuid`);
      await db.execute(sql`UPDATE result_attempts SET evidence_storage_event_id=${early.event}::uuid WHERE id=${objects[1]!.attempt}::uuid`);
      await fail();
      await db.execute(sql`UPDATE result_attempts SET evidence_storage_event_id=${late.event}::uuid,evidence_payload=evidence_payload||'{"tampered":true}'::jsonb WHERE id=${objects[1]!.attempt}::uuid`);
      await fail();
      await db.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(snapshot!.compact)}::jsonb WHERE id=${objects[1]!.attempt}::uuid`);
      await db.execute(sql`UPDATE result_attempts SET cl=1 WHERE id=${objects[1]!.attempt}::uuid`);
      await fail();
      await db.execute(sql`UPDATE result_attempts SET cl=0.43 WHERE id=${objects[1]!.attempt}::uuid`);
      for (const missing of [{automatic:false},{expectedNativeOwner:undefined},{expectedRestoreSha256:undefined},
        {expectedScientificSha256:sha("different saved digest")},{expectedRestoreSha256:sha("different restore")}]) {
        await expect(closedProgressiveJob(db,backend,id,{...pinned,...missing})).rejects.toThrow(
          missing.automatic === false ? /active ownership/ : /pinned proof/);
      }
      await expect(closedProgressiveJob(db,backend,id,{...pinned,inspect:false})).rejects.toThrow(/read-only and exact/);
      await expect(closedProgressiveJob(db,backend,id,{...pinned,verifyCompleted:false})).rejects.toThrow(/active ownership/);
      for (const path of [["scientificSha256"],["automaticVerification","restoreSha256"],["automaticVerification","owner","lock"]]) {
        const value = path.at(-1) === "lock" ? ["different","owner"] : sha("changed receipt binding");
        await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
          ${jsonPath(["closedProgressiveFiles",...path])},${JSON.stringify(value)}::jsonb) WHERE id=${id}::uuid`);
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/pinned proof/);
        await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{closedProgressiveFiles}',${JSON.stringify(saved)}::jsonb) WHERE id=${id}::uuid`);
      }
      wrongGeneration = true;
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/immutable headers/);
      wrongGeneration = false;
      changedRestore = true;
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/membership or sample changed/);
      changedRestore = false;
      expect(await savedReceipt()).toEqual(saved);
      const assignment = assignmentSignatures.get(id)!;
      duringRestore = async () => {
        duringRestore = undefined;
        assignmentSignatures.set(id,sha("changed ordinary owner during restore"));
      };
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/Registered retention owner changed/);
      assignmentSignatures.set(id,assignment);
      duringRestore = async () => {
        duringRestore = undefined;
        checkpointEnabled = false;
      };
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/checkpoint checks/);
      checkpointEnabled = true;
      expect(await savedReceipt()).toEqual(saved);
      expect(removes).toBe(1);
      // A writer or reference arriving while the full archives are restored must
      // invalidate the after-read, even though its initial hash was authentic.
      duringRestore = async () => {
        duringRestore = undefined;
        await db.execute(sql`INSERT INTO field_render_cache(storage_key) VALUES(${`jobs/${id}/cases/foil/transient_a0/log.pimpleFoam`})`);
      };
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/reference/);
      await db.execute(sql`DELETE FROM field_render_cache WHERE storage_key=${`jobs/${id}/cases/foil/transient_a0/log.pimpleFoam`}`);
      const restoredBefore = restores;
      const ownerReadsBefore = ownerReads.length;
      const after = await closedProgressiveJob(db,backend,id,pinned);
      expect(restores-restoredBefore).toBe(4);
      expect(ownerReads.slice(ownerReadsBefore)).toEqual([false,true,false,true]);
      expect(after.points).toEqual(before.points);
      expect(after.scientificSha256).toBe(saved.scientificSha256);
      expect(after.points.find(p => p.attemptId === objects[1]!.attempt)!.payloadSha256).toBe(snapshot!.original);
      const [earlyHash] = await db.execute(sql`SELECT source_sha256 AS original FROM attempt_evidence_archives WHERE id=${early.archive}::uuid`);
      expect(after.points.find(p => p.attemptId === objects[0]!.attempt)!.payloadSha256).not.toBe(earlyHash!.original);
      expect(await savedReceipt()).toEqual(saved);
      expect(await stripClosedProgressiveJobs(db,backend,clock,1,1,3000)).toBe(1);
      const verified = await savedReceipt();
      expect(verified).toMatchObject({...saved,complete:true,automaticVerification:{...saved.automaticVerification,state:"verified"}});
      expect(verified.checkedAt).toBe(saved.checkedAt);
      const read = await registerClosedWorkingFileRead(db,backend,id,saved.planSha256,AbortSignal.timeout(30000));
      expect(read.sources).toHaveLength(4);
      await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${id}`);
      const postOptions = {now:clock,ageMs:1,timeoutMs:3000,keepMedia:true,postCloseRanks:true,ordinaryPlan:verified.planSha256};
      const beforePostClose = (await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report;
      const postPreview = await closedProgressiveJob(db,backend,id,{...postOptions,inspect:true});
      expect(postPreview).toMatchObject({postCloseRanks:true,ordinaryPlanSha256:verified.planSha256,settled:false,
        plan:{plan:sha("post-close " + id),ordinaryPlanSha256:verified.planSha256,remainingFiles:1}});
      expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report).toEqual(beforePostClose);
      await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
        '{closedProgressiveFiles,automaticVerification,owner}','{"jobs":["tampered","owner"],"job":["tampered","job"],"lock":["tampered","lock"]}'::jsonb) WHERE id=${id}`);
      await expect(closedProgressiveJob(db,backend,id,{...postOptions,inspect:true})).rejects.toThrow(/Native volume|intact exact|pinned proof/);
      await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(beforePostClose)}::jsonb WHERE id=${id}`);
      const postPinned = {...postOptions,expectedPlan:postPreview.plan.plan!,expectedScientificSha256:verified.scientificSha256,
        expectedMediaSha256:verified.mediaSha256};
      const restoresBeforeBadPin = restores;
      await expect(closedProgressiveJob(db,backend,id,{...postPinned,expectedScientificSha256:sha("other automatic science")}))
        .rejects.toThrow(/original ordinary receipt/);
      expect(restores).toBe(restoresBeforeBadPin);
      expect(postCloseApplied).toBe(0);
      expect(await savedReceipt()).toEqual(verified);
      const postDone = await closedProgressiveJob(db,backend,id,postPinned);
      expect(postDone).toMatchObject({postCloseRanks:true,ordinaryPlanSha256:verified.planSha256,settled:true,
        plan:{state:"reclaimed",status:"reclaimed",replayed:false,plan:postPreview.plan.plan,remainingFiles:0,
          plannedAllocatedBytes:4096,unlinkedAllocatedBytesThisRun:4096}});
      expect(postCloseApplied).toBe(1);
      expect(await savedReceipt()).toEqual(verified);
      expect(removes).toBe(1);
      expect(await evidenceRows()).toEqual(unchangedEvidence);
      expect((await db.execute(sql`SELECT count(*)::int AS n FROM result_attempts WHERE sim_job_id=${id}::uuid AND status='failed'`))[0]!.n).toBe(4);
    } finally {
      fetcher.mockRestore();
      if (originalRole === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
      else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = originalRole;
    }
  });
}, 30000);

it.each([872, 882, 919])("preserves a pinned startup without inventing a force sample (%i witness bytes)", async (witnessBytes) => {
  await client.db.transaction(async raw => {
    const db = raw as unknown as DB;
    for (const definition of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
    await db.execute(sql`ALTER TABLE sync_sweep_promises ADD status text`);
    await db.execute(sql`ALTER TABLE sync_api_settings ADD remote_solver_transfer_paused boolean DEFAULT false`);
    await insertWorkerSettings(db);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver},'cancelled')`);
    const id = randomUUID(), signed = await fixture(db, id, 2);
    await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${id}`);
    await db.execute(sql`UPDATE result_attempts SET regime='urans',status='failed',cl=0.43,cd=0.018,cm=-0.03,
      evidence_payload='{"force_history":{"t":[0.01,0.02],"cl":[0.42,0.43],"cd":[0.02,0.018]}}'::jsonb WHERE sim_job_id=${id}`);
    await db.execute(sql`INSERT INTO results(id,sim_job_id,current_result_attempt_id)
      SELECT result_id,sim_job_id,id FROM result_attempts WHERE sim_job_id=${id}`);
    const evidence = () => db.execute(sql`SELECT
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a) AS attempts,
      (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r) AS results,
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM solver_evidence_artifacts a) AS artifacts,
      (SELECT jsonb_agg(to_jsonb(m) ORDER BY m.id) FROM result_media m) AS media`);
    const originalEvidence = await evidence();
    const directory = "cases/foil/transient_a2", adjacent = "cases/foil/a2";
    const body = JSON.stringify({pressureInitialized:true}).padEnd(witnessBytes, " ");
    const startupWitness = {path:directory + "/pressure-initialization.json",sha256:sha(body),byteSize:witnessBytes};
    const preservedSolver = {directory,treeSha256:sha("startup tree"),entries:6,files:3,byteSize:witnessBytes + 100,
      allocatedBytes:12288,startupWitness,
      ...(witnessBytes === 872 ? {} : {startupCase:{directory:adjacent,treeSha256:sha("unreported archive, sidecar and raw"),
        entries:8,files:4,byteSize:3_400_000,allocatedBytes:3_403_776}})};
    const planSha256 = sha("startup-only " + id);
    let removes = 0, calls = 0, corruptRoute: "engine" | "node" | undefined, failAfterApply = false;
    let changeDuringDownload = false, expectStartupScope = true;
    let mutatePlan: ((plan: ClosedProgressiveReclaimResponse) => void) | undefined;
    let mutateApply: ((plan: ClosedProgressiveReclaimResponse) => void) | undefined;
    const fileRoutes: string[] = [];
    const backend: ClosedProgressiveBackend = {
      async reclaimClosedProgressiveFiles(job, manifests, expected, readbacks, _signal, nativeScope) {
        calls++;
        expect(job).toBe(id);
        expect(nativeScope).toEqual(expectStartupScope ? {startupOnly:true} : undefined);
        expect(manifests.map(m => m.directory).sort()).toEqual(["cases/foil/a0/evidence","cases/foil/a1/evidence"]);
        expect(manifests.every(m => m.regime === "urans" && Array.isArray(m.keepMedia) && !m.historicalRaw)).toBe(true);
        if (expected !== undefined) {
          expect(expected).toBe(planSha256);
          expect(readbacks?.map(r => r.brokeredUploadId)).toEqual(manifests.map(m => m.brokeredUploadId));
          expect(readbacks?.every(r => Date.now() - Date.parse(r.verifiedAt) < 60_000)).toBe(true);
          removes = 1;
        }
        const plan: ClosedProgressiveReclaimResponse = {job_id:job,startupOnly:true,state:expected ? "reclaimed" : "planned",
          replayed:removes > 0,plan:planSha256,files:2,bytes:60,plannedAllocatedBytes:8192,
          mediaFiles:[],workingPaths:["cases/foil/transient_a0/log.pimpleFoam","cases/foil/transient_a1/log.pimpleFoam"],
          preservedSolver:structuredClone(preservedSolver),...(expected ? {allocation:{fileAllocatedBytes:8192}} : {})};
        mutatePlan?.(plan);
        if (expected !== undefined) mutateApply?.(plan);
        return plan;
      },
    };
    const fetcher = vi.spyOn(globalThis,"fetch").mockImplementation(async (url, init) => {
      const owner = checkpointOwnerResponse(url);
      if (owner) return owner;
      const path = new URL(String(url)).pathname;
      if (path.endsWith("/download")) {
        expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(token);
        const entry = signed.find(s => path.includes(s.upload));
        expect(entry).toBeDefined();
        if (changeDuringDownload) corruptRoute = "node";
        return new Response(entry!.upload,{headers:{"content-type":"application/zstd","content-length":String(entry!.upload.length),
          "x-content-sha256":entry!.remote.storedSha256,"x-gcs-generation":entry!.remote.generation}});
      }
      const route = path.startsWith("/api/media/") ? "node" : "engine";
      expect(path).toBe(route === "node" ? `/api/media/jobs/${id}/${startupWitness.path}` : `/jobs/${id}/files/${startupWitness.path}`);
      fileRoutes.push(path);
      const broken = corruptRoute === route || failAfterApply && removes > 0;
      return new Response(broken ? "x".repeat(witnessBytes) : body,{headers:{"content-length":String(witnessBytes)}});
    });
    const options = {now:clock,ageMs:1,timeoutMs:3000,startupOnly:true,standaloneSibling:true,keepMedia:true,preserveSolver:directory};
    const saved = async () => (await db.execute(sql`SELECT stripped_at,strip_report FROM sim_jobs WHERE id=${id}`))[0]!;
    try {
      // These explicit combinations must fail before any native call or unlink.
      for (const override of [{startupOnly:false},{standaloneSibling:false},{keepMedia:false},{preserveSolver:undefined},
        {linkedContinuation:randomUUID() + "/foil"},{historicalRaw:true},{automatic:true},{terminalRanks:true},{terminalRanks:false},
        {registerCompletedRead:true}]) {
        const before = calls;
        await expect(closedProgressiveJob(db,backend,id,{...options,...override,inspect:true})).rejects.toThrow(/Startup-only/);
        expect(calls).toBe(before);
      }
      const preview = await closedProgressiveJob(db,backend,id,{...options,inspect:true});
      if (!("preservedSolver" in preview.plan))
        throw new Error("Expected a startup-only preserved solver plan");
      expect(preview).toMatchObject({startupOnly:true,settled:false,plan:{startupOnly:true,preservedSolver}});
      expect(preview.plan.preservedSolver).not.toHaveProperty("sample");
      expect(preview.points).toHaveLength(2);
      expect(preview.points.every(p => p.status === "failed")).toBe(true);
      expect(preview.readbacks).toHaveLength(2);
      expect(fileRoutes).toContain(`/jobs/${id}/files/${startupWitness.path}`);
      expect(fileRoutes).toContain(`/api/media/jobs/${id}/${startupWitness.path}`);
      expect((await saved()).strip_report).toBeNull();
      const {startupOnly: _startupOnly, ...ordinary} = options;
      expectStartupScope = false;
      await expect(closedProgressiveJob(db,backend,id,{...ordinary,inspect:true})).rejects.toThrow(/startup-only scope/);
      mutatePlan = p => { delete p.startupOnly; };
      await expect(closedProgressiveJob(db,backend,id,{...ordinary,inspect:true})).rejects.toThrow(/Unreported solver/);
      mutatePlan = undefined; expectStartupScope = true;
      const pinned = {...options,expectedPlan:planSha256,expectedScientificSha256:preview.scientificSha256,
        expectedMediaSha256:preview.mediaSha256};
      const badPlans: ((plan: ClosedProgressiveReclaimResponse) => void)[] = [
        p => { delete p.startupOnly; },
        p => Object.assign(p.preservedSolver!,{sample:startupWitness}),
        p => { p.preservedSolver!.startupWitness!.path = directory + "/transient_start.json"; },
        p => { p.preservedSolver!.startupWitness!.byteSize = 0; },
        p => { p.preservedSolver!.startupWitness!.byteSize = 65537; },
        p => { p.preservedSolver!.startupWitness!.sha256 = "invalid"; },
        p => { p.preservedSolver!.treeSha256 = "invalid"; },
        p => { p.preservedSolver!.allocatedBytes = -1; },
        p => { p.plannedAllocatedBytes = -1; },
        p => { p.workingPaths![0] = startupWitness.path; },
        p => Object.assign(p.preservedSolver!,{startupCase:{directory:adjacent + "x",treeSha256:sha("case"),entries:1,files:1,byteSize:1,allocatedBytes:4096}}),
      ];
      if (preservedSolver.startupCase) badPlans.push(
        p => { p.workingPaths![0] = adjacent + "/evidence/engine_evidence.tar.zst"; },
        p => { p.preservedSolver!.startupCase!.treeSha256 = "invalid"; },
        p => { p.preservedSolver!.startupCase!.allocatedBytes = -1; },
      );
      for (const mutation of badPlans) {
        mutatePlan = mutation;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow();
        expect(removes).toBe(0);
      }
      mutatePlan = undefined;
      for (const route of ["engine","node"] as const) {
        corruptRoute = route;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/different bytes/);
        expect(removes).toBe(0);
      }
      corruptRoute = undefined;
      changeDuringDownload = true;
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/different bytes/);
      expect(removes).toBe(0);
      changeDuringDownload = false; corruptRoute = undefined;
      await db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sim_job_id=${id}`);
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/active ownership/);
      expect(removes).toBe(0);
      await db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=clock_timestamp() WHERE sim_job_id=${id}`);
      // A read failure after native reclaim leaves the SQL receipt open for exact replay.
      failAfterApply = true;
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/different bytes/);
      expect(removes).toBe(1);
      expect((await saved()).strip_report).toBeNull();
      failAfterApply = false;
      const badApplies: ((plan: ClosedProgressiveReclaimResponse) => void)[] = [
        p => { delete p.startupOnly; },
        p => { p.preservedSolver!.allocatedBytes += 4096; },
        p => { p.plannedAllocatedBytes! += 4096; },
        p => { p.allocation!.fileAllocatedBytes += 4096; },
      ];
      if (preservedSolver.startupCase) badApplies.push(p => { p.preservedSolver!.startupCase!.treeSha256 = sha("changed unreported case"); });
      for (const mutation of badApplies) {
        mutateApply = mutation;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow();
        expect(removes).toBe(1);
        expect((await saved()).strip_report).toBeNull();
      }
      mutateApply = undefined;
      const settled = await closedProgressiveJob(db,backend,id,pinned);
      expect(settled).toMatchObject({startupOnly:true,settled:true,plan:{startupOnly:true,preservedSolver}});
      const row = await saved();
      expect(row.stripped_at).toBeNull();
      const receipt = (row.strip_report as Record<string, unknown>).closedProgressiveSiblingFiles;
      expect(receipt).toMatchObject({complete:true,startupOnly:true,preservedSolver,planSha256,
        scientificSha256:preview.scientificSha256,mediaSha256:preview.mediaSha256});
      const verify = {...pinned,inspect:true,verifyCompleted:true};
      await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report #- '{closedProgressiveSiblingFiles,startupOnly}' WHERE id=${id}`);
      await expect(closedProgressiveJob(db,backend,id,verify)).rejects.toThrow(/startup-only scope/);
      await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{closedProgressiveSiblingFiles}',${JSON.stringify(receipt)}::jsonb) WHERE id=${id}`);
      await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
        '{closedProgressiveSiblingFiles,preservedSolver,treeSha256}',${JSON.stringify(sha("changed tree"))}::jsonb) WHERE id=${id}`);
      await expect(closedProgressiveJob(db,backend,id,verify)).rejects.toThrow(/preservation proof changed/);
      await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{closedProgressiveSiblingFiles}',${JSON.stringify(receipt)}::jsonb) WHERE id=${id}`);
      for (const [change,reason] of [
        [sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,startupOnly}','false'::jsonb)`,
          /^Native startup-only scope differs from the explicit operation$/],
        [sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,scientificSha256}',to_jsonb(${sha("changed science")}::text))`,
          /^Completed scientific or media evidence differs from the pinned proof$/],
        [sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,mediaSha256}',to_jsonb(${sha("changed media")}::text))`,
          /^Completed scientific or media evidence differs from the pinned proof$/],
        [sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,verifiedArchives}','3'::jsonb)`,
          /^Completed startup sibling archive count changed$/],
        [sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,allocation,fileAllocatedBytes}','12288'::jsonb)`,
          /^Completed sibling preservation proof changed during replay$/],
      ] as const) {
        await db.execute(sql`UPDATE sim_jobs SET strip_report=${change} WHERE id=${id}`);
        await expect(closedProgressiveJob(db,backend,id,verify)).rejects.toThrow(reason);
        await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{closedProgressiveSiblingFiles}',${JSON.stringify(receipt)}::jsonb) WHERE id=${id}`);
      }
      const beforeVerify = fileRoutes.length;
      const verified = await closedProgressiveJob(db,backend,id,verify);
      expect(verified).toMatchObject({startupOnly:true,settled:false,plan:{replayed:true,startupOnly:true,preservedSolver}});
      expect(fileRoutes.slice(beforeVerify)).toEqual([
        `/jobs/${id}/files/${startupWitness.path}`,`/api/media/jobs/${id}/${startupWitness.path}`,
        `/jobs/${id}/files/${startupWitness.path}`,`/api/media/jobs/${id}/${startupWitness.path}`,
      ]);
      expect((await saved()).strip_report).toEqual(row.strip_report);
      expect(await evidence()).toEqual(originalEvidence);
      expect(removes).toBe(1);
    } finally { fetcher.mockRestore(); }
  });
}, 30000);

// Keep ordinary retirement, completed replay, reference discovery, PostgreSQL
// plan checks and apply races in independently timed transactions. In particular,
// no 4097-row catalogue or prototype spy survives into a later scenario.
it.each([
  ...[false, true].flatMap(linked => ["ordinary-plan", "ordinary-owner", "ordinary-stop"]
    .map(scenario => ({ linked, scenario }))),
  ...["replay-pins", "replay-owner", "rank-custody", "rank-options", "rank-pins",
    "storage-references", "path-aliases", "typed-references", "missing-indexes",
    "indexed-catalogue", "inventory-budgets", "rank-races", "rank-apply"]
    .map(scenario => ({ linked: false, scenario })),
])("keeps an unreported solver readable and records only its signed siblings as released [$scenario, linked continuation $linked]", async ({ linked, scenario }) => {
  await client.db.transaction(async (tx) => {
    const db = tx as unknown as DB;
    for (const definition of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
    if (!linked) await prepareRankReferenceIndexes(db,"beforeUpdates");
    await db.execute(sql`ALTER TABLE sync_sweep_promises ADD status text`);
    await db.execute(sql`ALTER TABLE sync_api_settings ADD remote_solver_transfer_paused boolean DEFAULT false`);
    await insertWorkerSettings(db);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver},'cancelled')`);
    const id = randomUUID();
    const [signed] = await fixture(db, id, 1);
    await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${id}`);
    await db.execute(sql`UPDATE result_attempts SET regime='urans',status='failed',aoa_deg=0,cl=0.43,cd=0.018,cm=-0.03,
      evidence_payload='{"force_history":{"t":[0.01,0.02],"cl":[0.42,0.43],"cd":[0.02,0.018]}}'::jsonb WHERE id=${signed!.attempt}`);
    await db.execute(sql`INSERT INTO results(id,sim_job_id,current_result_attempt_id,engine_job_id,engine_case_slug)
      SELECT result_id,sim_job_id,id,engine_job_id,engine_case_slug FROM result_attempts WHERE id=${signed!.attempt}`);
    const child = randomUUID(), childCase = "foil_a12", childPromise = randomUUID();
    if (linked) {
      const foil = randomUUID(), revision = randomUUID();
      await db.execute(sql`ALTER TABLE sim_jobs ADD airfoil_id uuid,ADD simulation_preset_revision_id uuid,ADD engine_state text`);
      await db.execute(sql`UPDATE sim_jobs SET airfoil_id=${foil},simulation_preset_revision_id=${revision},engine_state='cancelled' WHERE id=${id}`);
      await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${childPromise},${root},${solver},'expired')`);
      const req={syncPromiseId:childPromise,upstreamBaseUrl:root,engineRequest:{continue_from:{engine_job_id:id,case_slug:"foil"}}};
      await db.execute(sql`INSERT INTO sim_jobs(id,status,engine_job_id,engine_state,airfoil_id,simulation_preset_revision_id,request_payload)
        VALUES(${child},'cancelled',${child},'failed',${foil},${revision},${JSON.stringify(req)}::jsonb)`);
    }
    const directory = "cases/foil/transient_a1";
    const sample = { path: directory + "/postProcessing/forceCoeffs1/0/coefficient_0.dat", sha256: sha("0.1 0.03"), byteSize: 8 };
    const kept = { directory, treeSha256: "a".repeat(64), entries: 6, files: 2, byteSize: 80, allocatedBytes: 8192, sample, ...(linked?{linkedContinuation:{jobId:child,caseSlug:childCase,sharedFiles:2,otherLinks:3,pathSetSha256:"d".repeat(64)}}:{}) };
    const unit = {unitId:randomUUID(),token:randomUUID(),alpha:0,activeBudgetSeconds:900};
    const envelope = sealProgressiveRemoteExecution({solverId:solver,promiseId,scope:{executionContract:"progressive-cfd-v1",
      executionId:id,epochId:randomUUID(),generationId:randomUUID(),targetId:"a".repeat(64),recipeId:"b".repeat(64),stage:2,
      units:[unit],tokens:[unit.token]},request:{execution_id:id,expected_engine:{...OPENCFD_2606_ENGINE},expected_execution_pool:"test-pool",
        expected_solver_budget_version:2,expected_mesh_recovery_version:1,airfoil:{name:"closed-source-fixture"},chord_lengths:[1],speeds:[30],
        aoa:{angles:[0]},solver:{warm_start:true},resources:{case_concurrency:1,case_solver_budget_seconds:900}}});
    await db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload||${JSON.stringify({remoteSolver:true,remoteProgressiveExecution:envelope})}::jsonb WHERE id=${id}`);
    await db.execute(sql`ALTER TABLE progressive_worker_reports ADD sequence bigint,ADD content_signature text,ADD assignment_signature text`);
    await db.execute(sql`UPDATE progressive_worker_reports SET sequence=1,content_signature=${sha("report")},assignment_signature=${envelope.contentSignature}`);
    let applied = 0, broken = false, overlap = false, childBusyAfterFetch = false;
    let hubState = "active", hubJob = "cancelled", stopped = true, hubSequence = 1, foreign = false, http = 200, resumeOnDownload = false;
    let changeAfterRead: "report" | "envelope" | null = null, sawDownload = false;
    let rankMode = false, rankApplied = 0, ordinaryReplay = true, downloads = 0, commandStartedAt = 0;
    let incompleteRankPlan = false, rankPostcheck = true;
    const legacyCheckpointAssignment = assignmentSignatures.get(id)!;
    let checkpointAssignment = legacyCheckpointAssignment, checkpointHistorical = false, checkpointEnabled = true;
    let wrongArchiveGeneration = false, brokenServedSample = false;
    const checkpointReads: boolean[] = [];
    let rankDigest = sha("terminal ranks " + id);
    let duringRankDownload: (() => Promise<void>) | undefined;
    let duringRankPreview: (() => Promise<void>) | undefined;
    let ordinaryManifests: Parameters<ClosedProgressiveBackend["reclaimClosedProgressiveFiles"]>[1] | undefined;
    let proofReadbacks: Parameters<ClosedProgressiveBackend["reclaimClosedProgressiveFiles"]>[3];
    const rankSteps: string[] = [];
    const rankPrefixes = [0, 1].map(rank => `cases/foil/transient_a0/processor${rank}/`);
    const rankPaths = rankPrefixes.flatMap(prefix => [prefix + "0.01/U", prefix + "0.01/p"]);
    const originalRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    const backend: ClosedProgressiveBackend = {
      async reclaimClosedProgressiveFiles(job, manifests, expected, objects) {
        ordinaryManifests = manifests;
        if (rankMode) {
          rankSteps.push("ordinary-replay");
          expect(expected).toBeUndefined();
          expect(objects ?? []).toEqual([]);
        }
        expect(manifests).toHaveLength(1);
        expect(manifests[0]).toMatchObject({ directory: "cases/foil/a0/evidence", regime: "urans" });
        const replayed = applied > 0 && ordinaryReplay;
        if (expected) {
          expect(objects?.map(o => o.brokeredUploadId)).toEqual([signed!.upload]);
          applied++;
        }
        return { job_id: job, state: expected ? "reclaimed" : "planned", replayed,
          plan: "5".repeat(64), files: 1, bytes: 30, mediaFiles: [],
          workingPaths: [overlap ? sample.path : "cases/foil/transient_a0/log.pimpleFoam"], preservedSolver: kept };
      },
      async reclaimClosedTerminalRankScratch(job, manifests, expected, readbacks) {
        expect(rankMode).toBe(true);
        expect(job).toBe(id);
        expect(manifests).toBe(ordinaryManifests);
        expect(manifests).toEqual([expect.objectContaining({directory:"cases/foil/a0/evidence",regime:"urans",
          brokeredUploadId:signed!.upload,generation:signed!.remote.generation,receiptHmac:signed!.signed.receiptHmac,keepMedia:[]})]);
        expect(manifests[0]).not.toHaveProperty("historicalRaw");
        const replayed = rankApplied > 0 && rankPostcheck;
        if (expected !== undefined) {
          rankSteps.push("rank-apply");
          expect(expected).toBe(rankDigest);
          expect(expected).not.toBe("5".repeat(64));
          expect(readbacks).not.toBe(proofReadbacks);
          expect(readbacks).toEqual([expect.objectContaining({brokeredUploadId:signed!.upload,
            generation:signed!.remote.generation,storedSha256:signed!.remote.storedSha256,storedByteSize:signed!.remote.storedByteSize})]);
          expect(readbacks!.every(read => Date.parse(read.verifiedAt) >= commandStartedAt)).toBe(true);
          rankApplied++;
        } else {
          rankSteps.push("rank-preview");
          expect(readbacks ?? []).toEqual([]);
          await duringRankPreview?.();
        }
        return {version:1,purpose:"closed-hz-terminal-rank-scratch-v1",job_id:job,
          state:expected ? "reclaimed" : "planned",status:expected ? "reclaimed" : "planned",replayed,
          plan:rankDigest,files:rankPaths.length,bytes:32,plannedAllocatedBytes:16384,
          ...(expected !== undefined && !replayed ? {unlinkedAllocatedBytesThisRun:16384} : {}),
          remainingFiles:rankApplied && rankPostcheck ? 0 : rankPaths.length,preservedSolver:{directory},
          rankScratchPaths:rankPrefixes,workingPaths:incompleteRankPlan ? undefined : rankPaths,workingPathsSha256:sha(JSON.stringify(rankPaths))};
      },
    };
    const routes: string[] = [];
    const fetcher = vi.spyOn(globalThis, "fetch").mockImplementation(async (url,init) => {
      const owner = checkpointOwnerResponse(url, {
        assignmentSignature: checkpointAssignment, historicalRaw: checkpointHistorical,
      });
      if (owner) {
        checkpointReads.push(new URL(String(url)).searchParams.has("checkpoint"));
        if (!checkpointEnabled) owner.headers.delete(CHECKPOINT_RETENTION_HEADER);
        return owner;
      }
      const path = new URL(String(url)).pathname;
      routes.push(path);
      if (path === `/api/sync/v1/progressive-executions/${id}`) {
        expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(token);
        if (sawDownload && changeAfterRead === "report")
          await db.execute(sql`UPDATE progressive_worker_reports SET content_signature=${sha("different stop")}`);
        if (sawDownload && changeAfterRead === "envelope")
          await db.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
            '{remoteProgressiveExecution,request,airfoil,name}','"changed after the registered read"') WHERE id=${id}`);

        if (http !== 200) return Response.json({error:"unavailable"}, {status:http});
        return Response.json({assignment:{envelope:foreign?{...envelope,promiseId:randomUUID()}:envelope,
          receivedSequence:hubSequence,executionStopped:stopped,job:{status:hubJob,engineState:"cancelled"},promise:{id:promiseId,status:hubState}},
          continuation:{kind:"stop"}});
      }
      if (path.endsWith("/download")) {
        downloads++;
        sawDownload = true;
        if (rankMode) await duringRankDownload?.();
        if (resumeOnDownload) hubState="active";
        if (childBusyAfterFetch) await db.execute(sql`UPDATE sim_jobs SET status='ingesting',ingest_lease_token=${randomUUID()},ingest_lease_expires_at=clock_timestamp()+interval '10 minutes' WHERE id=${child}`);
        return new Response(signed!.upload, {headers: {"content-type":"application/zstd","content-length":String(signed!.upload.length),
          "x-content-sha256":signed!.remote.storedSha256,"x-gcs-generation":wrongArchiveGeneration ? "17" : signed!.remote.generation}});
      }
      expect(path.endsWith(sample.path)).toBe(true);
      return new Response(broken ? "different" : brokenServedSample && path.startsWith("/api/media/") ? "badbytes" : "0.1 0.03",
        {headers:{"content-length":"8"}});
    });
    const options = {now:clock,ageMs:1,timeoutMs:3000,keepMedia:true,preserveSolver:directory,...(linked?{linkedContinuation:child+"/"+childCase}:{})};
    try {
      const preview = await closedProgressiveJob(db,backend,id,{...options,inspect:true});
      if (scenario === "ordinary-plan") {
        const retainedSamplePath = sample.path;
        sample.path += ".bak";
        await expect(closedProgressiveJob(db, backend, id, { ...options, inspect: true })).rejects.toThrow(/Unreported solver/);
        sample.path = retainedSamplePath;
      }
      const pinned = {...options, expectedPlan:preview.plan.plan!,expectedMediaSha256:preview.mediaSha256,expectedScientificSha256:preview.scientificSha256};
      expect(routes).toContain(`/jobs/${id}/files/${sample.path}`);
      expect(routes).toContain(`/api/media/jobs/${id}/${sample.path}`);
      if (scenario === "ordinary-plan") {
        await expect(closedProgressiveJob(db,backend,id,{...options,inspect:true,preserveSolver:undefined,linkedContinuation:undefined})).rejects.toThrow(/Unexpected preserved|continuation links differ/);
        await expect(closedProgressiveJob(db,backend,id,{...options,inspect:true,preserveSolver:"cases/foil/transient_a0"})).rejects.toThrow(/next unreported/);
        await expect(closedProgressiveJob(db,backend,id,options)).rejects.toThrow(/exact plan/);
        overlap = true;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/inventory differs/);
        overlap = false;broken = true;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow();
        broken = false;
      }
      await db.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${promiseId}`);
      if (scenario === "ordinary-owner") {
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/active ownership/);
        hubState="cancelled";hubJob="ingesting";
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/active ownership/);
        hubJob="cancelled";stopped=false;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/active ownership/);
        stopped=true;hubSequence=2;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/active ownership/);
        hubSequence=1;http=403;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/HTTP 403/);
        http=200;foreign=true;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/stored assignment/);
        foreign=false;
        await db.execute(sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`);
        const readsBeforePause=routes.length;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/paused/);
        expect(routes).toHaveLength(readsBeforePause);
        await db.execute(sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=false`);
      }
      hubState="cancelled";
      const stalePreview=await closedProgressiveJob(db,backend,id,{...options,inspect:true});
      if ("terminalRanks" in stalePreview || "postCloseRanks" in stalePreview)
        throw new Error("Expected an ordinary retention preview");
      expect(stalePreview.registeredTerminalPromiseSha256).toMatch(/^[a-f0-9]{64}$/);
      const bound={...pinned,expectedRegisteredStopSha256:stalePreview.registeredTerminalPromiseSha256!};
      if (scenario === "ordinary-stop") {
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/pinned read-only proof/);
        await expect(closedProgressiveJob(db,backend,id,{...bound,expectedRegisteredStopSha256:"0".repeat(64)})).rejects.toThrow(/pinned read-only proof/);
        resumeOnDownload=true;
        await expect(closedProgressiveJob(db,backend,id,bound)).rejects.toThrow(/active ownership/);
        resumeOnDownload=false;hubState="cancelled";
        for (const change of ["report","envelope"] as const) {
          sawDownload=false;changeAfterRead=change;
          expect((await closedProgressiveJob(db,backend,id,bound)).settled).toBe(false);
          await db.execute(sql`UPDATE progressive_worker_reports SET content_signature=${sha("report")}`);
          await db.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{remoteProgressiveExecution}',${JSON.stringify(envelope)}::jsonb)
            WHERE id=${id}`);
        }
        changeAfterRead=null;
        await db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL`);
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/acknowledged stop/);
        await db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=clock_timestamp()`);
        expect(applied).toBe(0);
        if (linked) {
          await expect(closedProgressiveJob(db,backend,id,{...bound,linkedContinuation:randomUUID()+"/"+childCase})).rejects.toThrow(/does not own/);
          await expect(closedProgressiveJob(db,backend,id,{...bound,linkedContinuation:child+"/wrong"})).rejects.toThrow(/links differ/);
          await db.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{engineRequest,continue_from,engine_job_id}',to_jsonb(${randomUUID()}::text)) WHERE id=${child}`);
          await expect(closedProgressiveJob(db,backend,id,bound)).rejects.toThrow(/does not own/);
          await db.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{engineRequest,continue_from,engine_job_id}',to_jsonb(${id}::text)) WHERE id=${child}`);
          childBusyAfterFetch=true;
          await expect(closedProgressiveJob(db,backend,id,bound)).rejects.toThrow(/busy/);
          childBusyAfterFetch=false;
          await db.execute(sql`UPDATE sim_jobs SET status='cancelled',ingest_lease_token=NULL,ingest_lease_expires_at=NULL WHERE id=${child}`);
          expect(applied).toBe(0);
        }
      }
      const settled=await closedProgressiveJob(db,backend,id,bound);
      if ("terminalRanks" in settled || "postCloseRanks" in settled)
        throw new Error("Expected an ordinary retention result");
      expect(settled.settled).toBe(true);
      expect(settled.plan).toMatchObject({state:"reclaimed",replayed:false,plan:preview.plan.plan,preservedSolver:kept});
      expect(settled.registeredTerminalPromise).toMatchObject({promiseId,executionId:id,solverId:solver,receivedSequence:1,
        assignmentSignature:envelope.contentSignature,stoppedReportSignature:sha("report"),promiseState:"cancelled"});
      const [unchanged]=await db.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${promiseId}`);
      expect(unchanged!.status).toBe("active");
      await db.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}`);
      hubSequence=2;
      await expect(closedProgressiveJob(db,backend,id,{...bound,inspect:true,verifyCompleted:true})).rejects.toThrow(/active ownership/);
      hubSequence=1;
      const after = await closedProgressiveJob(db,backend,id,{...bound,inspect:true,verifyCompleted:true});
      if ("terminalRanks" in after || "postCloseRanks" in after)
        throw new Error("Expected an ordinary completed retention replay");
      expect(after.registeredTerminalPromiseSha256).toBe(stalePreview.registeredTerminalPromiseSha256);
      expect(after.plan.preservedSolver).toEqual(kept);
      expect(after).not.toHaveProperty("terminalRanks");
      expect(after).not.toHaveProperty("startupOnly");
      expect(after.plan).not.toHaveProperty("startupOnly");
      expect(after.plan.preservedSolver).not.toHaveProperty("startupWitness");
      expect(after.plan.preservedSolver).not.toHaveProperty("startupCase");
      const [job] = await db.execute(sql`SELECT stripped_at,strip_report FROM sim_jobs WHERE id=${id}`);
      expect(job!.stripped_at).toBeNull();
      expect(job!.strip_report).toMatchObject({closedProgressiveSiblingFiles:{complete:true,outcome:"signed-sibling-working-files",preservedSolver:kept}});
      expect(job!.strip_report).not.toHaveProperty("closedProgressiveFiles");
      expect(applied).toBe(1);
      expect(rankSteps).toEqual([]);
      expect(rankApplied).toBe(0);
      if (scenario.startsWith("ordinary-") && !linked) return;
      rankMode = true;
      const rankOptions = {...options,terminalRanks:true,standaloneSibling:true,
        expectedRegisteredStopSha256:bound.expectedRegisteredStopSha256};
      if (linked) {
        await expect(closedProgressiveJob(db,backend,id,{...rankOptions,inspect:true})).rejects.toThrow(/standalone/);
        expect(rankSteps).toEqual([]);
        expect(rankApplied).toBe(0);
      } else {
        // Keep the production reference shapes, isolated from other suites.
        for (const table of ["progressive_worker_evidence_delivery_claims","solver_evidence_blobs","solver_evidence_archives",
          "solver_evidence_artifact_members","solver_evidence_orphan_quarantines","solver_evidence_incomplete_quarantines",
          "force_history","solver_history_archives","result_history_archives","attempt_evidence_archives",
          "attempt_evidence_storage_events","attempt_evidence_history_projections","result_history_subtree_refs",
          "progressive_cfd_evidence",
          "result_media_recovery_receipts","progressive_historical_raw_archives","progressive_cfd_budget_extensions",
          "result_media_repairs","result_interpretation_recovery_actions","legacy_urans_archive_gap_recovery_actions",
          "progressive_cfd_recovery_plans","progressive_cfd_units","progressive_work","progressive_generations",
          "calculation_epochs","sim_campaigns"])
          await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} (LIKE public.${sql.identifier(table)}) ON COMMIT DROP`);
        await db.execute(sql`ALTER TABLE result_attempts ADD evidence_archive_id uuid,ADD evidence_storage_event_id uuid`);
        await db.execute(sql`ALTER TABLE progressive_worker_hub_receipts ADD sequence bigint`);
        await prepareRankReferenceTables(db);
        await db.execute(sql`CREATE TEMP VIEW attempt_evidence_read_events AS
          SELECT e.id,e.result_attempt_id,e.archive_id,e.action,e.completed,e.app_readback_at,e.created_at,
            attempt_evidence_expand_receipt(e.verification,jsonb_populate_record(NULL::public.attempt_evidence_archives,to_jsonb(ar))) AS verification
          FROM attempt_evidence_storage_events e JOIN attempt_evidence_archives ar ON ar.id=e.archive_id AND ar.result_attempt_id=e.result_attempt_id`);
        await db.execute(sql`CREATE TEMP VIEW attempt_evidence_read_projections AS
          SELECT p.result_attempt_id,p.archive_id,p.created_at,
            attempt_evidence_expand_projection(p.projection,jsonb_populate_record(NULL::public.attempt_evidence_archives,to_jsonb(ar))) AS projection
          FROM attempt_evidence_history_projections p JOIN attempt_evidence_archives ar ON ar.id=p.archive_id AND ar.result_attempt_id=p.result_attempt_id`);
        await db.execute(sql`UPDATE progressive_worker_hub_receipts SET sequence=1,receipt=receipt||'{"storageOnly":true}'::jsonb WHERE sim_job_id=${id}`);
        const compactSignedPoint = async () => {
          const archive = randomUUID(), event = randomUUID();
          await db.execute(sql`INSERT INTO attempt_evidence_archives(id,result_attempt_id,result_id,sim_job_id,source_instance,
            source_sha256,source_byte_size,history_series,history_byte_size,envelope_sha256,envelope_byte_size,
            stored_sha256,stored_byte_size,bucket,object_key,generation,crc32c,verified_at)
            SELECT ${archive}::uuid,a.id,a.result_id,a.sim_job_id,cfg.instance_id::text,
              encode(sha256(convert_to(a.evidence_payload::text,'UTF8')),'hex'),octet_length(a.evidence_payload::text),
              attempt_evidence_series_inventory(a.evidence_payload),1,${sha(archive)},512,${sha(event)},64,
              'attempt-bucket',${"attempt/" + archive},'18446744073709551614','AAAAAA==',clock_timestamp()
            FROM result_attempts a CROSS JOIN sync_api_settings cfg WHERE a.id=${signed!.attempt}::uuid AND cfg.id=1`);
          await db.execute(sql`INSERT INTO attempt_evidence_history_projections(result_attempt_id,archive_id,projection,created_at)
            SELECT a.id,ar.id,attempt_evidence_make_projection(a.evidence_payload,a.id,ar.id),clock_timestamp()
            FROM result_attempts a JOIN attempt_evidence_archives ar ON ar.result_attempt_id=a.id WHERE ar.id=${archive}::uuid`);
          await db.execute(sql`INSERT INTO attempt_evidence_storage_events(id,result_attempt_id,archive_id,action,verification,
            transaction_id,source_stored_bytes,completed,created_at,app_readback_at)
            SELECT ${event}::uuid,a.id,ar.id,'shorten',jsonb_build_object(
              'direct',jsonb_build_object('attemptId',a.id,'archiveId',ar.id,'bucket',ar.bucket,'objectKey',ar.object_key,
                'generation',ar.generation,'storedSha256',ar.stored_sha256,'storedByteSize',ar.stored_byte_size,
                'crc32c',ar.crc32c,'sourceSha256',ar.source_sha256,'sourceByteSize',ar.source_byte_size,'verifiedAt',clock_timestamp()),
              'app',jsonb_build_object('attemptId',a.id,'archiveId',ar.id,'forceArchive',true,'source','worker-volume',
                'sourceSha256',ar.source_sha256,'sourceByteSize',ar.source_byte_size,'verifiedAt',clock_timestamp()),
              'dependencies',jsonb_build_object('contractVersion',1,'attemptId',a.id,'archiveId',ar.id,'sourceSha256',ar.source_sha256,
                'verifier','server-consumers/hz-settled-receipt-v3','classificationEquivalent',true,'equalityEquivalent',true,
                'scientificEquivalent',true,'readDependenciesSatisfied',true,'applicationSha256',${sha("application")}::text,
                'jobDecisionsSha256',${sha("decisions")}::text,'workerScope',jsonb_build_object('contract','settled-receipt-v3',
                  'job',a.sim_job_id,'attempt',a.id,'result',a.result_id,'archive',ar.id,'instance',ar.source_instance,
                  'solver',cfg.remote_solver_registered_id,'promise',j.request_payload->>'syncPromiseId',
                  'assignment',j.request_payload#>>'{remoteProgressiveExecution,contentSignature}',
                  'point',h.point_content_signature,'hubAttempt',h.receipt->>'resultAttemptId','hubResult',h.receipt->>'resultId',
                  'storageOnly',h.receipt->'storageOnly','sequence',1,'report',${sha("report")}::text,'stopSequence',1,'stopReport',${sha("report")}::text,
                  'selectionSha256',${sha("selection")}::text))),
              pg_current_xact_id()::text,pg_column_size(a.evidence_payload),true,clock_timestamp()+interval '1 second',clock_timestamp()+interval '2 seconds'
            FROM result_attempts a JOIN attempt_evidence_archives ar ON ar.id=${archive}::uuid AND ar.result_attempt_id=a.id
            JOIN sim_jobs j ON j.id=a.sim_job_id JOIN sync_api_settings cfg ON cfg.id=1
            JOIN progressive_worker_hub_receipts h ON h.sim_job_id=j.id AND h.result_attempt_id=a.id`);
          await db.execute(sql`UPDATE result_attempts SET evidence_payload=attempt_evidence_compact(evidence_payload),
            evidence_archive_id=${archive}::uuid,evidence_storage_event_id=${event}::uuid WHERE id=${signed!.attempt}::uuid`);
          return {archive,event};
        };
        const signedCompaction = await compactSignedPoint();
        const scientificRows = () => db.execute(sql`SELECT
          (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r) AS results,
          (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a) AS attempts,
          (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM solver_evidence_artifacts a) AS artifacts,
          (SELECT jsonb_agg(to_jsonb(m) ORDER BY m.id) FROM result_media m) AS media,
          (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.local_row_id) FROM remote_asset_references r) AS references,
          (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.result_attempt_id) FROM progressive_worker_evidence_attempts r) AS staged,
          (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.result_attempt_id) FROM progressive_worker_hub_receipts r) AS hub,
          (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.point_content_signature) FROM progressive_worker_archive_receipts r) AS custody,
          (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.point_content_signature) FROM progressive_worker_archive_reclaims r) AS reclaims,
          (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sim_job_id) FROM progressive_worker_reports r) AS reports`);
        const scientificBefore = await scientificRows();
        const [originalJob] = await db.execute(sql`SELECT to_jsonb(j)-'strip_report' AS job,strip_report FROM sim_jobs j WHERE id=${id}`);
        const originalReport = originalJob!.strip_report;
        const restoreReport = () => db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(originalReport)}::jsonb WHERE id=${id}`);
        const noRemoval = async (action: Promise<unknown>, reason: RegExp) => {
          await expect(action).rejects.toThrow(reason);
          expect(rankApplied).toBe(0);
          expect(applied).toBe(1);
          expect((await db.execute(sql`SELECT strip_report ? 'closedTerminalRankScratch' AS present FROM sim_jobs WHERE id=${id}`))[0]!.present).toBe(false);
        };
        const foreignOwner = randomUUID(), foreignResult = randomUUID(), foreignAttempt = randomUUID();
        const foreignPath = `jobs/${foreignOwner}/cases/foil/a0/evidence/manifest.json`;
        const absoluteRank = `jobs/${id}/files/${rankPrefixes[0]}999/U`;
        const [signedOwner] = await db.execute(sql`SELECT result_id FROM result_attempts WHERE id=${signed!.attempt}`);
        await db.execute(sql`CREATE TEMP TABLE rank_extra_reader(source_job_id uuid REFERENCES sim_jobs(id)) ON COMMIT DROP`);
        await db.execute(sql`CREATE UNIQUE INDEX rank_result_identity ON results(id)`);
        await db.execute(sql`CREATE UNIQUE INDEX rank_attempt_identity ON result_attempts(id)`);
        // The checkpoint check also reads this shadow table before we reach
        // the FK guard. Give it both ownership keys and the verdict column.
        await db.execute(sql`CREATE TEMP TABLE result_classifications(
          result_id uuid REFERENCES results(id),
          result_attempt_id uuid REFERENCES result_attempts(id),
          state text NOT NULL
        ) ON COMMIT DROP`);
        const completedSiblingOptions = {...bound,inspect:true,verifyCompleted:true};
        if (scenario === "replay-pins") {
          for (const field of ["scientificSha256","mediaSha256"]) {
            await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report #- ARRAY['closedProgressiveSiblingFiles',${field}]::text[] WHERE id=${id}`);
            await noRemoval(closedProgressiveJob(db,backend,id,completedSiblingOptions),/Completed scientific or media evidence differs from the pinned proof/);
            await restoreReport();
          }
          const checkpointReadsBefore = checkpointReads.length, downloadsBeforeReplay = downloads;
          const siblingReplay = await closedProgressiveJob(db,backend,id,completedSiblingOptions);
          if ("terminalRanks" in siblingReplay || "postCloseRanks" in siblingReplay)
            throw new Error("Expected an ordinary completed sibling replay");
          expect(siblingReplay).toMatchObject({points:after.points,scientificSha256:after.scientificSha256,
            mediaSha256:after.mediaSha256,registeredTerminalPromise:after.registeredTerminalPromise,
            registeredTerminalPromiseSha256:after.registeredTerminalPromiseSha256,settled:false});
          expect(siblingReplay.plan.preservedSolver).toEqual(kept);
          expect(siblingReplay.readbacks).toEqual(after.readbacks.map(read => expect.objectContaining({
            brokeredUploadId:read.brokeredUploadId,generation:read.generation,
            storedSha256:read.storedSha256,storedByteSize:read.storedByteSize})));
          expect(downloads).toBe(downloadsBeforeReplay + 1);
          // The legacy checkpoint signature remains exact and independent of the
          // signed terminal envelope. An ordinary-only assertion cannot replace it.
          expect(legacyCheckpointAssignment).not.toBe(envelope.contentSignature);
          expect(checkpointReads.slice(checkpointReadsBefore)).toEqual([true,true]);
        }
        if (scenario === "replay-owner") {
          for (const [change,reason] of [
            [() => { checkpointAssignment = sha("changed legacy checkpoint assignment"); },/checkpoint ownership/],
            [() => { checkpointHistorical = true; },/Historical raw gateway/],
            [() => { checkpointEnabled = false; },/checkpoint checks/],
            [() => { hubState = "active"; },/active ownership/],
            [() => { hubState = "expired"; },/terminal ownership changed/],
          ] as const) {
            duringRankDownload = async () => { duringRankDownload = undefined; change(); };
            await noRemoval(closedProgressiveJob(db,backend,id,completedSiblingOptions),reason);
            checkpointAssignment = legacyCheckpointAssignment; checkpointHistorical = false; checkpointEnabled = true;
            hubState = "cancelled";
          }
          wrongArchiveGeneration = true;
          await noRemoval(closedProgressiveJob(db,backend,id,completedSiblingOptions),/immutable headers/);
          wrongArchiveGeneration = false;
          brokenServedSample = true;
          await noRemoval(closedProgressiveJob(db,backend,id,completedSiblingOptions),/File route/);
          brokenServedSample = false;
        }
        if (scenario === "replay-pins") {
          const originalTree = kept.treeSha256;
          kept.treeSha256 = sha("changed preserved solver tree");
          await noRemoval(closedProgressiveJob(db,backend,id,completedSiblingOptions),/^Completed sibling preservation proof changed during replay$/);
          kept.treeSha256 = originalTree;
          for (const [field,reason] of [
            ["files",/^Completed sibling preservation proof changed during replay$/],
            ["bytes",/^Completed sibling preservation proof changed during replay$/],
            ["verifiedArchives",/^Scientific point evidence differs from the pinned proof$/],
          ] as const) {
            await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,
              ARRAY['closedProgressiveSiblingFiles',${field}]::text[],'99'::jsonb) WHERE id=${id}`);
            await noRemoval(closedProgressiveJob(db,backend,id,completedSiblingOptions),reason);
            await restoreReport();
          }
          expect(await scientificRows()).toEqual(scientificBefore);
          expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report).toEqual(originalReport);
        }
        if (scenario === "rank-custody") {
          const [compactionSnapshot] = await db.execute(sql`SELECT verification FROM attempt_evidence_storage_events WHERE id=${signedCompaction.event}::uuid`);
          await db.execute(sql`UPDATE attempt_evidence_storage_events SET verification=jsonb_set(
            verification,'{direct,sourceSha256}',to_jsonb(${sha("tampered signed source")}::text)) WHERE id=${signedCompaction.event}::uuid`);
          await noRemoval(closedProgressiveJob(db,backend,id,{...rankOptions,inspect:true}),/scientific point evidence|pinned proof/);
          await db.execute(sql`UPDATE attempt_evidence_storage_events SET verification=${JSON.stringify(compactionSnapshot!.verification)}::jsonb WHERE id=${signedCompaction.event}::uuid`);
          // An opt-in cannot manufacture or widen the earlier ordinary custody.
          for (const change of [
            sql`strip_report-'closedProgressiveSiblingFiles'`,
            sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,complete}','false'::jsonb)`,
            sql`strip_report#-'{closedProgressiveSiblingFiles,planSha256}'`,
            sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,planSha256}',to_jsonb(${sha("foreign ordinary plan")}::text))`,
            sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,ordinaryPlanSha256}',to_jsonb(${sha("mixed ordinary plan")}::text))`,
            sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,scientificSha256}',to_jsonb(${sha("foreign ordinary science")}::text))`,
            sql`strip_report#-'{closedProgressiveSiblingFiles,mediaSha256}'`,
            sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,registeredTerminalPromiseSha256}',to_jsonb(${sha("foreign ordinary stop")}::text))`,
            sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,verifiedArchives}','2'::jsonb)`,
            sql`jsonb_set(strip_report,'{closedProgressiveSiblingFiles,preservedSolver,directory}','"cases/foil/transient_a2"'::jsonb)`,
          ]) {
            await db.execute(sql`UPDATE sim_jobs SET strip_report=${change} WHERE id=${id}`);
            await noRemoval(closedProgressiveJob(db,backend,id,{...rankOptions,inspect:true}),/sibling|plan|scientific point evidence/i);
            await restoreReport();
          }
          ordinaryReplay = false;
          await noRemoval(closedProgressiveJob(db,backend,id,{...rankOptions,inspect:true}),/native completion/i);
          ordinaryReplay = true;
          await db.execute(sql`UPDATE progressive_worker_archive_receipts SET receipt=jsonb_set(receipt,'{receiptHmac}',to_jsonb(${sha("changed signature")}::text)) WHERE sim_job_id=${id}`);
          await noRemoval(closedProgressiveJob(db,backend,id,{...rankOptions,inspect:true}),/custody receipt signature/i);
          await db.execute(sql`UPDATE progressive_worker_archive_receipts SET receipt=${JSON.stringify(signed!.signed)}::jsonb WHERE sim_job_id=${id}`);
        }
        if (scenario === "rank-options") {
          for (const override of [{standaloneSibling:false},{keepMedia:false},{preserveSolver:undefined},
            {historicalRaw:true},{linkedContinuation:child+"/"+childCase},{automatic:true},{expectedRestoreSha256:sha("other restore")}])
            await noRemoval(closedProgressiveJob(db,backend,id,{...rankOptions,...override,inspect:true}),/standalone/i);
          await noRemoval(closedProgressiveJob(db,backend,id,{...rankOptions,terminalRanks:false,inspect:true}),/invalid explicit terminal-rank/i);
        }
        rankSteps.length = 0;
        const rankProof = await closedProgressiveJob(db,backend,id,{...rankOptions,inspect:true});
        expect(rankSteps).toEqual(["ordinary-replay","rank-preview"]);
        expect(rankProof).toMatchObject({terminalRanks:true,siblingPlanSha256:preview.plan.plan,settled:false,
          plan:{plan:rankDigest,preservedSolver:{directory},remainingFiles:rankPaths.length},
          points:after.points,readbacks:after.readbacks.map(read => expect.objectContaining({
            brokeredUploadId:read.brokeredUploadId,generation:read.generation,storedSha256:read.storedSha256,storedByteSize:read.storedByteSize})),
          scientificSha256:after.scientificSha256,mediaSha256:after.mediaSha256,
          registeredTerminalPromise:after.registeredTerminalPromise,registeredTerminalPromiseSha256:after.registeredTerminalPromiseSha256});
        expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report).toEqual(originalReport);
        proofReadbacks = rankProof.readbacks;
        const rankPinned = {...rankOptions,expectedPlan:rankProof.plan.plan!,expectedScientificSha256:rankProof.scientificSha256,
          expectedMediaSha256:rankProof.mediaSha256};
        if (scenario === "rank-pins") {
          incompleteRankPlan = true;
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/omitted its exact paths/i);
          incompleteRankPlan = false;
          await noRemoval(closedProgressiveJob(db,backend,id,rankOptions),/exact pinned proof/i);
          for (const override of [{expectedPlan:undefined},{expectedScientificSha256:undefined},{expectedMediaSha256:undefined}])
            await noRemoval(closedProgressiveJob(db,backend,id,{...rankPinned,...override}),/exact pinned proof/i);
          await noRemoval(closedProgressiveJob(db,backend,id,{...rankPinned,ordinaryPlan:preview.plan.plan!}),/requires explicit post-close ranks/);
          await noRemoval(closedProgressiveJob(db,backend,id,{...rankPinned,expectedPlan:preview.plan.plan!}),/rank plan differs/i);
          await noRemoval(closedProgressiveJob(db,backend,id,{...rankPinned,inspect:true,verifyCompleted:true}),/completion receipt|post-check/i);
          for (const override of [{expectedScientificSha256:sha("changed science")},{expectedMediaSha256:sha("changed media")},
            {expectedRegisteredStopSha256:sha("changed stop")}])
            await noRemoval(closedProgressiveJob(db,backend,id,{...rankPinned,...override}),/original sibling receipt/i);
          const exactRankDigest = rankDigest;
          rankDigest = sha("rank scope changed");
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/rank plan differs/i);
          rankDigest = exactRankDigest;
        }
        if (scenario === "storage-references") {
          // Any processor reader or storage reference protects the whole rank
          // prefix, including paths outside this small selected leaf projection.
          for (const key of ["closedProcessorFileRead","closedWorkingFileRead","processorRegistered"]) {
            await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report||${JSON.stringify({[key]:key === "processorRegistered" ? true : {[rankPrefixes[0]!]:{engineJobId:id}}})}::jsonb WHERE id=${id}`);
            await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/registered processor|shared reader/i);
            await restoreReport();
          }
          const readerJob = randomUUID();
          await db.execute(sql`INSERT INTO sim_jobs(id,status,engine_job_id,strip_report) VALUES(${readerJob},'cancelled',${readerJob},
            ${JSON.stringify({closedProcessorFileRead:{[rankPrefixes[0]!]:{pins:{source:{engineJobId:id}}}}})}::jsonb)`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/registered processor|shared reader/i);
          await db.execute(sql`DELETE FROM sim_jobs WHERE id=${readerJob}`);
          const reference = `jobs/${id}/${rankPrefixes[0]}999/U`;
          for (const storage of [
            {insert:sql`INSERT INTO field_render_cache(storage_key) VALUES(${reference})`,remove:sql`DELETE FROM field_render_cache WHERE storage_key=${reference}`},
            {insert:sql`INSERT INTO solver_evidence_artifacts(id,kind,storage_key,metadata) VALUES(${randomUUID()},'manifest',${reference},'{}'::jsonb)`,remove:sql`DELETE FROM solver_evidence_artifacts WHERE storage_key=${reference}`},
            {insert:sql`INSERT INTO remote_asset_references(local_row_id,local_storage_key) VALUES(${randomUUID()},${reference})`,remove:sql`DELETE FROM remote_asset_references WHERE local_storage_key=${reference}`},
            {insert:sql`INSERT INTO remote_asset_references(local_row_id,cached_storage_key) VALUES(${randomUUID()},${reference})`,remove:sql`DELETE FROM remote_asset_references WHERE cached_storage_key=${reference}`},
          ]) {
            await db.execute(storage.insert);
            await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/references/i);
            await db.execute(storage.remove);
          }
          // Absolute paths retain their directory owner even when every typed
          // result/attempt pointer is foreign or dangling. URLs and /files/
          // aliases are read contracts too; they cannot be scoped by those FKs.
          const foreignMedia = randomUUID();
          await db.execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,storage_key)
            VALUES(${foreignMedia},${foreignResult},${foreignAttempt},${absoluteRank})`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/Keep-set|unbound path-owned media|references/i);
          await db.execute(sql`DELETE FROM result_media WHERE id=${foreignMedia}`);
          for (const reference of [
            {insert:sql`INSERT INTO result_media(id,result_id,result_attempt_id,storage_key,engine_url)
                VALUES(${randomUUID()},${foreignResult},${foreignAttempt},${foreignPath},${"https://engine.example/"+absoluteRank})`,
              remove:sql`DELETE FROM result_media WHERE storage_key=${foreignPath}`},
            {insert:sql`INSERT INTO solver_evidence_artifacts(id,kind,result_id,result_attempt_id,sim_job_id,engine_job_id,storage_key,metadata)
                VALUES(${randomUUID()},'manifest',${foreignResult},${foreignAttempt},${foreignOwner},${foreignOwner},${absoluteRank},'{}'::jsonb)`,
              remove:sql`DELETE FROM solver_evidence_artifacts WHERE storage_key=${absoluteRank}`},
            {insert:sql`INSERT INTO solver_evidence_artifacts(id,kind,result_id,result_attempt_id,engine_job_id,storage_key,metadata)
                VALUES(${randomUUID()},'manifest',${foreignResult},${foreignAttempt},${foreignOwner},${foreignPath},
                  ${JSON.stringify({evidenceBase:absoluteRank})}::jsonb)`,
              remove:sql`DELETE FROM solver_evidence_artifacts WHERE storage_key=${foreignPath}`},
            {insert:sql`INSERT INTO field_render_cache(storage_key,engine_url)
                VALUES(${foreignPath},${"https://engine.example/"+absoluteRank})`,
              remove:sql`DELETE FROM field_render_cache WHERE storage_key=${foreignPath}`},
            {insert:sql`INSERT INTO remote_asset_references(local_row_id,local_storage_key)
                VALUES(${randomUUID()},${`jobs/${foreignOwner}/../${id}/${rankPrefixes[0]}999/U`})`,
              remove:sql`DELETE FROM remote_asset_references WHERE local_storage_key=${`jobs/${foreignOwner}/../${id}/${rankPrefixes[0]}999/U`}`},
          ]) {
            await db.execute(reference.insert);
            await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/references/i);
            await db.execute(reference.remove);
          }
        }
        if (scenario === "path-aliases") {
          // The real URL/volume readers decode escapes and normalize separators
          // and dot segments. Foreign/dangling identities do not make those
          // absolute aliases safe to remove.
          for (const alias of [
            `https://engine.example/jobs/${id}/files/${rankPrefixes[0]}999/U?download=1`,
            `jobs/${foreignOwner}/../${id}/${rankPrefixes[0]}999/U`,
            `jobs/${id}/cases/foil/transient_a0/unused/../processor0/999/U`,
            `jobs/${id}/${rankPrefixes[0]!.replace("processor0","%70rocessor0")}999/U`,
            `jobs%252F${id}%252F${rankPrefixes[0]!.replaceAll("/","%252F")}999%252FU`,
            `https://engine.example/jobs/${id}/${rankPrefixes[0]}999/U`.replaceAll("/","\\"),
            `jobs/${id}/${rankPrefixes[0]}bad%ZZ/U`,
          ]) {
            const aliasId = randomUUID();
            await db.execute(sql`INSERT INTO field_render_cache(id,result_id,engine_url)
              VALUES(${aliasId},${foreignResult},${alias})`);
            await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/references|encoded path/i);
            await db.execute(sql`DELETE FROM field_render_cache WHERE id=${aliasId}`);
          }
          for (const column of ["remote_download_url","remote_render_url"] as const) {
            const aliasId = randomUUID();
            await db.execute(sql`INSERT INTO remote_asset_references(id,local_row_id,${sql.identifier(column)})
              VALUES(${aliasId},${randomUUID()},${"https://engine.example/"+absoluteRank})`);
            await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/references/i);
            await db.execute(sql`DELETE FROM remote_asset_references WHERE id=${aliasId}`);
          }
          // Relative media is authoritative only through its actual result and
          // attempt chain. A surviving generated renderer owns the same path.
          for (const relative of [rankPrefixes[0]+"999/U","transient_a0/processor0/999/U","processor0/999/U"]) {
            const aliasId = randomUUID();
            await db.execute(sql`INSERT INTO field_render_cache(id,result_id,storage_key)
              VALUES(${aliasId},${signedOwner!.result_id}::uuid,${relative})`);
            await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/references/i);
            await db.execute(sql`DELETE FROM field_render_cache WHERE id=${aliasId}`);
          }
          // A relative file in another job is not a reference to this directory.
          // It must not be assigned to this job merely because the slugs agree.
          const relativeArtifact = randomUUID();
          await db.execute(sql`INSERT INTO solver_evidence_artifacts(id,kind,result_id,result_attempt_id,sim_job_id,engine_job_id,storage_key,metadata)
            VALUES(${relativeArtifact},'manifest',${foreignResult},${foreignAttempt},${foreignOwner},${foreignOwner},${rankPrefixes[0]+"999/U"},'{}'::jsonb)`);
          expect(await closedProgressiveJob(db,backend,id,{...rankPinned,inspect:true})).toMatchObject({terminalRanks:true,settled:false});
          expect(rankApplied).toBe(0);
          await db.execute(sql`DELETE FROM solver_evidence_artifacts WHERE id=${relativeArtifact}`);

        }
        if (scenario === "typed-references") {
          for (const request of [
            {parent_job_id:id,request_payload:{}},
            {parent_job_id:null,request_payload:{engineRequest:{continue_from:{engine_job_id:id,case_slug:"foil"}}}},
            {parent_job_id:null,request_payload:{remoteProgressiveExecution:{request:{continue_from:{engine_job_id:id,case_slug:"foil"}}}}},
          ]) {
            const shared = randomUUID();
            await db.execute(sql`INSERT INTO sim_jobs(id,status,engine_job_id,parent_job_id,request_payload)
              VALUES(${shared},'cancelled',${shared},${request.parent_job_id}::uuid,${JSON.stringify(request.request_payload)}::jsonb)`);
            await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/shared|continuation|ownership/i);
            await db.execute(sql`DELETE FROM sim_jobs WHERE id=${shared}`);
          }
          const sharedEngine = randomUUID();
          await db.execute(sql`INSERT INTO sim_jobs(id,status,engine_job_id) VALUES(${sharedEngine},'cancelled',${id})`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/shared|ownership/i);
          await db.execute(sql`DELETE FROM sim_jobs WHERE id=${sharedEngine}`);

          // Normalized continuation queues keep the exact result/attempt pair;
          // they are independent of text in an old report or archive manifest.
          const continuation = randomUUID();
          await db.execute(sql`INSERT INTO sim_urans_requests(id,sim_job_id,continue_from_result_id,continue_from_result_attempt_id,state)
            VALUES(${continuation},${randomUUID()},${signedOwner!.result_id}::uuid,${signed!.attempt},'pending')`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/ownership|eligibility/i);
          await db.execute(sql`DELETE FROM sim_urans_requests WHERE id=${continuation}`);
          await db.execute(sql`INSERT INTO sim_urans_verify_queue(id,sim_job_id,precalc_result_id,precalc_result_attempt_id,latest_result_attempt_id,state,last_outcome)
            VALUES(${continuation},${randomUUID()},${signedOwner!.result_id}::uuid,${signed!.attempt},${signed!.attempt},'pending','continuation_pending')`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/ownership|eligibility/i);
          await db.execute(sql`DELETE FROM sim_urans_verify_queue WHERE id=${continuation}`);

          // A newly registered FK owner is not silently omitted when it is not
          // one of the source-owned read contracts enumerated by retention.
          await db.execute(sql`INSERT INTO rank_extra_reader VALUES(${id})`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/registered foreign owner references/i);
          await db.execute(sql`DELETE FROM rank_extra_reader WHERE source_job_id=${id}`);

          // Matching a known table name cannot turn a temporary/foreign schema
          // or a new column tuple into a public scientific association.
          // The compact temporary tables omit primary keys. Restore both unique
          // identities before the shadow table declares its foreign keys.
          await db.execute(sql`INSERT INTO result_classifications(result_id,state)
            VALUES(${signedOwner!.result_id}::uuid,'rejected')`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/registered foreign owner references/i);
          await db.execute(sql`DELETE FROM result_classifications`);
          await db.execute(sql`INSERT INTO result_classifications(result_attempt_id,state)
            VALUES(${signed!.attempt},'rejected')`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/registered foreign owner references/i);
          await db.execute(sql`DELETE FROM result_classifications`);
          await db.execute(sql`ALTER TABLE rank_extra_reader ADD unexpected_result_id uuid REFERENCES results(id)`);
          await db.execute(sql`INSERT INTO rank_extra_reader(unexpected_result_id) VALUES(${signedOwner!.result_id}::uuid)`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/registered foreign owner references/i);
          await db.execute(sql`DELETE FROM rank_extra_reader`);

        }
        const readerCatalogue = "rank-catalogue:"+randomUUID(), reportOwner = randomUUID();
        const registrations = terminalRankInventoryIndexes.find(spec => spec.table === "sim_jobs")!;
        if (scenario === "missing-indexes") {
          // Remove the real reverse indexes only for these refusal cases. Restore
          // the original indexes (and their snapshot visibility) by rollback.
          await db.execute(sql`SAVEPOINT rank_missing_indexes`);
          await db.execute(sql`DROP INDEX pg_temp.sim_jobs_rank_registrations_idx,
            pg_temp.rank_fixture_progressive_worker_reports_sim_job_id_idx`);
          const downloadsBeforeBoundedRefusal = downloads;
          await db.execute(sql`INSERT INTO sim_jobs(id,status,engine_job_id)
            SELECT gen_random_uuid(),'cancelled',${readerCatalogue} FROM generate_series(1,4097)`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/sim_jobs needs a reverse index/i);
          expect(downloads).toBe(downloadsBeforeBoundedRefusal);
          // The old id key has the right name and membership but competes with
          // the unfiltered primary key. It cannot prove the expression order.
          await db.execute(sql`CREATE INDEX sim_jobs_rank_registrations_idx ON pg_temp.sim_jobs(id)
            WHERE ${sql.raw(registrations.predicate)}`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/sim_jobs needs a reverse index/i);
          expect(downloads).toBe(downloadsBeforeBoundedRefusal);
          await db.execute(sql`DELETE FROM sim_jobs WHERE engine_job_id=${readerCatalogue}`);

          // Missing reverse indexes must stop before unrelated report payloads
          // are fetched; LIMIT after a JSON predicate would not bound that work.
          await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,report)
            SELECT ${reportOwner}::uuid,sequence,'{}'::jsonb FROM generate_series(1,4097) sequence`);
          const downloadsBeforeUnindexedReport = downloads;
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/progressive_worker_reports needs a reverse index/i);
          expect(downloads).toBe(downloadsBeforeUnindexedReport);
          await db.execute(sql`ROLLBACK TO SAVEPOINT rank_missing_indexes`);
          await db.execute(sql`RELEASE SAVEPOINT rank_missing_indexes`);

          // Even all-NULL values cannot prove absence for an over-budget,
          // unclassified FK owner. No speculative association index is trusted.
          await db.execute(sql`INSERT INTO rank_extra_reader(source_job_id)
            SELECT NULL::uuid FROM generate_series(1,4097)`);
          const downloadsBeforeUnknownOwner = downloads;
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/rank_extra_reader needs a reverse index/i);
          expect(downloads).toBe(downloadsBeforeUnknownOwner);
          await db.execute(sql`DELETE FROM rank_extra_reader`);

        }
        if (scenario === "indexed-catalogue" || scenario === "inventory-budgets" || scenario === "rank-apply")
          await prepareRankReferenceIndexes(db,"remaining");
        if (scenario === "indexed-catalogue") {
          // Prepared indexes must support a large unrelated catalogue without
          // loading whole jobs/reports or a JSON document to discover a path.
          // Keep the earlier missing-index refusals intact, then exercise the
          // actual PostgreSQL plans with the same 4097 unrelated owners.
          await db.execute(sql`INSERT INTO sim_jobs(id,status,engine_job_id,request_payload)
            SELECT gen_random_uuid(),'cancelled',${readerCatalogue},jsonb_build_object('provenance',${absoluteRank}::text)
            FROM generate_series(1,4097)`);
          await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,report)
            SELECT ${reportOwner}::uuid,sequence,jsonb_build_object('originalPath',${absoluteRank}::text,'log',repeat('history ',256))
            FROM generate_series(1,4097) sequence`);
          await db.execute(sql`INSERT INTO field_render_cache(id,result_id,storage_key,params)
            SELECT gen_random_uuid(),${foreignResult}::uuid,${foreignPath},jsonb_build_object('sourcePath',${absoluteRank}::text)
            FROM generate_series(1,4097)`);
          const provenanceArtifact = randomUUID(), provenanceBlob = randomUUID();
          await db.execute(sql`INSERT INTO solver_evidence_artifacts(id,kind,engine_job_id,storage_key,metadata)
            VALUES(${provenanceArtifact},'diagnostic',${foreignOwner},${foreignPath},
              jsonb_build_object('originalPath',${absoluteRank}::text,'archiveMember',${rankPrefixes[0]+"999/U"}::text))`);
          await db.execute(sql`INSERT INTO result_media_blobs(id,backend,object_key)
            VALUES(${provenanceBlob},'gcs',${absoluteRank})`);
          const boundedExecutor = Object.getPrototypeOf(db) as {execute:DB["execute"]};
          const boundedExecute = boundedExecutor.execute, boundedDialect = new PgDialect();
          const rankQueries: Array<{text:string;params:unknown[]}> = [];
          type RankReadPlan = {"Node Type":string;"Relation Name"?:string;"Index Name"?:string;"Index Cond"?:string;Filter?:string;Plans?:RankReadPlan[]};
          const rankPlans: Array<{text:string;plan:RankReadPlan | undefined}> = [];
          let refusedPlan: {Plan?:RankReadPlan} | undefined;
          let targetPredicate = "";
          const boundedSpy = vi.spyOn(boundedExecutor,"execute");
          boundedSpy.mockImplementation((async function(this:DB,query:Parameters<DB["execute"]>[0]) {
            const compiled = typeof query === "string" ? {sql:query,params:[]} : boundedDialect.sqlToQuery(query.getSQL());
            if (compiled.sql.includes("r.ctid::text")) rankQueries.push({text:compiled.sql,params:compiled.params});
            const result = await boundedExecute.call(this,query);
            if (compiled.sql.startsWith("EXPLAIN (FORMAT JSON)")) {
              const [explained] = result as unknown as Array<{"QUERY PLAN":Array<{Plan?:RankReadPlan}>}>;
              rankPlans.push({text:compiled.sql,plan:explained?.["QUERY PLAN"]?.[0]?.Plan});
              if (refusedPlan && compiled.sql.includes(targetPredicate)) return [{"QUERY PLAN":[refusedPlan]}];
            }
            return result;
          }) as DB["execute"]);
          try {
            const downloadsBeforeIndexedRead = downloads;
            expect(await closedProgressiveJob(db,backend,id,{...rankPinned,inspect:true}).catch(error => {
              throw new Error(`${error.message}; last PostgreSQL rank plan: ${JSON.stringify(rankPlans.at(-1))}`,{cause:error});
            }))
              .toMatchObject({terminalRanks:true,settled:false,scientificSha256:rankProof.scientificSha256,mediaSha256:rankProof.mediaSha256});
            expect(downloads).toBe(downloadsBeforeIndexedRead + 1);
            expect(rankPlans.length).toBeGreaterThan(0);
            const inventories = new Set<string>();
            for (const observed of rankPlans) {
              const inventory = terminalRankInventoryIndexes.find(spec =>
                observed.text.includes(`FROM "${spec.table}" r WHERE ${spec.predicate}`));
              const table = inventory?.table ?? ["sim_jobs","progressive_worker_reports","field_render_cache"]
                .find(table => observed.text.includes(`FROM "${table}" r`));
              if (!table) continue;
              expect(observed.plan?.["Node Type"],observed.text).toBe("Limit");
              expect(observed.plan?.Plans,observed.text).toHaveLength(1);
              const scan = observed.plan?.Plans?.[0];
              expect(["Index Scan","Index Only Scan"],JSON.stringify(observed)).toContain(scan?.["Node Type"]);
              expect(scan?.["Relation Name"],observed.text).toBe(table);
              expect(scan?.Filter,observed.text).toBeUndefined();
              expect(scan?.Plans ?? [],observed.text).toEqual([]);
              if (inventory) {
                expect(observed.text).toContain(`ORDER BY ${inventory.key} LIMIT`);
                expect(scan?.["Index Name"],JSON.stringify(observed)).toBe(inventory.name);
                inventories.add(inventory.name);
              } else expect(scan?.["Index Cond"],observed.text).toMatch(/\S/);
            }
            expect(inventories).toEqual(new Set(terminalRankInventoryIndexes.map(spec => spec.name)));
            expect(rankQueries.some(query => query.text.includes('FROM "sim_jobs" r') && query.params.includes(4097))).toBe(true);
            expect(rankQueries.some(query => query.text.includes('FROM "progressive_worker_reports" r') && query.params.includes(4097))).toBe(true);
            expect(rankQueries.some(query => query.text.includes('FROM "field_render_cache" r') && query.params.includes(4097))).toBe(true);
            expect(rankQueries.every(query => !/to_jsonb\(r\)|r\.\*|r\."(?:request_payload|report|params)"/.test(query.text))).toBe(true);
            expect(rankApplied).toBe(0);
            // A real prepared catalogue cannot excuse an incomplete, filtered,
            // wrong-index or bitmap plan. All must refuse in preflight, before
            // cold evidence is downloaded or native removal can be attempted.
            const limited = (scan: RankReadPlan) => ({Plan:{"Node Type":"Limit",Plans:[scan]}});
            const primary = {"Node Type":"Index Scan","Relation Name":"sim_jobs","Index Name":"sim_jobs_pkey"};
            const keyed = {...primary,"Index Cond":"id = $1"};
            const refusedPlans: Array<{Plan?:RankReadPlan}> = [
              {},
              {Plan:{"Node Type":"Limit",Plans:[]}},
              {Plan:keyed},
              limited({...keyed,"Node Type":"Seq Scan"}),
              limited({...keyed,Filter:"strip_report IS NOT NULL"}),
              limited(primary),
              limited({...keyed,"Index Name":"unreviewed_index"}),
              limited({...keyed,"Relation Name":"other_jobs"}),
              limited({"Node Type":"Bitmap Heap Scan",Plans:[{...keyed,"Node Type":"Bitmap Index Scan"}]}),
              limited({"Node Type":"Sort",Plans:[keyed]}),
            ];
            for (const candidate of refusedPlans) {
              refusedPlan = candidate;
              const beforeRefusal = downloads;
              const queriesBeforeRefusal = rankQueries.length;
              await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/sim_jobs needs a reverse index/i);
              expect(downloads,JSON.stringify(candidate)).toBe(beforeRefusal);
              expect(rankQueries.slice(queriesBeforeRefusal).map(query => query.text.startsWith("EXPLAIN (FORMAT JSON)")))
                .toEqual([true]);
            }
            // Let the real single-job lookup through, then replay the filtered
            // primary-key plan from the registration query with a large heap.
            targetPredicate = registrations.predicate;
            refusedPlan = limited({...primary,Filter:targetPredicate});
            const beforeFiltered = downloads, queriesBeforeFiltered = rankQueries.length;
            await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/sim_jobs needs a reverse index/i);
            expect(downloads).toBe(beforeFiltered);
            expect(rankQueries.slice(queriesBeforeFiltered).filter(query => query.text.includes(targetPredicate))
              .map(query => query.text.startsWith("EXPLAIN (FORMAT JSON)"))).toEqual([true]);
            refusedPlan = undefined;
          } finally {
            boundedSpy.mockRestore();
            await db.execute(sql`DELETE FROM field_render_cache WHERE result_id=${foreignResult}::uuid`);
            await db.execute(sql`DELETE FROM progressive_worker_reports WHERE sim_job_id=${reportOwner}`);
            await db.execute(sql`DELETE FROM sim_jobs WHERE engine_job_id=${readerCatalogue}`);
            await db.execute(sql`DELETE FROM solver_evidence_artifacts WHERE id=${provenanceArtifact}`);
            await db.execute(sql`DELETE FROM result_media_blobs WHERE id=${provenanceBlob}`);
          }

        }
        if (scenario === "inventory-budgets") {
          // A valid but differently filtered index cannot borrow the reviewed
          // partial-index proof. Stale statistics cannot make a large heap small.
          const renderIndex = terminalRankInventoryIndexes.find(spec => spec.table === "field_render_cache")!;
          await db.execute(sql`DROP INDEX pg_temp.field_render_cache_rank_read_path_idx`);
          await db.execute(sql`CREATE INDEX field_render_cache_rank_read_path_idx ON pg_temp.field_render_cache ((${sql.raw(renderIndex.key)}))
            WHERE storage_key ~ 'processor'`);
          await db.execute(sql`INSERT INTO field_render_cache(id,storage_key)
            SELECT gen_random_uuid(),${foreignPath} FROM generate_series(1,4097)`);
          const downloadsBeforeWrongIndex = downloads;
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/field_render_cache needs a reverse index/i);
          expect(downloads).toBe(downloadsBeforeWrongIndex);
          await db.execute(sql`DELETE FROM field_render_cache WHERE storage_key=${foreignPath}`);
          await db.execute(sql`DROP INDEX pg_temp.field_render_cache_rank_read_path_idx`);
          await db.execute(sql`CREATE INDEX field_render_cache_rank_read_path_idx ON pg_temp.field_render_cache ((${sql.raw(renderIndex.key)}))
            WHERE ${sql.raw(renderIndex.predicate)}`);

          const budgetPath = `jobs/${foreignOwner}/cases/foil/transient_a0/processor7/0/U`;
          await db.execute(sql`INSERT INTO field_render_cache(id,storage_key)
            SELECT gen_random_uuid(),${budgetPath} FROM generate_series(1,4097)`);
          const downloadsBeforeInventoryLimit = downloads;
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/bounded field_render_cache inventory/i);
          expect(downloads).toBe(downloadsBeforeInventoryLimit);
          await db.execute(sql`DELETE FROM field_render_cache WHERE storage_key=${budgetPath}`);
          const hugeReader = randomUUID();
          await db.execute(sql`INSERT INTO field_render_cache(id,engine_url)
            VALUES(${hugeReader},'https://engine.example/processor/'||repeat('retained/',2*1024*1024))`);
          const downloadsBeforeByteLimit = downloads;
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/bounded field_render_cache path evidence budget/i);
          expect(downloads).toBe(downloadsBeforeByteLimit);
          await db.execute(sql`DELETE FROM field_render_cache WHERE id=${hugeReader}`);

        }
        if (scenario === "rank-races") {
          // A FK discovered in the catalogue must still resolve to that exact
          // relation when used. Renaming it between those steps is uncertainty,
          // even though the newly named, empty relation has no matching rows.
          await db.execute(sql`CREATE TEMP TABLE rank_stale_reader(source_job_id uuid REFERENCES sim_jobs(id)) ON COMMIT DROP`);
          const staleExecutor = Object.getPrototypeOf(db) as {execute:DB["execute"]};
          const staleExecute = staleExecutor.execute, staleDialect = new PgDialect();
          let renamedForeignOwner = false;
          const staleSpy = vi.spyOn(staleExecutor,"execute");
          staleSpy.mockImplementation((async function(this:DB,query:Parameters<DB["execute"]>[0]) {
            const compiled = typeof query === "string" ? {sql:query,params:[]} : staleDialect.sqlToQuery(query.getSQL());
            if (!renamedForeignOwner && compiled.sql.includes(" AS same") && compiled.params.includes("rank_stale_reader")) {
              renamedForeignOwner = true;
              await staleExecute.call(this,sql`ALTER TABLE rank_stale_reader RENAME TO rank_stale_reader_changed`);
            }
            return staleExecute.call(this,query);
          }) as DB["execute"]);
          try {
            await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/unresolved foreign owner relation/i);
            expect(renamedForeignOwner).toBe(true);
          } finally {
            staleSpy.mockRestore();
            if (renamedForeignOwner) {
              // A failed ownership probe can roll the simulated rename back
              // with its savepoint. Never mask that result with a second rename.
              const [table] = await db.execute(sql`SELECT
                to_regclass('pg_temp.rank_stale_reader') IS NOT NULL AS original,
                to_regclass('pg_temp.rank_stale_reader_changed') IS NOT NULL AS changed`);
              expect([table.original, table.changed].filter(Boolean)).toHaveLength(1);
              if (table.changed)
                await db.execute(sql`ALTER TABLE pg_temp.rank_stale_reader_changed RENAME TO rank_stale_reader`);
            }
          }

          duringRankPreview = async () => {
            duringRankPreview = undefined;
            await db.execute(sql`INSERT INTO solver_evidence_artifacts(id,kind,storage_key,metadata)
              VALUES(${randomUUID()},'manifest',${absoluteRank},'{}'::jsonb)`);
          };
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/references/i);
          await db.execute(sql`DELETE FROM solver_evidence_artifacts WHERE storage_key=${absoluteRank}`);

          // Change an exact dependency after discovery but before its row lock.
          // Updating the row changes its tuple identity; a partial lock/read must
          // fail, even though the earlier ordinary and rank previews passed.
          const raceArtifact = randomUUID();
          await db.execute(sql`INSERT INTO solver_evidence_artifacts(id,kind,engine_job_id,storage_key,metadata)
            VALUES(${raceArtifact},'diagnostic',${id},${`jobs/${id}/cases/foil/a0/lock-probe.json`},'{}'::jsonb)`);
          const executor = Object.getPrototypeOf(db) as {execute: DB["execute"]};
          const originalExecute = executor.execute;
          const dialect = new PgDialect();
          let changedAtLock = false;
          const executeSpy = vi.spyOn(executor,"execute");
          executeSpy.mockImplementation((async function(this: DB, query: Parameters<DB["execute"]>[0]) {
            const text = typeof query === "string" ? query : dialect.sqlToQuery(query.getSQL()).sql;
            if (!changedAtLock && text.includes('FROM "solver_evidence_artifacts" r WHERE r.ctid IN') && text.includes("FOR UPDATE OF r")) {
              changedAtLock = true;
              await originalExecute.call(this,sql`UPDATE solver_evidence_artifacts SET storage_key=${absoluteRank} WHERE id=${raceArtifact}`);
            }
            return originalExecute.call(this,query);
          }) as DB["execute"]);
          try {
            await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/references changed during readback|references changed during lock recheck/i);
            expect(changedAtLock).toBe(true);
          } finally {
            executeSpy.mockRestore();
            await db.execute(sql`DELETE FROM solver_evidence_artifacts WHERE id=${raceArtifact}`);
          }
          // A newly registered reader after native preview still fences apply.
          duringRankPreview = async () => {
            duringRankPreview = undefined;
            await db.execute(sql`UPDATE sim_jobs SET strip_report=strip_report||'{"processorRegistered":true}'::jsonb WHERE id=${id}`);
          };
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/registered processor|shared reader/i);
          await restoreReport();
          duringRankPreview = async () => {
            duringRankPreview = undefined;
            await db.execute(sql`INSERT INTO progressive_worker_evidence_delivery_claims
              (sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
              VALUES(${id},1,${signed!.attempt},${sha(signed!.attempt)},${randomUUID()},clock_timestamp()+interval '10 minutes')`);
          };
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/ownership.*eligibility changed/i);
          await db.execute(sql`DELETE FROM progressive_worker_evidence_delivery_claims WHERE sim_job_id=${id}`);
          await db.execute(sql`UPDATE sim_jobs SET status='running' WHERE id=${id}`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/active ownership/i);
          await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${id}`);
          await db.execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()},ingest_lease_expires_at=clock_timestamp()+interval '10 minutes' WHERE id=${id}`);
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/active ownership/i);
          await db.execute(sql`UPDATE sim_jobs SET ingest_lease_token=NULL,ingest_lease_expires_at=NULL WHERE id=${id}`);
          resumeOnDownload = true;
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/active ownership/i);
          resumeOnDownload = false; hubState = "cancelled";
          duringRankDownload = async () => {
            duringRankDownload = undefined;
            await db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${randomUUID()}`);
          };
          await noRemoval(closedProgressiveJob(db,backend,id,rankPinned),/registered|owner/i);
          await db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${solver}`);
          expect(await scientificRows()).toEqual(scientificBefore);
        }
        if (scenario === "rank-apply") {
          const downloadsBeforeApply = downloads;
          commandStartedAt = Date.now();
          rankSteps.length = 0;
          const finalExecutor = Object.getPrototypeOf(db) as {execute:DB["execute"]};
          const finalExecute = finalExecutor.execute, finalDialect = new PgDialect();
          const tableFences: string[] = [], rowFences: string[] = [];
          const finalSpy = vi.spyOn(finalExecutor,"execute");
          finalSpy.mockImplementation((async function(this:DB,query:Parameters<DB["execute"]>[0]) {
            const text = typeof query === "string" ? query : finalDialect.sqlToQuery(query.getSQL()).sql;
            if (text.startsWith("LOCK TABLE")) tableFences.push(text);
            if (text.includes("FOR UPDATE OF r")) rowFences.push(text);
            return finalExecute.call(this,query);
          }) as DB["execute"]);
          let rankDone: Awaited<ReturnType<typeof closedProgressiveJob>>;
          try {
            rankDone = await closedProgressiveJob(db,backend,id,rankPinned);
          } finally { finalSpy.mockRestore(); }
          expect(tableFences.length).toBeGreaterThan(0);
          expect(tableFences.every(text => text.endsWith("IN SHARE MODE NOWAIT"))).toBe(true);
          for (const inert of ["progressive_worker_reports","force_history","solver_history_archives",
            "result_history_archives","solver_evidence_artifact_members","rank_extra_reader","result_classifications"])
            expect(tableFences.every(text => !text.includes(`"${inert}"`)),inert).toBe(true);
          expect(rowFences.length).toBeGreaterThan(0);
          expect(rowFences.every(text => text.includes("r.ctid IN (") && text.includes("FOR UPDATE OF r NOWAIT"))).toBe(true);
          expect(rowFences.every(text => !/FROM "(?:force_history|solver_history_archives|result_history_archives)"/.test(text))).toBe(true);
          expect(rankDone).toMatchObject({terminalRanks:true,siblingPlanSha256:preview.plan.plan,settled:true,
            plan:{plan:rankProof.plan.plan,state:"reclaimed",status:"reclaimed",replayed:false,remainingFiles:0,
              plannedAllocatedBytes:16384,unlinkedAllocatedBytesThisRun:16384,preservedSolver:{directory}},
            points:after.points,scientificSha256:after.scientificSha256,mediaSha256:after.mediaSha256});
          expect(rankSteps).toEqual(["ordinary-replay","rank-preview","rank-apply"]);
          expect(downloads).toBeGreaterThan(downloadsBeforeApply);
          expect(rankApplied).toBe(1);
          expect(applied).toBe(1);
          const [rankJob] = await db.execute(sql`SELECT to_jsonb(j)-'strip_report' AS job,strip_report FROM sim_jobs j WHERE id=${id}`);
          const report = rankJob!.strip_report as Record<string, unknown>;
          const {closedTerminalRankScratch:rankReceipt,...unchangedReport} = report;
          expect(rankJob!.job).toEqual(originalJob!.job);
          expect(unchangedReport).toEqual(originalReport);
          expect(rankReceipt).toMatchObject({complete:true,planSha256:rankProof.plan.plan,siblingPlanSha256:preview.plan.plan,
            scientificSha256:after.scientificSha256,mediaSha256:after.mediaSha256,preservedSolver:{directory},
            registeredTerminalPromise:after.registeredTerminalPromise,registeredTerminalPromiseSha256:after.registeredTerminalPromiseSha256});
          expect((rankReceipt as Record<string, unknown>).preservedSolver).toEqual({directory});
          rankPostcheck = false;
          await expect(closedProgressiveJob(db,backend,id,{...rankPinned,inspect:true,verifyCompleted:true})).rejects.toThrow(/completion receipt|post-check/i);
          await expect(closedProgressiveJob(db,backend,id,rankPinned)).rejects.toThrow(/exact terminal-rank completion receipt/);
          expect(rankApplied).toBe(1);
          rankPostcheck = true;
          rankSteps.length = 0;
          const verifiedRanks = await closedProgressiveJob(db,backend,id,{...rankPinned,inspect:true,verifyCompleted:true});
          expect(verifiedRanks).toMatchObject({terminalRanks:true,settled:false,
            plan:{plan:rankProof.plan.plan,state:"planned",replayed:true,remainingFiles:0,plannedAllocatedBytes:16384},
            points:after.points,scientificSha256:after.scientificSha256,mediaSha256:after.mediaSha256});
          expect(verifiedRanks.plan).not.toHaveProperty("unlinkedAllocatedBytesThisRun");
          expect(rankSteps).toEqual(["ordinary-replay","rank-preview"]);
          expect(rankApplied).toBe(1);
          expect(applied).toBe(1);
          expect(await scientificRows()).toEqual(scientificBefore);
          expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report).toEqual(report);
        }
        if (scenario !== "rank-apply") {
          expect(rankApplied).toBe(0);
          expect(applied).toBe(1);
          expect(await scientificRows()).toEqual(scientificBefore);
          expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report).toEqual(originalReport);
        }
      }
    } finally {
      fetcher.mockRestore();
      if (originalRole === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
      else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = originalRole;
    }
  });
},30000);

it.each([
  {status:"failed",title:"releases post-close ranks only after the completed ordinary receipt and indexed read stay unchanged"},
  {status:"done",title:"rejects post-close ranks when the original signed URANS attempt was marked done"},
])("$title", async ({status}) => {
  await client.db.transaction(async (transaction: unknown) => {
    const db = transaction as unknown as DB;
    for (const definition of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
    await db.execute(sql`ALTER TABLE sync_sweep_promises ADD status text`);
    await db.execute(sql`ALTER TABLE sync_api_settings ADD remote_solver_transfer_paused boolean DEFAULT false`);
    for (const table of ["progressive_worker_evidence_delivery_claims","solver_evidence_blobs","solver_evidence_archives",
      "solver_evidence_artifact_members","solver_evidence_orphan_quarantines","solver_evidence_incomplete_quarantines",
      "force_history","solver_history_archives","result_history_archives","attempt_evidence_archives",
      "attempt_evidence_storage_events","attempt_evidence_history_projections","result_history_subtree_refs",
      "result_media_recovery_receipts","progressive_historical_raw_archives","progressive_cfd_budget_extensions",
      "result_media_repairs","result_interpretation_recovery_actions","legacy_urans_archive_gap_recovery_actions",
      "progressive_cfd_recovery_plans","progressive_cfd_units","progressive_work","progressive_generations",
      "calculation_epochs","sim_campaigns"])
      await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} (LIKE public.${sql.identifier(table)}) ON COMMIT DROP`);
    await insertWorkerSettings(db);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver},'cancelled')`);
    const id = randomUUID();
    const [point] = await fixture(db, id, 1);
    await prepareRankReferenceTables(db);
    await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${id}`);
    await db.execute(sql`UPDATE result_attempts SET regime='urans',status=${status},aoa_deg=0,cl=0.43,cd=0.018,cm=-0.03,
      evidence_payload='{"force_history":{"t":[0.01,0.02],"cl":[0.42,0.43],"cd":[0.02,0.018]}}'::jsonb WHERE id=${point!.attempt}`);

    const ordinaryPlan = sha("completed ordinary plan");
    const rankPlan = sha("post-close rank plan");
    const ordinaryPath = "cases/foil/a0/log.pimpleFoam";
    const rankPrefix = "cases/foil/transient_a0/processor0/";
    const rankPaths = [rankPrefix + "0.01/U",rankPrefix + "0.01/p"];
    const rankAllocation = {fileAllocatedBytes:8192,netAttributedAllocatedBytes:4096,filesystemFreeDelta:-4096};
    let interrupted = false;
    let rankFault: "plan" | "mixed" | "missing-replay" | "stale-replay" | undefined;
    let rankApplied = 0, ordinaryReads = 0;
    const backend: ClosedProgressiveBackend = {
      async reclaimClosedProgressiveFiles(job, manifests, expected, readbacks) {
        ordinaryReads++;
        expect(job).toBe(id);
        expect(manifests).toHaveLength(1);
        expect(manifests[0]).toMatchObject({directory:"cases/foil/a0/evidence",regime:"urans",keepMedia:[]});
        expect(expected).toBeUndefined();
        expect(readbacks ?? []).toEqual([]);
        return {job_id:job,state:"planned",replayed:true,plan:ordinaryPlan,files:1,bytes:64,
          mediaFiles:[],workingPaths:[ordinaryPath]};
      },
      async reclaimClosedPostCloseRankScratch(job, manifests, expected, readbacks) {
        expect(job).toBe(id);
        expect(manifests).toHaveLength(1);
        expect(manifests[0]).toMatchObject({directory:"cases/foil/a0/evidence",regime:"urans",keepMedia:[]});
        const complete = rankApplied > 0;
        const replayed = rankFault !== "stale-replay" && (interrupted || complete);
        const remaining = complete ? 0 : interrupted ? 1 : rankPaths.length;
        if (expected !== undefined) {
          expect(expected).toBe(rankPlan);
          expect(readbacks).toHaveLength(1);
          rankApplied++;
        } else {
          expect(readbacks ?? []).toEqual([]);
        }
        const plan = rankFault === "plan" ? sha("different post-close rank plan") : rankPlan;
        return {version:2,purpose:"closed-hz-post-close-rank-scratch-v1",job_id:job,
          state:expected !== undefined ? "reclaimed" : "planned",status:expected !== undefined ? "reclaimed" : "planned",
          ...(rankFault === "missing-replay" ? {} : {replayed}),plan,ordinaryPlanSha256:ordinaryPlan,files:rankPaths.length,bytes:32,
          plannedAllocatedBytes:8192,remainingFiles:expected !== undefined ? 0 : remaining,
          ...(expected !== undefined && !complete ? {allocation:rankAllocation,unlinkedAllocatedBytesThisRun:4096 * remaining} : {}),
          ...(rankFault === "mixed" ? {siblingPlanSha256:sha("other sibling")} : {}),
          rankScratchPaths:[rankPrefix],workingPaths:rankPaths,workingPathsSha256:sha(JSON.stringify(rankPaths))};
      },
    };
    const fetcher = vi.spyOn(globalThis,"fetch").mockImplementation(async (input: unknown) => {
      const owner = checkpointOwnerResponse(input);
      if (owner) return owner;
      expect(new URL(String(input)).pathname).toBe(`/api/sync/v1/evidence-uploads/${point!.upload}/download`);
      return new Response(point!.upload,{headers:{"content-type":"application/zstd",
        "content-length":String(point!.upload.length),"x-content-sha256":point!.remote.storedSha256,
        "x-gcs-generation":point!.remote.generation}});
    });
    try {
      const base = {now:clock,ageMs:1,timeoutMs:3000,keepMedia:true};
      const first = await closedProgressiveJob(db,backend,id,{...base,inspect:true});
      expect(first.plan.plan).toBe(ordinaryPlan);
      if (!first.mediaSha256) throw new Error("Missing ordinary keep-media proof");
      expect(first.points).toEqual([expect.objectContaining({attemptId:point!.attempt,regime:"urans",status})]);
      const indexed = {version:1,plan:ordinaryPlan,filesSha256:sha("indexed files"),workerInstance:randomUUID(),
        assignment:sha("indexed assignment"),files:first.plan.files,bytes:first.plan.bytes,
        sources:[{upload:point!.upload,directory:"cases/foil/a0/evidence",generation:point!.remote.generation,
          manifest:point!.remote.manifestSha256}]};
      const saved = {complete:true,outcome:"duplicate-files",planSha256:ordinaryPlan,scientificSha256:first.scientificSha256,
        mediaSha256:first.mediaSha256,files:first.plan.files,bytes:first.plan.bytes,verifiedArchives:first.readbacks.length};
      await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify({closedProgressiveFiles:saved,closedWorkingFileRead:indexed})}::jsonb WHERE id=${id}`);
      const options = {...base,postCloseRanks:true,ordinaryPlan};
      const snapshot = async () => {
        const [row] = await db.execute<{job: Record<string, unknown>; strip_report: {
          closedProgressiveFiles: typeof saved; closedWorkingFileRead: typeof indexed; closedPostCloseRankScratch?: unknown;
        }}>(sql`SELECT to_jsonb(j)-'strip_report' AS job,strip_report FROM sim_jobs j WHERE id=${id}`);
        if (!row) throw new Error("Missing post-close fixture job");
        return row;
      };
      const before = await snapshot();
      expect(before.strip_report).toEqual({closedProgressiveFiles:saved,closedWorkingFileRead:indexed});
      if (status === "done") {
        // A matching ordinary proof must still fail the separate URANS eligibility check.
        await expect(closedProgressiveJob(db,backend,id,{...options,inspect:true})).rejects.toThrow(
          /^Post-close ranks require every signed ordinary point to be a failed URANS result$/);
        expect(rankApplied).toBe(0);
        expect(await snapshot()).toEqual(before);
        return;
      }
      const proof = await closedProgressiveJob(db,backend,id,{...options,inspect:true});
      expect(proof).toMatchObject({postCloseRanks:true,ordinaryPlanSha256:ordinaryPlan,settled:false,
        plan:{plan:rankPlan,ordinaryPlanSha256:ordinaryPlan,state:"planned",replayed:false,
          plannedAllocatedBytes:8192,remainingFiles:rankPaths.length}});
      expect(proof).not.toHaveProperty("siblingPlanSha256");
      expect(proof.plan).not.toHaveProperty("preservedSolver");
      expect(await snapshot()).toEqual(before);
      const pinned = {...options,expectedPlan:rankPlan,expectedScientificSha256:first.scientificSha256,expectedMediaSha256:first.mediaSha256};
      const readCount = ordinaryReads;
      const wrongPins = [
        {expectedScientificSha256:sha("foreign science")},
        {expectedMediaSha256:sha("foreign media")},
        {expectedScientificSha256:first.mediaSha256,expectedMediaSha256:first.scientificSha256},
      ];
      for (const override of wrongPins) {
        for (const request of [{...options,inspect:true},pinned])
          await expect(closedProgressiveJob(db,backend,id,{...request,...override}))
            .rejects.toThrow(/^Post-close rank scientific or media proof differs from the original ordinary receipt$/);
      }
      for (const override of [{expectedPlan:undefined},{expectedScientificSha256:undefined},{expectedMediaSha256:undefined}])
        await expect(closedProgressiveJob(db,backend,id,{...pinned,...override})).rejects.toThrow(/exact pinned proof/);
      for (const override of [{ordinaryPlan:undefined},{keepMedia:false},{preserveSolver:"cases/foil/transient_a1"},
        {expectedRestoreSha256:sha("other restore")},{expectedRegisteredStopSha256:sha("other stop")}])
        await expect(closedProgressiveJob(db,backend,id,{...pinned,...override})).rejects.toThrow(/explicit keep-media ordinary plan scope/);
      await expect(closedProgressiveJob(db,backend,id,{...pinned,terminalRanks:true})).rejects.toThrow(/Invalid explicit post-close-rank scope/);
      await expect(closedProgressiveJob(db,backend,id,{...pinned,ordinaryPlan:rankPlan,expectedPlan:ordinaryPlan}))
        .rejects.toThrow(/intact exact completed ordinary receipt/);
      expect(ordinaryReads).toBe(readCount);
      expect(rankApplied).toBe(0);
      expect(await snapshot()).toEqual(before);

      const ordinaryVerify = {...base,inspect:true,verifyCompleted:true,expectedPlan:ordinaryPlan,
        expectedScientificSha256:first.scientificSha256,expectedMediaSha256:first.mediaSha256};
      for (const field of ["scientificSha256","mediaSha256","planSha256"]) {
        const path = sql`ARRAY['closedProgressiveFiles',${field}]::text[]`;
        for (const missing of [true,false]) {
          const change = missing ? sql`strip_report #- ${path}` :
            sql`jsonb_set(strip_report,${path},to_jsonb(${sha("stale " + field)}::text))`;
          await db.execute(sql`UPDATE sim_jobs SET strip_report=${change} WHERE id=${id}`);
          const stale = await snapshot();
          await expect(closedProgressiveJob(db,backend,id,ordinaryVerify)).rejects.toThrow(
            field === "planSha256" ? /active ownership/ : /Completed scientific or media evidence differs from the pinned proof/);
          await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(
            missing || field === "planSha256" ? /intact exact completed ordinary receipt/ : /original ordinary receipt/);
          if (missing && field === "scientificSha256")
            await expect(registerClosedWorkingFileRead(db,backend,id,ordinaryPlan,AbortSignal.timeout(30000)))
              .rejects.toThrow(/Incomplete ordinary working-file evidence identity/);
          expect(ordinaryReads).toBe(readCount);
          expect(rankApplied).toBe(0);
          expect(await snapshot()).toEqual(stale);
          await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(before.strip_report)}::jsonb WHERE id=${id}`);
        }
      }
      await expect(closedProgressiveJob(db,backend,id,{...pinned,expectedPlan:ordinaryPlan})).rejects.toThrow(/rank plan differs/);
      for (const fault of ["mixed","missing-replay"] as const) {
        rankFault = fault;
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/Invalid post-close rank scratch plan/);
      }
      rankFault = undefined;
      expect(rankApplied).toBe(0);
      expect(await snapshot()).toEqual(before);

      await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(strip_report,'{closedWorkingFileRead,files}','999'::jsonb) WHERE id=${id}`);
      await expect(closedProgressiveJob(db,backend,id,{...options,inspect:true})).rejects.toThrow(/indexed working-file read/);
      await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(before.strip_report)}::jsonb WHERE id=${id}`);

      // Changing either status or coefficients after the receipt was pinned
      // must fail the science replay before rank eligibility is considered.
      for (const change of [sql`status='done'`,sql`cl=1`]) {
        await db.execute(sql`UPDATE result_attempts SET ${change} WHERE id=${point!.attempt}`);
        await expect(closedProgressiveJob(db,backend,id,{...options,inspect:true})).rejects.toThrow(
          /^Scientific point evidence differs from the pinned proof$/);
        expect(rankApplied).toBe(0);
        expect(await snapshot()).toEqual(before);
        await db.execute(sql`UPDATE result_attempts SET status='failed',cl=0.43 WHERE id=${point!.attempt}`);
      }

      rankFault = "plan";
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/rank plan differs/);
      expect(rankApplied).toBe(0);
      rankFault = undefined;
      await db.execute(sql`UPDATE sim_jobs SET status='running' WHERE id=${id}`);
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/ownership|eligibility/);
      await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${id}`);
      const reference = `jobs/${id}/${rankPrefix}foreign/U`;
      await db.execute(sql`INSERT INTO field_render_cache(storage_key) VALUES(${reference})`);
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/references/);
      await db.execute(sql`DELETE FROM field_render_cache WHERE storage_key=${reference}`);

      // The native journal already owns one unlink. Only the second file is removed this run.
      interrupted = true;
      const settled = await closedProgressiveJob(db,backend,id,pinned);
      expect(settled).toMatchObject({postCloseRanks:true,ordinaryPlanSha256:ordinaryPlan,settled:true,allocation:rankAllocation,
        plan:{plan:rankPlan,ordinaryPlanSha256:ordinaryPlan,state:"reclaimed",status:"reclaimed",replayed:true,
          remainingFiles:0,plannedAllocatedBytes:8192,unlinkedAllocatedBytesThisRun:4096,allocation:rankAllocation}});
      expect(rankApplied).toBe(1);
      const after = await snapshot();
      expect(after.job).toEqual(before.job);
      expect(after.strip_report.closedProgressiveFiles).toEqual(before.strip_report.closedProgressiveFiles);
      expect(after.strip_report.closedWorkingFileRead).toEqual(before.strip_report.closedWorkingFileRead);
      expect(after.strip_report.closedPostCloseRankScratch).toMatchObject({complete:true,outcome:"post-close-rank-scratch",
        planSha256:rankPlan,ordinaryPlanSha256:ordinaryPlan,workingReadSha256:sha(canonicalAnalysisJson(indexed)),
        scientificSha256:first.scientificSha256,mediaSha256:first.mediaSha256,plannedAllocatedBytes:8192});
      expect(after.strip_report.closedPostCloseRankScratch).not.toHaveProperty("unlinkedAllocatedBytesThisRun");

      for (const override of wrongPins)
        await expect(closedProgressiveJob(db,backend,id,{...pinned,...override,inspect:true,verifyCompleted:true}))
          .rejects.toThrow(/original ordinary receipt/);
      rankFault = "stale-replay";
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/exact post-close rank completion receipt/);
      rankFault = undefined;
      expect(rankApplied).toBe(1);
      expect(await snapshot()).toEqual(after);
      for (const change of [
        sql`jsonb_set(strip_report,'{closedPostCloseRankScratch,planSha256}',to_jsonb(${sha("stale rank plan")}::text))`,
        sql`strip_report #- '{closedPostCloseRankScratch,ordinaryPlanSha256}'`,
        sql`jsonb_set(strip_report,'{closedPostCloseRankScratch,siblingPlanSha256}',to_jsonb(${ordinaryPlan}::text))`,
        sql`jsonb_set(strip_report,'{closedWorkingFileRead,filesSha256}',to_jsonb(${sha("another working read")}::text))`,
      ]) {
        await db.execute(sql`UPDATE sim_jobs SET strip_report=${change} WHERE id=${id}`);
        const stale = await snapshot();
        await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/different post-close rank receipt/);
        expect(rankApplied).toBe(1);
        expect(await snapshot()).toEqual(stale);
        await db.execute(sql`UPDATE sim_jobs SET strip_report=${JSON.stringify(after.strip_report)}::jsonb WHERE id=${id}`);
      }
      const verified = await closedProgressiveJob(db,backend,id,{...pinned,inspect:true,verifyCompleted:true});
      expect(verified).toMatchObject({postCloseRanks:true,ordinaryPlanSha256:ordinaryPlan,settled:false,
        plan:{plan:rankPlan,state:"planned",replayed:true,remainingFiles:0,plannedAllocatedBytes:8192}});
      expect(verified.plan).not.toHaveProperty("unlinkedAllocatedBytesThisRun");
      expect(verified).not.toHaveProperty("siblingPlanSha256");
      const planOnly = await closedProgressiveJob(db,backend,id,{...options,expectedPlan:rankPlan,inspect:true,verifyCompleted:true});
      expect(planOnly).toMatchObject({settled:false,plan:verified.plan,scientificSha256:first.scientificSha256,mediaSha256:first.mediaSha256});
      expect(rankApplied).toBe(1);
      const repeated = await closedProgressiveJob(db,backend,id,pinned);
      expect(repeated).toMatchObject({settled:true,plan:{state:"reclaimed",status:"reclaimed",replayed:true,
        plan:rankPlan,ordinaryPlanSha256:ordinaryPlan,remainingFiles:0,plannedAllocatedBytes:8192}});
      expect(repeated.plan).not.toHaveProperty("unlinkedAllocatedBytesThisRun");
      expect(repeated.plan).not.toHaveProperty("allocation");
      expect(rankApplied).toBe(2);
      expect((await db.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}`))[0]!.strip_report).toEqual(after.strip_report);
    } finally {
      fetcher.mockRestore();
    }
  });
},30000);

it("reschedules only one deferred point after an exact registered read, preserving concurrent claims", async () => {
  await client.db.transaction(async (tx) => {
    const db = tx as unknown as DB;
    for (const definition of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
    await db.execute(sql`ALTER TABLE sync_api_settings ADD remote_solver_transfer_paused boolean DEFAULT false`);
    await db.execute(sql`ALTER TABLE progressive_worker_archive_reclaims ADD claim_token uuid,ADD claim_expires_at timestamptz,
      ADD attempt_count int, ADD retry_after timestamptz,ADD last_error text,ADD reclaimed_bytes bigint`);
    await insertWorkerSettings(db);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver})`);
    const job = randomUUID(), [point] = await fixture(db,job,1);
    const target = {jobId:job,pointSignature:sha(point!.attempt),uploadId:point!.upload,attemptCount:11};
    await db.execute(sql`UPDATE progressive_worker_archive_reclaims SET completed_at=NULL,reclaimed_bytes=NULL,
      attempt_count=11,retry_after=clock_timestamp()+interval '4 hours',last_error='Progressive archive readback returned HTTP 503'`);
    const signal = AbortSignal.timeout(6000);let corrupt = true, takeClaim = false;
    const spy = vi.spyOn(globalThis,"fetch").mockImplementation(async (url,opts) => {
      expect(String(url)).toBe(root+"/evidence-uploads/"+point!.upload+"/download");
      expect(new Headers(opts?.headers).get("x-xfoilfoam-solver-token")).toBe(token);
      if (takeClaim) await db.execute(sql`UPDATE progressive_worker_archive_reclaims SET claim_token=${randomUUID()},
        claim_expires_at=clock_timestamp()+interval '30 minutes'`);
      return new Response(corrupt ? "x".repeat(point!.upload.length) : point!.upload, {headers:{
        "content-type":"application/zstd","content-length":String(point!.upload.length),
        "x-content-sha256":point!.remote.storedSha256,"x-gcs-generation":point!.remote.generation}});
    });
    try {
      expect((await recheckDeferredProgressiveArchive(db,{...target,uploadId:randomUUID()},signal)).status).toBe("unchanged");
      expect(spy).not.toHaveBeenCalled();
      await expect(recheckDeferredProgressiveArchive(db,target,signal)).rejects.toThrow(/byte proof/);
      corrupt=false;takeClaim=true;
      expect((await recheckDeferredProgressiveArchive(db,target,signal)).status).toBe("unchanged");
      const [race]=await db.execute(sql`SELECT retry_after>clock_timestamp()+interval '3 hours' AS deferred,claim_token IS NOT NULL AS held,completed_at FROM progressive_worker_archive_reclaims`);
      expect(race).toMatchObject({deferred:true,held:true,completed_at:null});
      takeClaim=false;
      await db.execute(sql`UPDATE progressive_worker_archive_reclaims SET claim_token=NULL,claim_expires_at=NULL`);
      expect(await recheckDeferredProgressiveArchive(db,target,signal)).toMatchObject({status:"rescheduled",storedSha256:point!.remote.storedSha256,generation:point!.remote.generation});
      expect((await recheckDeferredProgressiveArchive(db,target,signal)).status).toBe("unchanged");
      const [scheduled]=await db.execute(sql`SELECT retry_after<=clock_timestamp() AS due,attempt_count,completed_at,claim_token,reclaimed_bytes FROM progressive_worker_archive_reclaims`);
      expect(scheduled).toMatchObject({due:true,attempt_count:11,completed_at:null,claim_token:null,reclaimed_bytes:null});
    } finally { spy.mockRestore(); }
  });
}, 30000);

it("requires a fresh exact archived report before advancing a report-read timeout", async () => {
  await client.db.transaction(async (tx) => {
    const db = tx as unknown as DB;
    for (const definition of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
    await db.execute(sql`ALTER TABLE sync_api_settings ADD remote_solver_transfer_paused boolean DEFAULT false`);
    await db.execute(sql`ALTER TABLE progressive_worker_archive_reclaims ADD claim_token uuid,ADD claim_expires_at timestamptz,
      ADD attempt_count int,ADD retry_after timestamptz,ADD last_error text,ADD reclaimed_bytes bigint`);
    await db.execute(sql`CREATE TEMP TABLE progressive_worker_submission_intents(
      sim_job_id uuid,assignment_signature text) ON COMMIT DROP`);
    await insertWorkerSettings(db);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver})`);

    const job = randomUUID();
    const engine = { ...OPENCFD_2606_ENGINE, build_id: "archive-timeout-fixture", application_source_sha256: sha("archive-timeout-fixture") };
    const point: PolarPoint = { aoa_deg: 0, cl: 0.1, cd: 0.02, cm: 0, converged: true,
      unsteady: false, solver_active_seconds: 1, engine, case_slug: "foil", first_order_fallback: false, images: {} };
    const reportedResult: JobResult = { job_id: job, state: "completed", engine,
      polars: [{ chord: 1, speed: 30, reynolds: 2000000, mach: null, points: [point] }] };
    const [storedPoint] = await fixture(db, job, 1, { base: root, reportedResult });
    const assignment = storedPoint!.assignment!;
    const pointSignature = progressiveReportedPointSignature(reportedResult, reportedResult.polars[0]!, point);
    const report = { version: 1 as const, solverId: solver, promiseId, executionId: job,
      assignmentSignature: assignment.contentSignature, sequence: 1,
      status: { job_id: job, state: "completed", total_cases: 1, completed_cases: 1 },
      result: reportedResult, stopProof: null };
    const reportSignature = analysisContentHash(report);

    await db.execute(sql`ALTER TABLE progressive_worker_reports
      ADD sequence bigint,ADD content_signature text,ADD assignment_signature text,ADD report jsonb`);
    await db.execute(sql`ALTER TABLE progressive_worker_evidence_attempts ADD sequence bigint`);
    await db.execute(sql`ALTER TABLE progressive_worker_hub_receipts ADD sequence bigint`);
    await db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload ||
      ${JSON.stringify({ engineRequest: assignment.request })}::jsonb WHERE id=${job}`);
    await db.execute(sql`UPDATE progressive_worker_reports SET sequence=1,content_signature=${reportSignature},
      assignment_signature=${assignment.contentSignature},report=${JSON.stringify(report)}::jsonb WHERE sim_job_id=${job}`);
    await db.execute(sql`UPDATE progressive_worker_evidence_attempts SET sequence=1 WHERE sim_job_id=${job}`);
    await db.execute(sql`UPDATE progressive_worker_hub_receipts SET sequence=1 WHERE sim_job_id=${job}`);
    await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,assignment_signature)
      VALUES(${job},${assignment.contentSignature})`);
    const signedReceipt = signProgressiveEvidenceCustodyReceipt({
      ...storedPoint!.signed.receipt,
      source: { ...storedPoint!.signed.receipt.source,
        progressiveEvidence: { ...storedPoint!.signed.receipt.source.progressiveEvidence,
          reportContentSignature: reportSignature } },
    }, token);
    await db.execute(sql`UPDATE progressive_worker_archive_receipts SET receipt=${JSON.stringify(signedReceipt)}::jsonb
      WHERE sim_job_id=${job} AND point_content_signature=${pointSignature}`);
    const archived = await archiveReportFixture(db, "worker", job, 1);
    // HZ has no object-store credentials. The retry CLI must select the same
    // authenticated broker as the sweeper; a bucketless hub must clear the
    // reader and fail closed instead of inheriting a remote reader.
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET", "");
    expect(installProgressiveArchiveReadbackReader(db)).toBe("broker");
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
    expect(installProgressiveArchiveReadbackReader(db)).toBe("none");
    await expect(readProgressiveReport(db, {
      sourceKind: "worker", executionId: job, sequence: 1,
      contentSignature: reportSignature,
    })).rejects.toThrow("Archived progressive full report reader is not installed");
    vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET", "configured-hub-report-bucket");
    expect(installProgressiveArchiveReadbackReader(db)).toBe("bucket");
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
    expect(installProgressiveArchiveReadbackReader(db)).toBe("broker");

    const reportReader = vi.fn(async (identity: { sourceKind: string; executionId: string; sequence: number; signature: string }) => {
      expect(identity).toMatchObject({ sourceKind: "worker", executionId: job, sequence: 1, signature: reportSignature });
      return archived.text;
    });
    installProgressiveReportArchiveReader({ read: reportReader });

    const target = { jobId: job, pointSignature, uploadId: storedPoint!.upload, attemptCount: 11 };
    await db.execute(sql`UPDATE progressive_worker_archive_reclaims SET completed_at=NULL,reclaimed_bytes=NULL,
      attempt_count=11,retry_after=clock_timestamp()+interval '4 hours',last_error='Archived progressive full report read timed out'`);
    let takeClaim = false;
    const download = vi.spyOn(globalThis, "fetch").mockImplementation(async (url, opts) => {
      expect(String(url)).toBe(root + "/evidence-uploads/" + storedPoint!.upload + "/download");
      expect(new Headers(opts?.headers).get("x-xfoilfoam-solver-token")).toBe(token);
      if (takeClaim) await db.execute(sql`UPDATE progressive_worker_archive_reclaims SET claim_token=${randomUUID()},
        claim_expires_at=clock_timestamp()+interval '30 minutes'`);
      return new Response(storedPoint!.upload, { headers: {
        "content-type": "application/zstd", "content-length": String(storedPoint!.upload.length),
        "x-content-sha256": storedPoint!.remote.storedSha256, "x-gcs-generation": storedPoint!.remote.generation,
      } });
    });
    const defer = () => db.execute(sql`UPDATE progressive_worker_archive_reclaims SET completed_at=NULL,
      reclaimed_bytes=NULL,claim_token=NULL,claim_expires_at=NULL,attempt_count=11,
      retry_after=clock_timestamp()+interval '4 hours',last_error='Archived progressive full report read timed out'`);
    try {
      await expect(recheckDeferredProgressiveArchive(db, target, AbortSignal.timeout(6000))).resolves.toMatchObject({
        status: "rescheduled", generation: storedPoint!.remote.generation, storedSha256: storedPoint!.remote.storedSha256,
      });
      expect(reportReader).toHaveBeenCalledOnce();

      await defer();
      await db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sim_job_id=${job}`);
      await expect(recheckDeferredProgressiveArchive(db, target, AbortSignal.timeout(6000))).rejects.toThrow(/exact acknowledged point report/);
      await db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=clock_timestamp() WHERE sim_job_id=${job}`);

      await defer();
      await db.execute(sql`UPDATE progressive_worker_submission_intents SET assignment_signature=${sha("foreign assignment")} WHERE sim_job_id=${job}`);
      await expect(recheckDeferredProgressiveArchive(db, target, AbortSignal.timeout(6000))).rejects.toThrow(/assignment/);
      await db.execute(sql`UPDATE progressive_worker_submission_intents SET assignment_signature=${assignment.contentSignature} WHERE sim_job_id=${job}`);

      await defer();
      await db.execute(sql`UPDATE progressive_worker_evidence_attempts SET point_content_signature=${sha("foreign point")} WHERE sim_job_id=${job}`);
      await expect(recheckDeferredProgressiveArchive(db, target, AbortSignal.timeout(6000))).rejects.toThrow(/exact acknowledged point report/);
      await db.execute(sql`UPDATE progressive_worker_evidence_attempts SET point_content_signature=${pointSignature} WHERE sim_job_id=${job}`);

      await defer();
      takeClaim = true;
      await expect(recheckDeferredProgressiveArchive(db, target, AbortSignal.timeout(6000))).resolves.toMatchObject({ status: "unchanged" });
      const [held] = await db.execute(sql`SELECT claim_token IS NOT NULL AS held,completed_at,reclaimed_bytes
        FROM progressive_worker_archive_reclaims WHERE sim_job_id=${job}`);
      expect(held).toMatchObject({ held: true, completed_at: null, reclaimed_bytes: null });
    } finally {
      download.mockRestore();
      installProgressiveReportArchiveReader(null);
    }
  });
}, 30000);

it("lets a delayed archive response finish inside the proof deadline and restores the previous HTTP dispatcher", async () => {
  const resolver = createRequire(
    new URL("../../../packages/engine-client/package.json", import.meta.url),
  );
  const undici = resolver("undici");
  const location = new URL(
    "../../../scripts/deploy/hz-closed-job-node.mjs",
    import.meta.url,
  );
  const { withReadbackTransport } = await import(
    /* @vite-ignore */ location.href
  );
  const previous = undici.getGlobalDispatcher();
  const short = new undici.Agent({ headersTimeout: 50, bodyTimeout: 50 });
  const body = Buffer.from("authenticated compressed archive fixture");
  const remote = {
    generation: "18446744073709551614",
    storedSha256: createHash("sha256").update(body).digest("hex"),
    storedByteSize: body.length,
  } as ProgressiveEvidenceCustodyReceipt["remote"];
  const download = `/api/sync/v1/evidence-uploads/${randomUUID()}/download`;
  const busyBody = JSON.stringify({
    code: "sync_capacity_busy",
    retryAfterMs: 1000,
  });
  const admission = { reject: true, remaining: 1, hits: 0, corrupt: false };
  const globalFetch = globalThis.fetch;
  const server = createServer((req, res) => {
    if (req.headers["x-xfoilfoam-solver-token"] !== "fixture-token") {
      res.writeHead(403).end();
      return;
    }
    if (req.url === download) {
      admission.hits++;
      if (admission.remaining > 0) {
        admission.remaining--;
        const message = admission.reject
          ? busyBody
          : JSON.stringify({ error: "different archive owner" });
        res
          .writeHead(503, {
            "content-type": "application/json",
            "content-length": Buffer.byteLength(message),
            "retry-after": "1",
          })
          .end(message);
        return;
      }
    }
    const send = setTimeout(
      () => {
        res.writeHead(200, {
          "content-type": "application/zstd",
          "content-length": body.length,
          "x-content-sha256": remote.storedSha256,
          "x-gcs-generation": remote.generation,
        });
        res.end(
          req.url === "/corrupt" || (req.url === download && admission.corrupt)
            ? Buffer.alloc(body.length)
            : body,
        );
      },
      req.url === "/slow" ? 1800 : 0,
    );
    res.once("close", () => clearTimeout(send));
  });
  try {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    if (!address || typeof address === "string")
      throw Error("Missing local archive server");
    const read = (path: string, timeout: number) =>
      preflightProgressiveArchive(
        `http://127.0.0.1:${address.port}${path}`,
        "fixture-token",
        remote,
        AbortSignal.timeout(timeout),
      );
    undici.setGlobalDispatcher(short);
    await expect(read("/slow", 6000)).rejects.toMatchObject({
      cause: { code: "UND_ERR_HEADERS_TIMEOUT" },
    });
    const busy = vi.fn();
    const started = Date.now();
    await withReadbackTransport(undici, () => read(download, 5000), busy);
    expect(Date.now() - started).toBeGreaterThanOrEqual(990);
    expect(admission.hits).toBe(2);
    expect(busy).toHaveBeenCalledTimes(1);
    expect(globalThis.fetch).toBe(globalFetch);
    admission.remaining = 1;
    await expect(
      withReadbackTransport(undici, () => read(download, 75)),
    ).rejects.toThrow("admission deadline");
    expect(admission.hits).toBe(3);
    admission.reject = false;
    admission.remaining = 1;
    await expect(
      withReadbackTransport(undici, () => read(download, 5000)),
    ).rejects.toThrow("HTTP 503");
    expect(admission.hits).toBe(4);
    admission.corrupt = true;
    await expect(
      withReadbackTransport(undici, () => read(download, 5000)),
    ).rejects.toThrow("complete byte proof");
    expect(admission.hits).toBe(5);
    expect(globalThis.fetch).toBe(globalFetch);
    await withReadbackTransport(undici, () => read("/slow", 6000));
    expect(undici.getGlobalDispatcher()).toBe(short);
    await expect(
      withReadbackTransport(undici, () => read("/slow", 75)),
    ).rejects.toMatchObject({ name: "TimeoutError" });
    expect(undici.getGlobalDispatcher()).toBe(short);
    await expect(
      withReadbackTransport(undici, () => read("/corrupt", 6000)),
    ).rejects.toThrow(/complete byte proof/);
    expect(undici.getGlobalDispatcher()).toBe(short);
    // The ordinary point-reclaim service calls the reader directly.
    undici.setGlobalDispatcher(previous);
    admission.reject = true;
    admission.remaining = 1;
    admission.corrupt = false;
    const directStart = admission.hits;
    await read(download, 5000);
    expect(admission.hits - directStart).toBe(2);
    admission.remaining = 1;
    admission.corrupt = true;
    await expect(read(download, 5000)).rejects.toThrow(/complete byte proof/);
    expect(admission.hits - directStart).toBe(4);
    admission.reject = false;
    admission.remaining = 1;
    await expect(read(download, 5000)).rejects.toThrow("HTTP 503");
    expect(admission.hits - directStart).toBe(5);
  } finally {
    undici.setGlobalDispatcher(previous);
    await short.destroy();
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}, 15_000);

it("retries only pre-body closed archive admission with the exact retry-after and preserves the stream", async () => {
  const controller = new AbortController();
  const body = new ReadableStream<Uint8Array>();
  let opens = 0;
  const waits: Array<{ retryAfterMs: number; signal: AbortSignal }> = [];
  const opened = await withClosedProgressiveArchiveAdmissionRetry(
    async () => {
      opens += 1;
      if (opens === 1) throw new ArchiveAdmissionBusy(2300);
      if (opens === 2) throw new ArchiveAdmissionBusy(4700);
      return body;
    },
    controller.signal,
    async (retryAfterMs, signal) => {
      waits.push({ retryAfterMs, signal });
      signal.throwIfAborted();
    },
  );
  expect(opened).toBe(body);
  expect(opens).toBe(3);
  expect(waits.map(wait => wait.retryAfterMs)).toEqual([2300, 4700]);
  expect(waits.every(wait => wait.signal === controller.signal)).toBe(true);
});

it("does not retry other errors, retries at most three passes, and honors abort during admission backoff", async () => {
  const signal = new AbortController().signal;
  const permanent = new Error("archive transport failed");
  let opens = 0;
  const waits: number[] = [];
  await expect(
    withClosedProgressiveArchiveAdmissionRetry(
      async () => {
        opens += 1;
        throw permanent;
      },
      signal,
      async retryAfterMs => {
        waits.push(retryAfterMs);
      },
    ),
  ).rejects.toBe(permanent);
  expect(opens).toBe(1);
  expect(waits).toEqual([]);

  opens = 0;
  await expect(
    withClosedProgressiveArchiveAdmissionRetry(
      async () => {
        opens += 1;
        throw new ArchiveAdmissionBusy(1900);
      },
      signal,
      async retryAfterMs => {
        waits.push(retryAfterMs);
      },
    ),
  ).rejects.toBeInstanceOf(ArchiveAdmissionBusy);
  expect(opens).toBe(3);
  expect(waits).toEqual([1900, 1900]);

  const controller = new AbortController();
  opens = 0;
  await expect(
    withClosedProgressiveArchiveAdmissionRetry(
      async () => {
        opens += 1;
        throw new ArchiveAdmissionBusy(9000);
      },
      controller.signal,
      async (_retryAfterMs, waitSignal) => {
        controller.abort();
        waitSignal.throwIfAborted();
      },
    ),
  ).rejects.toMatchObject({ name: "AbortError" });
  expect(opens).toBe(1);
});

// Separate connections are essential here: intent and the one-use apply fence
// must really commit before the guarded native callback is allowed to run.
async function heldUnpackedFixture(work: (fixture: {
  db: DB; observer: DB;
  make: (alpha?: number, speed?: number) => Promise<HeldUnpackedCustodyInput>;
  checkpoint: { held: boolean; foreign: boolean; capability: boolean; probes: number };
}) => Promise<void>) {
  const schema = "held_unpacked_" + randomUUID().replaceAll("-", "");
  await client.db.execute(sql`CREATE SCHEMA ${sql.identifier(schema)}`);
  const open = () => createClient({ max: 1, connection: { search_path: schema + ",public", application_name: "held-unpacked-custody-fixture" } });
  const connection = open(), observing = open();
  const db = connection.db, observer = observing.db;
  const checkpoint = { held: false, foreign: false, capability: true, probes: 0 };
  const fetcher = vi.spyOn(globalThis, "fetch").mockImplementation(async (url, init) => {
    const request = new URL(String(url));
    const id = request.pathname.match(/\/progressive-executions\/([a-f0-9-]+)\/historical-raw-archives\/retention-owner$/)?.[1];
    expect(id).toBeTruthy();
    expect(request.searchParams.get("checkpoint")).toBe(CHECKPOINT_RETENTION_CAPABILITY);
    expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(token);
    checkpoint.probes++;
    return Response.json({ version: 1, executionId: id, solverId: solver, promiseId,
      assignmentSignature: checkpoint.foreign ? sha("foreign assignment") : assignmentSignatures.get(id!),
      historicalRaw: checkpoint.held },
    { headers: checkpoint.capability ? { [CHECKPOINT_RETENTION_HEADER]: CHECKPOINT_RETENTION_CAPABILITY } : {} });
  });
  try {
    for (const definition of tableDefinitions) await db.execute(sql.raw("CREATE TABLE " + definition));
    // Keep the existing fixture's positional insert columns, and provide every
    // additional real column used by the production ownership predicates.
    for (const definition of tableDefinitions) {
      const name = definition.slice(0, definition.indexOf("("));
      const columns = await db.execute(sql`SELECT p.attname AS name,format_type(p.atttypid,p.atttypmod) AS type
        FROM pg_attribute p WHERE p.attrelid=to_regclass(${"public." + name}) AND p.attnum>0 AND NOT p.attisdropped
          AND NOT EXISTS(SELECT FROM pg_attribute f WHERE f.attrelid=to_regclass(${schema + "." + name})
            AND f.attnum>0 AND NOT f.attisdropped AND f.attname=p.attname)`);
      for (const column of columns) await db.execute(sql`ALTER TABLE ${sql.identifier(name)}
        ADD COLUMN ${sql.identifier(String(column.name))} ${sql.raw(String(column.type))}`);
    }
    for (const name of ["attempt_evidence_archives", "progressive_worker_report_conflicts", "progressive_worker_evidence_delivery_claims",
      "progressive_worker_archive_deliveries", "progressive_historical_raw_archives", "solver_evidence_incomplete_quarantines",
      "solver_evidence_orphan_quarantines", "result_media_repairs", "progressive_cfd_budget_extensions", "progressive_cfd_evidence",
      "progressive_cfd_units", "progressive_work", "progressive_generations", "calculation_epochs", "sim_campaigns",
      "progressive_cfd_execution_stops", "progressive_remote_dispatches", "progressive_cfd_runtime_progress", "result_classifications"])
      await db.execute(sql`CREATE TABLE ${sql.identifier(name)} (LIKE public.${sql.identifier(name)} INCLUDING DEFAULTS)`);
    await insertWorkerSettings(db);
    await db.execute(sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=false`);
    await db.execute(sql`INSERT INTO sync_sweep_promises(id,source_base_url,registered_solver_id,status) VALUES(${promiseId},${root},${solver},'cancelled')`);
    const make = async (alpha = 12.5, speed = 30): Promise<HeldUnpackedCustodyInput> => {
      const id = randomUUID(), objects = await fixture(db, id, 6);
      const caseSlug = speed === 30.123456 ? "c1_u30p1235" : speed === 123456.5 ? "c1_u123456" : "c1_u30";
      const units = [...[0, 1, 2, 3, 4, 5], alpha].map(angle => ({ unitId: randomUUID(), token: randomUUID(), alpha: angle, activeBudgetSeconds: 900 }));
      const envelope = sealProgressiveRemoteExecution({ solverId: solver, promiseId,
        scope: { executionContract: "progressive-cfd-v1", executionId: id, epochId: randomUUID(), generationId: randomUUID(),
          targetId: sha("held physical target"), recipeId: sha("held numerical recipe"), stage: 3, units, tokens: units.map(unit => unit.token) },
        request: { execution_id: id, expected_engine: { ...OPENCFD_2606_ENGINE }, expected_execution_pool: "test-pool",
          expected_solver_budget_version: 2, expected_mesh_recovery_version: 1, airfoil: { name: "held-unpacked-fixture" },
          chord_lengths: [1], speeds: [speed], aoa: { angles: units.map(unit => unit.alpha) }, solver: { warm_start: true },
          resources: { case_concurrency: 1, case_solver_budget_seconds: 900 } } });
      assignmentSignatures.set(id, envelope.contentSignature);
      const engine = { ...OPENCFD_2606_ENGINE, build_id: "held-custody-fixture", application_source_sha256: sha("held fixture source") };
      const attempts: PolarPoint[] = objects.map((_, n) => ({ aoa_deg: n, cl: null, cd: null, cm: null, converged: false,
        unsteady: true, solver_active_seconds: 1, engine, case_slug: caseSlug, first_order_fallback: false, images: {} }));
      const polar: Polar = { chord: 1, speed, reynolds: 2000000, mach: null, points: [], attempts };
      const result: JobResult = { job_id: id, state: "cancelled", engine, polars: [polar] };
      const earlier = { version: 1, solverId: solver, promiseId, executionId: id, assignmentSignature: envelope.contentSignature,
        sequence: 1, status: { job_id: id, state: "cancelled", total_cases: units.length, completed_cases: 6 },
        result,
        stopProof: { version: 1, job_id: id, execution_stopped: true, producer_stopped: true, namespace_verified: true,
          remaining: [], observed_at: "2026-12-17T20:00:00Z", error: null, fence: "cancel_marker", ownership_basis: "recorded_execution_namespace" } };
      const report = { ...earlier, sequence: 2 };
      const reportSignature = analysisContentHash(report), earlierSignature = analysisContentHash(earlier);
      const base = { job_id: id, bytes_freed: 17, files_removed: 2,
        closedProgressiveScan: { reason: "held unreported solver", attempts: 2, retryAfter: "2020-01-01T00:00:00Z" } };
      await db.execute(sql`UPDATE sim_jobs SET status='cancelled',engine_state='cancelled',strip_report=${JSON.stringify(base)}::jsonb,
        request_payload=request_payload||${JSON.stringify({ remoteProgressiveExecution: envelope })}::jsonb WHERE id=${id}::uuid`);
      await db.execute(sql`UPDATE progressive_worker_reports SET sequence=1,content_signature=${earlierSignature},assignment_signature=${envelope.contentSignature},
        report=${JSON.stringify(earlier)}::jsonb WHERE sim_job_id=${id}::uuid`);
      await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,assignment_signature,stopped_engine_job_id,acknowledged_at,report)
        VALUES(${id},2,${reportSignature},${envelope.contentSignature},${id},clock_timestamp(),${JSON.stringify(report)}::jsonb)`);
      for (const [n, object] of objects.entries()) {
        // These are rejected, separately retained raw URANS generations. They
        // must stay intact and are not evidence at the inaccessible angle.
        const oldSignature = object.signed.receipt.source.progressiveEvidence.pointContentSignature;
        const pointSignature = progressiveReportedPointSignature(earlier.result, polar, attempts[n]!);
        const receipt: ProgressiveEvidenceCustodyReceipt = { ...object.signed.receipt,
          source: { ...object.signed.receipt.source, engineCaseSlug: caseSlug,
            progressiveEvidence: { sequence: 1, reportContentSignature: earlierSignature, pointContentSignature: pointSignature } } };
        const signed = signProgressiveEvidenceCustodyReceipt(receipt, token);
        await db.execute(sql`UPDATE result_attempts SET aoa_deg=${n},engine_case_slug=${caseSlug},status='failed',regime='urans',
          evidence_payload=${JSON.stringify({ attempt: attempts[n], generation: n })}::jsonb WHERE id=${object.attempt}::uuid`);
        await db.execute(sql`UPDATE progressive_worker_evidence_attempts SET sequence=1,point_content_signature=${pointSignature}
          WHERE sim_job_id=${id}::uuid AND result_attempt_id=${object.attempt}::uuid`);
        await db.execute(sql`UPDATE progressive_worker_hub_receipts SET point_content_signature=${pointSignature}
          WHERE sim_job_id=${id}::uuid AND result_attempt_id=${object.attempt}::uuid`);
        await db.execute(sql`UPDATE progressive_worker_archive_receipts SET point_content_signature=${pointSignature},receipt=${JSON.stringify(signed)}::jsonb
          WHERE sim_job_id=${id}::uuid AND point_content_signature=${oldSignature}`);
        await db.execute(sql`UPDATE progressive_worker_archive_reclaims SET point_content_signature=${pointSignature}
          WHERE sim_job_id=${id}::uuid AND point_content_signature=${oldSignature}`);
      }
      await db.execute(sql`UPDATE solver_evidence_artifacts SET storage_key=replace(storage_key,'/cases/foil/',${"/cases/" + caseSlug + "/"}) WHERE engine_job_id=${id}`);
      await db.execute(sql`UPDATE remote_asset_references SET local_storage_key=replace(local_storage_key,'/cases/foil/',${"/cases/" + caseSlug + "/"})
        WHERE local_storage_key LIKE ${`jobs/${id}/%`}`);
      // A genuine archived earlier attempt is allowed; it is not treated as
      // ownership of the held angle or as a competing cleanup operation.
      const archivedBytes = JSON.stringify(attempts[0]);
      await db.execute(sql`INSERT INTO attempt_evidence_archives(id,source_instance,result_attempt_id,sim_job_id,
        source_sha256,source_byte_size,history_series,history_byte_size,envelope_sha256,envelope_byte_size,
        stored_sha256,stored_byte_size,bucket,object_key,generation,crc32c,verified_at)
        VALUES(${randomUUID()},'held-fixture',${objects[0]!.attempt},${id},${sha(archivedBytes)},${Buffer.byteLength(archivedBytes)},
          '[]'::jsonb,2,${sha(archivedBytes)},${Buffer.byteLength(archivedBytes)},${sha("archived fixture blob")},64,
          'held-fixture',${`attempt-history/${id}`},'1','AAAAAA==',clock_timestamp())`);
      const unit = units.at(-1)!;
      const pin = { simJobId: id, assignmentSignature: envelope.contentSignature, sequence: 2, contentSignature: reportSignature };
      const scope: HeldUnpackedScope = { schemaVersion: 1, purpose: "held-hz-complete-pair-forensic-copy",
        source: { instanceId: String((await db.execute(sql`SELECT instance_id FROM sync_api_settings WHERE id=1`))[0]!.instance_id),
          solverId: solver, engineJobId: id, unitId: unit.unitId, token: unit.token, evidencePath: `cases/${caseSlug}/a6/evidence`, alpha },
        archive: { sha256: sha(id + "archive"), byteSize: 128, tarSha256: sha(id + "tar"), tarByteSize: 10240 },
        manifest: { sha256: sha(id + "manifest"), byteSize: 512, closedMemberCount: 4, closedMemberSetSha256: sha(id + "members") },
        report: pin, stop: { ...pin, stoppedEngineJobId: id } };
      const scopeSha256 = heldScopeSha256(scope);
      return { mode: "proof", scope, scopeSha256,
        receipt: { scopeSha256, archiveSha256: scope.archive.sha256, archiveBytes: scope.archive.byteSize,
          manifestSha256: scope.manifest.sha256, manifestBytes: scope.manifest.byteSize,
          generation: "18446744073709551614", proofGeneration: "18446744073709551615", receiptSha256: sha(id + "restore"), restoredAt: new Date().toISOString() },
        plan: { state: "planned", scopeSha256, planSha256: sha(id + "locked native plan"), duplicateBytes: 256, duplicateCount: 3, removedBytes: 0 } };
    };
    await work({ db, observer, make, checkpoint });
  } finally {
    fetcher.mockRestore();
    await connection.sql.end();
    await observing.sql.end();
    await client.db.execute(sql`DROP SCHEMA ${sql.identifier(schema)} CASCADE`);
  }
}

function heldRemoved(input: HeldUnpackedCustodyInput): HeldUnpackedRemoved {
  return { ...input.plan, state: "removed", removedBytes: input.plan.duplicateBytes };
}

// Independent native serialization: alphabetical ASCII keys, compact JSON,
// one LF. These fixtures use an actual integer or decimal alpha.
function heldScopeSha256(scope: HeldUnpackedScope) {
  const canonical = (value: unknown): string => value && typeof value === "object" && !Array.isArray(value)
    ? "{" + Object.keys(value).sort().map(key => JSON.stringify(key) + ":" + canonical((value as Record<string, unknown>)[key])).join(",") + "}"
    : JSON.stringify(value);
  return sha(canonical(scope) + "\n");
}

function heldChangedScope(input: HeldUnpackedCustodyInput, scope: HeldUnpackedScope): HeldUnpackedCustodyInput {
  const scopeSha256 = heldScopeSha256(scope);
  return { ...input, scope, scopeSha256, receipt: { ...input.receipt, scopeSha256 }, plan: { ...input.plan, scopeSha256 } };
}

it("requires separate durable held-tree intent, applies once, and verifies without touching earlier solver data or existing retention metadata", async () => {
  await heldUnpackedFixture(async ({ db, observer, make, checkpoint }) => {
    const input = await make(), id = input.scope.source.engineJobId;
    const evidence = async () => (await observer.execute(sql`SELECT to_jsonb(a) AS row FROM result_attempts a WHERE sim_job_id=${id}::uuid ORDER BY id`)).map(row => row.row);
    const originalEvidence = await evidence();
    const retained = async () => observer.execute(sql`SELECT
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM solver_evidence_artifacts a WHERE engine_job_id=${id}) AS artifacts,
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM attempt_evidence_archives a WHERE sim_job_id=${id}::uuid) AS packed,
      (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sequence) FROM progressive_worker_reports r WHERE sim_job_id=${id}::uuid) AS reports,
      (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.point_content_signature) FROM progressive_worker_archive_receipts r WHERE sim_job_id=${id}::uuid) AS archives`);
    const originalRetained = await retained();
    const original = (await observer.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}::uuid`))[0]!.strip_report;
    const proof = await heldUnpackedCustody(db, input);
    expect(proof).toMatchObject({ complete: false, acknowledgement: null });
    expect(proof.ownerSha256).toMatch(/^[a-f0-9]{64}$/);
    expect((await observer.execute(sql`SELECT strip_report FROM sim_jobs WHERE id=${id}::uuid`))[0]!.strip_report).toEqual(original);
    const pinned = { ...input, expectedOwnerSha256: proof.ownerSha256 };
    const remove = vi.fn(async () => heldRemoved(input));
    await expect(heldUnpackedCustody(db, { ...pinned, mode: "apply" }, remove)).rejects.toThrow(/separate durable intent/);
    expect(remove).not.toHaveBeenCalled();
    const intent = await heldUnpackedCustody(db, { ...pinned, mode: "intent" });
    expect(intent).toMatchObject({ complete: false, acknowledgement: { state: "intent", complete: false } });
    expect(await heldUnpackedCustody(db, { ...pinned, mode: "intent" })).toEqual(intent);
    const durable = (await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack;
    expect(durable).toEqual(intent.acknowledgement);
    await expect(heldUnpackedCustody(db, { ...pinned, mode: "verify" })).rejects.toThrow(/pending/);
    const applied = await heldUnpackedCustody(db, { ...pinned, mode: "apply" }, async ack => {
      await remove();
      expect(Object.isFrozen(ack)).toBe(true);
      expect(ack).toMatchObject({ state: "applying", complete: false, ownerSha256: proof.ownerSha256 });
      expect((await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack).toEqual(ack);
      return heldRemoved(input);
    });
    expect(applied).toMatchObject({ complete: true, acknowledgement: { state: "complete", complete: true, result: heldRemoved(input) } });
    expect(await heldUnpackedCustody(db, { ...pinned, mode: "apply" }, remove)).toEqual(applied);
    expect(await heldUnpackedCustody(db, { ...pinned, mode: "intent" })).toEqual(applied);
    expect(await heldUnpackedCustody(db, { ...pinned, mode: "verify" })).toEqual(applied);
    await db.transaction(async tx => {
      await tx.execute(sql`SET TRANSACTION READ ONLY`);
      expect(await heldUnpackedCustody(tx as unknown as DB, { ...pinned, mode: "verify" })).toEqual(applied);
      expect(await heldUnpackedCustody(tx as unknown as DB, input)).toEqual(applied);
    });
    expect(remove).toHaveBeenCalledTimes(1);
    expect(checkpoint.probes).toBeGreaterThan(5);
    expect(await evidence()).toEqual(originalEvidence);
    expect(await retained()).toEqual(originalRetained);
    expect(originalEvidence).toHaveLength(6);
    const [remaining] = await observer.execute(sql`SELECT status,engine_state,stripped_at,strip_report-'heldUnpackedCopies' AS original,
      (SELECT count(*)::int FROM result_attempts WHERE sim_job_id=${id}::uuid AND status='failed' AND regime='urans') AS earlier,
      (SELECT count(*)::int FROM result_attempts WHERE sim_job_id=${id}::uuid AND aoa_deg=${input.scope.source.alpha}) AS held
      FROM sim_jobs WHERE id=${id}::uuid`);
    expect(remaining).toMatchObject({ status: "cancelled", engine_state: "cancelled", stripped_at: null, original, earlier: 6, held: 0 });
  });
}, 30000);

it("refuses changed held-tree pins, stale restoration, live owners, references, missing acknowledgements and corrupt science without creating intent", async () => {
  await heldUnpackedFixture(async ({ db, observer, make, checkpoint }) => {
    const input = await make(12), id = input.scope.source.engineJobId;
    const proof = await heldUnpackedCustody(db, input), pinned = { ...input, expectedOwnerSha256: proof.ownerSha256 };
    const remove = vi.fn(async () => heldRemoved(input));
    for (const change of [
      { expectedOwnerSha256: undefined }, { expectedOwnerSha256: sha("other owner") },
      { scopeSha256: sha("different scope") },
      { scopeSha256: sha(JSON.stringify(input.scope)) },
      { scope: { ...input.scope, extra: true } },
      { scope: { ...input.scope, report: { ...input.scope.report, simJobId: randomUUID() } } },
      { scope: { ...input.scope, stop: { ...input.scope.stop, sequence: 3 } } },
      { scope: { ...input.scope, source: { ...input.scope.source, alpha: 12.5 } } },
      { receipt: { ...input.receipt, restoredAt: new Date(Date.now() - 600001).toISOString() } },
      { receipt: { ...input.receipt, restoredAt: new Date(Date.now() + 60000).toISOString() } },
      { receipt: { ...input.receipt, generation: 42 } },
      { receipt: { ...input.receipt, generation: "18446744073709551616" } },
      { receipt: { ...input.receipt, archiveBytes: input.receipt.archiveBytes + 1 } },
      { receipt: { ...input.receipt, receiptSha256: sha("other restoration") } },
      { plan: { ...input.plan, duplicateCount: 2 } },
      { plan: { ...input.plan, removedBytes: 1 } },
      { plan: { ...input.plan, planSha256: sha("another native plan") } },
    ]) await expect(heldUnpackedCustody(db, { ...pinned, ...change, mode: "intent" } as HeldUnpackedCustodyInput)).rejects.toThrow();
    for (const scope of [
      { ...input.scope, source: { ...input.scope.source, evidencePath: "cases/c1_u31/a6/evidence" } },
      { ...input.scope, source: { ...input.scope.source, evidencePath: "cases/c1_u30/a5/evidence" } },
      { ...input.scope, source: { ...input.scope.source, unitId: randomUUID() } },
      { ...input.scope, source: { ...input.scope.source, token: randomUUID() } },
      { ...input.scope, archive: { ...input.scope.archive, tarByteSize: 256 * 1024 ** 3 + 1 } },
      { ...input.scope, manifest: { ...input.scope.manifest, byteSize: 64 * 1024 ** 2 + 1 } },
    ]) await expect(heldUnpackedCustody(db, heldChangedScope(input, scope))).rejects.toThrow();
    for (const speed of [30.123456, 123456.5]) {
      const rounded = await make(12.5, speed);
      expect(await heldUnpackedCustody(db, rounded)).toMatchObject({ complete: false, acknowledgement: null });
      const wrong = { ...rounded.scope, source: { ...rounded.scope.source, evidencePath: "cases/c1_u31/a6/evidence" } };
      await expect(heldUnpackedCustody(db, heldChangedScope(rounded, wrong))).rejects.toThrow(/different physical conditions/);
    }
    for (const key of ["held", "foreign"] as const) {
      checkpoint[key] = true;
      await expect(heldUnpackedCustody(db, { ...pinned, mode: "intent" })).rejects.toThrow();
      checkpoint[key] = false;
    }
    checkpoint.capability = false;
    await expect(heldUnpackedCustody(db, { ...pinned, mode: "intent" })).rejects.toThrow(/checkpoint checks/);
    checkpoint.capability = true;
    const [prior] = await db.execute(sql`SELECT a.id,a.result_id,s.point_content_signature FROM result_attempts a
      JOIN progressive_worker_evidence_attempts s ON s.result_attempt_id=a.id WHERE a.sim_job_id=${id}::uuid LIMIT 1`);
    const refuseChange = async (change: (scoped: DB) => Promise<void>, expected: RegExp) => {
      await db.transaction(async tx => {
        const scoped = tx as unknown as DB;
        await change(scoped);
        await expect(heldUnpackedCustody(scoped, pinned)).rejects.toThrow(expected);
        tx.rollback();
      }).catch(error => { if (error?.constructor.name !== "TransactionRollbackError") throw error; });
    };
    await refuseChange(scoped => scoped.execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()},
      ingest_lease_expires_at=clock_timestamp()-interval '1 minute' WHERE id=${id}::uuid`).then(() => undefined), /source ownership/);
    await refuseChange(scoped => scoped.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL
      WHERE sim_job_id=${id}::uuid AND sequence=2`).then(() => undefined), /source ownership/);
    await refuseChange(scoped => scoped.execute(sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`).then(() => undefined), /source ownership/);
    await refuseChange(scoped => scoped.execute(sql`INSERT INTO progressive_worker_evidence_delivery_claims
      (sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
      VALUES(${id},1,${prior!.id},${prior!.point_content_signature},${randomUUID()},clock_timestamp()+interval '1 minute')`)
      .then(() => undefined), /source ownership/);
    await refuseChange(scoped => scoped.execute(sql`INSERT INTO progressive_cfd_budget_extensions
      (unit_id,source_attempt_token,source_result_attempt_id,source_evidence_signature,source_engine_job_id,source_engine_case_slug,extension_seconds,policy_version,state)
      VALUES(${randomUUID()},${randomUUID()},${prior!.id},${sha("held checkpoint")},${id},'c1_u30',900,'progressive-precise-budget-extension-v1','pending')`)
      .then(() => undefined), /source ownership/);
    await refuseChange(scoped => scoped.execute(sql`INSERT INTO result_media_repairs(result_id,result_attempt_id,evidence_signature,state)
      VALUES(${prior!.result_id},${prior!.id},${sha("held repair")},'pending')`).then(() => undefined), /source ownership/);
    await refuseChange(scoped => scoped.execute(sql`UPDATE sim_jobs SET strip_report=strip_report||'{"closedProcessorFileRead":{}}'::jsonb
      WHERE id=${id}::uuid`).then(() => undefined), /source ownership/);
    await refuseChange(scoped => scoped.execute(sql`UPDATE progressive_worker_archive_reclaims SET completed_at=NULL WHERE sim_job_id=${id}::uuid`)
      .then(() => undefined), /source ownership/);
    await refuseChange(scoped => scoped.execute(sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${id}::uuid`)
      .then(() => undefined), /source ownership/);
    await refuseChange(scoped => scoped.execute(sql`UPDATE progressive_worker_reports SET report=jsonb_set(report,'{stopProof,remaining}','[123]'::jsonb)
      WHERE sim_job_id=${id}::uuid AND sequence=2`).then(() => undefined), /verified execution-stop proof/);
    await refuseChange(async scoped => {
      const child = randomUUID();
      await scoped.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,parent_job_id,status,request_payload)
        VALUES(${child},${child},${id},'cancelled','{}'),(${randomUUID()},NULL,${child},'running','{}')`);
    }, /source ownership/);
    // These committed owner changes are restored exactly, not repinned.
    await db.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${promiseId}`);
    await expect(heldUnpackedCustody(db, { ...pinned, mode: "intent" })).rejects.toThrow(/source ownership/);
    await db.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}`);
    for (const state of ["running", "failed"] as const) {
      await db.execute(sql`UPDATE sim_jobs SET engine_state=${state} WHERE id=${id}::uuid`);
      await expect(heldUnpackedCustody(db, { ...pinned, mode: "intent" })).rejects.toThrow(/source ownership/);
    }
    await db.execute(sql`UPDATE sim_jobs SET engine_state='cancelled' WHERE id=${id}::uuid`);
    const storage = `jobs/${id}/${input.scope.source.evidencePath}/openfoam/constant/polyMesh/points`;
    await db.execute(sql`INSERT INTO field_render_cache(storage_key) VALUES(${storage})`);
    await expect(heldUnpackedCustody(db, { ...pinned, mode: "intent" })).rejects.toThrow(/source ownership/);
    await db.execute(sql`DELETE FROM field_render_cache WHERE storage_key=${storage}`);
    const [earlier] = await db.execute(sql`SELECT result_attempt_id AS attempt,point_content_signature AS signature,receipt
      FROM progressive_worker_hub_receipts WHERE sim_job_id=${id}::uuid LIMIT 1`);
    await db.execute(sql`UPDATE result_attempts SET aoa_deg=${input.scope.source.alpha} WHERE id=${earlier!.attempt}::uuid`);
    await expect(heldUnpackedCustody(db, { ...pinned, mode: "intent" })).rejects.toThrow(/source ownership/);
    await db.execute(sql`UPDATE result_attempts SET aoa_deg=(SELECT (r.receipt#>>'{receipt,source,aoaDeg}')::float8
      FROM progressive_worker_archive_receipts r WHERE r.sim_job_id=${id}::uuid AND r.point_content_signature=${earlier!.signature}) WHERE id=${earlier!.attempt}::uuid`);
    await db.execute(sql`UPDATE progressive_worker_archive_receipts SET receipt=jsonb_set(receipt,'{receiptHmac}',to_jsonb(${sha("bad hmac")}::text))
      WHERE sim_job_id=${id}::uuid AND point_content_signature=${earlier!.signature}`);
    await expect(heldUnpackedCustody(db, { ...pinned, mode: "intent" })).rejects.toThrow(/signature is invalid/);
    await expect(heldUnpackedCustody(db, { ...pinned, mode: "apply" }, remove)).rejects.toThrow();
    expect(remove).not.toHaveBeenCalled();
    expect((await observer.execute(sql`SELECT strip_report ? 'heldUnpackedCopies' AS written FROM sim_jobs WHERE id=${id}::uuid`))[0]!.written).toBe(false);
  });
}, 30000);

it("leaves failed or corrupt native applies incomplete and fences every replay, while read-only verify never invents success", async () => {
  await heldUnpackedFixture(async ({ db, observer, make }) => {
    for (const failure of ["throw", "partial", "extra", "owner-drift"] as const) {
      const input = await make(), id = input.scope.source.engineJobId;
      const proof = await heldUnpackedCustody(db, input), pinned = { ...input, expectedOwnerSha256: proof.ownerSha256 };
      await heldUnpackedCustody(db, { ...pinned, mode: "intent" });
      const perform = vi.fn(async () => {
        if (failure === "throw") throw Error("interrupted native removal");
        if (failure === "partial") return { ...heldRemoved(input), removedBytes: 1 };
        if (failure === "extra") return { ...heldRemoved(input), unverified: true };
        await observer.execute(sql`INSERT INTO field_render_cache(storage_key)
          VALUES(${`jobs/${id}/${input.scope.source.evidencePath}/time_directories/1/U`})`);
        return heldRemoved(input);
      });
      await expect(heldUnpackedCustody(db, { ...pinned, mode: "apply" }, perform)).rejects.toThrow();
      const [saved] = await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`);
      expect(saved!.ack).toMatchObject({ complete: false, state: "applying", result: null });
      await expect(heldUnpackedCustody(db, { ...pinned, mode: "apply" }, perform)).rejects.toThrow();
      await expect(heldUnpackedCustody(db, { ...pinned, mode: "verify" })).rejects.toThrow();
      expect(perform).toHaveBeenCalledTimes(1);
      expect((await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack).toEqual(saved!.ack);
    }
  });
}, 30000);

const heldPeerSecret = "held-peer-private-fixture-" + "k".repeat(32) + "\u03b1";
type HeldPeerFrame = { nonce: string; method: string; body: Record<string, unknown>; mac: string };

// Independent worker-side wire fixture. The real DB custody/stop/assignment
// guards and durable commits remain in use; only the private worker transport
// is replaced. Actual Python/native reader integration is separate proof.
function heldPeerJson(value: unknown): string {
  if (Array.isArray(value)) return "[" + value.map(heldPeerJson).join(",") + "]";
  if (value !== null && typeof value === "object") return "{" + Object.keys(value).sort()
    .map(key => JSON.stringify(key) + ":" + heldPeerJson((value as Record<string, unknown>)[key])).join(",") + "}";
  if (typeof value === "number" && !Number.isInteger(value) && Math.abs(value) < 1e-4)
    return value.toExponential().replace(/e([+-]?)([0-9]+)$/, (_, sign: string, digits: string) =>
      "e" + (sign || "+") + digits.padStart(2, "0"));
  return JSON.stringify(value);
}

function heldPeerSigned(nonce: string, method: string, body: Record<string, unknown>): HeldPeerFrame {
  return { nonce, method, body, mac: createHmac("sha256", Buffer.from(heldPeerSecret, "utf8"))
    .update("held-peer-v1\n" + heldPeerJson({ nonce, method, body }), "utf8").digest("hex") };
}

function heldWorkerPeer(input: HeldUnpackedCustodyInput, inspect?: (frame: HeldPeerFrame) => Promise<void>) {
  let nonce: string | undefined, acknowledgement: unknown, summary: Record<string, unknown> | undefined;
  const challenge = randomBytes(32).toString("hex"), methods = new Set<string>();
  const witness = [
    { path: input.scope.source.evidencePath + "/openfoam/constant/polyMesh/points", byteSize: 64, sha256: sha("held fixture mesh") },
    { path: input.scope.source.evidencePath + "/time_directories/1/U", byteSize: 64, sha256: sha("held fixture velocity") },
  ];
  const exchange = vi.fn(async (value: object): Promise<unknown> => {
    const frame = value as HeldPeerFrame;
    expect(Object.keys(frame).sort()).toEqual(["body", "mac", "method", "nonce"]);
    expect(frame.nonce).toMatch(/^[a-f0-9]{64}$/);
    nonce ??= frame.nonce;
    expect(frame.nonce).toBe(nonce);
    expect(methods.has(frame.method)).toBe(false);
    methods.add(frame.method);
    expect(frame).toEqual(heldPeerSigned(frame.nonce, frame.method, frame.body));
    expect(Buffer.byteLength(heldPeerJson(frame))).toBeLessThanOrEqual(128 * 1024);
    expect(Object.isFrozen(frame)).toBe(true);
    expect(Object.isFrozen(frame.body)).toBe(true);
    await inspect?.(frame);
    if (frame.method === "plan") {
      expect(frame.body).toEqual({ scope: input.scope, scopeSha256: input.scopeSha256 });
      return heldPeerSigned(nonce, "planned", { plan: input.plan, witness });
    }
    if (frame.method === "apply" || frame.method === "verify") {
      expect(Object.keys(frame.body)).toEqual(["acknowledgement"]);
      acknowledgement = frame.body.acknowledgement;
      expect(acknowledgement).toMatchObject({ scope: input.scope, scopeSha256: input.scopeSha256,
        receipt: input.receipt, plan: input.plan, state: frame.method === "apply" ? "applying" : "complete",
        complete: frame.method === "verify", applyToken: expect.stringMatching(/^[a-f0-9-]{36}$/) });
      summary = frame.method === "apply" ? { ...input.plan, witness } : {
        ...input.plan, state: "verified", planSha256: sha("verified empty held tree"),
        duplicateBytes: 0, duplicateCount: 0, removedBytes: 0, originalPlanSha256: input.plan.planSha256, witness,
      };
      return heldPeerSigned(nonce, "authorize", { acknowledgement, summary, challenge });
    }
    expect(frame.method).toBe("authorized");
    expect(summary).toBeDefined();
    expect(frame.body).toEqual({ acknowledgement, summary, challenge });
    return methods.has("apply")
      ? heldPeerSigned(nonce, "applied", { result: { ...heldRemoved(input), witness } })
      : heldPeerSigned(nonce, "verified", { result: summary });
  });
  return { exchange, witness };
}

it("keeps held-peer proof and intent read-only on the worker, reserves once for apply and verifies the saved complete acknowledgement", async () => {
  await heldUnpackedFixture(async ({ db, observer, make }) => {
    const input = await make(12), id = input.scope.source.engineJobId;
    const retained = () => observer.execute(sql`SELECT
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE sim_job_id=${id}::uuid) AS attempts,
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM solver_evidence_artifacts a WHERE engine_job_id=${id}) AS artifacts,
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM attempt_evidence_archives a WHERE sim_job_id=${id}::uuid) AS packed,
      (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sequence) FROM progressive_worker_reports r WHERE sim_job_id=${id}::uuid) AS reports,
      (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.point_content_signature) FROM progressive_worker_archive_receipts r WHERE sim_job_id=${id}::uuid) AS archives`);
    const original = await retained();
    const { plan: _plan, ...withoutPlan } = input;
    const proofPeer = heldWorkerPeer(input);
    const proof = await runHeldUnpackedPeer(db, withoutPlan, proofPeer.exchange, heldPeerSecret);
    expect(proof).toEqual({ plan: input.plan, witness: proofPeer.witness, ownerSha256: expect.stringMatching(/^[a-f0-9]{64}$/), complete: false });
    expect(proofPeer.exchange.mock.calls.map(([frame]) => (frame as HeldPeerFrame).method)).toEqual(["plan"]);
    const pinned = { ...input, expectedOwnerSha256: proof.ownerSha256 };
    expect((await observer.execute(sql`SELECT strip_report ? 'heldUnpackedCopies' AS written FROM sim_jobs WHERE id=${id}::uuid`))[0]!.written).toBe(false);
    const intentPeer = heldWorkerPeer(input);
    expect(await runHeldUnpackedPeer(db, { ...pinned, mode: "intent" }, intentPeer.exchange, heldPeerSecret)).toEqual(proof);
    expect(intentPeer.exchange.mock.calls.map(([frame]) => (frame as HeldPeerFrame).method)).toEqual(["plan"]);
    const savedIntent = (await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack;
    expect(savedIntent).toMatchObject({ state: "intent", complete: false, applyToken: null });
    const applyPeer = heldWorkerPeer(input, async frame => {
      const saved = (await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack;
      expect(saved).toMatchObject({ state: "applying", complete: false, applyToken: expect.any(String) });
      expect(frame.body.acknowledgement).toEqual(saved);
    });
    const applied = await runHeldUnpackedPeer(db, { ...pinned, mode: "apply" }, applyPeer.exchange, heldPeerSecret);
    expect(applied).toEqual({ ...proof, complete: true });
    expect(applyPeer.exchange.mock.calls.map(([frame]) => (frame as HeldPeerFrame).method)).toEqual(["apply", "authorized"]);
    expect(new Set([proofPeer, intentPeer, applyPeer].map(peer => (peer.exchange.mock.calls[0]![0] as HeldPeerFrame).nonce)).size).toBe(3);
    const savedComplete = (await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack;
    expect(savedComplete).toMatchObject({ state: "complete", complete: true, result: heldRemoved(input) });
    const verifyPeer = heldWorkerPeer(input, async frame => { expect(frame.body.acknowledgement).toEqual(savedComplete); });
    // Verification can inspect the immutable completed generation long after
    // its original restore; it neither refreshes intent nor repeats removal.
    const later = vi.spyOn(Date, "now").mockReturnValue(Date.now() + 11 * 60 * 1000);
    try {
      expect(await runHeldUnpackedPeer(db, { ...pinned, mode: "verify" }, verifyPeer.exchange, heldPeerSecret)).toEqual(applied);
    } finally { later.mockRestore(); }
    expect(verifyPeer.exchange.mock.calls.map(([frame]) => (frame as HeldPeerFrame).method)).toEqual(["verify", "authorized"]);
    expect((await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack).toEqual(savedComplete);
    expect(await retained()).toEqual(original);
    expect(original[0]!.attempts).toHaveLength(6);
    const noReplay = vi.fn();
    await expect(runHeldUnpackedPeer(db, { ...pinned, mode: "apply" }, noReplay, heldPeerSecret)).rejects.toThrow(/Held unpacked peer refused/);
    expect(noReplay).not.toHaveBeenCalled();
  });
}, 30000);

it("requires held-peer plan and owner pins outside proof and rejects stale proof generations and unsafe JSON before any exchange", async () => {
  await heldUnpackedFixture(async ({ db, observer, make }) => {
    const input = await make(), exchange = vi.fn(), id = input.scope.source.engineJobId;
    for (const mode of ["intent", "apply", "verify"] as const) {
      await expect(runHeldUnpackedPeer(db, { ...input, mode }, exchange, heldPeerSecret)).rejects.toThrow(/Held unpacked peer refused/);
      const { plan: _plan, ...missing } = input;
      await expect(runHeldUnpackedPeer(db, { ...missing, mode, expectedOwnerSha256: sha("owner") }, exchange, heldPeerSecret)).rejects.toThrow();
    }
    for (const change of [
      { receipt: { ...input.receipt, restoredAt: new Date(Date.now() - 600001).toISOString() } },
      { receipt: { ...input.receipt, restoredAt: new Date(Date.now() + 60000).toISOString() } },
      { receipt: { ...input.receipt, proofGeneration: "0" } },
      { receipt: { ...input.receipt, generation: "18446744073709551616" } },
      { scopeSha256: sha("different scope") },
      { note: "unrecognized input" }, { note: "non-ASCII: \u00e9" },
      { note: "x".repeat(128 * 1024) }, { note: Number.NaN }, { note: -0 },
      { note: Number.MAX_SAFE_INTEGER + 1 }, { note: Object.create({ inherited: true }) }, { note: [ , 1] },
    ]) await expect(runHeldUnpackedPeer(db, { ...input, ...change }, exchange, heldPeerSecret)).rejects.toThrow();
    const getter = vi.fn(() => input.scope), unsafe = { ...input };
    Object.defineProperty(unsafe, "scope", { enumerable: true, get: getter });
    await expect(runHeldUnpackedPeer(db, unsafe, exchange, heldPeerSecret)).rejects.toThrow();
    expect(getter).not.toHaveBeenCalled();
    expect(exchange).not.toHaveBeenCalled();
    expect((await observer.execute(sql`SELECT strip_report ? 'heldUnpackedCopies' AS written FROM sim_jobs WHERE id=${id}::uuid`))[0]!.written).toBe(false);
  });
}, 30000);

it("authenticates every held-peer proof frame and refuses changed plans, witnesses, echoes and replayed sessions without intent", async () => {
  await heldUnpackedFixture(async ({ db, observer, make }) => {
    const input = await make(), id = input.scope.source.engineJobId;
    const mutations: ((frame: HeldPeerFrame) => unknown)[] = [
      frame => ({ ...frame, mac: "0".repeat(64) }),
      frame => heldPeerSigned(sha("other session"), frame.method, frame.body),
      frame => heldPeerSigned(frame.nonce, "plan", frame.body),
      frame => ({ ...frame, unsolicited: true }),
      frame => heldPeerSigned(frame.nonce, frame.method, { ...frame.body, extra: true }),
      frame => heldPeerSigned(frame.nonce, frame.method, { ...frame.body, plan: { ...input.plan, scopeSha256: sha("other source") } }),
      frame => heldPeerSigned(frame.nonce, frame.method, { ...frame.body, plan: { ...input.plan, duplicateCount: 2 } }),
      frame => heldPeerSigned(frame.nonce, frame.method, { ...frame.body, plan: { ...input.plan, duplicateBytes: input.scope.archive.tarByteSize + 1 } }),
      frame => heldPeerSigned(frame.nonce, frame.method, { ...frame.body, witness: [] }),
      frame => heldPeerSigned(frame.nonce, frame.method, { ...frame.body, witness: [
        { path: input.scope.source.evidencePath + "/openfoam/../U", byteSize: 1, sha256: sha("bad") },
      ] }),
      frame => heldPeerSigned(frame.nonce, frame.method, { ...frame.body, witness: [
        { path: input.scope.source.evidencePath + "/openfoam/U", byteSize: 1, sha256: sha("one") },
        { path: input.scope.source.evidencePath + "/openfoam/p", byteSize: 1, sha256: sha("two") },
      ] }),
      frame => heldPeerSigned(frame.nonce, frame.method, { ...frame.body, witness: [{
        path: input.scope.source.evidencePath + "/time_directories/1/U", byteSize: 1, sha256: sha("bad"), body: "not allowed",
      }] }),
      frame => ({ ...frame, body: "x".repeat(128 * 1024) }),
      frame => ({ ...frame, body: Object.create({ inherited: "authority" }) }),
      () => undefined,
    ];
    for (const mutate of mutations) {
      const peer = heldWorkerPeer(input);
      await expect(runHeldUnpackedPeer(db, input, async frame => mutate(await peer.exchange(frame) as HeldPeerFrame), heldPeerSecret)).rejects.toThrow(/Held unpacked peer refused/);
      expect(peer.exchange).toHaveBeenCalledTimes(1);
    }
    const peer = heldWorkerPeer(input);
    let replay: unknown;
    await runHeldUnpackedPeer(db, input, async frame => { replay = await peer.exchange(frame); return replay; }, heldPeerSecret);
    await expect(runHeldUnpackedPeer(db, input, async () => replay, heldPeerSecret)).rejects.toThrow();
    const proof = await heldUnpackedCustody(db, input);
    const changed = heldWorkerPeer({ ...input, plan: { ...input.plan, planSha256: sha("changed inode set") } });
    await expect(runHeldUnpackedPeer(db, { ...input, mode: "intent", expectedOwnerSha256: proof.ownerSha256 }, changed.exchange, heldPeerSecret)).rejects.toThrow();
    expect((await observer.execute(sql`SELECT strip_report ? 'heldUnpackedCopies' AS written FROM sim_jobs WHERE id=${id}::uuid`))[0]!.written).toBe(false);
  });
}, 30000);

it("leaves interrupted or tampered held-peer applies fenced and refuses intent, apply and verify replay", async () => {
  await heldUnpackedFixture(async ({ db, observer, make }) => {
    for (const failure of ["ack", "summary", "challenge", "partial", "extra", "witness", "repeated-method", "eof"] as const) {
      const input = await make(), id = input.scope.source.engineJobId;
      const proof = await heldUnpackedCustody(db, input), pinned = { ...input, expectedOwnerSha256: proof.ownerSha256 };
      await heldUnpackedCustody(db, { ...pinned, mode: "intent" });
      const originalEvidence = await observer.execute(sql`SELECT to_jsonb(a) AS row FROM result_attempts a WHERE sim_job_id=${id}::uuid ORDER BY id`);
      const peer = heldWorkerPeer(input);
      const exchange = vi.fn(async (request: object) => {
        const reply = await peer.exchange(request) as HeldPeerFrame;
        if (failure === "eof") throw Error(heldPeerSecret + " private provider failure");
        const body = JSON.parse(JSON.stringify(reply.body)) as Record<string, unknown>;
        if (reply.method === "authorize") {
          if (failure === "ack") (body.acknowledgement as Record<string, unknown>).applyToken = randomUUID();
          if (failure === "summary") (body.summary as Record<string, unknown>).duplicateBytes = input.plan.duplicateBytes + 1;
          if (failure === "challenge") body.challenge = "A".repeat(64);
        } else {
          const result = body.result as Record<string, unknown>;
          if (failure === "partial") result.removedBytes = 1;
          if (failure === "extra") result.assumedComplete = true;
          if (failure === "witness") (result.witness as { sha256: string }[])[0]!.sha256 = sha("changed final reader");
          if (failure === "repeated-method") return heldPeerSigned(reply.nonce, "authorize", body);
        }
        return heldPeerSigned(reply.nonce, reply.method, body);
      });
      await expect(runHeldUnpackedPeer(db, { ...pinned, mode: "apply" }, exchange, heldPeerSecret)).rejects.toThrow(/^Held unpacked peer refused; source custody remains required$/);
      expect(exchange).toHaveBeenCalledTimes(["ack", "summary", "challenge", "eof"].includes(failure) ? 1 : 2);
      const saved = (await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack;
      expect(saved).toMatchObject({ state: "applying", complete: false, result: null });
      const noReplay = vi.fn();
      for (const mode of ["intent", "apply", "verify"] as const)
        await expect(runHeldUnpackedPeer(db, { ...pinned, mode }, noReplay, heldPeerSecret)).rejects.toThrow();
      expect(noReplay).not.toHaveBeenCalled();
      expect((await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack).toEqual(saved);
      expect(await observer.execute(sql`SELECT to_jsonb(a) AS row FROM result_attempts a WHERE sim_job_id=${id}::uuid ORDER BY id`)).toEqual(originalEvidence);
    }
  });
}, 30000);

it("keeps held-peer verify read-only on a signed but incomplete or changed native verification", async () => {
  await heldUnpackedFixture(async ({ db, observer, make }) => {
    const input = await make(), id = input.scope.source.engineJobId;
    const proof = await heldUnpackedCustody(db, input), pinned = { ...input, expectedOwnerSha256: proof.ownerSha256 };
    await heldUnpackedCustody(db, { ...pinned, mode: "intent" });
    await heldUnpackedCustody(db, { ...pinned, mode: "apply" }, async () => heldRemoved(input));
    const saved = (await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack;
    for (const failure of ["original-plan", "remaining", "ack", "final-witness"] as const) {
      const peer = heldWorkerPeer(input);
      const exchange = vi.fn(async (request: object) => {
        const reply = await peer.exchange(request) as HeldPeerFrame;
        const body = JSON.parse(JSON.stringify(reply.body)) as Record<string, unknown>;
        if (reply.method === "authorize") {
          if (failure === "original-plan") (body.summary as Record<string, unknown>).originalPlanSha256 = sha("wrong original plan");
          if (failure === "remaining") (body.summary as Record<string, unknown>).duplicateCount = 1;
          if (failure === "ack") (body.acknowledgement as Record<string, unknown>).complete = false;
        } else if (failure === "final-witness")
          ((body.result as Record<string, unknown>).witness as { sha256: string }[])[0]!.sha256 = sha("changed verification reader");
        return heldPeerSigned(reply.nonce, reply.method, body);
      });
      await expect(runHeldUnpackedPeer(db, { ...pinned, mode: "verify" }, exchange, heldPeerSecret)).rejects.toThrow();
      expect(exchange).toHaveBeenCalledTimes(failure === "final-witness" ? 2 : 1);
      expect((await observer.execute(sql`SELECT strip_report->'heldUnpackedCopies' AS ack FROM sim_jobs WHERE id=${id}::uuid`))[0]!.ack).toEqual(saved);
    }
  });
}, 30000);

it("rechecks restoration freshness and genuine checkpoint eligibility after held-peer proof, and bounds a silent exchange", async () => {
  await heldUnpackedFixture(async ({ db, observer, make, checkpoint }) => {
    const input = await make(), id = input.scope.source.engineJobId;
    const proof = await heldUnpackedCustody(db, input), pinned = { ...input, expectedOwnerSha256: proof.ownerSha256 };
    const started = Date.now(), now = vi.spyOn(Date, "now").mockReturnValue(started);
    try {
      const peer = heldWorkerPeer(input);
      await expect(runHeldUnpackedPeer(db, { ...pinned, mode: "intent" }, async frame => {
        const reply = await peer.exchange(frame);
        now.mockReturnValue(started + 600001);
        return reply;
      }, heldPeerSecret)).rejects.toThrow();
      expect(peer.exchange).toHaveBeenCalledTimes(1);
    } finally { now.mockRestore(); }
    const peer = heldWorkerPeer(input);
    await expect(runHeldUnpackedPeer(db, { ...pinned, mode: "intent" }, async frame => {
      const reply = await peer.exchange(frame);
      checkpoint.held = true;
      return reply;
    }, heldPeerSecret)).rejects.toThrow();
    checkpoint.held = false;
    expect(peer.exchange).toHaveBeenCalledTimes(1);
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      const silent = vi.fn(async () => new Promise<never>(() => {}));
      const refused = expect(runHeldUnpackedPeer(db, input, silent, heldPeerSecret)).rejects.toThrow(/Held unpacked peer refused/);
      await vi.advanceTimersByTimeAsync(30 * 60 * 1000 + 1);
      await refused;
      expect(silent).toHaveBeenCalledTimes(1);
    } finally { vi.useRealTimers(); }
    expect((await observer.execute(sql`SELECT strip_report ? 'heldUnpackedCopies' AS written FROM sim_jobs WHERE id=${id}::uuid`))[0]!.written).toBe(false);
  });
}, 30000);

it("retires an unregistered cancellation only after the hub acknowledged the signed zero-work stop", async () => {
  const role = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  const volume = await mkdtemp(join(tmpdir(), "unstarted-retirement-"));
  const id = randomUUID(), units = [{ unitId: randomUUID(), token: randomUUID(), alpha: 0, activeBudgetSeconds: 900 }];
  const envelope = sealProgressiveRemoteExecution({ solverId: solver, promiseId,
    scope: { executionContract: "progressive-cfd-v1", executionId: id, epochId: randomUUID(), generationId: randomUUID(),
      targetId: sha("cancelled target"), recipeId: sha("cancelled recipe"), stage: 3, units, tokens: units.map(unit => unit.token) },
    request: { execution_id: id, expected_engine: { ...OPENCFD_2606_ENGINE }, expected_execution_pool: "test-pool",
      expected_solver_budget_version: 2, expected_mesh_recovery_version: 1, airfoil: { name: "cancelled-fixture" },
      chord_lengths: [1], speeds: [30], aoa: { angles: [0] }, solver: { warm_start: true },
      resources: { case_concurrency: 1, case_solver_budget_seconds: 900 } } });
  const payload = { remoteSolver:true, upstreamBaseUrl:root, syncPromiseId:promiseId, solverId:solver,
    remoteProgressiveExecution:envelope, engineRequest:envelope.request };
  const status = { job_id:id, state:"cancelled", total_cases:0, completed_cases:0, requested_engine:envelope.request.expected_engine,
    engine:null, started_at:null, updated_at:"2026-09-09T00:00:00Z" };
  const report = { version:1, solverId:solver, promiseId, executionId:id, assignmentSignature:envelope.contentSignature,
    sequence:1, status, result:null, stopProof:{ version:1, job_id:id, execution_stopped:true, producer_stopped:true,
      namespace_verified:true, remaining:[], observed_at:"2026-09-09T00:00:00Z", error:null, fence:"cancel_marker",
      ownership_basis:"never_started_cancellation_fence" } };
  const directory=join(volume,"jobs",id), lock=join(volume,"submissions",id);
  try {
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE="remote-solver";
    await mkdir(directory,{recursive:true});
    await mkdir(lock,{recursive:true});
    const marker=join(lock,".submission-cancelled.json");
    const cancellation=JSON.stringify({ version:1,job_id:id,state:"cancelled",requested_engine:status.requested_engine });
    await writeFile(marker,cancellation);
    await writeFile(join(lock,".submission.lock"),"");
    for (const name of [".execute.lock",".publication.lock"]) await writeFile(join(directory,name),"");
    await writeFile(join(directory,".execution-not-started.json"),JSON.stringify({version:1,job_id:id}));
    await writeFile(join(directory,"cancelled"),"cancelled");
    await writeFile(join(directory,"status.json"),JSON.stringify({...status,message:"cancelled",phase:"cancelled",active_pids:[],
      active_solver:null,active_case_slug:null,active_aoa_deg:null,cpu_tokens_held:0,cpu_tokens_waiting:0,task_id:null,
      queued_at:null,solver_budget_progress:null,solver_budget_error:null}));
    await client.db.transaction(async transaction => {
      const db = transaction as unknown as DB;
      for (const table of ["sim_jobs","sync_sweep_promises","sync_api_settings","progressive_worker_reports",
        "progressive_worker_report_conflicts","progressive_worker_submission_intents","progressive_worker_delivery_points",
        "results","result_attempts"]) {
        await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} ON COMMIT DROP AS
          SELECT * FROM public.${sql.identifier(table)} WITH NO DATA`);
      }
      await insertWorkerSettings(db);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,source_base_url,registered_solver_id,status)
        VALUES(${promiseId},${root},${solver},'cancelled')`);
      await db.execute(sql`INSERT INTO sim_jobs(id,status,engine_state,total_cases,completed_cases,request_payload,"ingestedAt")
        VALUES(${id},'cancelled','cancelled',0,0,${JSON.stringify(payload)}::jsonb,now())`);
      await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,assignment_signature,stopped_engine_job_id,
        content_signature,report) VALUES(${id},1,${envelope.contentSignature},${id},${analysisContentHash(report)},${JSON.stringify(report)}::jsonb)`);
      const check=(preview=false)=>retireUnstartedWorkers(db,AbortSignal.timeout(20000),{volume,preview});
      expect(await check()).toEqual([]);
      await db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=now()`);
      expect(await check(true)).toMatchObject([{job:id,status:"planned",files:5}]);
      await db.execute(sql`UPDATE progressive_worker_reports SET content_signature=repeat('0',64)`);
      expect(await check(true)).toMatchObject([{job:id,status:"held"}]);
      const noProcessList={...report,stopProof:{...report.stopProof,remaining:null}};
      await db.execute(sql`UPDATE progressive_worker_reports SET content_signature=${analysisContentHash(noProcessList)},
        report=${JSON.stringify(noProcessList)}::jsonb`);
      expect(await check(true)).toMatchObject([{job:id,status:"held"}]);
      await db.execute(sql`UPDATE progressive_worker_reports SET content_signature=${analysisContentHash(report)},
        report=${JSON.stringify(report)}::jsonb`);
      await db.execute(sql`INSERT INTO result_attempts(sim_job_id) VALUES(${id})`);
      expect(await check()).toEqual([]);
      await db.execute(sql`DELETE FROM result_attempts WHERE sim_job_id=${id}`);
      expect(await check()).toMatchObject([{job:id,status:"removed",files:5}]);
      expect(await check()).toEqual([]);
      await expect(readFile(join(directory,"status.json"))).rejects.toMatchObject({code:"ENOENT"});
      expect(await readFile(marker,"utf8")).toBe(cancellation);
      const [row]=await db.execute(sql`SELECT strip_report#>>'{unstartedRetirement,status}' AS receipt FROM sim_jobs`);
      expect(row?.receipt).toBe("removed");
    });
  } finally {
    if(role===undefined)delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE=role;
    await rm(volume,{recursive:true,force:true});
  }
}, 60000);

it("retires a started zero-output cancellation after current hub affirmation and keeps submission fences", async () => {
  const role = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  const volume = await mkdtemp(join(tmpdir(), "started-cancellation-retirement-"));
  const id = randomUUID();
  const units = [{ unitId: randomUUID(), token: randomUUID(), alpha: 0, activeBudgetSeconds: 900 }];
  const envelope = sealProgressiveRemoteExecution({ solverId: solver, promiseId,
    scope: { executionContract: "progressive-cfd-v1", executionId: id, epochId: randomUUID(), generationId: randomUUID(),
      targetId: sha("started-cancelled target"), recipeId: sha("started-cancelled recipe"), stage: 3,
      units, tokens: units.map(unit => unit.token) },
    request: { execution_id: id, expected_engine: { ...OPENCFD_2606_ENGINE }, expected_execution_pool: "test-pool",
      expected_solver_budget_version: 2, expected_mesh_recovery_version: 1, airfoil: { name: "started-cancelled-fixture" },
      chord_lengths: [1], speeds: [30], aoa: { angles: [0] }, solver: { warm_start: true },
      resources: { case_concurrency: 1, case_solver_budget_seconds: 900 } } });
  const payload = { remoteSolver: true, upstreamBaseUrl: root, syncPromiseId: promiseId, solverId: solver,
    engineRequest: envelope.request, remoteProgressiveExecution: envelope };
  const status = { job_id: id, state: "cancelled", phase: "cancelled", total_cases: 1, completed_cases: 0,
    requested_engine: envelope.request.expected_engine, engine: null, active_pids: [], cpu_tokens_held: 0,
    cpu_tokens_waiting: 0, active_solver: null, active_case_slug: null, active_aoa_deg: null,
    task_id: null, queued_at: "2026-12-18T19:00:00Z", started_at: "2026-12-18T19:00:01Z",
    updated_at: "2026-12-18T19:00:02Z" };
  const report = { version: 1, solverId: solver, promiseId, executionId: id,
    assignmentSignature: envelope.contentSignature, sequence: 1, status, result: null,
    stopProof: { version: 1, job_id: id, execution_stopped: true, producer_stopped: true,
      namespace_verified: true, remaining: [], observed_at: "2026-12-18T19:00:02Z", error: null,
      fence: "cancel_marker", ownership_basis: "recorded_execution_namespace" } };
  const directory = join(volume, "jobs", id), submission = join(volume, "submissions", id);
  const tables = [
    "sim_jobs", "sync_sweep_promises", "sync_api_settings", "progressive_worker_submission_intents",
    "progressive_worker_reports", "progressive_worker_report_conflicts", "result_attempts", "results",
    "solver_evidence_artifacts", "progressive_worker_evidence_attempts", "progressive_worker_report_science_proofs",
    "progressive_worker_report_result_anchors", "progressive_worker_hub_receipts", "progressive_worker_archive_receipts",
    "progressive_worker_archive_deliveries", "progressive_worker_archive_reclaims", "progressive_worker_delivery_points",
    "progressive_worker_delivery_order", "progressive_worker_delivery_failures", "progressive_worker_staging_failures",
    "progressive_worker_evidence_delivery_claims", "progressive_remote_evidence_receipts", "sync_brokered_evidence_uploads",
    "sync_remote_result_deliveries", "sync_remote_hub_binding_receipts", "progressive_cfd_attempts",
    "progressive_ingestion_ownership_recoveries", "progressive_publication_recoveries", "progressive_cfd_recovery_plans",
  ];
  try {
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
    await mkdir(join(volume, "jobs", id), { recursive: true });
    await mkdir(join(volume, "submissions", id), { recursive: true });
    await writeFile(join(submission, ".submission.lock"), "");
    await writeFile(join(submission, ".submission-accepted.json"), JSON.stringify({
      version: 1, job_id: id, state: "accepted", recorded_at: "2026-12-18T18:59:00Z",
    }));
    await writeFile(join(submission, ".submission-cancelled.json"), JSON.stringify({
      version: 1, job_id: id, state: "cancelled", recorded_at: "2026-12-18T19:00:03Z",
      requested_engine: envelope.request.expected_engine,
    }));
    for (const name of [".execute.lock", "cancelled"]) await writeFile(join(directory, name), name === "cancelled" ? "cancelled" : "");
    await mkdir(join(directory, "cases"));
    await mkdir(join(directory, "meshes"));
    await writeFile(join(directory, "request.json"), JSON.stringify({ execution_id: id }));
    await writeFile(join(directory, "status.json"), JSON.stringify(status));
    await writeFile(join(directory, "result.json"), JSON.stringify({ job_id: id, state: "cancelled", polars: [] }));

    await client.db.transaction(async transaction => {
      const db = transaction as unknown as DB;
      for (const table of tables) {
        await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} ON COMMIT DROP AS
          SELECT * FROM public.${sql.identifier(table)} WITH NO DATA`);
      }
      await insertWorkerSettings(db);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,source_base_url,registered_solver_id,status)
        VALUES(${promiseId},${root},${solver},'cancelled')`);
      await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,status,engine_state,total_cases,completed_cases,request_payload,
        "finishedAt","ingestedAt",strip_report) VALUES(${id},${id},'cancelled','cancelled',1,0,${JSON.stringify(payload)}::jsonb,
        now(),now(),'{}'::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
        VALUES(${id},${randomUUID()},${envelope.contentSignature},${JSON.stringify({kind:"authorized",executionId:id,contentSignature:envelope.contentSignature})}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,assignment_signature,
        stopped_engine_job_id,report,acknowledged_at) VALUES(${id},1,${analysisContentHash(report)},${envelope.contentSignature},
        ${id},${JSON.stringify(report)}::jsonb,now())`);
      const affirmation = { version: 1, epochId: envelope.scope.epochId, generationId: envelope.scope.generationId,
        campaignId: randomUUID(), planRevisionId: randomUUID(), workerInstance: randomUUID(), checkedAt: "2026-12-18T19:00:04Z" };
      vi.spyOn(globalThis, "fetch").mockImplementation(async () => Response.json({ version: 1, executionId: id,
        solverId: solver, promiseId, assignmentSignature: envelope.contentSignature, historicalRaw: false,
        workingFileReverification: affirmation }, { headers: { [CHECKPOINT_RETENTION_HEADER]: CHECKPOINT_RETENTION_CAPABILITY } }));
      const child = randomUUID();
      const continuation = (parent: string) => JSON.stringify({
        engineRequest: { continue_from: { engine_job_id: parent } },
      });
      await db.execute(sql`INSERT INTO sim_jobs(id,request_payload) VALUES(${child},${continuation(id)}::jsonb)`);
      for (const job of [undefined, id]) {
        expect(await retireCancelledWorkers(db, AbortSignal.timeout(30000), { volume, job })).toEqual([]);
      }
      expect(JSON.parse(await readFile(join(directory, "result.json"), "utf8"))).toMatchObject({ job_id: id });
      // An unrelated continuation with the same prefix must never be truncated to a UUID.
      await db.execute(sql`UPDATE sim_jobs SET request_payload=${continuation(id + "-other")}::jsonb WHERE id=${child}`);
      // The real incident's absent polars remains ineligible; never widen that
      // SQL guard to make the strengthened native rejection reachable.
      const absentPolars = { ...report, result: { state: "cancelled" } };
      await db.execute(sql`UPDATE progressive_worker_reports SET report=${JSON.stringify(absentPolars)}::jsonb,
        content_signature=${analysisContentHash(absentPolars)} WHERE sim_job_id=${id}`);
      expect(await retireCancelledWorkers(db, AbortSignal.timeout(30000), { volume, job: id, preview: true })).toEqual([]);
      await db.execute(sql`UPDATE progressive_worker_reports SET report=${JSON.stringify(report)}::jsonb,
        content_signature=${analysisContentHash(report)} WHERE sim_job_id=${id}`);

      for (const [relative, body] of [
        ["cases/polar/transient_a0/postProcessing/forceCoeffs/0/coefficient.dat", "original force samples"],
        ["cases/polar/log.rhoPimpleFoam", "original solver log"],
        ["cases/polar/300/U", "original final field"],
        ["meshes/polar/constant/polyMesh/points", "original mesh"],
        ["cases/polar/unknown", ""],
        ["runtime.json", JSON.stringify({ job_id: id, process_count: 0, nested: { force_history: { cl: [0.2] } } })],
        ["result.json", JSON.stringify({ job_id: id, state: "cancelled", polars: [], metadata: { history: [1] } })],
      ]) {
        const path = join(directory, relative);
        const parent = path.slice(0, path.lastIndexOf("/"));
        await mkdir(parent, { recursive: true });
        const previous = existsSync(path) ? await readFile(path) : null;
        await writeFile(path, body);
        // Named preview and ordinary batch apply share the real DB/native path.
        for (const options of [{ job: id, preview: true }, { preview: false }]) {
          await db.execute(sql`UPDATE sim_jobs SET strip_report='{}'::jsonb WHERE id=${id}`);
          expect(await retireCancelledWorkers(db, AbortSignal.timeout(30000), { volume, ...options }), relative)
            .toMatchObject([{ job: id, status: "held" }]);
          expect(await readFile(path, "utf8"), relative).toBe(body);
          expect(existsSync(directory)).toBe(true);
          expect(existsSync(join(submission, ".retiring-explicit-cancellation-v1"))).toBe(false);
        }
        if (previous === null) await rm(path);
        else await writeFile(path, previous);
      }
      const runtimeEngine = { ...envelope.request.expected_engine!, build_id: "cancelled-zero-output-fixture",
        application_source_sha256: sha("cancelled-zero-output-runtime") };
      const nestedReport = { ...report, status: { ...report.status, engine: runtimeEngine, execution_pool: "test-pool" },
        result: { job_id: id, state: "cancelled", polars: [], engine: runtimeEngine,
          execution_pool: "test-pool", metadata: { forces: [1] } } };
      // The ownership and runtime proof are valid. The new zero-output guard
      // must refuse the nested scientific payload, rather than a malformed report.
      expect(() => validateProgressiveRemoteReport(nestedReport, envelope)).not.toThrow();
      await db.execute(sql`UPDATE sim_jobs SET strip_report='{}'::jsonb WHERE id=${id}`);
      await db.execute(sql`UPDATE progressive_worker_reports SET report=${JSON.stringify(nestedReport)}::jsonb,
        content_signature=${analysisContentHash(nestedReport)} WHERE sim_job_id=${id}`);
      expect(await retireCancelledWorkers(db, AbortSignal.timeout(30000), { volume, preview: true }))
        .toMatchObject([{ job: id, status: "held" }]);
      expect(existsSync(directory)).toBe(true);
      await db.execute(sql`UPDATE progressive_worker_reports SET report=${JSON.stringify(report)}::jsonb,
        content_signature=${analysisContentHash(report)} WHERE sim_job_id=${id}`);
      await db.execute(sql`UPDATE sim_jobs SET strip_report='{}'::jsonb WHERE id=${id}`);
      await writeFile(join(directory, "runtime.json"), JSON.stringify({ job_id: id, worker_pid: 123, process_count: 0, processes: [] }));
      await writeFile(join(directory, "cases/polar/march_budget.json"), JSON.stringify({ end_t: 1, budget_s: 900, wall_start: 1 }));
      const receipts = await retireCancelledWorkers(db, AbortSignal.timeout(30000), { volume });
      expect(receipts).toMatchObject([{ job: id, status: "removed" }]);
      expect(await readFile(join(submission, ".submission-accepted.json"), "utf8")).toContain("accepted");
      expect(await readFile(join(submission, ".submission-cancelled.json"), "utf8")).toContain("cancelled");
      await expect(readFile(join(directory, "status.json"))).rejects.toMatchObject({ code: "ENOENT" });
      const [saved] = await db.execute(sql`SELECT strip_report#>>'{cancelledRetirement,status}' AS receipt FROM sim_jobs WHERE id=${id}`);
      expect(saved?.receipt).toBe("removed");
    });
  } finally {
    if (role === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = role;
    await rm(volume, { recursive: true, force: true });
  }
}, 60000);
