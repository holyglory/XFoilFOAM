import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import { execFileSync } from "node:child_process";
import { mkdtemp, mkdir, readFile, rm, writeFile, utimes } from "node:fs/promises";
import { existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { retentionTick, resetRetentionMemory } from "../src/retention";
import { createRequire } from "node:module";
import { preflightProgressiveArchive } from "../src/progressive-archive-reclaim";
import { recheckDeferredProgressiveArchive } from "../src/progressive-archive-readback-retry";
import { afterAll, expect, it, vi } from "vitest";
import {
  createClient,
  canonicalAnalysisJson,
  analysisContentHash,
  signProgressiveEvidenceCustodyReceipt,
  sealProgressiveRemoteExecution,
  type DB,
  type ProgressiveEvidenceCustodyReceipt,
} from "@aerodb/db";
import { EngineError, OPENCFD_2606_ENGINE, type EngineClient, type JobResult, type Polar, type PolarPoint } from "@aerodb/engine-client";
import { sql } from "drizzle-orm";
import { CHECKPOINT_RETENTION_CAPABILITY, CHECKPOINT_RETENTION_HEADER } from "@aerodb/db/progressive-checkpoint-authority";
import {
  type ClosedProgressiveBackend,
  closedProgressiveJob,
  registerClosedWorkingFileRead,
  stripClosedProgressiveJobs,
} from "../src/closed-progressive-retention";
import {
  heldUnpackedCustody,
  type HeldUnpackedCustodyInput,
  type HeldUnpackedScope,
  type HeldUnpackedRemoved,
} from "../src/held-unpacked-custody";
import { runHeldUnpackedPeer } from "../src/held-unpacked-peer";
import { progressiveReportedPointSignature } from "@aerodb/db/progressive-remote-report";

const client = createClient();
afterAll(() => client.sql.end());
const sha = (value: string) => createHash("sha256").update(value).digest("hex");
const promiseId = randomUUID(),
  solver = randomUUID(),
  root = "https://hub.example/api/sync/v1",
  token = "fixture-token";
const clock = new Date("2031-01-01");
const assignmentSignatures = new Map<string, string>();
function checkpointOwnerResponse(input: unknown) {
  const id = new URL(String(input)).pathname.match(/^\/api\/sync\/v1\/progressive-executions\/([a-f0-9-]+)\/historical-raw-archives\/retention-owner$/)?.[1];
  return id ? Response.json({ version: 1, executionId: id, solverId: solver, promiseId,
    assignmentSignature: assignmentSignatures.get(id), historicalRaw: false },
  { headers: { [CHECKPOINT_RETENTION_HEADER]: CHECKPOINT_RETENTION_CAPABILITY } }) : undefined;
}
const tableDefinitions = [
  'sim_jobs(id uuid primary key,status text,engine_job_id text,request_payload jsonb,stripped_at timestamptz,strip_report jsonb,"finishedAt" timestamptz,"ingestedAt" timestamptz,"updatedAt" timestamptz,"createdAt" timestamptz,ingest_lease_token uuid,ingest_lease_expires_at timestamptz,parent_job_id uuid)',
  "progressive_cfd_attempts(sim_job_id uuid,outcome text,token uuid,unit_id uuid,active_seconds float8,started_at timestamptz,finished_at timestamptz)",
  "progressive_worker_reports(sim_job_id uuid,acknowledged_at timestamptz,stopped_engine_job_id text)",
  "sim_urans_requests(continue_from_result_id uuid,state text)",
  "results(id uuid,sim_job_id uuid,current_result_attempt_id uuid)",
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
  "solver_evidence_artifacts(id uuid,kind text,result_id uuid,result_attempt_id uuid,engine_job_id text,storage_key text,metadata jsonb,sha256 text,byte_size bigint,mime_type text)",
  "remote_asset_references(local_row_id uuid,local_kind text,result_attempt_id uuid,result_id uuid,local_storage_key text,sha256 text,byte_size bigint,mime_type text,availability text,metadata jsonb,remote_result_id text,remote_artifact_id text,remote_download_url text,cached_storage_key text)",
  "airfoils(id uuid,slug text)",
  "field_color_scales(id uuid,vmin float8,vmax float8,scale_policy text,version int,status text)",
  "field_render_cache(storage_key text)",
  "result_media_storage_uploads(result_media_id uuid)",
  "sweeper_state(id int primary key,closed_progressive_retention_after_id uuid,disk_admission_blocked boolean)",
  "sync_api_settings(id int,remote_solver_registered_id uuid,remote_solver_auth_token text,upstream_base_url text,instance_id uuid NOT NULL)",
  "sync_sweep_promises(id uuid,source_base_url text,registered_solver_id uuid)",
];

async function insertWorkerSettings(db: DB, upstreamBaseUrl = root) {
  await db.execute(sql`INSERT INTO sync_api_settings
    (id,instance_id,remote_solver_registered_id,remote_solver_auth_token,upstream_base_url)
    SELECT id,instance_id,${solver}::uuid,${token},${upstreamBaseUrl} FROM public.sync_api_settings WHERE id=1`);
}

async function fixture(db: DB, id: string, points: number, opts: {
  remote?: ProgressiveEvidenceCustodyReceipt["remote"]; base?: string;
} = {}) {
  const unit = {unitId:randomUUID(),token:randomUUID(),alpha:0,activeBudgetSeconds:900};
  const assignment = opts.base ? sealProgressiveRemoteExecution({solverId:solver,promiseId,
    scope:{executionContract:"progressive-cfd-v1",executionId:id,epochId:randomUUID(),generationId:randomUUID(),
      targetId:"a".repeat(64),recipeId:"b".repeat(64),stage:2,units:[unit],tokens:[unit.token]},
    request:{execution_id:id,expected_engine:{...OPENCFD_2606_ENGINE},expected_execution_pool:"test-pool",
      expected_solver_budget_version:2,expected_mesh_recovery_version:1,airfoil:{name:"normal retention fixture"},
      chord_lengths:[1],speeds:[30],aoa:{angles:[0]},solver:{warm_start:true},
      resources:{case_concurrency:1,case_solver_budget_seconds:900}}}) : undefined;
  const req = {remoteSolver:true,remoteProgressiveExecution:assignment ?? {},syncPromiseId:promiseId,upstreamBaseUrl:opts.base ?? root};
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
    const remote = opts.remote ?? {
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
    const signature = sha(attempt);
    const receipt: ProgressiveEvidenceCustodyReceipt = {
      schemaVersion: 1,
      kind: "hub-progressive-evidence-custody",
      source: {
        solverId: solver,
        promiseId,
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
    await db.execute(sql`INSERT INTO solver_evidence_artifacts VALUES(${bundle},'engine_bundle',${result},${attempt},${id},${storage},${JSON.stringify({ evidenceBase: base })}::jsonb,${remote.storedSha256},${remote.storedByteSize},'application/zstd'),
      (${randomUUID()},'manifest',${result},${attempt},${id},${storage.replace("engine_evidence.tar.zst", "evidence_manifest.json")},'{}',${remote.manifestSha256},${remote.manifestByteSize},'application/json')`);
    await db.execute(
      sql`INSERT INTO remote_asset_references VALUES(${bundle},'evidence_artifact',${attempt},${result},${storage},${remote.storedSha256},${remote.storedByteSize},'application/zstd','remote_only',${JSON.stringify({ ...remote, brokeredUploadId: upload })}::jsonb,${receipt.canonical.resultId},${receipt.canonical.artifactId},${(opts.base ?? root) + "/evidence-uploads/" + upload + "/download"})`,
    );
    objects.push({ attempt, upload, remote, signed, assignment });
  }
  return objects;
}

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
    const future=owned(0), remote=generate(future,"good") as ProgressiveEvidenceCustodyReceipt["remote"];
    const [late]=await fixture(connection.db,future,1,{remote,base:upstream});
    assignments.set(future,late!.assignment!.contentSignature);generate(future,"bind",late!.signed);
    await connection.db.execute(sql`UPDATE result_attempts SET regime='urans',status='failed',valid_for_polar=false WHERE id=${late!.attempt}`);
    original.set(late!.upload,{path:join(volume,future+".tar.zst"),remote,hits:0,failPost:false});
    await tick(6,1);await tick(7,1);await tick(8,1);
    expect(original.get(late!.upload)?.hits).toBe(2);
    expect(existsSync(sourceFile(future))).toBe(false);
    expect((await connection.db.execute(sql`SELECT stripped_at,strip_report->'closedProgressiveFiles' AS receipt FROM sim_jobs WHERE id=${future}`))[0])
      .toMatchObject({stripped_at:null,receipt:{complete:true,automaticVerification:{state:"verified"}}});
    expect(engine.deleteJob).not.toHaveBeenCalled();expect(engine.stripJob).not.toHaveBeenCalled();
    expect(captureErrors.mock.calls.flat().map(String).filter(v=>v.includes("Failed query")||v.includes("strip reaper failed"))).toEqual([]);
  } finally {
    captureErrors.mockRestore();resetRetentionMemory();
    if(originalRole===undefined)delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE=originalRole;
    server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));await connection.sql.end();
    await client.db.execute(sql.raw("DROP SCHEMA IF EXISTS "+schema+" CASCADE"));await rm(volume,{recursive:true,force:true});
  }
},90000);

it.each(["rans", "rans-original", "urans", "superseded-urans"])("keeps %s point-owned images and checks every route, legend and working-file reference", async (scenario) => {
  const superseded = scenario === "superseded-urans";
  const regime = superseded ? "urans" : scenario === "rans-original" ? "rans" : scenario;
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
    await db.execute(
      sql`INSERT INTO field_color_scales VALUES(${scale},-1,1,'linear',1,'active')`,
    );
    await db.execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,storage_key,kind,role,field,mime_type,sha256,byte_size,evidence_sha256,color_scale_id)
      VALUES(${media},${rid},${item!.attempt},${`jobs/${id}/${registered}`},'image','instantaneous',${field},'image/png',${sha(registeredBytes)},6,${item!.remote.manifestSha256},${scale})`);
    const pickedAttempt = randomUUID(), pickedJob = randomUUID(), pickedMedia = randomUUID();
    if (superseded) {
      await db.execute(sql`INSERT INTO result_attempts(id,result_id,sim_job_id,engine_job_id,airfoil_id,regime)
        VALUES(${pickedAttempt},${rid},${pickedJob},${pickedJob},${foil},'urans')`);
      await db.execute(sql`INSERT INTO result_media(id,result_id,result_attempt_id,storage_key,kind,role,field,mime_type,sha256,byte_size,color_scale_id)
        VALUES(${pickedMedia},${rid},${pickedAttempt},${`jobs/${pickedJob}/${nativePath}`},'image','instantaneous',${field},'image/png',${sha("newpng")},6,${scale})`);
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
                scale: wrongLegend ? { ...legend, vmax: 2 } : legend,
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
        sha256: sha(registeredBytes), byteSize: 6, rowSha256: String(row!.sha), engineUrl: null, legend,
        ...(regime === "urans" ? { regime: "urans" } : {}),
        ...(superseded ? { currentImage: { id: pickedMedia, attemptId: pickedAttempt,
          path: `jobs/${pickedJob}/${nativePath}`, sha256: sha("newpng"), byteSize: 6, legend } } : {}),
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

it("keeps all 24 current URANS images, means and movies and authenticates every HTTP URL before and after apply", async () => {
  const volume = await mkdtemp(join(tmpdir(), "closed-retention-media-"));
  try {
    await client.db.transaction(async transaction => {
      const db = transaction as unknown as DB;
      for (const definition of tableDefinitions)
        await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
      await insertWorkerSettings(db);
      await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver})`);
      const id = randomUUID(), foil = randomUUID(), scale = randomUUID();
      const [point] = await fixture(db, id, 1);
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
      let applied = 0;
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
            plan: "d".repeat(64), files: 1, bytes: 32, mediaFiles: inventory, workingPaths: [candidate] };
        },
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
        for (const [url, expected] of urls) {
          const response = await fetchHttp(origin + url);
          expect(response.status, url).toBe(200);
          expect(response.headers.get("content-type"), url).toBe(expected.mimeType);
          expect(response.headers.get("content-length"), url).toBe(String(expected.byteSize));
          const bytes = Buffer.from(await response.arrayBuffer());
          expect(bytes, url).toEqual(physical.get(expected.path)!.bytes);
          expect(digest(bytes), url).toBe(expected.sha256);
          observed.set(url, digest(bytes));
        }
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
        const before = await readEveryUrl();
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
        for (const asset of assets.slice(0, 3)) {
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
        for (const extra of [files[0]!, { ...files[0]!, path: "cases/foil/a0/images/unregistered.mp4" }]) {
          inventory = [...files, extra];
          await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/Protected image\/working-file inventory is incomplete or overlaps/);
        }
        inventory = Array.from({ length: 513 }, (_, index) => ({ ...files[0]!, path: `cases/foil/a0/images/unknown_${index}.png` }));
        await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/omitted the protected media or working-file inventory/);
        inventory = files.map((file, index) => index ? file : { ...file, byteSize: 128 * 1024 ** 2 });
        await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/bounded byte budget/);
        inventory = files;
        const mean = assets[1]!, video = assets[2]!;
        for (const [column, value] of [["kind", null], ["role", null], ["mime_type", null], ["kind", "audio"],
          ["role", "unknown"], ["role", "mean"], ["mime_type", "image/png"], ["sha256", null], ["byte_size", 0]] as const) {
          await refusedChange(async scoped => {
            await scoped.execute(sql`UPDATE result_media SET ${sql.identifier(column)}=${value} WHERE id=${video.id}::uuid`);
            await expect(closedProgressiveJob(scoped, native, id, pinned)).rejects.toThrow(/bounded inventory of exact current-job/);
          });
        }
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
        for (const key of ["meanUrl", "meanId", "meanMimeType", "videoUrl", "videoId", "videoMimeType", "imageUrl",
          "imageId", "imageMimeType", "id", "url", "kind", "resultId", "resultAttemptId", "mimeType", "sha256",
          "byteSize", "evidenceSha256"] as const) {
          alterDetail = media => { delete (media[fields[0]!] as Record<string, unknown>)[key]; };
          await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/link or color legend changed/);
        }
        for (const [key, value] of [["mode", "fixed"], ["vmin", -1], ["vmax", 1], ["policy", "log"], ["version", 7], ["status", "retired"]] as const) {
          alterDetail = media => { media[fields[0]!]!.scale = { ...legend, [key]: value }; };
          await expect(closedProgressiveJob(db, native, id, pinned)).rejects.toThrow(/link or color legend changed/);
        }
        alterDetail = undefined;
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
        expect(applied).toBe(0);
        expect(await immutableState()).toEqual(science);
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

it("reads an automatic removal's original science across mixed before/after HZ compaction without repinning", async () => {
  await client.db.transaction(async transaction => {
    const db = transaction as unknown as DB;
    for (const definition of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
    await db.execute(sql`ALTER TABLE result_attempts ADD evidence_archive_id uuid,ADD evidence_storage_event_id uuid`);
    await db.execute(sql`ALTER TABLE progressive_worker_reports ADD sequence bigint,ADD content_signature text,ADD assignment_signature text`);
    await db.execute(sql`ALTER TABLE progressive_worker_hub_receipts ADD sequence bigint`);
    // The checkpoint-retention guard reads the receipt's full identity even
    // when this isolated fixture has no CFD receipts.
    for (const name of ["attempt_evidence_archives", "attempt_evidence_storage_events", "attempt_evidence_history_projections", "progressive_cfd_evidence"])
      await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(name)} (LIKE ${sql.identifier("public")}.${sql.identifier(name)}) ON COMMIT DROP`);
    // Use the real native decoders, including packed proofs. Only this test's
    // isolated tables stand in for storage; no shared fixture rows are changed.
    await db.execute(sql`CREATE TEMP VIEW attempt_evidence_read_events AS
      SELECT e.id,e.result_attempt_id,e.archive_id,e.action,e.completed,e.app_readback_at,e.created_at,
        attempt_evidence_expand_receipt(e.verification,jsonb_populate_record(NULL::public.attempt_evidence_archives,to_jsonb(ar))) AS verification
      FROM attempt_evidence_storage_events e JOIN attempt_evidence_archives ar ON ar.id=e.archive_id AND ar.result_attempt_id=e.result_attempt_id`);
    await db.execute(sql`CREATE TEMP VIEW attempt_evidence_read_projections AS
      SELECT p.result_attempt_id,p.archive_id,
        attempt_evidence_expand_projection(p.projection,jsonb_populate_record(NULL::public.attempt_evidence_archives,to_jsonb(ar))) AS projection
      FROM attempt_evidence_history_projections p JOIN attempt_evidence_archives ar ON ar.id=p.archive_id AND ar.result_attempt_id=p.result_attempt_id`);
    await insertWorkerSettings(db);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver})`);
    await db.execute(sql`INSERT INTO sweeper_state(id) VALUES(1)`);
    const id = randomUUID(), objects = await fixture(db, id, 4, {base: root});
    await db.execute(sql`INSERT INTO results(id,sim_job_id,current_result_attempt_id)
      SELECT result_id,sim_job_id,id FROM result_attempts WHERE sim_job_id=${id}::uuid`);
    await db.execute(sql`UPDATE result_attempts SET regime='urans',status='failed',aoa_deg=0,cl=0.43,cd=0.018,cm=-0.03,
      evidence_payload=jsonb_build_object('point',id,'force_history',jsonb_build_object('t',jsonb_build_array(0.01,0.02),
        'cl',jsonb_build_array(0.42,0.43),'cd',jsonb_build_array(0.02,0.018))) WHERE sim_job_id=${id}::uuid`);
    await db.execute(sql`UPDATE progressive_worker_reports SET sequence=1,content_signature=${sha("r")},
      assignment_signature=${objects[0]!.assignment!.contentSignature} WHERE sim_job_id=${id}::uuid`);
    await db.execute(sql`UPDATE progressive_worker_hub_receipts SET sequence=1,receipt=receipt||'{"storageOnly":true}'::jsonb WHERE sim_job_id=${id}::uuid`);

    const compact = async (attempt: string, after: boolean, packed: boolean) => {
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
    };
    const early = await compact(objects[0]!.attempt, false, false);
    let removed = false, removes = 0, restores = 0, wrongGeneration = false, changedRestore = false;
    let duringRestore: (() => Promise<void>) | undefined;
    const nativeOwner = { jobs:["1","2"] as [string,string], job:["1","3"] as [string,string], lock:["1","4"] as [string,string] };
    const backend: ClosedProgressiveBackend = {
      async reclaimClosedProgressiveFiles(job, manifests, expected, readbacks) {
        expect(manifests).toHaveLength(4);
        if (expected) {
          expect(readbacks).toHaveLength(4);
          expect(readbacks!.every(r => r.restored && r.generation === "18446744073709551614")).toBe(true);
          removed = true; removes++;
        }
        return {job_id:job,state:expected?"reclaimed":"planned",replayed:removed,plan:sha(id),files:1,bytes:64,
          nativeOwner,workingPaths:["cases/foil/transient_a0/log.pimpleFoam"],workingFilesSha256:sha("files"),mediaFiles:[],
          allocation:{fileAllocatedBytes:4096}};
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
    };
    const fetcher = vi.spyOn(globalThis,"fetch").mockImplementation(async input => {
      const owner = checkpointOwnerResponse(input);
      if (owner) return owner;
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
      const applied = await closedProgressiveJob(db,backend,id,options);
      expect(applied.settled).toBe(true);
      const saved = await savedReceipt();
      expect(saved).toMatchObject({complete:false,scientificSha256:before.scientificSha256,automaticVerification:{state:"awaiting-readback"}});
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
      // A writer or reference arriving while the full archives are restored must
      // invalidate the after-read, even though its initial hash was authentic.
      duringRestore = async () => {
        duringRestore = undefined;
        await db.execute(sql`INSERT INTO field_render_cache(storage_key) VALUES(${`jobs/${id}/cases/foil/transient_a0/log.pimpleFoam`})`);
      };
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/reference/);
      await db.execute(sql`DELETE FROM field_render_cache WHERE storage_key=${`jobs/${id}/cases/foil/transient_a0/log.pimpleFoam`}`);
      const restoredBefore = restores;
      const after = await closedProgressiveJob(db,backend,id,pinned);
      expect(restores-restoredBefore).toBe(4);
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

it.each([false,true])("keeps an unreported solver readable and records only its signed siblings as released (linked continuation %s)", async (linked) => {
  await client.db.transaction(async (tx) => {
    const db = tx as unknown as DB;
    for (const definition of tableDefinitions)
      await db.execute(sql.raw("CREATE TEMP TABLE " + definition + " ON COMMIT DROP"));
    await db.execute(sql`ALTER TABLE sync_sweep_promises ADD status text`);
    await db.execute(sql`ALTER TABLE sync_api_settings ADD remote_solver_transfer_paused boolean DEFAULT false`);
    await insertWorkerSettings(db);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES(${promiseId},${root},${solver},'cancelled')`);
    const id = randomUUID();
    const [signed] = await fixture(db, id, 1);
    await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${id}`);
    await db.execute(sql`UPDATE result_attempts SET regime='urans' WHERE id=${signed!.attempt}`);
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
    const originalRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "remote-solver";
    const backend: ClosedProgressiveBackend = {
      async reclaimClosedProgressiveFiles(job, manifests, expected, objects) {
        expect(manifests).toHaveLength(1);
        expect(manifests[0]).toMatchObject({ directory: "cases/foil/a0/evidence", regime: "urans" });
        if (expected) {
          expect(objects?.map(o => o.brokeredUploadId)).toEqual([signed!.upload]);
          applied++;
        }
        return { job_id: job, state: expected ? "reclaimed" : "planned", replayed: applied > 0,
          plan: "5".repeat(64), files: 1, bytes: 30, mediaFiles: [],
          workingPaths: [overlap ? sample.path : "cases/foil/transient_a0/log.pimpleFoam"], preservedSolver: kept };
      },
    };
    const routes: string[] = [];
    const fetcher = vi.spyOn(globalThis, "fetch").mockImplementation(async (url,init) => {
      const owner = checkpointOwnerResponse(url);
      if (owner) return owner;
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
        sawDownload = true;
        if (resumeOnDownload) hubState="active";
        if (childBusyAfterFetch) await db.execute(sql`UPDATE sim_jobs SET status='ingesting',ingest_lease_token=${randomUUID()},ingest_lease_expires_at=clock_timestamp()+interval '10 minutes' WHERE id=${child}`);
        return new Response(signed!.upload, {headers: {"content-type":"application/zstd","content-length":String(signed!.upload.length),
          "x-content-sha256":signed!.remote.storedSha256,"x-gcs-generation":signed!.remote.generation}});
      }
      expect(path.endsWith(sample.path)).toBe(true);
      return new Response(broken ? "different" : "0.1 0.03", {headers:{"content-length":"8"}});
    });
    const options = {now:clock,ageMs:1,timeoutMs:3000,keepMedia:true,preserveSolver:directory,...(linked?{linkedContinuation:child+"/"+childCase}:{})};
    try {
      const preview = await closedProgressiveJob(db,backend,id,{...options,inspect:true});
      const retainedSamplePath = sample.path;
      sample.path += ".bak";
      await expect(closedProgressiveJob(db, backend, id, { ...options, inspect: true })).rejects.toThrow(/Unreported solver/);
      sample.path = retainedSamplePath;
      const pinned = {...options, expectedPlan:preview.plan.plan!,expectedMediaSha256:preview.mediaSha256,expectedScientificSha256:preview.scientificSha256};
      expect(routes).toContain(`/jobs/${id}/files/${sample.path}`);
      expect(routes).toContain(`/api/media/jobs/${id}/${sample.path}`);
      await expect(closedProgressiveJob(db,backend,id,{...options,inspect:true,preserveSolver:undefined,linkedContinuation:undefined})).rejects.toThrow(/Unexpected preserved|continuation links differ/);
      await expect(closedProgressiveJob(db,backend,id,{...options,inspect:true,preserveSolver:"cases/foil/transient_a0"})).rejects.toThrow(/next unreported/);
      await expect(closedProgressiveJob(db,backend,id,options)).rejects.toThrow(/exact plan/);
      overlap = true;
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow(/inventory differs/);
      overlap = false;broken = true;
      await expect(closedProgressiveJob(db,backend,id,pinned)).rejects.toThrow();
      broken = false;
      await db.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${promiseId}`);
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
      const stalePreview=await closedProgressiveJob(db,backend,id,{...options,inspect:true});
      expect(stalePreview.registeredTerminalPromiseSha256).toMatch(/^[a-f0-9]{64}$/);
      const bound={...pinned,expectedRegisteredStopSha256:stalePreview.registeredTerminalPromiseSha256!};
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
      const settled=await closedProgressiveJob(db,backend,id,bound);
      expect(settled.settled).toBe(true);
      expect(settled.registeredTerminalPromise).toMatchObject({promiseId,executionId:id,solverId:solver,receivedSequence:1,
        assignmentSignature:envelope.contentSignature,stoppedReportSignature:sha("report"),promiseState:"cancelled"});
      const [unchanged]=await db.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${promiseId}`);
      expect(unchanged!.status).toBe("active");
      await db.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}`);
      hubSequence=2;
      await expect(closedProgressiveJob(db,backend,id,{...bound,inspect:true,verifyCompleted:true})).rejects.toThrow(/active ownership/);
      hubSequence=1;
      const after = await closedProgressiveJob(db,backend,id,{...bound,inspect:true,verifyCompleted:true});
      expect(after.registeredTerminalPromiseSha256).toBe(stalePreview.registeredTerminalPromiseSha256);
      expect(after.plan.preservedSolver).toEqual(kept);
      const [job] = await db.execute(sql`SELECT stripped_at,strip_report FROM sim_jobs WHERE id=${id}`);
      expect(job!.stripped_at).toBeNull();
      expect(job!.strip_report).toMatchObject({closedProgressiveSiblingFiles:{complete:true,outcome:"signed-sibling-working-files",preservedSolver:kept}});
      expect(job!.strip_report).not.toHaveProperty("closedProgressiveFiles");
      expect(applied).toBe(1);
    } finally {
      fetcher.mockRestore();
      if (originalRole === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
      else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = originalRole;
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
