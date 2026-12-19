#!/usr/bin/env python3
"""Retire HZ compute left by cancelled leases after failed attempts reached the hub.

An operator must supply exact [job, assignment signature] pairs and review the
preview. Only the local execution workspace is discarded. Every reported angle
must already have a durable brokered archive and completed native reclaim.
Neither GCS nor the evidence records can be removed or edited by this command.
"""
import argparse
import collections
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import time

SHARED = "retire-obsolete-hz-generation.py"
PIN = "d9c2bbc3f4a9b0620a736e30e26cb9b466a187506d68e902064f6d34d2966bf7"
GENERATION = "3c2d2e3e-3926-464e-b91f-ac14d638da5a"
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}\Z")
SHA = re.compile(r"[a-f0-9]{64}\Z")
RELEASE = "cancelled-compute-cloud-custody-v1"
STAGE = ".retiring-" + RELEASE
JOURNAL = STAGE + ".json"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def shared_code():
    source = Path(__file__).with_name(SHARED).read_bytes()
    require(hashlib.sha256(source).hexdigest() == PIN, "helper changed")
    return source.decode().split("# operator entry point\n")[0]


N = {"__name__": "hz_native_locks"}
exec(shared_code(), N)
VOLUME = N["VOLUME"]


def encode(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def roster(items):
    require(type(items) is list and 1 <= len(items) <= 128, "batch limit")
    for pair in items:
        require(type(pair) is list and len(pair) == 2 and all(type(x) is str for x in pair)
                and UUID.fullmatch(pair[0]) and SHA.fullmatch(pair[1]), "invalid assignment")
    require(len({x[0] for x in items}) == len(items), "duplicate assignment")
    return sorted(items)


def selection(pairs):
    return "(VALUES " + ",".join(f"('{j}'::uuid,'{s}')" for j, s in roster(pairs)) + ")"


POLICY_SHA = "41577a3a97ea16b90f8311ff78d1c341d77b169771bf33c976018b9db2119b89"


def checkpoint_hold():
    # Keep one authority for unspent allocations, including recoverable
    # zero-runtime continuation failures on a different worker.
    path = Path(__file__).resolve().parents[2] / "packages/db/src/progressive-checkpoint-authority.ts"
    data = path.read_bytes()
    require(hashlib.sha256(data).hexdigest() == POLICY_SHA, "checkpoint policy changed")
    body = data.decode().split("function unspentCheckpointHoldSql(): SQL {", 1)[1]
    sql = body.split("return sql" + chr(96), 1)[1].split(chr(96) + ";", 1)[0]
    require(sql.startswith("(checkpoint.state") and "$" not in sql, "unexpected policy")
    return sql


def retained_checkpoint_sql():
    return f"""NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions checkpoint
        LEFT JOIN progressive_cfd_evidence source_receipt ON source_receipt.attempt_token=checkpoint.source_attempt_token
        LEFT JOIN result_attempts source_result ON source_result.id=source_receipt.result_attempt_id
        WHERE (checkpoint.source_engine_job_id=j.id::text OR source_result.sim_job_id=j.id)
        AND (checkpoint.state IS NULL OR checkpoint.state NOT IN ('consumed','exhausted') OR {checkpoint_hold()}))"""


def released_child_sql(ref):
    # A mere historical parent link must not keep scratch forever. Match
    # both the parent and the engine checkpoint edge. Unsettled children,
    # including a terminal child still waiting for ingestion, remain owners.
    settled = """o.status IN ('cancelled','failed','done') AND o."ingestedAt" IS NOT NULL
            AND o."finishedAt" IS NOT NULL AND o.ingest_lease_token IS NULL
            AND NOT EXISTS (SELECT FROM progressive_cfd_attempts child
                            WHERE child.sim_job_id=o.id AND child.outcome='running')"""
    return f"""NOT EXISTS (SELECT FROM sim_jobs o WHERE o.parent_job_id=j.id AND ({settled}) IS NOT TRUE)
        AND NOT EXISTS (SELECT FROM sim_jobs o WHERE
             CASE WHEN octet_length({ref})<=36 THEN {ref} ELSE NULL::text END =j.id::text
             AND ({settled}) IS NOT TRUE)"""


def forensic_codec():
    path = Path(__file__).with_name("hz_cancelled_forensic.py")
    source = path.read_bytes()
    require(hashlib.sha256(source).hexdigest() == FORENSIC_SHA, "forensic codec changed")
    namespace = {"__name__": "hz_native_forensic", "__file__": str(path)}
    exec(compile(source, str(path), "exec"), namespace)
    return namespace


FORENSIC_SHA = "5d01aaa98ef163d8f5911b4b713cd0ab17aebd1da851fde0765cf49f9c4e215d"


def interrupted_binding(pairs, package):
    pairs = roster(pairs)
    require(len(pairs) == 1, "interrupted retirement requires one exact assignment")
    job, signature = pairs[0]
    binding = forensic_codec()["retirement_binding"](package, job=job, signature=signature, solver=N["SOLVER"])
    r = binding["registration"]
    require(r["dispatchEpochId"] == N["CURRENT"] and r["dispatchGenerationId"] == GENERATION,
            "interrupted assignment epoch/generation differs")
    return binding


def interrupted_plan(binding):
    r = binding["registration"]
    return {"acknowledgementId": binding["acknowledgementId"],
            "acknowledgementSha256": binding["acknowledgementSha256"], "scope": r["scope"],
            "proofSha256": r["proofSha256"], "proofObject": r["proofObject"], "object": r["object"],
            "originalTmpPath": binding["originalTmpPath"]}


def locked_sql(pairs, hub, *, interrupted_package=None):
    # Terminal jobs are allowed to keep their already delivered attempts.
    # An expired/cancelled promise alone is never permission to discard work.
    interrupted = interrupted_binding(pairs, interrupted_package) if interrupted_package is not None else None
    if hub:
        joins = """JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
            JOIN sync_sweep_promises p ON p.id=d.promise_id"""
        status = "((j.status='cancelled' AND j.engine_state='cancelled') OR (j.status='failed' AND j.engine_state='failed'))"
        role = f"""j.campaign_id='{N["CAMPAIGN"]}' AND d.solver_id='{N["SOLVER"]}'
            AND d.content_signature=c.signature AND d.envelope#>>'{{scope,executionId}}'=j.id::text
            AND d.envelope#>>'{{scope,generationId}}'='{GENERATION}'
            AND d.envelope#>>'{{scope,epochId}}'='{N["CURRENT"]}'
            AND EXISTS (SELECT FROM calculation_epochs WHERE current AND id='{N["CURRENT"]}')
            AND EXISTS (SELECT FROM progressive_generations WHERE id='{GENERATION}'
                AND epoch_id='{N["CURRENT"]}' AND campaign_id=j.campaign_id AND status='active' AND NOT benchmark_only)
            AND NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads u WHERE u.engine_job_id=j.id::text AND
                (u.claim_expires_at>now() OR u.state<>'bound' OR u.revoked_at IS NOT NULL))"""
    else:
        joins = """JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id
            JOIN sync_sweep_promises p ON p.id=(j.request_payload->>'syncPromiseId')::uuid"""
        status = "j.status='cancelled' AND j.engine_state IN ('cancelled','failed')"
        role = f"""i.assignment_signature=c.signature AND j.request_payload->>'remoteSolver'='true'
            AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=c.signature
            AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
            AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'='{GENERATION}'
            AND j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'='{N["CURRENT"]}'
            AND NOT COALESCE(j.strip_report ?| ARRAY['workerRetirement','historicalRawFiles','terminalRanks',
                    'postCloseRanks','closedProcessorFileRead'],false)
            AND (NOT COALESCE(j.strip_report?'closedProgressiveSiblingFiles',false) OR
                 (j.engine_state='cancelled' AND j.strip_report#>>'{{closedProgressiveSiblingFiles,complete}}'='true'
                  AND j.strip_report#>>'{{closedProgressiveSiblingFiles,outcome}}'='signed-sibling-working-files'
                  AND j.strip_report#>>'{{closedProgressiveSiblingFiles,preservedSolver,linkedContinuation}}' IS NULL
                  AND j.strip_report#>>'{{closedProgressiveSiblingFiles,verifiedArchives}}'=j.completed_cases::text))
            AND (SELECT count(*) FROM progressive_worker_reports t WHERE t.sim_job_id=j.id
                AND t.stopped_engine_job_id=j.id::text AND t.assignment_signature=c.signature)=1
            AND NOT EXISTS (SELECT FROM progressive_worker_reports t WHERE t.sim_job_id=j.id AND
                (t.acknowledged_at IS NULL OR t.assignment_signature IS DISTINCT FROM c.signature))
            AND NOT EXISTS (SELECT FROM progressive_worker_archive_deliveries t WHERE t.sim_job_id=j.id
                AND t.claim_expires_at>now())
            AND NOT EXISTS (SELECT FROM progressive_worker_archive_reclaims t WHERE t.sim_job_id=j.id AND
                (t.completed_at IS NULL OR t.claim_expires_at>now()))"""
    ref = "o.request_payload#>>'{engineRequest,continue_from,engine_job_id}'"
    count_guard = "j.completed_cases>0"
    if interrupted is not None:
        r = interrupted["registration"]
        # Every ordinary live/checkpoint/result/media guard below still applies.
        # Zero is admitted only for this exact acknowledged unpublished package.
        count_guard = (f"j.completed_cases={r['deliveredCaseCount']} AND j.id='{r['simJobId']}' "
                       f"AND c.signature='{r['dispatchSignature']}' AND p.id='{r['promiseId']}' "
                       "AND p.status='cancelled' AND j.engine_state='failed' "
                       + ("AND j.status='failed'" if hub else "AND j.status='cancelled'"))
    return f"""WITH chosen(id,signature) AS {selection(pairs)}
        SELECT j.id,j.engine_state,j.completed_cases,p.id,
            COALESCE(j.strip_report->'closedProgressiveSiblingFiles', 'null'::jsonb) FROM chosen c JOIN sim_jobs j ON j.id=c.id {joins}
        WHERE {status} AND {role} AND j.engine_job_id=j.id::text AND {count_guard}
        AND j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL AND j.ingest_lease_token IS NULL
        AND p.registered_solver_id='{N["SOLVER"]}' AND p.status IN ('cancelled','expired')
        AND NOT EXISTS (SELECT FROM sim_jobs o WHERE o.id<>j.id AND o.engine_job_id=j.id::text)
        AND {released_child_sql(ref)}
        AND {retained_checkpoint_sql() if hub else "NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions x WHERE x.source_engine_job_id=j.id::text)"}
        AND NOT EXISTS (SELECT FROM progressive_historical_raw_archives x WHERE x.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM progressive_cfd_attempts x WHERE x.sim_job_id=j.id AND x.outcome='running')
        AND NOT EXISTS (SELECT FROM solver_evidence_incomplete_quarantines x WHERE x.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM solver_evidence_orphan_quarantines x WHERE x.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.engine_job_id=j.id::text AND a.sim_job_id IS DISTINCT FROM j.id)
        AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.sim_job_id=j.id AND (
             a.engine_job_id IS DISTINCT FROM j.id::text OR a.status IS DISTINCT FROM 'failed'
             OR a.valid_for_polar IS NOT FALSE OR EXISTS (SELECT FROM result_media m WHERE m.result_attempt_id=a.id)
             OR EXISTS (SELECT FROM result_media_repairs t WHERE t.result_attempt_id=a.id AND t.completed_at IS NULL)))
        AND j.completed_cases=(SELECT count(*) FROM result_attempts a WHERE a.sim_job_id=j.id)
            {"+ (SELECT count(*) FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=j.id)" if hub else ""}
        ORDER BY j.id FOR UPDATE OF j SKIP LOCKED"""


def points_sql(pairs, hub):
    prefix = f"WITH chosen(id,signature) AS {selection(pairs)} "
    if hub:
        return prefix + """
        SELECT a.sim_job_id,jsonb_build_object(
            'id',a.id,'remote',r.remote_result_attempt_id,'rid',r.remote_result_id,'seq',r.sequence,
            'point',r.point_content_signature,'case',a.engine_case_slug,'alpha',a.aoa_deg,'method',a.method_key,
            'upload',u.id,'archive',s.id,'artifact',s.source_artifact_id,'result',a.result_id,
            'bucket',u.bucket,'key',u.object_key,'generation',u.generation,'crc',u.crc32c,
            'size',u.stored_byte_size,'sha',u.stored_sha256,'tarSize',u.tar_byte_size,'tarSha',u.tar_sha256,
            'manifest',u.manifest_sha256,'manifestSize',u.manifest_byte_size,'members',u.bundled_file_count,
            'history',CASE WHEN h.id IS NULL THEN NULL ELSE jsonb_build_object(
                'bucket',h.bucket,'key',h.object_key,'generation',h.generation,'crc',h.crc32c,
                'size',h.stored_byte_size,'sha',h.stored_sha256) END)
        FROM chosen c JOIN result_attempts a ON a.sim_job_id=c.id
        JOIN progressive_remote_evidence_receipts r ON r.sim_job_id=c.id AND r.result_attempt_id=a.id
        JOIN progressive_remote_dispatches d ON d.sim_job_id=c.id
        JOIN sync_brokered_evidence_uploads u ON u.engine_job_id=c.id::text AND u.canonical_result_attempt_id=a.id
            AND u.promise_id=d.promise_id AND u.solver_id=d.solver_id AND u.engine_case_slug=a.engine_case_slug
            AND u.remote_result_attempt_id::text=r.remote_result_attempt_id::text AND u.aoa_deg=a.aoa_deg
            AND u.remote_result_id::text=r.remote_result_id::text AND u.canonical_result_id=a.result_id
        JOIN solver_evidence_archives s ON s.result_attempt_id=a.id AND s.source_artifact_id=u.canonical_artifact_id
            AND s.state='current' AND s.superseded_by_archive_id IS NULL
        JOIN solver_evidence_blobs b ON b.id=s.blob_id AND b.bucket=u.bucket AND b.object_key=u.object_key
            AND b.generation=u.generation AND b.crc32c=u.crc32c AND b.sha256=u.stored_sha256
            AND b.byte_size=u.stored_byte_size AND b.backend='gcs' AND b.compression='zstd'
            AND b.uncompressed_tar_sha256=u.tar_sha256 AND b.uncompressed_tar_byte_size=u.tar_byte_size
        LEFT JOIN attempt_evidence_archives h ON h.result_attempt_id=a.id AND h.id=a.evidence_archive_id
        WHERE u.state='bound' AND u.bound_at IS NOT NULL AND u.verified_at IS NOT NULL
            AND u.revoked_at IS NULL AND b."verifiedAt" IS NOT NULL AND a.evidence_payload IS NOT NULL
            AND ((h.verified_at IS NOT NULL AND h.sim_job_id=a.sim_job_id) OR
                 (a.evidence_archive_id IS NULL AND COALESCE(a.evidence_payload->>'force_history',
                     a.evidence_payload->>'steady_history') IS NULL AND (a.evidence_payload->>'frame_track' IS NULL
                     OR a.evidence_payload#>>'{frame_track,missing}'='true')))
        ORDER BY a.sim_job_id,a.id FOR SHARE OF a,u,s,b NOWAIT"""
    return prefix + """
        SELECT a.sim_job_id,jsonb_build_object('remote',a.id,'rid',a.result_id,'seq',h.sequence,
            'point',h.point_content_signature,'case',a.engine_case_slug,'alpha',a.aoa_deg,'method',a.method_key,
            'id',h.receipt->>'resultAttemptId','upload',l.brokered_upload_id,
            'receipt',l.receipt->'receipt','hmac',l.receipt->>'receiptHmac')
        FROM chosen c JOIN result_attempts a ON a.sim_job_id=c.id
        JOIN progressive_worker_hub_receipts h ON h.sim_job_id=c.id AND h.result_attempt_id=a.id
        JOIN progressive_worker_archive_receipts l ON l.sim_job_id=c.id AND l.point_content_signature=h.point_content_signature
        JOIN progressive_worker_archive_reclaims t ON t.sim_job_id=c.id AND t.point_content_signature=h.point_content_signature
        JOIN progressive_worker_reports w ON w.sim_job_id=c.id AND w.sequence=h.sequence
        WHERE t.completed_at IS NOT NULL AND h.delivered_at IS NOT NULL AND l.received_at IS NOT NULL
            AND w.acknowledged_at IS NOT NULL AND w.assignment_signature=c.signature
            AND w.content_signature=l.receipt#>>'{receipt,source,progressiveEvidence,reportContentSignature}'
        ORDER BY a.sim_job_id,a.id FOR SHARE OF a,h,l,t NOWAIT"""


@contextlib.contextmanager
def database(hub):
    docker = ["docker", "exec", "-i", "app-postgres-1" if hub else "hz-solver2-postgres-1", *N["PSQL"]]
    cmd = N["ssh"]("airfoils.pro") + [" ".join(docker)] if hub else docker
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True, bufsize=1) as db:
        def query(sql):
            db.stdin.write(sql + ";\n\\echo END-CHECK\n")
            db.stdin.flush()
            rows = []
            while True:
                row = db.stdout.readline()
                require(row, "database check interrupted")
                if row == "END-CHECK\n":
                    return rows
                rows.append(row.rstrip("\n"))

        try:
            query("SET statement_timeout='45s'; SET lock_timeout='2s'; SET jit=off; "
                  "SET idle_in_transaction_session_timeout='180s'")
            yield query
        finally:
            db.stdin.close()
            db.wait(timeout=12)



def diagnostics_sql(pairs, hub):
    """Terminal failures without coefficients get signed report receipts instead of CFD archives."""
    prefix = f"WITH chosen(id,signature) AS {selection(pairs)} "
    if hub:
        return prefix + """
        SELECT d.sim_job_id,jsonb_build_object(
            'diagnostic',d.receipt,'point',d.point_content_signature,'seq',d.sequence,
            'report',r.content_signature,'bucket',b.bucket,'key',b.object_key,'generation',b.generation,
            'crc',b.crc32c,'size',b.stored_byte_size,'sha',b.stored_sha256,
            'member',m.report_sha256,'memberSize',m.report_byte_size,'history',NULL)
        FROM chosen c JOIN progressive_remote_diagnostic_receipts d ON d.sim_job_id=c.id
        JOIN progressive_remote_reports r ON (r.sim_job_id,r.sequence)=(c.id,d.sequence)
        JOIN progressive_report_archive_bundles b ON b.id=r.archive_bundle_id AND b.sim_job_id=c.id
        JOIN progressive_report_archive_members m ON m.bundle_id=b.id AND m.sim_job_id=c.id
            AND m.sequence=r.sequence AND m.content_signature=r.content_signature
        WHERE b.verified_at IS NOT NULL AND b.source_kind='remote' AND m.source_kind='remote'
          AND b.compression='gzip' AND b.archive_format='jsonl' AND m.member_kind='report'
          AND r.archived_at IS NOT NULL AND r.report->>'executionId'=c.id::text
          AND r.report->>'assignmentSignature'=c.signature
          AND d.receipt->>'kind'='retained-progressive-diagnostic'
          AND d.receipt->>'reportContentSignature'=r.content_signature
          AND d.receipt->>'pointContentSignature'=d.point_content_signature
          AND NOT EXISTS (SELECT FROM progressive_remote_evidence_receipts e
              WHERE e.sim_job_id=c.id AND e.point_content_signature=d.point_content_signature)
        ORDER BY d.sim_job_id,d.sequence,d.point_content_signature FOR SHARE OF d,r,b,m NOWAIT"""
    return prefix + """
        SELECT a.sim_job_id,jsonb_build_object('remote',a.id,'seq',h.sequence,'report',w.content_signature,
            'diagnostic',h.receipt,'point',h.point_content_signature,'case',a.engine_case_slug,
            'alpha',a.aoa_deg,'method',a.method_key,'failure',a.evidence_payload->>'failure_disposition')
        FROM chosen c JOIN result_attempts a ON a.sim_job_id=c.id
        JOIN progressive_worker_hub_receipts h ON h.sim_job_id=c.id AND h.result_attempt_id=a.id
        JOIN progressive_worker_reports w ON w.sim_job_id=c.id AND w.sequence=h.sequence
        WHERE a.status='failed' AND a.valid_for_polar IS FALSE AND a.converged IS FALSE
          AND a.cl IS NULL AND a.cd IS NULL AND a.cm IS NULL AND a.evidence_archive_id IS NULL
          AND a.evidence_payload IS NOT NULL AND a.evidence_payload->>'error' IS NOT NULL
          AND a.evidence_payload->>'force_history' IS NULL AND a.evidence_payload->>'steady_history' IS NULL
          AND a.evidence_payload->>'frame_track' IS NULL
          AND h.delivered_at IS NOT NULL AND h.receipt->>'kind'='retained-progressive-diagnostic'
          AND h.receipt->>'reportContentSignature'=w.content_signature
          AND h.receipt->>'pointContentSignature'=h.point_content_signature
          AND w.acknowledged_at IS NOT NULL AND w.assignment_signature=c.signature
          AND NOT EXISTS (SELECT FROM solver_evidence_artifacts s WHERE s.result_attempt_id=a.id)
          AND NOT EXISTS (SELECT FROM progressive_worker_archive_receipts l WHERE l.sim_job_id=c.id
                          AND l.point_content_signature=h.point_content_signature)
        ORDER BY a.sim_job_id,a.id FOR SHARE OF a,h NOWAIT"""


def complete_inventory(points, count, hub):
    ordinary = [p for p in points if "diagnostic" not in p]
    # A diagnostic is identified by its signed point and report, never a made-up result UUID.
    return (len(points) == count and len({p["point"] for p in points}) == count
            and all(len({p[k] for p in ordinary}) == len(ordinary) for k in ("remote", "id", "upload"))
            and (hub or len({p["remote"] for p in points}) == count))


def snapshot(query, pairs, hub, *, interrupted_package=None):
    held = {}
    ready = {}
    interrupted = interrupted_binding(pairs, interrupted_package) if interrupted_package is not None else None
    for line in query(locked_sql(pairs, hub, interrupted_package=interrupted_package)):
        job, engine, count, promise, sibling = line.split("|", 4)
        require(job not in ready and (0 < int(count) <= 64 or
                (interrupted is not None and job == interrupted["registration"]["simJobId"]
                 and int(count) == interrupted["registration"]["deliveredCaseCount"] == 0)), "unexpected execution")
        if interrupted is not None:
            r = interrupted["registration"]
            require(engine == "failed" and int(count) == r["deliveredCaseCount"] and promise == r["promiseId"],
                    "interrupted database scope differs")
        ready[job] = [engine, int(count), promise, [], json.loads(sibling)]
    for j, _ in pairs:
        if j not in ready:
            held[j] = "hub-owner" if hub else "worker-owner"
    selected = [p for p in pairs if p[0] in ready]
    if selected:
        for line in query(points_sql(selected, hub)):
            job, item = line.split("|", 1)
            ready[job][3].append(json.loads(item))
        gaps = [p for p in selected if ready[p[0]][1] != len(ready[p[0]][3])]
        if gaps:
            for line in query(diagnostics_sql(gaps, hub)):
                job, item = line.split("|", 1)
                ready[job][3].append(json.loads(item))
    for job, (_, count, _, points, _) in list(ready.items()):
        if not complete_inventory(points, count, hub):
            held[job] = "hub-archives" if hub else "worker-archives"
            del ready[job]
    return ready, held


# The deployed API is already the owner of the bucket. No key, token or URL
# is copied to the worker or controller. The archive was fully verified before
# the upload was bound; verify the exact immutable object again before discard.
CLOUD = r"""
import {Storage} from "@google-cloud/storage";
import {createHash} from "node:crypto";
import {readFileSync} from "node:fs";
const groups=JSON.parse(readFileSync(0,"utf8"));
const client=new Storage({retryOptions:{maxRetries:2,totalTimeout:15}});
const bucket=process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
if(!bucket || process.env.AIRFOILFOAM_DEPLOYMENT_ROLE==="remote-solver") process.exit(2);
const queue=[], output={};
for(const [id,points] of Object.entries(groups)) {
  output[id]={checked:0,bytes:0};
  for(const entry of points) {
    queue.push([id,entry,Boolean(entry.diagnostic)]);
    if(entry.history) queue.push([id,entry.history,true]);
  }
}
function check(ok,reason) { if(!ok) throw new Error(reason); }
async function verify([id,x,history]) {
  const count=output[id];
  try {
    check(x.bucket===bucket && /^[1-9]\d+$/.test(x.generation) &&
      /^[a-f0-9]{64}$/.test(x.sha) && x.key && Number.isSafeInteger(x.size) && x.size>0,
      "identity");
    const f=client.bucket(bucket).file(x.key,{generation:String(x.generation)});
    const [m]=await f.getMetadata();
    check(m.bucket===bucket && m.name===x.key && m.generation===String(x.generation) &&
      m.crc32c && m.crc32c===x.crc && m.size===String(x.size) && !m.timeDeleted,"generation");
    if(history) {
      check(x.size<=32*1024*1024,"history-limit");
      const [b]=await f.download({validation:"crc32c",decompress:false});
      check(b.length===x.size && createHash("sha256").update(b).digest("hex")===x.sha,"history");
    } else {
      const expected={"stored-sha256":x.sha,"stored-size":x.size,"tar-sha256":x.tarSha,
       "tar-size":x.tarSize,"manifest-sha256":x.manifest,"manifest-size":x.manifestSize,
       "bundled-file-count":x.members};
      for(const [k,v] of Object.entries(expected)) check(m.metadata?.[k]===String(v),"object-"+k);
    }
    count.checked++;
    count.bytes+=x.size;
  } catch(e) {
    count.error=String(e.message).match(/^(identity|generation|history(-limit)?|object-[a-z0-9-]+)$/)?.[0]
      ?? (e.code===404?"missing":"storage");
  }
}
await Promise.all(Array.from({length:6},async()=>{while(queue.length) await verify(queue.shift());}));
console.log(JSON.stringify(output));
"""


def cloud_check(groups):
    import shlex
    command = ["docker", "exec", "-i", "-w", "/app/apps/api", "app-node-api-1",
               "node", "--input-type=module", "-e", CLOUD]
    proc = subprocess.run(N["ssh"]("airfoils.pro") + [shlex.join(command)],
                          input=encode({j: x[3] for j, x in groups.items()}), timeout=100,
                          text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    require(proc.returncode == 0, "cloud reader unavailable")
    result = json.loads(proc.stdout)
    require(set(result) == set(groups), "cloud reader incomplete")
    for job, (_, _, _, points, _) in groups.items():
        assets = [x for point in points for x in (point, point["history"]) if x]
        if result[job].get("error"):
            continue
        require(result[job] == {"checked": len(assets), "bytes": sum(x["size"] for x in assets)},
                "cloud receipt differs")
    return result


def compare(job, hub, worker):
    require(hub[:3] == worker[:3], "installation identity")
    points = {}
    diagnostic = {}
    for p in hub[3]:
        if "diagnostic" in p:
            require(p["point"] not in diagnostic and SHA.fullmatch(p["member"]) and p["memberSize"] > 0,
                    "ambiguous diagnostic report")
            diagnostic[p["point"]] = p
            continue
        key = (p["case"], p["alpha"])
        require(key not in points, "ambiguous angle")
        points[key] = p
    matched = set()
    for local in worker[3]:
        key = (local["case"], local["alpha"])
        require(key not in matched, "duplicate worker angle")
        matched.add(key)
        if "diagnostic" in local:
            signed = diagnostic.pop(local["point"], None)
            receipt = local["diagnostic"]
            require(signed is not None and signed["diagnostic"] == receipt and key not in points
                    and receipt["kind"] == "retained-progressive-diagnostic" and receipt["version"] == 2
                    and receipt["executionId"] == job and receipt["failureKind"] == local["failure"]
                    and receipt["sequence"] == signed["seq"] == local["seq"]
                    and receipt["pointContentSignature"] == signed["point"] == local["point"]
                    and receipt["reportContentSignature"] == signed["report"] == local["report"]
                    and SHA.fullmatch(signed["point"]) and SHA.fullmatch(signed["report"]),
                    "diagnostic receipt")
            points[key] = dict(signed, method=local["method"])
            continue
        p = points[key]
        require("hmac" not in p and all(p[k] == local[k] for k in (
            "upload", "seq", "id", "remote", "rid", "method", "point")), "attempt identity")
        r = local["receipt"]
        canonical, remote, source = r["canonical"], r["remote"], r["source"]
        require(r["kind"] == "hub-progressive-evidence-custody" and r["brokeredUploadId"] == p["upload"]
                and canonical["resultId"] == p["result"] and canonical["resultAttemptId"] == p["id"]
                and canonical["archiveId"] == p["archive"] and canonical["artifactId"] == p["artifact"]
                and source["engineJobId"] == job and source["engineCaseSlug"] == key[0]
                and source["aoaDeg"] == key[1] and source["remoteResultAttemptId"] == p["remote"]
                and source["remoteResultId"] == p["rid"] and source["promiseId"] == hub[2]
                and source["solverId"] == N["SOLVER"]
                and source["progressiveEvidence"]["pointContentSignature"] == p["point"]
                and source["progressiveEvidence"]["sequence"] == p["seq"], "result receipt")
        require(all(remote[original] == p[field] for original, field in (
            ("generation", "generation"), ("objectKey", "key"), ("bucket", "bucket"), ("crc32c", "crc"),
            ("storedSha256", "sha"), ("storedByteSize", "size"), ("manifestSha256", "manifest"),
            ("manifestByteSize", "manifestSize"), ("bundledFileCount", "members"),
            ("tarSha256", "tarSha"), ("tarByteSize", "tarSize"))), "archive receipt")
        require(isinstance(local["hmac"], str) and len(local["hmac"]) >= 32, "missing authentication")
        p["hmac"] = local["hmac"]
        p["receipt"] = r
    require(not diagnostic and set(points) == matched, "unmatched report")
    return points


def checked_bytes(path, limit):
    require(path.resolve(strict=True) == path, "unsafe file path")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as stream:
        st = os.fstat(stream.fileno())
        require(stat.S_ISREG(st.st_mode) and 0 < st.st_size <= limit, "unexpected file size")
        data = stream.read(st.st_size + 1)
        require(len(data) == st.st_size and os.path.samestat(path.lstat(), st), "changed file")
        return data


def scientific(root, state, points):
    data = json.loads(checked_bytes(root / "result.json", 192 * 1024**2))
    require(data["job_id"] == root.name and data["state"] == state, "terminal result identity")
    remaining = set(points)
    directories = set()
    for polar in data["polars"]:
        require(polar["points"] == polar["attempts"], "additional point data")
        for a in polar["attempts"]:
            case, angle = key = (a["case_slug"], a["aoa_deg"])
            require(key in remaining and re.fullmatch(r"[a-zA-Z0-9._-]+", case)
                    and case not in (".", ".."), "additional scientific attempt")
            remaining.remove(key)
            p = points[key]
            require(a.get("method_key") == p["method"] and a.get("converged") is False
                    and not a.get("images") and not a.get("mean_images") and not a.get("video"),
                    "productive or media-bearing angle")
            if "diagnostic" in p:
                require(a.get("failure_disposition") == p["diagnostic"]["failureKind"] and a.get("error")
                        and not a.get("evidence_artifacts")
                        and all(a.get(k) is None for k in ("cl", "cd", "cm", "cl_cd", "cl_std", "cd_std", "cm_std",
                            "force_history", "steady_history", "frame_track", "urans_cycle_certificate",
                            "aperiodic_mean_certificate", "no_shedding_certificate", "rans_hold_certificate")),
                        "diagnostic with scientific output")
                continue
            if a.get("force_history") or a.get("steady_history"):
                require(p["history"], "history not archived")
            artifacts = a["evidence_artifacts"]
            names = [entry["path"] for entry in artifacts if entry["kind"] == "manifest"]
            require(len(names) == 1 and re.fullmatch(r"a[0-9]+/evidence/evidence_manifest\.json", names[0]),
                    "unsupported source evidence layout")
            folder = root / "cases" / case / Path(names[0]).parent
            require(folder not in directories and folder.resolve(strict=True) == folder,
                    "ambiguous evidence path")
            directories.add(folder)
            require(set(os.listdir(folder)) == {"brokered_hub_binding.database.json", "brokered_local_reclaim.json",
                    "brokered_local_reclaim.intent.json", "evidence_manifest.json"}, "local evidence remains")
            manifest = checked_bytes(folder / "evidence_manifest.json", 64 * 1024**2)
            require(len(manifest) == p["manifestSize"] and hashlib.sha256(manifest).hexdigest() == p["manifest"],
                    "manifest does not match cloud")
            m = json.loads(manifest)
            require(m["aoaDeg"] == angle and m["methodKey"] == p["method"]
                    and not any((m.get("media") or {}).get(name) for name in ("instantaneous", "mean", "video")),
                    "unmatched media or solver")
            members = {(x["path"], x["byteSize"], x["sha256"]) for x in m["files"]}
            excluded = set(m.get("bundleExcludes") or []) | {"frames"}
            prefix = Path(names[0]).parent.as_posix() + "/"
            pack = 0
            for entry in artifacts:
                require(entry["path"].startswith(prefix), "foreign evidence")
                name = entry["path"][len(prefix):]
                ident = (name, entry["byte_size"], entry["sha256"])
                if entry["kind"] == "manifest":
                    require(ident == ("evidence_manifest.json", p["manifestSize"], p["manifest"]), "manifest link")
                elif entry["kind"] == "engine_bundle":
                    pack += 1
                    require(ident == ("engine_evidence.tar.zst", p["size"], p["sha"]), "archive link")
                else:
                    require(ident in members and all(name != x and not name.startswith(x + "/") for x in excluded),
                            "unarchived member")
            require(pack == 1, "archive missing")
            ack, intent, done = [json.loads(checked_bytes(folder / name, 65536)) for name in (
                "brokered_hub_binding.database.json", "brokered_local_reclaim.intent.json", "brokered_local_reclaim.json")]
            auth = ack["authorization"]
            require(ack["state"] == "hub_progressive_custody" and auth == intent["authorization"] == done["authorization"]
                    and auth["jobId"] == root.name and auth["caseSlug"] == case and auth["evidenceBase"] == prefix[:-1]
                    and auth["receiptHmac"] == p["hmac"] and auth["receipt"] == p["receipt"]
                    and intent["kind"] == "brokered-local-evidence-reclaim-intent"
                    and done["state"] == "complete" and done["intentSha256"] == digest(intent)
                    and sorted(x["name"] for x in intent["paths"]) == done["deletedPaths"]
                    and sum(x["byteSize"] for x in intent["paths"]) == intent["plannedBytes"] == done["bytesDeleted"],
                    "native custody differs")
    require(not remaining, "unreported angle")
    return directories


# Read-only verification in the deployed credentialless worker environment. The
# parser streams to EOF and checks every member, including the manifest itself.
VERIFY_ABORTED = r"""
import sys,json,hashlib,os
from pathlib import Path
src=Path("/app/src")
if hashlib.sha256((src/"airfoilfoam/evidence_store.py").read_bytes()).hexdigest()!="bd77f6d39fce93b4d83ab1d1fab13a4e6450bd6a7d52dd3a99f1a41acd797738":
 raise ValueError("verifier revision")
sys.path.insert(0,str(src))
from airfoilfoam.evidence_store import verify_local_archive_manifest_members
d=Path('/data/airfoilfoam/jobs') / sys.argv[1]
if d.resolve()!=d or not d.is_dir():raise ValueError("archive root")
manifest=(d/"evidence_manifest.json").read_bytes()
if hashlib.sha256(manifest).hexdigest()!=sys.argv[2]:raise ValueError("manifest fingerprint")
archive,n=verify_local_archive_manifest_members(d/"engine_evidence.tar.zst",expected_manifest=manifest)
print(json.dumps([archive.stored_sha256,archive.stored_size,archive.tar_sha256,archive.tar_size,n]))
"""


def streamed_digest(path):
    with path.open("rb") as stream:
        st = os.fstat(stream.fileno())
        require(stat.S_ISREG(st.st_mode) and path.resolve(strict=True) == path and
                os.path.samestat(st, path.lstat()), "invalid interrupted member")
        sha = hashlib.sha256()
        while block := stream.read(1024 * 1024):
            sha.update(block)
        again = path.lstat()
        require(os.path.samestat(st, again) and st.st_size == again.st_size
                and st.st_ctime_ns == again.st_ctime_ns, "interrupted data changed")
        return sha.hexdigest(), st.st_size


def verify_aborted_bundle(root, path, sha):
    require(root.parent == VOLUME / "jobs", "wrong verifier volume")
    cmd = ["docker", "exec", "-i", "hz-solver2-sweeper-1", "nice", "-n", "19",
           "/opt/airfoilfoam-retention/bin/python", "-IB", "-",
           str(path.relative_to(root.parent)), sha]
    try:
        proc = subprocess.run(cmd, input=VERIFY_ABORTED, capture_output=True, timeout=100, check=True, text=True)
        return json.loads(proc.stdout)
    except (subprocess.SubprocessError, ValueError) as err:
        raise ValueError("unverified interrupted archive") from err


def interrupted_angle(root, folders, points, state):
    """Allow only the next unpublished, no-media angle of a cancelled sweep."""
    found = {f.parent for f in root.glob("cases/*/*/evidence/evidence_manifest.json")}
    if found == folders:
        return None
    require(state["state"] == "cancelled" and len(found - folders) == 1 and folders <= found and
            len(folders) == len(points) == state["completed_cases"] and points, "additional evidence directory")
    folder, = found - folders
    case = folder.parent.parent.name
    index = len(points)
    require(re.fullmatch(r"[a-zA-Z0-9._-]+", case) and case not in (".", "..") and
            folder == root / "cases" / case / f"a{index}" / "evidence" and
            folder.resolve(strict=True) == folder and
            set(os.listdir(folder)) == {"engine_evidence.tar.zst", "evidence_manifest.json",
                                        "openfoam", "time_directories"}, "unsupported interrupted workspace")
    request = N["stable_read"](root / "request.json", root.name)
    angles = request["aoa"]["angles"]
    require(type(angles) is list and index < len(angles) == state["total_cases"] and
            len(set(angles)) == len(angles) and {(case, a) for a in angles[:index]} == set(points)
            and all(root / "cases" / case / f"a{i}" / "evidence" in folders for i in range(index)),
            "interrupted sweep differs")
    manifest = checked_bytes(folder / "evidence_manifest.json", 64 * 1024**2)
    m = json.loads(manifest)
    media = m["media"]
    expected = Path("/data/airfoilfoam/jobs") / root.name / "cases" / case
    require(m["casePath"] == str(expected) and m["postPath"] == str(expected / f"transient_a{index}") and
            m["aoaDeg"] == angles[index] and (case, angles[index]) not in points and
            m["methodKey"] == "openfoam.urans" and all(p["method"] == m["methodKey"] for p in points.values()) and
            not any(media[key] for key in ("instantaneous", "mean", "video", "requestedFields")) and
            m.get("bundleExcludes") == ["frames"] and type(m["files"]) is list and m["files"],
            "unmatched interrupted angle")
    bundle = folder / "engine_evidence.tar.zst"
    sha = hashlib.sha256(manifest).hexdigest()
    archive, size, tar, length, count = verify_aborted_bundle(root, folder, sha)
    require(SHA.fullmatch(tar) and length > 0 and count == len(m["files"])
            and (archive, size) == streamed_digest(bundle), "unverified interrupted members")
    expected = set()
    for entry in m["files"]:
        rel = Path(entry["path"])
        require(not rel.is_absolute() and ".." not in rel.parts and len(rel.parts)>1
                and rel.parts[0] in ("openfoam", "time_directories") and str(rel) == entry["path"]
                and rel not in expected, "interrupted member path")
        expected.add(rel)
        member = folder / rel
        require(member.resolve(strict=True) == member and stat.S_ISREG(member.lstat().st_mode)
                and streamed_digest(member) == (entry["sha256"], entry["byteSize"]), "interrupted member bytes")
    actual = set()
    for item in folder.rglob("*"):
        require(not item.is_symlink(), "linked interrupted angle")
        if not item.is_dir() and item not in (bundle, folder / "evidence_manifest.json"):
            actual.add(item.relative_to(folder))
    require(expected == actual, "unlisted interrupted member")
    return {"case": case, "index": index, "angle": angles[index], "manifest": sha,
            "archive": archive, "bytes": size, "tar": tar, "members": count}


def inventory(root, directories, created_publication=None, interrupted_bundle=None, *, quarantined_paths=None):
    links = collections.Counter()
    seen = set()
    total = files = 0
    fingerprint = hashlib.sha256()
    def classify(directory):
        nonlocal total, files
        with os.scandir(directory) as stream:
            for entry in sorted(stream, key=lambda x: x.name):
                name = entry.name
                path = Path(entry.path)
                st = entry.stat(follow_symlinks=False)
                if created_publication is not None and directory == root and name == ".publication.lock":
                    require(publication_identity(st) == created_publication, "publication lock changed")
                    continue
                require((quarantined_paths is not None and path in quarantined_paths) or path == interrupted_bundle or not re.search(r"(?:\.tar(?:\..*)?$|^core(?:\..*)?$|quarantine|forensic|retention-hold|"
                                      r"\.(?:png|webp|mp4|mov|avi|mkv|vtu|vtk|vti|vtp)$)", name, re.I),
                        "local archive, diagnostic or media")
                if name == "evidence_manifest.json":
                    seen.add(directory)
                fingerprint.update(encode([str(path.relative_to(root)), st.st_dev, st.st_ino,
                                           st.st_size, st.st_mtime_ns, st.st_ctime_ns]).encode())
                require(st.st_dev == root_device, "foreign mount")
                if quarantined_paths is not None:
                    require(not stat.S_ISLNK(st.st_mode)
                            and (not stat.S_ISREG(st.st_mode) or st.st_nlink == 1), "linked or mounted quarantine workspace")
                if stat.S_ISLNK(st.st_mode):
                    require(name in ("polyMesh", "uniform") and st.st_nlink == 1, "unknown link")
                    raw = Path(os.readlink(path))
                    if raw.is_absolute():
                        container = Path("/data/airfoilfoam/jobs") / root.name
                        require(name == "polyMesh" and raw.is_relative_to(container / "meshes")
                                and ".." not in raw.parts, "foreign absolute link")
                        target = root / raw.relative_to(container)
                    else:
                        target = Path(os.path.normpath(path.parent / raw))
                    require(target.is_relative_to(root) and target.name == name and target.resolve(strict=True) == target
                            and target.is_dir(), "foreign mesh or time")
                    fingerprint.update(os.fsencode(raw))
                    files += 1
                    total += st.st_blocks * 512
                elif stat.S_ISDIR(st.st_mode):
                    total += st.st_blocks * 512
                    classify(path)
                else:
                    require(stat.S_ISREG(st.st_mode), "non-regular workspace entry")
                    files += 1
                    if st.st_nlink > 1:
                        key = (st.st_dev, st.st_ino, st.st_nlink)
                        links[key] += 1
                        if links[key] > 1:
                            continue
                    total += st.st_blocks * 512
    root_device = root.lstat().st_dev
    if quarantined_paths is not None:
        forensic_codec()["_no_mounts"](root)
    classify(root)
    require(seen == directories, "additional evidence directory")
    require(all(count == key[2] for key, count in links.items()), "shared continuation files")
    return {"files": files, "allocatedBytes": total + root.lstat().st_blocks * 512,
            "inventory": fingerprint.hexdigest()}


def position(volume, job):
    sub = volume / "submissions" / job
    root = volume / "jobs" / job
    require(root.parent.resolve(strict=True) == root.parent and sub.resolve(strict=True) == sub and
            root.parent.stat().st_dev == sub.stat().st_dev, "unexpected volume")
    return root, sub


def save_journal(journal, receipt):
    raw = encode(receipt).encode()
    fd = os.open(journal, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as target:
        target.write(raw)
        target.flush()
        os.fsync(target.fileno())
    N["sync_directory"](journal.parent)


def lock_stat(path):
    try:
        value = path.lstat()
    except FileNotFoundError:
        require(False, "lock changed")
    require(stat.S_ISREG(value.st_mode) and value.st_nlink == 1, "lock changed")
    return value


def publication_identity(value):
    require(stat.S_ISREG(value.st_mode) and value.st_nlink == 1 and value.st_size == 0,
            "publication lock changed")
    return [value.st_dev, value.st_ino, value.st_ctime_ns, value.st_mtime_ns]


def retire(volume, job, engine, points, source, live, lease, apply, expected, sibling=None, allow_interrupted=False,
           *, interrupted_package=None, assignment_signature=None):
    """Preview/apply local retirement; caller retains the existing DB/live leases.

    The internal interrupted_package opt-in is the codec's exact acknowledgement
    plus post-ack readback. Supply the immutable assignment_signature separately.
    Preview uses apply=False, expected=None; apply uses apply=True and the exact
    preview["plan"] after a fresh second restore. Do not wrap this call in the
    codec's locked_job: this function owns submission/execute/publication locks.
    No DB or cloud writes, generic hold release, or evidence edits occur here.
    """
    require(UUID.fullmatch(job) and job not in live and engine in ("cancelled", "failed"),
            "invalid or active execution")
    interrupted = None
    codec = None
    if interrupted_package is not None:
        require(not allow_interrupted and sibling is None and engine == "failed", "interrupted retirement ownership")
        interrupted = interrupted_binding([[job, assignment_signature]], interrupted_package)
        require(len(points) == interrupted["registration"]["deliveredCaseCount"], "interrupted delivered count differs")
        codec = forensic_codec()
    root, sub = position(volume, job)
    stage, journal = sub / STAGE, sub / JOURNAL
    with contextlib.ExitStack() as locks:
        locks.enter_context(N["locked"](sub / ".submission.lock"))
        read = N["stable_read"]
        require(read(sub / ".submission-accepted.json", job)["state"] == "accepted", "acceptance missing")
        if engine == "cancelled":
            require(read(sub / ".submission-cancelled.json", job)["state"] == "cancelled", "cancellation missing")
        current = None
        detached_here = False
        created_publication = None
        if os.path.lexists(journal):
            current = json.loads(checked_bytes(journal, 8192))
            require(("interruptedPackage" in current) == (interrupted is not None), "pending quarantine authority differs")
            if interrupted is not None:
                require(current["interruptedPackage"]["acknowledgementSha256"] == interrupted["acknowledgementSha256"],
                        "pending quarantine acknowledgement differs")
            created_publication = current.pop("createdPublicationLock", None)
            if interrupted is not None:
                require(current["plan"] == digest({k: v for k, v in current.items() if k != "plan"}),
                        "quarantine journal digest differs")
            require(current["job"] == job and current["authority"] == source and current["basis"] == RELEASE,
                    "different pending retirement")
        if os.path.lexists(root):
            owner = root.lstat()
            require(not os.path.lexists(stage) and root.resolve(strict=True) == root and root.is_dir()
                    and owner.st_dev == sub.stat().st_dev, "unsafe owner")
            owned_locks = {}
            def own_lock(name):
                path = root / name
                locks.enter_context(N["locked"](path))
                owned_locks[name] = lock_stat(path)

            own_lock(".execute.lock")
            publication = root / ".publication.lock"
            publication_absent = not os.path.lexists(publication)
            if not publication_absent:
                own_lock(".publication.lock")
            if created_publication is not None:
                # The exclusively created lock was absent in the original preview. A
                # crash before detach must only replay against that exact empty inode.
                require(not publication_absent and
                        publication_identity(owned_locks[".publication.lock"]) == created_publication,
                        "publication lock changed")
            state = read(root / "status.json", job)
            require(state["state"] == engine and state["active_pids"] == [] and state["completed_cases"] == len(points),
                    "unsettled engine")
            require(read(root / "request.json", job)["execution_id"] == job, "execution identity")
            extra = set()
            if sibling is not None:
                extra = {"closed_progressive_sibling_files.complete.json", "closed_progressive_sibling_files.intent.json"}
                done = read(root / "closed_progressive_sibling_files.complete.json", job)
                require(done["plan"] == sibling["planSha256"] and done["files"] == sibling["files"]
                        and done["bytes"] == sibling["bytes"] and done["preservedSolver"] == sibling["preservedSolver"]
                        and "linkedContinuation" not in done["preservedSolver"], "changed sibling proof")
            if interrupted is not None:
                extra.add(codec["HOLD"])
            require(set(os.listdir(root)) <= extra | {"cases", "meshes", "cancelled", ".execute.lock", ".execution-owner.json",
                    ".publication.lock", ".stripped.json", "request.json", "runtime.json", "status.json", "result.json",
                    "continuation-metadata", "closed_progressive_duplicate_files.complete.json",
                    "closed_progressive_duplicate_files.intent.json"}, "unknown top-level source")
            # Generic retirement never borrows quarantine authority.
            require(not os.path.lexists(root / "hz_cancelled_forensic.retention-hold.json") or interrupted is not None,
                    "forensic retention hold requires exact interrupted authority")
            if interrupted is not None:
                require(set(os.listdir(root / "cases")) == {"c2_u166"}, "foreign interrupted case")
                require(not extra - {codec["HOLD"]} and not any(os.path.lexists(root / name) for name in (
                        "continuation-metadata", "closed_progressive_duplicate_files.complete.json",
                        "closed_progressive_duplicate_files.intent.json")), "protected interrupted workspace")
            folders = scientific(root, engine, points)
            quarantine = None
            quarantine_paths = None
            if interrupted is not None:
                bound = codec["validate_retirement"](root, interrupted_package, job=job,
                        signature=assignment_signature, solver=N["SOLVER"])
                quarantine = interrupted_plan(bound)
                r = bound["registration"]
                request = read(root / "request.json", job)
                angles = request["aoa"]["angles"]
                count = r["deliveredCaseCount"]
                require(set(points) == {("c2_u166", a) for a in angles[:count]}
                        and all(p["method"] == "openfoam.urans" for p in points.values())
                        and folders == {root / f"cases/c2_u166/a{i}/evidence" for i in range(count)},
                        "prior delivered interrupted scope differs")
                folders.add(root / r["scopeCasesPath"])
                quarantine_paths = {root / codec["HOLD"], root / bound["originalTmpPath"]}
            abort = None
            bundle = None
            if allow_interrupted:
                require(engine == "cancelled" and sibling is None, "interrupted sweep ownership")
                abort = interrupted_angle(root, folders, points, state)
                if abort:
                    last = root / "cases" / abort["case"] / ("a" + str(abort["index"])) / "evidence"
                    folders.add(last)
                    bundle = last / "engine_evidence.tar.zst"
            plan = inventory(root, folders, created_publication, bundle, quarantined_paths=quarantine_paths)
            if quarantine is not None:
                plan["interruptedPackage"] = quarantine
            if abort:
                plan["unpublishedCancelledAngle"] = abort
            info = {"version": 1, "basis": RELEASE, "job": job, "authority": source, **plan}
            info["plan"] = digest(info)
            if publication_absent:
                require(not os.path.lexists(publication), "workspace changed")
            require(current is None or current == info, "changed workspace")
            current = info
            def verify_locks(directory):
                for name, before in owned_locks.items():
                    require(os.path.samestat(before, lock_stat(directory / name)), "lock changed")

            verify_locks(root)
            require(os.path.samestat(owner, root.lstat()) and lease(), "lost worker ownership")
            if not apply:
                return current
            require(current["plan"] == expected, "workspace changed since preview")
            if publication_absent:
                fd = os.open(publication, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
                try:
                    created_publication = publication_identity(os.fstat(fd))
                    os.fsync(fd)
                finally:
                    os.close(fd)
                own_lock(".publication.lock")
                require(publication_identity(owned_locks[".publication.lock"]) == created_publication,
                        "publication lock changed")
                N["sync_directory"](root)
                verify_locks(root)
                require(os.path.samestat(owner, root.lstat()) and lease(), "lost worker ownership")
            if not os.path.lexists(journal):
                saved = dict(current)
                if created_publication is not None:
                    saved["createdPublicationLock"] = created_publication
                save_journal(journal, saved)
            verify_locks(root)
            N["detach"](root, stage)
            detached_here = True
            require(os.path.samestat(owner, stage.lstat()), "detached owner")
            verify_locks(stage)
        require(current is not None, "absent or previously retired")
        if not apply:
            return current
        require(current["plan"] == expected and not os.path.lexists(root) and lease(), "changed retirement")
        if os.path.lexists(stage):
            if interrupted is not None and not detached_here:
                # A fresh call must authenticate a detached stage again. A stage
                # detached by THIS call retains its already checked native locks.
                # Partially unlinked forensic stages remain held for diagnosis.
                stage_owner = stage.lstat()
                stage_locks = {}
                for name in (".execute.lock", ".publication.lock"):
                    locks.enter_context(N["locked"](stage / name))
                    stage_locks[name] = lock_stat(stage / name)
                bound = codec["validate_retirement"](stage, interrupted_package, job=job,
                        signature=assignment_signature, solver=N["SOLVER"])
                require(interrupted_plan(bound) == current["interruptedPackage"], "detached quarantine differs")
                folder_set = {p.parent for p in stage.glob("cases/*/*/evidence/evidence_manifest.json")}
                actual = inventory(stage, folder_set, created_publication,
                        quarantined_paths={stage / codec["HOLD"], stage / bound["originalTmpPath"]})
                require(all(actual[k] == current[k] for k in actual), "detached workspace changed")
                require(os.path.samestat(stage_owner, stage.lstat()) and all(
                        os.path.samestat(before, lock_stat(stage / name)) for name, before in stage_locks.items()),
                        "detached quarantine lock/owner changed")
            require(stage.resolve(strict=True) == stage and stage.is_dir() and
                    stage.stat().st_dev == sub.stat().st_dev and shutil.rmtree.avoids_symlink_attacks, "unsafe stage")
            if interrupted is not None:
                require(lease(), "lost worker ownership before quarantine unlink")
            shutil.rmtree(stage)
            N["sync_directory"](sub)
        require(not os.path.lexists(root) and not os.path.lexists(stage), "workspace remains")
        return current


def check_volume():
    mount = subprocess.check_output(["docker", "volume", "inspect", "hz-solver2_results",
        "--format", "{{.Driver}} {{.Mountpoint}}"], text=True).strip()
    require(mount == "local " + str(VOLUME) and VOLUME.resolve(strict=True) == VOLUME,
            "unexpected volume")
    require(not any(line.split()[4].startswith(str(VOLUME) + "/jobs/") or
                    line.split()[4].startswith(str(VOLUME) + "/submissions/")
                    for line in Path("/proc/self/mountinfo").read_text().splitlines()),
            "unexpected nested mount")


def record_sql(job, item):
    require(UUID.fullmatch(job) and item["job"] == job and SHA.fullmatch(item["plan"]) and
            SHA.fullmatch(item["authority"]) and SHA.fullmatch(item["inventory"]) and
            isinstance(item["files"], int) and isinstance(item["allocatedBytes"], int), "invalid receipt")
    value = encode({**item, "state": "removed", "status": "removed"})
    require("'" not in value, "bad receipt")
    return f"""UPDATE sim_jobs SET strip_report=COALESCE(strip_report,'{{}}'::jsonb)
        || jsonb_build_object('workerRetirement','{value}'::jsonb ||
                jsonb_build_object('authorizedAt',now(),'removedAt',clock_timestamp()))
        WHERE id='{job}' AND status='cancelled' AND engine_job_id=id::text AND
        engine_state IN ('cancelled','failed') AND NOT COALESCE(strip_report ? 'workerRetirement',false)
        RETURNING id"""


def confirm_retirement(volume, job, item, *, replay=False):
    root, sub = position(volume, job)
    journal = sub / JOURNAL
    with N["locked"](sub / ".submission.lock"):
        require(not os.path.lexists(root) and not os.path.lexists(sub / STAGE), "retirement still present")
        if replay and not os.path.lexists(journal):
            return
        saved = json.loads(checked_bytes(journal, 8192))
        # A lock created during apply is only used to recover before detach.
        # It is absent from both the reviewed plan and its committed receipt.
        if "createdPublicationLock" in saved:
            identity = saved.pop("createdPublicationLock")
            require(type(identity) is list and len(identity) == 4 and
                    all(type(x) is int and x >= 0 for x in identity), "invalid publication lock")
        require(saved == item and item["job"] == job and item["basis"] == RELEASE and
                item["plan"] == digest({k: v for k, v in item.items() if k != "plan"}),
                "retirement confirmation")
        journal.unlink()
        N["sync_directory"](sub)


def confirm_committed(pairs, plans):
    """Only acknowledge an already-removed tree after an interrupted confirmation."""
    check_volume()
    with database(False) as query:
        query("BEGIN")
        rows = query(f"""WITH chosen(id,signature) AS {selection(pairs)}
            SELECT j.strip_report->'workerRetirement'
            FROM chosen c JOIN sim_jobs j ON j.id=c.id
            WHERE j.status='cancelled' AND j.engine_state IN ('cancelled','failed')
              AND j.engine_job_id=j.id::text AND j."ingestedAt" IS NOT NULL
              AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=c.signature
              AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
              AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'='{GENERATION}'
              AND j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'='{N["CURRENT"]}'
              AND j.strip_report#>>'{{workerRetirement,job}}'=j.id::text
              AND j.strip_report#>>'{{workerRetirement,basis}}'='{RELEASE}'
              AND j.strip_report#>>'{{workerRetirement,status}}'='removed'
              AND j.strip_report#>>'{{workerRetirement,state}}'='removed'
            ORDER BY j.id FOR UPDATE OF j NOWAIT""")
        documents = [json.loads(row) for row in rows]
        require({v["job"]: v["plan"] for v in documents} == plans and len(rows) == len(pairs),
                "missing committed removal")
        for doc in documents:
            for key in ("authorizedAt", "removedAt", "status", "state"):
                require(bool(doc.pop(key)), "incomplete committed removal")
            confirm_retirement(VOLUME, doc["job"], doc, replay=True)
        query("COMMIT")
    print(encode({"confirmed": len(documents)}))


def remote(pairs, hub, proofs, plans, allow_interrupted=False):
    check_volume()
    apply = plans is not None
    good = {}
    before = os.statvfs(VOLUME)
    with database(False) as query:
        query("BEGIN")
        transaction, = query("SELECT txid_current()::text")
        def lease():
            return query("SELECT txid_current_if_assigned()::text") == [transaction]
        worker, held = snapshot(query, pairs, False)
        live = N["in_use"](VOLUME)
        for job, signature in pairs:
            if job not in worker:
                continue
            try:
                require(proofs[job]["checked"] > 0 and not proofs[job].get("error"), "cloud not checked")
                proof = digest([RELEASE, job, signature, hub[job], worker[job], proofs[job]])
                points = compare(job, hub[job], worker[job])
                info = retire(VOLUME, job, worker[job][0], points, proof, live, lease,
                              apply, plans[job] if apply else None, worker[job][4], allow_interrupted)
            except (ValueError, KeyError, OSError, TypeError, IndexError) as exc:
                held[job] = str(exc)[:65] if type(exc) is ValueError else type(exc).__name__
                continue
            if apply:
                require(query(record_sql(job, info)) == [job], "retirement record mismatch")
            good[job] = info
        require(lease(), "lost worker connection")
        query("COMMIT" if apply else "ROLLBACK")
        if apply:
            for job, item in good.items():
                confirm_retirement(VOLUME, job, item)
    after = os.statvfs(VOLUME)
    print(encode({"ok": {j: [x["plan"], x["allocatedBytes"], x["files"]] for j, x in good.items()},
                  "held": held, "free": after.f_bavail * after.f_frsize,
                  "delta": (after.f_bavail-before.f_bavail) * after.f_frsize}), flush=True)


def inspect_group(query, pairs, plans, source, allow_interrupted=False):
    query("BEGIN")
    try:
        tx, = query("SELECT txid_current()::text")
        ready, held = snapshot(query, pairs, True)
        cloud = cloud_check(ready) if ready else {}
        for job, checked in cloud.items():
            if checked.get("error"):
                held[job] = "cloud-" + checked["error"]
                del ready[job]
        selected = [p for p in pairs if p[0] in ready]
        if not selected:
            return {"ok": {}, "held": held}
        require(query("SELECT txid_current_if_assigned()::text") == [tx], "lost hub ownership")
        args = [selected, ready, cloud, plans, allow_interrupted]
        command = N["ssh"]("hz-solver2") + ["ionice -c3 nice -n19 python3 -IB -"]
        proc = subprocess.run(command, input=source + "\nremote(*json.loads(" + repr(encode(args)) + "))\n",
                              text=True, stdout=subprocess.PIPE, timeout=145, check=True)
        require(query("SELECT txid_current_if_assigned()::text") == [tx], "lost hub ownership")
        out = json.loads(proc.stdout)
        require(set(out["ok"]).isdisjoint(out["held"]) and
                set(out["ok"]) | set(out["held"]) == set(ready), "incomplete confirmation")
        out["held"].update(held)
        out["objects"] = sum(cloud[j]["checked"] for j in out["ok"])
        return out
    finally:
        query("ROLLBACK")


def controller():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--discard", help="digest of the reviewed [job,signature,plan] list")
    action.add_argument("--confirm-removed", help="same digest, only finalize journals of committed removals")
    parser.add_argument("--include-aborted", action="store_true",
                        help="also authenticate one unreported trailing angle of a cancelled sweep")
    args = parser.parse_args()
    values = json.load(sys.stdin)
    require(type(values) is list and all(type(x) is list for x in values), "input")
    if args.discard is None and args.confirm_removed is None:
        pairs = roster(values)
        plans = None
    else:
        require(all(len(x) == 3 and SHA.fullmatch(x[2]) for x in values) and
                digest(sorted(values)) == (args.confirm_removed or args.discard), "exact reviewed plan required")
        pairs = roster([x[:2] for x in values])
        plans = {x[0]: x[2] for x in values}
    source = Path(__file__).read_text().split("# operator entry point\n")[0]
    source = source.replace("exec(shared_code(), N)", "exec(" + repr(shared_code()) + ", N)", 1)
    source = source.replace("def checkpoint_hold():", "def checkpoint_hold():\n    return " + repr(checkpoint_hold()), 1)
    if args.confirm_removed:
        command = N["ssh"]("hz-solver2") + ["ionice -c3 nice -n19 python3 -IB -"]
        invocation = "\nconfirm_committed(*json.loads(" + repr(encode([pairs, plans])) + "))\n"
        subprocess.run(command, input=source + invocation, text=True, timeout=90, check=True)
        return
    groups = []
    with database(True) as query:
        batch = 1 if args.include_aborted else 12
        for i in range(0, len(pairs), batch):
            group = inspect_group(query, pairs[i:i+batch], plans, source, args.include_aborted)
            groups.append(group)
            print(encode(group), flush=True)
    ready = {j: x for group in groups for j, x in group["ok"].items()}
    print(encode({"count": len(ready), "mode": "discard" if plans is not None else "preview",
                  "sha": digest([[j, s, ready[j][0]] for j, s in pairs if j in ready])}), flush=True)


# operator entry point
if __name__ == "__main__":
    controller()
