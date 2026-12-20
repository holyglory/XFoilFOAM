import { analysisContentHash, type ProgressiveRemoteReport } from "@aerodb/db";
import type { DB } from "@aerodb/db/client";
import { crc32c } from "@aerodb/core/result-history-storage";
import { reportTextIdentity, readProgressiveReportArchiveText } from "@aerodb/db/progressive-report-archive";
import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { prepareHzEnvelope } from "../src/hz-attempt-custody";
import { sql } from "drizzle-orm";
import { createHash, randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { gzipSync } from "node:zlib";
import { expect } from "vitest";
import {
  NativeReportStore,
  nativeCloudProof,
  inspectNativeBundle,
  nativeHubOwner,
  requireReviewed,
  type NativeSource,
} from "../src/hz-native-report-proof";
import { nativeWorkerSource, verifyNativeRepair } from "../src/hz-native-report-worker";
import { nativeReaderBuild } from "../src/hz-native-report-peer";
import { readStoredWorkerArchiveText } from "../src/report-archive-broker-client";
import { verifiedNativeReceipt } from "../src/hz-native-report-repair";
import { readWorkerReportVolume, storeWorkerReportVolume } from "../src/worker-report-volume";

async function rolledBack(db: DB, work: (tx: DB) => Promise<void>) {
  const rollback = new Error("native report fixture rollback");
  try {
    await db.transaction(async (tx) => {
      await work(tx as unknown as DB);
      throw rollback;
    });
  } catch (e) {
    if (e !== rollback) throw e;
  }
}

// Reuse the migrated worker journey's real registered copy, receipt, projection,
// locks and report registry. The original journey continues after this rollback.
export async function exerciseNativeReportRepair(db: DB, namespace: string, id: string, fullReport: string) {
  const final: ProgressiveRemoteReport = JSON.parse(fullReport),
    job = final.executionId;
  await rolledBack(db, async (tx) => {
    await tx.execute(sql`UPDATE progressive_worker_hub_receipts SET receipt=receipt||'{"storageOnly":false}'::jsonb
      WHERE result_attempt_id=${id}::uuid`);
    await tx.execute(sql`DELETE FROM progressive_worker_reports WHERE sim_job_id=${job}::uuid`);
    await tx.execute(sql`DELETE FROM progressive_report_archive_members WHERE sim_job_id=${job}::uuid`);
    await tx.execute(sql`DELETE FROM progressive_report_archive_bundles WHERE sim_job_id=${job}::uuid`);
    const pages: Buffer[] = [];
    for (const sequences of [[1, 2, 3], [4]]) {
      const bundle = randomUUID(),
        rows = sequences.map((sequence) => {
          const body = structuredClone(final);
          body.sequence = sequence;
          if (sequence < 4) {
            body.status.state = "running";
            body.stopProof = null;
            if (sequence < 3) {
              body.result = null;
              body.status.completed_cases = 0;
            } else body.result!.state = "running";
          }
          const reportText = JSON.stringify(body),
            proof = reportTextIdentity(reportText);
          return {
            sourceKind: "worker",
            kind: "report",
            executionId: job,
            sequence,
            contentSignature: analysisContentHash(body),
            reportSha256: proof.sha256,
            reportByteSize: proof.byteSize,
            report: body,
          };
        });
      const bytes = gzipSync(rows.map((row) => JSON.stringify(row) + "\n").join(""));
      pages.push(bytes);
      const sha = createHash("sha256").update(bytes).digest("hex");
      await tx.execute(sql`INSERT INTO progressive_report_archive_bundles
        (id,source_kind,sim_job_id,bucket,object_key,generation,stored_sha256,stored_byte_size,crc32c,member_count,
          first_sequence,last_sequence,verified_at,created_at,mime_type,compression,archive_format)
        VALUES (${bundle}::uuid,'worker',${job}::uuid,'report-test',${"progressive-reports/v1/worker/" + job + "/" + sha + ".jsonl.gz"},
          '18014398509481989',${sha},${bytes.length},${crc32c(bytes)},${rows.length},${sequences[0]},${sequences.at(-1)},
          now(),now(),'application/gzip','gzip','jsonl')`);
      for (const row of rows) {
        await tx.execute(sql`INSERT INTO progressive_report_archive_members(bundle_id,source_kind,sim_job_id,sequence,
          member_kind,content_signature,report_sha256,report_byte_size,created_at) VALUES(${bundle}::uuid,'worker',${job}::uuid,
          ${row.sequence},'report',${row.contentSignature},${row.reportSha256},${row.reportByteSize},now())`);
        await tx.execute(sql`INSERT INTO progressive_worker_reports
          (sim_job_id,sequence,content_signature,report,assignment_signature,stopped_engine_job_id,acknowledged_at,archived_at,archive_bundle_id)
          VALUES(${job}::uuid,${row.sequence},${row.contentSignature},public.progressive_report_compact_header(${JSON.stringify(row.report)}::jsonb),
            ${final.assignmentSignature},${row.sequence === 4 ? job : null},now(),now(),${bundle}::uuid)`);
        if (row.sequence === 3)
          await tx.execute(sql`UPDATE progressive_worker_evidence_receipts
          SET content_signature=${row.contentSignature} WHERE sim_job_id=${job}::uuid AND sequence=3`);
      }
    }
    for (const name of ["progressive_report_archive_bundles", "progressive_report_archive_members"]) {
      const t = sql.identifier(name);
      await tx.execute(sql`INSERT INTO public.${t} SELECT * FROM ${sql.identifier(namespace)}.${t}`);
    }
    const source = await nativeWorkerSource(tx, job);
    expect(source.points).toMatchObject([{ attempt: id, sequence: 3, stopSequence: 4, storageOnly: false }]);
    expect(() => requireReviewed(source)).toThrow("Unreviewed");
    const [target, stop] = source.bundles;
    const missing: string[] = [];
    async function prepare(installed = false) {
      installProgressiveReportArchiveReader({
        async read(ref, connection) {
          if (installed) return readStoredWorkerArchiveText(connection, ref);
          const file = await readWorkerReportVolume(ref);
          if (!file) {
            missing.push(ref.storedSha256);
            throw new Error("Missing test report volume");
          }
          return readProgressiveReportArchiveText(file, ref);
        },
      });
      try {
        return await prepareHzEnvelope(tx, id, true, true);
      } finally {
        installProgressiveReportArchiveReader(null);
      }
    }
    const [jobRow] = await tx.execute(
      sql`SELECT request_payload->'remoteProgressiveExecution' AS envelope FROM sim_jobs WHERE id=${job}::uuid`,
    );
    const envelope = jobRow!.envelope;
    await proveHub(tx, source, pages, envelope, final);
    const build = await nativeReaderBuild();
    const owner = {
      hub: randomUUID(),
      hubState: analysisContentHash("hub"),
      stopSha256: analysisContentHash(final.stopProof),
    };
    const read = { ...owner, proof: nativeCloudProof(source, build, owner), readAt: Date.now() };
    const run = (expected?: string, at = Date.now()) =>
      verifyNativeRepair(tx, source, pages[0]!, { ...read, readAt: at }, build, expected);
    await expect(run()).rejects.toThrow("Independent stopped report");
    await storeWorkerReportVolume(Readable.from([pages[1]!]), stop!);
    await expect(
      verifyNativeRepair(tx, source, pages[0]!, { ...read, hub: randomUUID() }, build),
    ).rejects.toThrow("binding");
    const foreign = { ...owner, stopSha256: analysisContentHash("different stop") };
    await expect(
      verifyNativeRepair(
        tx,
        source,
        pages[0]!,
        { ...read, ...foreign, proof: nativeCloudProof(source, build, foreign) },
        build,
      ),
    ).rejects.toThrow("hub stop");
    const preview = await run();
    expect(preview).toMatchObject({ state: "preview", presentBefore: false, stopBundle: stop!.id });
    expect(await run()).toEqual(preview);
    expect(verifiedNativeReceipt(source, read, build, preview)).toEqual({ ...preview, readAt: read.readAt });
    for (const mismatch of [
      { attempts: [] },
      { members: 0 },
      { stopBundle: target!.id },
      { extra: "private" },
      { presentBefore: true },
      { version: 2 },
    ]) {
      const { state, planSha256, ...changed } = { ...preview, ...mismatch };
      expect(() =>
        verifiedNativeReceipt(source, read, build, {
          ...changed,
          state,
          planSha256: analysisContentHash(changed),
        }),
      ).toThrow("acknowledgement");
    }
    await expect(run("0".repeat(64))).rejects.toThrow("Stale");
    await expect(run(preview.planSha256, Date.now() - 400000)).rejects.toThrow("Fresh");
    await tx.execute(sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`);
    await expect(run(preview.planSha256)).rejects.toThrow("paused");
    await tx.execute(sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=false`);
    await rolledBack(tx, async (blocked) => {
      await blocked.execute(sql`UPDATE sync_api_settings SET remote_solver_auth_token=''`);
      await expect(nativeWorkerSource(blocked, job)).rejects.toThrow("authenticated upstream");
    });
    await rolledBack(tx, async (blocked) => {
      await blocked.execute(
        sql`UPDATE attempt_evidence_storage_policy SET hz_settled_receipts_enabled=false WHERE id=1`,
      );
      await expect(nativeWorkerSource(blocked, job)).rejects.toThrow("history policy");
    });
    await tx.execute(
      sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=now()+interval '1 hour'`,
    );
    await expect(run(preview.planSha256)).rejects.toThrow();
    await tx.execute(sql`UPDATE sim_jobs SET ingest_lease_token=NULL,ingest_lease_expires_at=NULL`);
    await tx.execute(sql`UPDATE sim_jobs SET engine_state='completed' WHERE id=${job}::uuid`);
    await expect(run(preview.planSha256)).rejects.toThrow("authority changed");
    await tx.execute(sql`UPDATE sim_jobs SET engine_state='cancelled' WHERE id=${job}::uuid`);
    expect(await readWorkerReportVolume(target!)).toBeNull();
    await expect(prepare()).rejects.toThrow();
    expect(missing).toEqual([target!.storedSha256]);
    const applied = await run(preview.planSha256);
    expect(verifiedNativeReceipt(source, read, build, applied, preview.planSha256)).toMatchObject({
      state: "installed-and-verified",
      planSha256: preview.planSha256,
    });
    expect(await prepare(true)).toMatchObject({
      cold: false,
      archive: { id: source.points[0]!.archive, attemptId: id },
    });
    expect(await run()).toMatchObject({ state: "already-present" });
    await expect(run(preview.planSha256)).rejects.toThrow("Stale");
    const [before] = await tx.execute(
      sql`SELECT evidence_archive_id,evidence_storage_event_id FROM result_attempts WHERE id=${id}::uuid`,
    );
    expect(before).toMatchObject({ evidence_archive_id: null, evidence_storage_event_id: null });
  });
}

async function proveHub(
  db: DB,
  source: NativeSource,
  pages: Buffer[],
  envelope: unknown,
  final: ProgressiveRemoteReport,
) {
  const p = source.points[0]!;
  await rolledBack(db, async (tx) => {
    for (const table of [
      "progressive_remote_reports",
      "progressive_cfd_execution_stops",
      "result_attempts",
    ]) {
      const t = sql.identifier(table);
      await tx.execute(sql`CREATE TEMP TABLE ${t} ON COMMIT DROP AS SELECT * FROM public.${t} WITH NO DATA`);
    }
    await tx.execute(sql`UPDATE sync_api_settings SET instance_id=gen_random_uuid()`);
    await tx.execute(sql`UPDATE sim_jobs SET status='done',engine_state='completed' WHERE id=${p.job}::uuid`);
    await tx.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,content_signature,envelope)
      VALUES (${p.job}::uuid,${p.promise}::uuid,${p.solver}::uuid,${p.assignment},${JSON.stringify(envelope)}::jsonb)`);
    await tx.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,report,content_signature)
      SELECT sim_job_id,sequence,report,content_signature FROM progressive_worker_reports`);
    await tx.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,proof,proof_signature,acknowledged_at)
      VALUES (${p.job}::uuid,${p.job},${JSON.stringify(final.stopProof)}::jsonb,${analysisContentHash(final.stopProof)},now())`);
    await tx.execute(sql`INSERT INTO result_attempts(id,result_id,sim_job_id)
      VALUES (${p.hubAttempt}::uuid,${p.hubResult}::uuid,${p.job}::uuid)`);
    await tx.execute(sql`INSERT INTO progressive_remote_evidence_receipts
      (sim_job_id,sequence,result_attempt_id,remote_result_id,remote_result_attempt_id,point_content_signature,storage_only)
      VALUES (${p.job}::uuid,${p.sequence},${p.hubAttempt}::uuid,${p.result}::uuid,${p.attempt}::uuid,${p.point},false)`);
    expect(await nativeHubOwner(tx, source)).toMatchObject({ envelope });
    await tx.execute(sql`UPDATE progressive_remote_evidence_receipts SET storage_only=true`);
    await expect(nativeHubOwner(tx, source)).rejects.toThrow("receipt");
    await tx.execute(sql`UPDATE progressive_remote_evidence_receipts SET storage_only=false`);
    await tx.execute(
      sql`UPDATE progressive_remote_reports SET content_signature=repeat('a',64) WHERE sequence=2`,
    );
    await expect(nativeHubOwner(tx, source)).rejects.toThrow("inventory");
    await tx.execute(sql`UPDATE progressive_cfd_execution_stops SET acknowledged_at=NULL`);
    await expect(nativeHubOwner(tx, source)).rejects.toThrow("stop");
  });
  const account = "fixture@report-test.iam.gserviceaccount.com";
  let drift = "";
  const request: typeof fetch = async (input, init) => {
    const url = new URL(String(input));
    if (url.hostname === "metadata.google.internal") {
      const headers = { "Metadata-Flavor": "Google" };
      return url.pathname.endsWith("/email")
        ? new Response(account, { headers })
        : Response.json({ token_type: "Bearer", access_token: "test-only" }, { headers });
    }
    const i = source.bundles.findIndex((b) => decodeURIComponent(url.pathname).endsWith("/" + b.objectKey));
    const b = source.bundles[i]!;
    expect(url.searchParams.get("generation")).toBe(b.generation);
    expect(init?.method ?? "GET").toBe("GET");
    if (url.searchParams.get("alt") === "media") {
      const data = Buffer.from(pages[i]!);
      if (drift === "late" && i === 1) data[data.length - 1] ^= 1;
      return new Response(new Uint8Array(data));
    }
    return Response.json({
      bucket: b.bucket,
      name: b.objectKey,
      generation: drift === "generation" ? "19" : b.generation,
      size: String(b.storedByteSize),
      crc32c: b.crc32c,
      contentType: "application/gzip",
      metadata: {
        sourceKind: "worker",
        byteSize: String(b.storedByteSize),
        sha256: b.storedSha256,
        executionId: p.job,
        solverId: drift === "owner" ? randomUUID() : p.solver,
        sourceInstanceId: p.instance,
        archiveFormat: "jsonl",
      },
    });
  };
  const old = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  try {
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
    const store = new NativeReportStore("report-test", account, request);
    expect(await store.verify(source, envelope)).toEqual(pages[0]);
    await expect(
      store.verify(source, { ...(envelope as object), promiseId: randomUUID() }),
    ).rejects.toThrow();
    for (drift of ["owner", "generation", "late"])
      await expect(store.verify(source, envelope)).rejects.toThrow();
    const wrong = structuredClone(source);
    wrong.bundles[0]!.members[0]!.sha = "0".repeat(64);
    await expect(inspectNativeBundle(wrong, wrong.bundles[0]!, pages[0]!, envelope)).rejects.toThrow(
      "catalog",
    );
  } finally {
    if (old === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = old;
  }
}
