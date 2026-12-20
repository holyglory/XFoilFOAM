import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { Readable } from "node:stream";
import { CRC32C } from "@google-cloud/storage";
import { expect, vi } from "vitest";
import { sql } from "drizzle-orm";
import { createClient, type DB } from "@aerodb/db/client";
import { verifyProgressiveRemoteExecution } from "@aerodb/db";
import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import {
  canonicalReportJson,
  reportTextIdentity,
  splitProgressiveReportText,
  readProgressiveReportArchiveText,
  visitVerifiedSignedReportArchive,
} from "@aerodb/db/progressive-report-archive";
import { retainedReportInventory } from "@aerodb/db/retained-solver-reports";
import { archiveProgressiveReportBatch } from "../src/progressive-report-archive-service";
import {
  preparePromotionHistory,
  promotionForSettlement,
  withUnlockedPromotionHistory,
} from "../src/progressive-promotion-history";
import { withArchiveFixture } from "./progressive-report-archive-fixture";
import type { ArchiveFixture } from "./progressive-report-archive-fixture";
import { memoryReportObjects } from "./shared-report-object-fixture";
import { SHARED_REPORT_FORMAT, visitSharedReport, writeSharedReportPage } from "../src/shared-report-archive";

type Options = NonNullable<Parameters<typeof withArchiveFixture>[3]>;
type Put = Parameters<typeof archiveProgressiveReportBatch>[3];

export async function verifyColdPromotionHistory() {
  const client = createClient({ max: 4 }),
    parallel = createClient({ max: 2 });
  const bytes = new Map<string, Buffer>();
  const roots: string[] = [];
  let gated = false,
    corrupt = false;
  let began!: () => void, proceed!: () => void;
  const started = new Promise<void>((resolve) => {
    began = resolve;
  });
  const resume = new Promise<void>((resolve) => {
    proceed = resolve;
  });
  const put: Put = async (path, local, _kind, execution) => {
    const body = await readFile(path);
    expect(createHash("sha256").update(body).digest("hex")).toBe(local.sha256);
    const crc = new CRC32C();
    crc.update(body);
    const key = `remote/${execution}/${local.sha256}.jsonl.gz`;
    bytes.set(key, body);
    return {
      objectKey: key,
      bucket: "shared-fixture",
      generation: "9007199254740993123",
      mimeType: "application/gzip",
      compression: "gzip",
      archiveFormat: "jsonl",
      storedSha256: local.sha256,
      storedByteSize: body.byteLength,
      crc32c: crc.toString(),
      verifiedAt: new Date(),
    };
  };
  const fixture = async (options: Options) => {
    let id = "";
    await withArchiveFixture(
      client,
      "remote",
      async (f) => {
        id = f.executionId;
      },
      {
        serviceAcceptance: "ordinary",
        normalized: true,
        historyRepeats: 2,
        ...options,
      },
    );
    const [d] =
      await client.sql`SELECT envelope,content_signature,solver_id,promise_id FROM progressive_remote_dispatches WHERE sim_job_id=${id}`;
    return verifyProgressiveRemoteExecution(d.envelope, {
      executionId: id,
      solverId: d.solver_id,
      promiseId: d.promise_id,
      contentSignature: d.content_signature,
    });
  };
  const archive = (job: string) =>
    archiveProgressiveReportBatch(client.db, "remote", job, put);
  installProgressiveReportArchiveReader({
    read: async (identity) =>
      readProgressiveReportArchiveText(
        Readable.from([bytes.get(identity.objectKey)!]),
        identity,
        identity.signal,
      ),
    visitRemoteJsonl: async (root, owner, visit, signal) => {
      roots.push(root.objectKey);
      if (gated) {
        gated = false;
        began();
        await resume;
      }
      const b = bytes.get(root.objectKey)!;
      if (corrupt) {
        corrupt = false;
        throw new Error("Simulated changed pinned generation");
      }
      await visitVerifiedSignedReportArchive(
        "remote",
        Readable.from([b]),
        root,
        owner,
        visit,
        { maxMembers: root.memberCount, maxReportBytes: 512 * 1024 * 1024 },
        signal,
      );
    },
  });
  try {
    const env = await fixture({ reportCount: 260, nullPrefix: 249 });
    const id = env.scope.executionId;
    const campaign = randomUUID();
    await client.sql`INSERT INTO sim_campaigns(id,name,slug,idempotency_key) VALUES(${campaign},'cold promotion lock',${campaign},${campaign})`;
    await client.sql`UPDATE sim_jobs SET campaign_id=${campaign} WHERE id=${id}`;
    expect(await archive(id)).toBe(128); // entire first root has signed null results
    expect(await archive(id)).toBe(128);
    const firstTwo =
      await client.sql`SELECT object_key,first_sequence FROM progressive_report_archive_bundles WHERE sim_job_id=${id} ORDER BY first_sequence`;
    gated = true;
    const run = withUnlockedPromotionHistory(client.db, (prepared) =>
      client.db.transaction(async (raw) => {
        const conn = raw as unknown as DB;
        const [owner] =
          await conn.execute(sql`SELECT c.id FROM sim_campaigns c JOIN sim_jobs j ON j.campaign_id=c.id
        WHERE j.id=${id}::uuid FOR UPDATE OF c`);
        expect(owner.id).toBe(campaign);
        return promotionForSettlement(conn, env, prepared);
      }),
    );
    try {
      await started;
      // A second session acquires the exact campaign while the root read is paused.
      await parallel.db.transaction(async (tx) => {
        const [held] = await tx.execute(
          sql`SELECT id FROM sim_campaigns WHERE id=${campaign}::uuid FOR UPDATE NOWAIT`,
        );
        expect(held.id).toBe(campaign);
      });
      // This legal transition preserves the report signatures. Only the newly
      // registered root should require another physical read after revalidation.
      expect(await archive(id)).toBe(4);
    } finally {
      proceed();
    }
    expect(await run).toBeNull();
    expect(roots).not.toContain(firstTwo[0].object_key);
    expect(roots.filter((k) => k === firstTwo[1].object_key)).toHaveLength(1);
    expect(new Set(roots).size).toBe(2);
    expect(roots).toHaveLength(2);
    const before = roots.length;
    const again = await preparePromotionHistory(client.db, env);
    expect(await promotionForSettlement(client.db, env, again)).toBeNull();
    expect(roots.length).toBe(before);
    await expect(
      preparePromotionHistory(client.db, { ...env, promiseId: randomUUID() }),
    ).rejects.toThrow("owner");

    for (const [trigger, family, policy] of [
      [0, "simpleFoam", "abort_for_precalc"],
      [5, "simpleFoam", "abort_for_precalc"],
      [0, "pimpleFoam", "continue"],
    ] as const) {
      const signal = {
        trigger_aoa_deg: trigger,
        failure_disposition: "hard_solver" as const,
        attempted_aoas: [trigger],
        intentionally_omitted_aoas: [7],
      };
      const signals: Record<number, typeof signal> = { 7: signal, 8: signal, 9: signal };
      if (trigger === 0) signals[10] = signal;
      const owner = await fixture({
        reportCount: 10,
        nullPrefix: 2,
        historyRepeats: 4096,
        angles: [trigger, 7],
        promotionRun: {
          trigger,
          family,
          policy,
          // The result changes at 7, repeats through 9, and may or may
          // not retain the signal in the terminal report.
          signals,
        },
      });
      expect(await archive(owner.scope.executionId)).toBe(10);
      if (trigger === 5) {
        corrupt = true;
        await expect(preparePromotionHistory(client.db, owner)).rejects.toThrow(
          "changed pinned",
        );
      }
      const fullCopies: number[] = [];
      const nativeParse = JSON.parse;
      const parse = vi.spyOn(JSON, "parse").mockImplementation((text, reviver) => {
        const value = nativeParse(text, reviver);
        if (value?.executionId === owner.scope.executionId && value.result?.job_id === owner.scope.executionId)
          fullCopies.push(value.sequence);
        return value;
      });
      let history;
      try {
        history = await preparePromotionHistory(client.db, owner);
      } finally {
        parse.mockRestore();
      }
      // Count complete copies at the domain validator while reading the real
      // registered JSONL root. The sealed per-sequence full digests still apply.
      expect(fullCopies).toEqual([3, 7, 10]);
      const lastSignal = trigger === 0 ? 10 : 9;
      const [original] = await client.sql`SELECT content_signature FROM progressive_remote_reports
        WHERE sim_job_id=${owner.scope.executionId} AND sequence=${lastSignal}`;
      expect(history.promotion?.signature).toBe(original.content_signature);
      if (policy === "continue") {
        await expect(
          promotionForSettlement(client.db, owner, history),
        ).rejects.toThrow("signed request is not promotable");
      } else {
        expect(
          await promotionForSettlement(client.db, owner, history),
        ).toMatchObject({
          triggerAoaDeg: trigger,
          attemptedAoas: [trigger],
          intentionallyOmittedAoas: [7],
          sequence: lastSignal,
        });
      }
    }
  } finally {
    proceed();
    installProgressiveReportArchiveReader(null);
    await Promise.all([
      parallel.sql.end({ timeout: 5 }),
      client.sql.end({ timeout: 5 }),
    ]);
  }
}

export async function verifySharedColdPromotionHistory() {
  const client = createClient({ max: 4 });
  const { store, files } = memoryReportObjects();
  let fixture!: ArchiveFixture;
  let visits = 0;
  let fallbackReads = 0;
  let objectReads = 0;
  try {
    await withArchiveFixture(client, "remote", async (value) => { fixture = value; }, {
      serviceAcceptance: "ordinary",
      normalized: true,
      reportCount: 8,
      nullPrefix: 1,
      angles: [0, 7],
      promotionRun: {
        trigger: 0,
        family: "simpleFoam",
        policy: "abort_for_precalc",
        signals: {
          3: { trigger_aoa_deg: 0, failure_disposition: "hard_solver", attempted_aoas: [0], intentionally_omitted_aoas: [7] },
          7: { trigger_aoa_deg: 0, failure_disposition: "hard_solver", attempted_aoas: [0], intentionally_omitted_aoas: [7] },
          8: { trigger_aoa_deg: 0, failure_disposition: "hard_solver", attempted_aoas: [0], intentionally_omitted_aoas: [7] },
        },
      },
    });
    const [dispatch] = await client.sql`SELECT envelope,content_signature,solver_id,promise_id
      FROM progressive_remote_dispatches WHERE sim_job_id=${fixture.executionId}::uuid`;
    const envelope = verifyProgressiveRemoteExecution(dispatch.envelope, {
      executionId: fixture.executionId,
      solverId: dispatch.solver_id,
      promiseId: dispatch.promise_id,
      contentSignature: dispatch.content_signature,
    });
    const owner = {
      executionId: fixture.executionId,
      solverId: envelope.solverId,
      promiseId: envelope.promiseId,
      assignmentSignature: envelope.contentSignature,
    };
    const members = fixture.reports.map((report) => {
      const cut = splitProgressiveReportText(report.text);
      const inventory = retainedReportInventory(cut.report, report.contentSignature);
      return {
        sequence: report.sequence,
        signature: report.contentSignature,
        reportSha256: reportTextIdentity(report.text).sha256,
        reportByteSize: reportTextIdentity(report.text).byteSize,
        inventorySignature: inventory.signature,
        sourceCount: inventory.sourceCount,
        sourceListSha256: reportTextIdentity(canonicalReportJson(inventory.sources)).sha256,
        prefix: cut.prefix,
        suffix: cut.suffix,
        resultHash: cut.result ? reportTextIdentity(cut.result).sha256 : null,
        resultSize: cut.result ? Buffer.byteLength(cut.result) : undefined,
        loadResult: cut.result ? async () => cut.result! : undefined,
      };
    });
    const copied = await writeSharedReportPage(store, owner, members);
    const [bundle] = await client.sql`INSERT INTO progressive_report_archive_bundles
      (source_kind,sim_job_id,bucket,object_key,generation,mime_type,compression,archive_format,
       stored_sha256,stored_byte_size,crc32c,member_count,first_sequence,last_sequence,verified_at)
      VALUES('remote',${fixture.executionId}::uuid,${store.bucket},${copied.pin.key},${copied.pin.generation},
        'application/gzip','gzip',${SHARED_REPORT_FORMAT},${copied.pin.sha256},${copied.pin.size},${copied.pin.crc32c},
        ${members.length},${members[0].sequence},${members.at(-1)!.sequence},clock_timestamp()) RETURNING id`;
    await client.sql`INSERT INTO progressive_report_archive_members
      (bundle_id,source_kind,sim_job_id,sequence,member_kind,content_signature,report_sha256,report_byte_size)
      SELECT ${bundle.id}::uuid,'remote',${fixture.executionId}::uuid,sequence,'report',signature,report_sha256,report_byte_size
      FROM jsonb_to_recordset(${JSON.stringify(members.map(member => ({ sequence:member.sequence,signature:member.signature,
        report_sha256:member.reportSha256,report_byte_size:member.reportByteSize })))}::jsonb)
      AS member(sequence bigint,signature text,report_sha256 text,report_byte_size bigint)`;
    const changed = await client.sql`UPDATE progressive_remote_reports report
      SET archive_bundle_id=${bundle.id}::uuid,archived_at=clock_timestamp(),
        report=progressive_report_compact_header(report.report),result_payload_hash=NULL
      FROM progressive_report_archive_members member
      WHERE member.bundle_id=${bundle.id}::uuid AND member.sim_job_id=report.sim_job_id
        AND member.sequence=report.sequence AND member.content_signature=report.content_signature
        AND report.archive_bundle_id IS NULL AND report.archived_at IS NULL RETURNING report.sequence`;
    expect(changed).toHaveLength(members.length);
    const counted = {...store,read:async (pin:Parameters<typeof store.read>[0], limit:number, signal?:AbortSignal) => {
      objectReads++;
      return store.read(pin,limit,signal);
    }};
    installProgressiveReportArchiveReader({
      read:async () => {
        fallbackReads++;
        throw new Error("shared promotion used per-member fallback");
      },
      visitRemoteSharedResult:async (root, rootOwner, expected, visit, signal) => {
        visits++;
        await visitSharedReport(counted,root,rootOwner,expected,visit,signal);
      },
    });
    const started = performance.now();
    const history = await preparePromotionHistory(client.db, envelope);
    const elapsed = performance.now() - started;
    expect(history.promotion).not.toBeNull();
    expect(visits).toBe(1);
    expect(fallbackReads).toBe(0);
    expect(objectReads).toBe(1 + new Set(members.map((member) => member.resultHash).filter(Boolean)).size);
    expect(elapsed).toBeLessThan(30_000);
    console.info("Shared promotion service-boundary read", JSON.stringify({
      elapsedMs:Math.round(elapsed),visits,fallbackReads,objectReads,
      distinctResults:new Set(members.map((member) => member.resultHash).filter(Boolean)).size,
    }));
    expect(await promotionForSettlement(client.db, envelope, history)).toEqual(history.promotion);
    // Keep the measured values attached to a real service-boundary assertion.
    expect(files.size).toBeGreaterThan(0);
  } finally {
    installProgressiveReportArchiveReader(null);
    await client.sql.end({ timeout: 5 });
  }
}
