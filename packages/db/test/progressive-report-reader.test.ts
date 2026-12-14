import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { analysisContentHash } from "../src/analysis-target";
import { canonicalReportJson, parseReportJson, reportTextIdentity, reportValidationValue } from "../src/progressive-report-archive";
import { createClient, type DB } from "../src/client";
import {
  installProgressiveReportArchiveReader,
  readProgressiveReport,
  resolveStoredProgressiveReport,
  withWorkerReportPageReads,
  type ProgressiveReportArchiveIdentity,
  type ProgressiveReportSourceKind,
} from "../src/progressive-report-reader";
import { archiveReportFixture } from "../test-support/progressive-report-archive-fixture";
import * as workerOwnership from "../src/registered-worker-archive-owner";
import {
  withWorkerReportDeliveryConnection, withWorkerReportDeliveryReads, workerReportArchiveTimeout,
} from "../src/progressive-report-reader";

const client = createClient({ max: 1 });
afterAll(() => client.sql.end());
afterEach(() => installProgressiveReportArchiveReader(null));

async function isolated(run: (db: DB) => Promise<void>) {
  const rollback = new Error("rollback exact report reader fixture");
  await expect(client.db.transaction(async (tx) => {
    await run(tx as unknown as DB);
    throw rollback;
  })).rejects.toBe(rollback);
}

async function fixture(db: DB, sourceKind: ProgressiveReportSourceKind, nullResult = false) {
  const executionId = randomUUID();
  const report = {
    version: 1, executionId, sequence: 3, solverId: randomUUID(), promiseId: randomUUID(),
    assignmentSignature: "a".repeat(64),
    status: { job_id: executionId, state: "cancelled", total_cases: 0, completed_cases: 0 },
    result: nullResult ? null : { job_id: executionId, state: "cancelled", polars: [], diagnostic: "exact π text" },
    stopProof: { job_id: executionId, execution_stopped: true },
  };
  const table = sql.identifier(sourceKind === "remote" ? "progressive_remote_reports" : "progressive_worker_reports");
  await db.execute(sql`CREATE TEMP TABLE ${table} (sim_job_id uuid,sequence bigint,content_signature text,
    report jsonb, PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
  const reference = { sourceKind, executionId, sequence: report.sequence, contentSignature: analysisContentHash(report) };
  await db.execute(sql`INSERT INTO ${table} VALUES (${executionId}::uuid,${report.sequence},
    ${reference.contentSignature},${JSON.stringify(report)}::jsonb)`);
  return { report, reference, table };
}

it.each(["remote", "worker"] as const)("restores exact archived %s reports with distinct raw and canonical digests", async (sourceKind) => {
  await isolated(async (db) => {
    const { report, reference, table } = await fixture(db, sourceKind);
    expect(await readProgressiveReport(db, reference)).toEqual(report);
    const archived = await archiveReportFixture(db, sourceKind, reference.executionId, reference.sequence);
    expect(archived.proof.sha256).not.toBe(reference.contentSignature);
    const read = vi.fn(async (_identity: ProgressiveReportArchiveIdentity, connection: DB) => {
      expect(connection === db, "Archive ownership reads must use the selecting transaction").toBe(true);
      return archived.text;
    });
    installProgressiveReportArchiveReader({ read });
    const before = await db.execute(sql`SELECT to_jsonb(report.*) AS row FROM ${table} report`);
    expect(await readProgressiveReport(db, reference)).toEqual(report);
    expect(read).toHaveBeenCalledOnce();
    expect(read.mock.calls[0][0]).toMatchObject({
      sourceKind, memberKind: "report", executionId: reference.executionId, sequence: reference.sequence,
      signature: reference.contentSignature, reportSha256: archived.proof.sha256, reportByteSize: archived.proof.byteSize,
      generation: "7", storedSha256: "b".repeat(64), memberCount: 1,
    });
    expect(Object.keys(read.mock.calls[0][0]).some((key) => /credential|token|secret/i.test(key))).toBe(false);
    expect(await db.execute(sql`SELECT to_jsonb(report.*) AS row FROM ${table} report`)).toEqual(before);
  });
});

it("restores marked null-result snapshots even with a retained stopProof and rejects an absent reader", async () => {
  await isolated(async (db) => {
    const { report, reference, table } = await fixture(db, "worker", true);
    const archived = await archiveReportFixture(db, "worker", reference.executionId, reference.sequence);
    // New compaction preserves both null and the proof; only its marker shows
    // that status/accounting fields may have been removed.
    await db.execute(sql`UPDATE ${table} SET report=report||'{"archivedReport":true,"result":null}'::jsonb`);
    const [stored] = await db.execute(sql`SELECT report,content_signature FROM ${table}`);
    await expect(resolveStoredProgressiveReport(db, "worker", stored, reference.executionId)).rejects.toThrow("not installed");
    const read = vi.fn(async () => archived.text);
    installProgressiveReportArchiveReader({ read });
    expect(await resolveStoredProgressiveReport(db, "worker", stored, reference.executionId)).toEqual(report);
    expect(read).toHaveBeenCalledOnce();
  });
});

it("restores legacy compact headers without the explicit marker", async () => {
  await isolated(async (db) => {
    const { report, reference, table } = await fixture(db, "remote");
    const archived = await archiveReportFixture(db, "remote", reference.executionId, reference.sequence);
    await db.execute(sql`UPDATE ${table} SET report=report-'archivedReport'`);
    const [stored] = await db.execute(sql`SELECT report,content_signature FROM ${table}`);
    installProgressiveReportArchiveReader({ read: async () => archived.text });
    expect(await resolveStoredProgressiveReport(db, "remote", stored, reference.executionId)).toEqual(report);
  });
});

it("does not rehash, query or reject older fixture shapes on the live consumer path", async () => {
  const execute = vi.fn(() => { throw new Error("live fast path queried storage"); });
  const db = { execute } as unknown as DB;
  for (const report of [
    { version: 1, executionId: randomUUID(), sequence: 1, result: null, stopProof: { execution_stopped: true } },
    { result: { state: "completed", polars: [] } },
  ]) {
    expect(await resolveStoredProgressiveReport(db, "worker", { report, content_signature: "legacy-fixture" },
      "executionId" in report ? report.executionId! : "legacy-fixture")).toBe(report);
  }
  expect(execute).not.toHaveBeenCalled();
});

it("checks exact raw bytes before parsing the report", async () => {
  await isolated(async (db) => {
    const { report, reference } = await fixture(db, "remote");
    await archiveReportFixture(db, "remote", reference.executionId, reference.sequence);
    installProgressiveReportArchiveReader({ read: async () => JSON.stringify(report) });
    await expect(readProgressiveReport(db, reference)).rejects.toThrow("member bytes changed");
  });
});

it.each(["changed-content", "compact-body"] as const)("refuses authenticated raw bytes containing %s", async (kind) => {
  await isolated(async (db) => {
    const { reference } = await fixture(db, "remote");
    const archived = await archiveReportFixture(db, "remote", reference.executionId, reference.sequence, {
      memberText: (text) => {
        const value = JSON.parse(text);
        return JSON.stringify(kind === "changed-content"
          ? { ...value, status: { ...value.status, completed_cases: 1 } }
          : { ...value, archivedReport: true, result: { state: "cancelled" } });
      },
    });
    installProgressiveReportArchiveReader({ read: async () => archived.memberText });
    await expect(readProgressiveReport(db, reference)).rejects.toThrow("exact stored identity");
  });
});

it("refuses missing member custody and a different sequence or signature without trying another report", async () => {
  await isolated(async (db) => {
    const { reference } = await fixture(db, "worker");
    const archived = await archiveReportFixture(db, "worker", reference.executionId, reference.sequence, { omitMember: true });
    const read = vi.fn(async () => archived.text);
    installProgressiveReportArchiveReader({ read });
    await expect(readProgressiveReport(db, { ...reference, sequence: reference.sequence + 1 })).rejects.toThrow("not found");
    await expect(readProgressiveReport(db, { ...reference, contentSignature: "f".repeat(64) })).rejects.toThrow("not found");
    await expect(readProgressiveReport(db, reference)).rejects.toThrow("member custody");
    expect(read).not.toHaveBeenCalled();
  });
});

it("keeps the real archive catalog immutability guard enabled", async () => {
  await isolated(async (db) => {
    const { reference } = await fixture(db, "remote");
    const archived = await archiveReportFixture(db, "remote", reference.executionId, reference.sequence);
    await expect(db.transaction(async (tx) => {
      await tx.execute(sql`DELETE FROM public.progressive_report_archive_members WHERE bundle_id=${archived.bundleId}::uuid`);
    })).rejects.toThrow("immutable");
    await expect(db.transaction(async (tx) => {
      await tx.execute(sql`UPDATE public.progressive_report_archive_members SET report_sha256=${"f".repeat(64)}
        WHERE bundle_id=${archived.bundleId}::uuid`);
    })).rejects.toThrow("immutable");
    installProgressiveReportArchiveReader({ read: async () => archived.text });
    await expect(readProgressiveReport(db, reference)).resolves.toMatchObject({ executionId: reference.executionId });
  });
});

it("bounds a stalled restore, aborts the transport and preserves the archived row", async () => {
  await isolated(async (db) => {
    const { reference, table } = await fixture(db, "remote");
    await archiveReportFixture(db, "remote", reference.executionId, reference.sequence);
    let signal: AbortSignal | undefined;
    installProgressiveReportArchiveReader({ read: async (identity) => {
      signal = identity.signal;
      return new Promise<string>((_resolve, reject) => identity.signal.addEventListener("abort", () => reject(new Error("aborted")), { once: true }));
    } }, { timeoutMs: 20 });
    const before = await db.execute(sql`SELECT to_jsonb(report.*) AS row FROM ${table} report`);
    await expect(readProgressiveReport(db, reference)).rejects.toMatchObject({
      message: "Archived progressive full report read timed out",
      member: { ...reference, generation: expect.any(String), reportSha256: expect.stringMatching(/^[a-f0-9]{64}$/), reportByteSize: expect.any(Number) },
    });
    expect(signal?.aborted).toBe(true);
    expect(await db.execute(sql`SELECT to_jsonb(report.*) AS row FROM ${table} report`)).toEqual(before);
  });
});

it("shares only concurrent authenticated reads of the same exact remote member and discards failures", async () => {
  await isolated(async (db) => {
    const { report, reference } = await fixture(db, "remote");
    const archived = await archiveReportFixture(db, "remote", reference.executionId, reference.sequence);
    const owner = { solverId: report.solverId, promiseId: report.promiseId, assignmentSignature: report.assignmentSignature };
    const gate = () => {
      let release!: () => void;
      const pending = new Promise<void>((r) => { release = r; });
      return { pending, release };
    };
    for (const damaged of [false, true]) {
      const opened = gate(), finish = gate(), selected = gate();
      const read = vi.fn(async () => {
        opened.release();
        await finish.pending;
        return damaged ? archived.text + " " : archived.text;
      });
      installProgressiveReportArchiveReader({ read });
      const secondDb = new Proxy(db, {
        get(target, key) {
          if (key !== "execute") return Reflect.get(target, key);
          return async (query: Parameters<DB["execute"]>[0]) => {
            const rows = await target.execute(query);
            selected.release();
            return rows;
          };
        },
      });
      const first = readProgressiveReport(db, reference, owner);
      await opened.pending;
      const second = readProgressiveReport(secondDb, reference, owner);
      const both = Promise.allSettled([first, second]);
      await selected.pending;
      await new Promise<void>((resolve) => setImmediate(resolve));
      try {
        await expect(readProgressiveReport(db, reference, { ...owner, solverId: randomUUID() })).rejects.toThrow(/another dispatch/);
        expect(read).toHaveBeenCalledTimes(1);
      } finally { finish.release(); }
      const results = await both;
      expect(results.map((r) => r.status)).toEqual(damaged ? ["rejected", "rejected"] : ["fulfilled", "fulfilled"]);
      if (!damaged) {
        expect(results[0]).toMatchObject({ value: report });
        if (results[0]!.status === "fulfilled") expect(Object.isFrozen(results[0]!.value.status)).toBe(true);
      }
      read.mockResolvedValueOnce(archived.text);
      await expect(readProgressiveReport(db, reference, owner)).resolves.toEqual(report);
      expect(read).toHaveBeenCalledTimes(2);
    }
  });
});

it.each(["90071992547409931234567890", "1e400"])("reopens each shared result and returns an independent native value for %s", async number => {
  const executionId = randomUUID(), owner = { solverId: randomUUID(), promiseId: randomUUID(), assignmentSignature: "e".repeat(64) };
  const token = `{"job_id":${JSON.stringify(executionId)},"values":[${number},-0,1.00]}`;
  const frames = [2,3].map(sequence => {
    const text = `{"result":${token},"version":1,"status":{"job_id":${JSON.stringify(executionId)}},"sequence":${sequence},"executionId":${JSON.stringify(executionId)},${JSON.stringify(owner).slice(1)}`;
    const ref = { sourceKind: "worker" as const, executionId, sequence,
      contentSignature: reportTextIdentity(canonicalReportJson(parseReportJson(text))).sha256 };
    return { text, ref, proof: reportTextIdentity(text) };
  });
  let current = frames[0]!, returned = current.text, tokenSha = reportTextIdentity(token).sha256;
  const read = vi.fn(async () => returned), bundle = randomUUID();
  installProgressiveReportArchiveReader({ read });
  const db = { execute: async () => [{ report: { ...owner, archivedReport: true }, archived_at: "now",
    archive_bundle_id: bundle, verified_at: "now", report_sha256: current.proof.sha256, report_byte_size: current.proof.byteSize,
    bucket: "isolated", object_key: "worker/page", generation: "18446744073709551614", mime_type: "application/gzip",
    compression: "gzip", archive_format: "worker-result-ref-v1", stored_sha256: "c".repeat(64), stored_byte_size: 1500,
    crc32c: "AAAAAA==", member_count: 2, first_sequence: 2, last_sequence: 3, worker_result_sha256: tokenSha }] } as unknown as DB;
  await withWorkerReportPageReads(async () => {
    const first = await readProgressiveReport(db,current.ref,owner);
    expect(first).toEqual(reportValidationValue(parseReportJson(current.text)));
    (first.result as unknown as {values: unknown[]}).values.length = 0;
    current = frames[1]!; returned = current.text;
    expect(await readProgressiveReport(db,current.ref,owner)).toEqual(reportValidationValue(parseReportJson(current.text)));
    returned += " ";
    await expect(readProgressiveReport(db,current.ref,owner)).rejects.toThrow("member bytes changed");
    returned = current.text;
    tokenSha = "d".repeat(64);
    await expect(readProgressiveReport(db,current.ref,owner)).rejects.toThrow("registered token");
  });
  expect(read).toHaveBeenCalledTimes(4);
});

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>(done => { resolve = done; });
  return { promise, resolve };
}

// Transport/coalescing fixtures are intentionally isolated. The normal worker
// outbox test exercises these reads through real signed ownership and SQL guards.
function workerDeliveryFixture(timeoutMs = 1000) {
  const executionId = randomUUID();
  const report = { version: 1, executionId, sequence: 3, solverId: randomUUID(), promiseId: randomUUID(),
    assignmentSignature: "a".repeat(64), status: { job_id: executionId, state: "cancelled" },
    result: { job_id: executionId, state: "cancelled", polars: [], values: [1, 2] } };
  const body = JSON.stringify(report);
  const raw = reportTextIdentity(body);
  const reference = { sourceKind: "worker" as const, executionId, sequence: 3, contentSignature: analysisContentHash(report) };
  const owned = { workerInstance: randomUUID(), baseUrl: "https://isolated-worker-reader.test", authToken: "isolated-test-only",
    envelope: { solverId: report.solverId, promiseId: report.promiseId, contentSignature: report.assignmentSignature } };
  const owner = vi.spyOn(workerOwnership, "registeredWorkerArchiveOwner").mockImplementation(async () =>
    owned as Awaited<ReturnType<typeof workerOwnership.registeredWorkerArchiveOwner>>);
  const row = { report: { ...report, result: undefined, archivedReport: true }, archived_at: "now", verified_at: "now",
    archive_bundle_id: randomUUID(), report_sha256: raw.sha256, report_byte_size: raw.byteSize,
    bucket: "isolated", object_key: "worker/archive", generation: "7", mime_type: "application/gzip",
    compression: "gzip", archive_format: "jsonl", stored_sha256: "b".repeat(64), stored_byte_size: 100,
    crc32c: "AAAAAA==", member_count: 1, first_sequence: 3, last_sequence: 3,
    worker_read_binding: "c".repeat(64), native_binding_valid: true };
  const execute = vi.fn(async () => [{ ...row }]);
  const db = { execute } as unknown as DB;
  const read = vi.fn(async (_identity: ProgressiveReportArchiveIdentity, _db: DB) => body);
  const reader = { read };
  installProgressiveReportArchiveReader(reader, { timeoutMs });
  const restore = (connection = db) => readProgressiveReport(connection, reference);
  const run = <T>(action: () => Promise<T>, connection = db) => withWorkerReportDeliveryReads(connection, action);
  return { report, reference, body, owned, owner, row, execute, db, read, reader, restore, run };
}

it("coalesces concurrent worker delivery reads and serial receipt preparation with independent consumer values", async () => {
  const fixture = workerDeliveryFixture();
  const { db, run, restore, read, body, report, execute, owner } = fixture;
  const opened = deferred(), finish = deferred();
  const pending: Promise<unknown>[] = [];
  read.mockImplementation(async () => { opened.resolve(); await finish.promise; return body; });
  try {
    const first = run(async () => {
      const a = await restore();
      (a.result as unknown as { values: number[] }).values.length = 0;
      const child = { execute: db.execute } as unknown as DB;
      const b = await withWorkerReportDeliveryConnection(db, child, () => restore(child));
      expect(b).toEqual(report);
      expect(a).not.toBe(b);
      expect(a.result).not.toBe(b.result);
      expect(Object.isFrozen(b.result)).toBe(false);
      expect(read).toHaveBeenCalledOnce();
      return b;
    });
    pending.push(first);
    await opened.promise;
    const second = run(() => restore());
    pending.push(second);
    await new Promise<void>(done => setImmediate(done));
    expect(read).toHaveBeenCalledOnce();
    finish.resolve();
    const [a, b] = await Promise.all([first, second]);
    expect(a).toEqual(b);
    expect(a).not.toBe(b);
    expect(execute.mock.calls.length).toBeGreaterThanOrEqual(9);
    await expect(run(() => restore())).resolves.toEqual(report);
    expect(read).toHaveBeenCalledTimes(2);
  } finally { finish.resolve(); await Promise.allSettled(pending); owner.mockRestore(); }
});

it.each(["90071992547409931234567890", "1e400"])("keeps native report values and separate consumer objects during worker preparation (%s)", async number => {
  const { run, restore, read, row, reference, body, owner } = workerDeliveryFixture();
  const text = body.replace('"values":[1,2]', `"values":[${number},-0]`);
  const proof = reportTextIdentity(text);
  row.report_sha256 = proof.sha256;
  row.report_byte_size = proof.byteSize;
  reference.contentSignature = reportTextIdentity(canonicalReportJson(parseReportJson(text))).sha256;
  read.mockResolvedValue(text);
  try {
    await run(async () => {
      const first = await restore();
      expect(first).toEqual(reportValidationValue(parseReportJson(text)));
      (first.result as unknown as { values: unknown[] }).values.length = 0;
      const second = await restore();
      expect(second).toEqual(reportValidationValue(parseReportJson(text)));
      expect(first.result).not.toBe(second.result);
      expect(read).toHaveBeenCalledOnce();
    });
  } finally { owner.mockRestore(); }
});

it("does not reuse worker preparation across databases, reader installs, catalog pins or owner bindings", async () => {
  const { db, run, restore, read, reader, row, owned, owner } = workerDeliveryFixture();
  try {
    await run(async () => {
      await restore();
      const foreign = { execute: db.execute } as unknown as DB;
      await restore(foreign); // Not a child leased by this operation.
      expect(read).toHaveBeenCalledTimes(2);
      row.generation = "8";
      await restore();
      expect(read).toHaveBeenCalledTimes(3);
      row.worker_read_binding = "d".repeat(64); // Credential/registration/link change.
      await restore();
      expect(read).toHaveBeenCalledTimes(4);
      installProgressiveReportArchiveReader(reader);
      await restore();
      expect(read).toHaveBeenCalledTimes(5);
      owned.envelope.promiseId = randomUUID();
      await expect(restore()).rejects.toThrow("another dispatch");
      expect(read).toHaveBeenCalledTimes(5);
    });
  } finally { owner.mockRestore(); }
});

it("refuses changed member custody, revoked native bindings and owner drift before prepared reuse", async () => {
  const { run, restore, read, row, owner, body } = workerDeliveryFixture();
  try {
    await run(async () => {
      await restore();
      row.verified_at = "";
      await expect(restore()).rejects.toThrow("verified member custody");
      expect(read).toHaveBeenCalledOnce();
      row.verified_at = "now";
      row.object_key = `/remote/${row.report.executionId}/${row.stored_sha256}.jsonl.gz`;
      row.native_binding_valid = false;
      await expect(restore()).rejects.toThrow("current exact delivery owner binding");
      expect(read).toHaveBeenCalledOnce();
    });
    row.object_key = "worker/archive";
    row.native_binding_valid = true;
    read.mockImplementationOnce(async () => {
      row.worker_read_binding = "e".repeat(64);
      return body;
    });
    await expect(run(() => restore())).rejects.toThrow("owner changed during preparation");
  } finally { owner.mockRestore(); }
});

it("evicts failed worker preparation and disposes successful preparation when the operation fails", async () => {
  const { run, restore, read, body, owner } = workerDeliveryFixture();
  try {
    const receiptError = new Error("receipt rejected");
    await expect(run(async () => {
      read.mockResolvedValueOnce(body + " ");
      await expect(restore()).rejects.toThrow("member bytes changed");
      await restore();
      expect(read).toHaveBeenCalledTimes(2);
      throw receiptError;
    })).rejects.toBe(receiptError);
    await restore();
    expect(read).toHaveBeenCalledTimes(3);
  } finally { owner.mockRestore(); }
});

it("shares the original worker deadline, aborts timed-out work and never caches a late completion", async () => {
  vi.useFakeTimers();
  const { run, restore, read, body, owner } = workerDeliveryFixture(20);
  const opened = deferred(), late = deferred<string>();
  let signal: AbortSignal | undefined;
  read.mockImplementation(async identity => { signal = identity.signal; opened.resolve(); return late.promise; });
  try {
    const first = run(() => restore());
    await opened.promise;
    const second = run(() => restore());
    const results = Promise.allSettled([first, second]);
    await vi.advanceTimersByTimeAsync(21);
    const outcomes = await results;
    expect(outcomes.map(result => result.status)).toEqual(["rejected", "rejected"]);
    expect(read).toHaveBeenCalledOnce();
    expect(signal?.aborted).toBe(true);
    const errors = outcomes.map(result => result.status === "rejected" ? result.reason : null);
    expect(errors[0]).not.toBe(errors[1]);
    expect(errors[0].member).not.toBe(errors[1].member);
    for (const error of errors) expect(workerReportArchiveTimeout(error)).toMatchObject({ sourceKind: "worker" });
    late.resolve(body);
    read.mockResolvedValue(body);
    await expect(run(() => restore())).resolves.toBeDefined();
    expect(read).toHaveBeenCalledTimes(2);
  } finally { late.resolve(body); owner.mockRestore(); vi.useRealTimers(); }
});

it("bounds worker in-flight admission and falls back to independent verified reads at capacity", async () => {
  const { db, run, restore, read, body, owner } = workerDeliveryFixture();
  const finish = deferred();
  const pending: Promise<unknown>[] = [];
  read.mockImplementation(async () => { await finish.promise; return body; });
  try {
    const roots = Array.from({ length: 17 }, () => ({ execute: db.execute }) as unknown as DB);
    pending.push(...roots.map(root => run(() => restore(root), root)));
    await new Promise<void>(done => setImmediate(done));
    expect(read).toHaveBeenCalledTimes(17);
    pending.push(run(() => restore(roots[0]!), roots[0]!));
    pending.push(run(() => restore(roots[16]!), roots[16]!));
    await new Promise<void>(done => setImmediate(done));
    expect(read).toHaveBeenCalledTimes(18);
    finish.resolve();
    await Promise.all(pending);
  } finally { finish.resolve(); await Promise.allSettled(pending); owner.mockRestore(); }
});
