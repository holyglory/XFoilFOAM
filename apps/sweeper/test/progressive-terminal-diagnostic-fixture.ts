import { expect } from "vitest";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import {
  analysisContentHash,
  progressiveReportedPointSources,
  progressiveRemotePointProjection,
  readProgressiveRemoteAssignment,
  validateProgressiveRemoteReport,
  type DB,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db";
import { indexProgressiveRemoteReport } from "@aerodb/db/progressive-remote-inventory";
import { reconcileTerminalProgressiveMirror } from "../src/progressive-terminal-mirror";
import { readTerminalDiagnostics } from "../src/progressive-terminal-diagnostic";

// Work in a savepoint of the independent worker fixture. Render the actual
// registered endpoint data from a second savepoint containing the hub ledger.
export async function verifyDiagnosticMirror(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  attemptId: string,
  stagedText: string,
  terminalText: string,
  base: string,
  token: string,
  repeated: boolean | "running" = false,
) {
  const id = envelope.scope.executionId;
  const staged = validateProgressiveRemoteReport(
    JSON.parse(stagedText),
    envelope,
  );
  const last = validateProgressiveRemoteReport(
    JSON.parse(terminalText),
    envelope,
  );
  const deliverySequence = repeated
    ? last.report.sequence - (repeated === "running" ? 1 : 0)
    : staged.report.sequence;
  if (repeated) expect(deliverySequence).toBe(staged.report.sequence + 1);
  const [delivery] =
    await db.execute(sql`SELECT resolve_progressive_report(report,result_payload_hash) AS original
    FROM progressive_worker_reports WHERE sim_job_id=${id}::uuid AND sequence=${deliverySequence}`);
  const delivered = validateProgressiveRemoteReport(
    delivery.original,
    envelope,
  );
  const terminal = {
    sequence: last.report.sequence,
    signature: last.contentSignature,
    stopSignature: analysisContentHash(last.report.stopProof),
  };
  const source = progressiveReportedPointSources(staged.report.result!)[0]!;
  const point = source.contentSignature;
  const payload = progressiveRemotePointProjection({
    ...source,
    envelope,
    report: staged.report,
  }).evidencePayload;
  const diagnostic = {
    kind: "retained-progressive-diagnostic",
    version: 2,
    failureKind: "infrastructure",
    executionId: id,
    sequence: staged.report.sequence,
    pointContentSignature: point,
    reportContentSignature: staged.contentSignature,
    receivedAt: new Date().toISOString(),
  };
  await db.execute(
    sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(payload)}::jsonb WHERE id=${attemptId}::uuid`,
  );
  await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
    VALUES(${id}::uuid,${staged.report.sequence},${staged.contentSignature}) ON CONFLICT DO NOTHING`);
  await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
    VALUES(${id}::uuid,${staged.report.sequence},${attemptId}::uuid,${point}) ON CONFLICT DO NOTHING`);
  await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
    VALUES(${id}::uuid,${delivered.report.sequence},${delivered.contentSignature}) ON CONFLICT DO NOTHING`);
  await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
    VALUES(${id}::uuid,${delivered.report.sequence},${attemptId}::uuid,${point}) ON CONFLICT DO NOTHING`);
  await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
    VALUES(${id}::uuid,${last.report.sequence},${last.contentSignature}) ON CONFLICT DO NOTHING`);
  await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
    VALUES(${id}::uuid,${last.report.sequence},${attemptId}::uuid,${point}) ON CONFLICT DO NOTHING`);
  await db.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
    VALUES(${id}::uuid,${deliverySequence},${attemptId}::uuid,${point},${JSON.stringify(diagnostic)}::jsonb)`);
  const rollback = new Error("independent host snapshot");
  const fork = async (op: (c: DB) => Promise<void>) => {
    try {
      await db.transaction(async (t) => {
        await op(t as unknown as DB);
        throw rollback;
      });
    } catch (e) {
      if (e !== rollback) throw e;
    }
  };
  let hub!: NonNullable<
    Awaited<ReturnType<typeof readProgressiveRemoteAssignment>>
  >;
  await fork(async (c) => {
    await c.execute(
      sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${envelope.promiseId}::uuid`,
    );
    await c.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
      VALUES(${id}::uuid,${envelope.promiseId}::uuid,${envelope.solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
    for (const sealed of new Map(
      [staged, delivered, last].map((r) => [r.report.sequence, r]),
    ).values()) {
      await c.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
        VALUES(${id}::uuid,${sealed.report.sequence},${sealed.contentSignature},${JSON.stringify(sealed.report)}::jsonb)`);
      await indexProgressiveRemoteReport(c, {
        report: sealed.report,
        reportContentSignature: sealed.contentSignature,
      });
    }
    await c.execute(sql`INSERT INTO progressive_remote_diagnostic_receipts(sim_job_id,sequence,point_content_signature,receipt)
      VALUES(${id}::uuid,${staged.report.sequence},${point},${JSON.stringify(diagnostic)}::jsonb)`);
    hub = (await readProgressiveRemoteAssignment(c, {
      solverId: envelope.solverId,
      executionId: id,
    }))!;
  });
  expect(hub.terminalReceipt?.diagnosticReceiptSetSignature).toMatch(
    /^[0-9a-f]{64}$/,
  );
  function run(
    c: DB,
    remote: unknown = hub,
    preview = false,
    beforeReply?: () => Promise<void>,
    bounded = false,
  ) {
    return reconcileTerminalProgressiveMirror(c, {
      promiseId: envelope.promiseId,
      preview,
      bounded,
      fetcher: async (input, init) => {
        expect(String(input)).toBe(base + "/progressive-executions/" + id);
        expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(
          token,
        );
        await beforeReply?.();
        return Response.json({ assignment: remote });
      },
    });
  }
  for (const signature of [null, "0".repeat(64)])
    expect(
      (
        await run(db, {
          ...hub,
          terminalReceipt: {
            ...hub.terminalReceipt,
            diagnosticReceiptSetSignature: signature,
          },
        })
      ).outcome,
    ).toBe("no-terminal-proof");
  await fork(async (c) => {
    await c.execute(
      sql`UPDATE result_attempts SET evidence_payload=evidence_payload||'{"evidence_artifacts":[{"kind":"manifest"}]}'::jsonb WHERE id=${attemptId}::uuid`,
    );
    expect((await run(c)).outcome).toBe("unsettled");
  });
  if (repeated) {
    const [promise] = await db.execute(
      sql`SELECT to_jsonb(p) AS before FROM sync_sweep_promises p WHERE p.id=${envelope.promiseId}::uuid`,
    );
    const unchanged = async (c: DB) => {
      const [current] = await c.execute(
        sql`SELECT to_jsonb(p) AS before FROM sync_sweep_promises p WHERE p.id=${envelope.promiseId}::uuid`,
      );
      expect(current).toEqual(promise);
    };
    async function replaceReceipt(c: DB, value: Record<string, unknown>) {
      await c.execute(
        sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${id}::uuid AND point_content_signature=${point}`,
      );
      await c.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
        VALUES(${id}::uuid,${deliverySequence},${attemptId}::uuid,${point},${JSON.stringify(value)}::jsonb)`);
    }
    for (const invalid of [
      { ...diagnostic, version: 99 },
      { ...diagnostic, failureKind: "hard_solver" },
      { ...diagnostic, executionId: envelope.promiseId },
      { ...diagnostic, pointContentSignature: "0".repeat(64) },
      { ...diagnostic, reportContentSignature: last.contentSignature },
      { ...diagnostic, sequence: 0 },
      { ...diagnostic, sequence: staged.report.sequence - 1 },
      { ...diagnostic, sequence: deliverySequence + 1 },
      { ...diagnostic, sequence: String(staged.report.sequence) },
      {
        ...diagnostic,
        version: 3,
        custody: "terminal_history",
        attemptToken: "not-the-assigned-token",
      },
    ])
      await fork(async (c) => {
        await replaceReceipt(c, invalid);
        expect((await run(c)).outcome).toBe("unsettled");
        await unchanged(c);
      });
    for (const query of [
      sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${id}::uuid AND sequence=${staged.report.sequence} AND result_attempt_id=${attemptId}::uuid`,
      sql`DELETE FROM progressive_worker_evidence_receipts WHERE sim_job_id=${id}::uuid AND sequence=${staged.report.sequence}`,
      sql`UPDATE result_attempts SET cl=0.1 WHERE id=${attemptId}::uuid`,
    ])
      await fork(async (c) => {
        await c.execute(query);
        expect((await run(c)).outcome).toBe("unsettled");
        await unchanged(c);
      });
    const dialect = new PgDialect();
    // Corrupt each independently read signed source without bypassing the
    // database's immutable-report writer. Both report hashes must be checked.
    for (const sequence of new Set([
      staged.report.sequence,
      deliverySequence,
      last.report.sequence,
    ])) {
      for (const fault of [
        "body",
        "signature",
        "staging",
        "assignment",
        "point",
        "missing",
      ] as const) {
        const competing = structuredClone(
          sequence === staged.report.sequence
            ? staged.report
            : sequence === deliverySequence
              ? delivered.report
              : last.report,
        );
        competing.result!.polars[0]!.attempts![0]!.error =
          "different signed failure";
        const competingSignature = analysisContentHash(competing);
        const altered = new Proxy(db, {
          get(target, property) {
            if (property === "execute")
              return async (query: SQL) => {
                const rows = await target.execute(query);
                const text = dialect.sqlToQuery(query).sql;
                if (
                  fault === "point" &&
                  sequence === deliverySequence &&
                  text.includes(" AS receipt_sha")
                )
                  return rows.map((row) => ({
                    ...row,
                    report_signature: competingSignature,
                  }));
                if (!text.includes(" AS original")) return rows;
                return rows.flatMap((row) => {
                  const original = row.original as typeof staged.report;
                  if (original.sequence !== sequence) return [row];
                  if (fault === "missing") return [];
                  if (fault === "signature")
                    return [{ ...row, content_signature: "0".repeat(64) }];
                  if (fault === "staging")
                    return [{ ...row, staged_signature: "0".repeat(64) }];
                  const changed = structuredClone(original);
                  if (fault === "assignment")
                    changed.assignmentSignature = "0".repeat(64);
                  else if (fault === "point")
                    return [
                      {
                        ...row,
                        original: competing,
                        content_signature: competingSignature,
                        staged_signature: competingSignature,
                      },
                    ];
                  else changed.status.message = "changed original signed bytes";
                  return [
                    {
                      ...row,
                      original: changed,
                    },
                  ];
                });
              };
            const value = Reflect.get(target, property);
            return typeof value === "function" ? value.bind(target) : value;
          },
        });
        expect(
          await readTerminalDiagnostics(altered, id, envelope, terminal),
        ).toEqual({
          pins: [],
          signature: null,
        });
      }
      await fork(async (c) => {
        expect(
          (
            await run(c, hub, false, async () => {
              // A permitted same-value update replaces the physical source row.
              await c.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=acknowledged_at
            WHERE sim_job_id=${id}::uuid AND sequence=${sequence}`);
            })
          ).outcome,
        ).toBe("changed");
        await unchanged(c);
      });
    }
    if (repeated === "running") {
      for (const invalid of [
        undefined,
        { ...terminal, sequence: terminal.sequence + 1 },
        { ...terminal, signature: "0".repeat(64) },
        { ...terminal, stopSignature: "0".repeat(64) },
      ])
        expect(
          await readTerminalDiagnostics(db, id, envelope, invalid),
        ).toEqual({ pins: [], signature: null });
      await fork(async (c) => {
        await c.execute(sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${id}::uuid
          AND sequence=${last.report.sequence} AND result_attempt_id=${attemptId}::uuid`);
        expect((await run(c)).outcome).toBe("unsettled");
        await unchanged(c);
      });
    }
    for (const status of [403, 404, 503]) {
      expect(
        (
          await reconcileTerminalProgressiveMirror(db, {
            promiseId: envelope.promiseId,
            fetcher: async () => new Response(null, { status }),
          })
        ).outcome,
      ).toBe("no-terminal-proof");
      await unchanged(db);
    }
    for (const query of [
      sql`UPDATE progressive_worker_hub_receipts SET receipt=receipt||'{"changed":true}'::jsonb WHERE sim_job_id=${id}::uuid`,
      sql`UPDATE progressive_worker_reports SET content_signature=${"0".repeat(64)}
        WHERE sim_job_id=${id}::uuid AND sequence=${staged.report.sequence}`,
    ]) {
      await fork(async (c) => {
        await expect(c.execute(query)).rejects.toThrow();
      });
      await unchanged(db);
    }
  }
  const history = () =>
    db.execute(sql`SELECT
    (SELECT encode(sha256(convert_to(string_agg(to_jsonb(r)::text,chr(10) ORDER BY r.sequence),'UTF8')),'hex')
      FROM progressive_worker_reports r WHERE r.sim_job_id=${id}::uuid) AS reports,
    (SELECT to_jsonb(a) FROM result_attempts a WHERE a.id=${attemptId}::uuid) AS attempt,
    (SELECT to_jsonb(h) FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=${id}::uuid AND h.point_content_signature=${point}) AS receipt`);
  const before = await history();
  expect(await run(db, hub, true)).toMatchObject({
    outcome: "eligible",
    diagnosticReceipts: 1,
  });
  let reconciled = await run(db, hub, false, undefined, Boolean(repeated));
  if (repeated && last.report.sequence > 128) {
    expect(reconciled.outcome).toBe("checking");
    expect(await history()).toEqual(before);
    reconciled = await run(db, hub, false, undefined, true);
  }
  expect(reconciled).toMatchObject({
    outcome: "reconciled",
    diagnosticReceiptSetSignature:
      hub.terminalReceipt!.diagnosticReceiptSetSignature,
  });
  expect(await history()).toEqual(before);
  const [kept] =
    await db.execute(sql`SELECT a.id,a.status,a.valid_for_polar,h.sequence::int AS delivery_sequence,h.receipt,
    (SELECT count(*)::int FROM progressive_worker_archive_receipts raw WHERE raw.sim_job_id=${id}::uuid) raw_count
    FROM result_attempts a JOIN progressive_worker_hub_receipts h ON h.result_attempt_id=a.id WHERE a.id=${attemptId}::uuid`);
  expect(kept).toEqual({
    id: attemptId,
    status: "failed",
    valid_for_polar: false,
    delivery_sequence: deliverySequence,
    receipt: diagnostic,
    raw_count: 0,
  });
}
