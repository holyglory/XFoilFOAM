import { randomUUID } from "node:crypto";
import { expect } from "vitest";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import {
  analysisContentHash,
  progressiveReportedPointSources,
  progressiveRemotePointProjection,
  readProgressiveRemoteAssignment,
  sealProgressiveRemoteExecution,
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
  repeated: boolean | "running" | { deliverySequence: number; attemptIds?: string[] } = false,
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
  const chain = typeof repeated === "object";
  const deliverySequence = chain ? repeated.deliverySequence : repeated
    ? last.report.sequence - (repeated === "running" ? 1 : 0)
    : staged.report.sequence;
  if (repeated && !chain) expect(deliverySequence).toBe(staged.report.sequence + 1);
  const [delivery] =
    await db.execute(sql`SELECT resolve_progressive_report(report,result_payload_hash) AS original
    FROM progressive_worker_reports WHERE sim_job_id=${id}::uuid AND sequence=${deliverySequence}`);
  const delivered = validateProgressiveRemoteReport(
    delivery.original,
    envelope,
  );
  const sealedReports = chain
    ? (await db.execute(sql`SELECT resolve_progressive_report(report,result_payload_hash) AS original
        FROM progressive_worker_reports WHERE sim_job_id=${id}::uuid
          AND sequence BETWEEN ${staged.report.sequence} AND ${last.report.sequence} ORDER BY sequence`))
        .map((r) => validateProgressiveRemoteReport(r.original, envelope))
    : [...new Map([staged, delivered, last].map((r) => [r.report.sequence, r])).values()];
  const terminal = {
    sequence: last.report.sequence,
    signature: last.contentSignature,
    stopSignature: analysisContentHash(last.report.stopProof),
  };
  const sources = progressiveReportedPointSources(staged.report.result!);
  const source = sources[0]!;
  const point = source.contentSignature;
  const attemptIds = chain ? repeated.attemptIds ?? [attemptId] : [attemptId];
  expect(attemptIds).toHaveLength(sources.length);
  const diagnostics = sources.map((s) => ({
    kind: "retained-progressive-diagnostic",
    version: 2,
    failureKind: "infrastructure",
    executionId: id,
    sequence: staged.report.sequence,
    pointContentSignature: s.contentSignature,
    reportContentSignature: staged.contentSignature,
    receivedAt: new Date().toISOString(),
  }));
  const diagnostic = diagnostics[0]!;
  for (const [index, s] of sources.entries()) {
    const payload = progressiveRemotePointProjection({ ...s, envelope, report: staged.report }).evidencePayload;
    await db.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(payload)}::jsonb
      WHERE id=${attemptIds[index]}::uuid`);
  }
  for (const sealed of sealedReports) {
    if (!sealed.report.result) continue;
    await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
      VALUES(${id}::uuid,${sealed.report.sequence},${sealed.contentSignature}) ON CONFLICT DO NOTHING`);
    for (const [index, s] of sources.entries())
      await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
        VALUES(${id}::uuid,${sealed.report.sequence},${attemptIds[index]}::uuid,${s.contentSignature}) ON CONFLICT DO NOTHING`);
  }
  for (const [index, s] of sources.entries())
    await db.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
      VALUES(${id}::uuid,${deliverySequence},${attemptIds[index]}::uuid,${s.contentSignature},${JSON.stringify(diagnostics[index])}::jsonb)`);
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
    for (const sealed of sealedReports) {
      await c.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
        VALUES(${id}::uuid,${sealed.report.sequence},${sealed.contentSignature},${JSON.stringify(sealed.report)}::jsonb)`);
      await indexProgressiveRemoteReport(c, {
        report: sealed.report,
        reportContentSignature: sealed.contentSignature,
      });
    }
    for (const item of diagnostics)
      await c.execute(sql`INSERT INTO progressive_remote_diagnostic_receipts(sim_job_id,sequence,point_content_signature,receipt)
        VALUES(${id}::uuid,${staged.report.sequence},${item.pointContentSignature},${JSON.stringify(item)}::jsonb)`);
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
    if (chain && sources.length === 1 && deliverySequence - staged.report.sequence === 8) {
      // Even malicious/missing anchors cannot turn one pass into unlimited
      // source reads. Keep every generated receipt valid enough to reach the
      // reader, and observe actual query admission rather than a timer.
      let reads = 0;
      const bounded = new Proxy(db, { get(target, property) {
        if (property === "execute") return async (query: SQL) => {
          const text = dialect.sqlToQuery(query).sql;
          if (text.includes(" AS original")) reads++;
          const rows = await target.execute(query);
          if (!text.includes(" AS receipt_sha")) return rows;
          return Array.from({ length: 65 }, (_, i) => ({ ...rows[0]!, sequence: 1000 + i,
            receipt: { ...diagnostic, sequence: 1000 + i } }));
        };
        const value = Reflect.get(target, property);
        return typeof value === "function" ? value.bind(target) : value;
      } });
      expect(await readTerminalDiagnostics(bounded, id, envelope, terminal)).toEqual({ pins: [], signature: null });
      expect(reads).toBe(64);
    }
    // Corrupt each independently read signed source without bypassing the
    // database's immutable-report writer. Both report hashes must be checked.
    const shape = JSON.stringify({
      points: sources.length,
      first: staged.report.sequence,
      delivery: deliverySequence,
      gap: last.report.sequence - staged.report.sequence,
      heartbeats: sealedReports.filter((r) => r.report.result === null).map((r) => r.report.sequence),
      terminal: last.report.sequence,
    });
    for (const sealed of sealedReports) {
      const sequence = sealed.report.sequence;
      const heartbeat = sealed.report.result === null;
      const faults = [
        "body",
        "signature",
        "staging",
        "assignment",
        "point",
        "missing",
        ...(chain ? ["restart", "early terminal", "regressed progress"] : []),
        "projection",
        "result engine metadata",
        "status engine",
        "mesh projection",
      ];
      for (const fault of faults) {
        const context = `diagnostic shape=${shape}, sequence=${sequence}, fault=${fault}`;
        const competing = structuredClone(sealed.report);
        if (fault === "restart") competing.status.started_at = "2026-11-10T11:00:00Z";
        else if (fault === "early terminal") {
          competing.status.state = "failed";
          if (competing.result) competing.result.state = "failed";
          competing.stopProof = last.report.stopProof;
        } else if (fault === "regressed progress") competing.status.completed_cases = 0;
        else if (fault === "projection" || fault === "result engine metadata") {
          // Point identity stays exact while its report-level provenance drifts.
          if (competing.result) competing.result.engine = { ...competing.result.engine!,
            ...(fault === "projection" ? { build_id: "different-runtime" } : { source_revision: "different-source" }) };
          else competing.result = staged.report.result;
          if (!heartbeat) {
            const before = progressiveReportedPointSources(sealed.report.result!);
            const after = progressiveReportedPointSources(competing.result!);
            expect(after.map(s => s.contentSignature), `${context}: unchanged point identities`)
              .toEqual(before.map(s => s.contentSignature));
            expect(analysisContentHash(competing.status.engine), `${context}: unchanged status engine`)
              .toBe(analysisContentHash(sealed.report.status.engine));
            for (const [index, s] of after.entries()) {
              const original = progressiveRemotePointProjection({ ...before[index]!, envelope, report: sealed.report });
              const changed = progressiveRemotePointProjection({ ...s, envelope, report: competing });
              expect(changed.evidencePayload, `${context}: unchanged evidence payload`).toEqual(original.evidencePayload);
              expect(changed.engine, `${context}: point engine overrides result engine`).toEqual(s.point.engine);
            }
          }
        } else if (fault === "status engine") {
          competing.status.engine = { ...competing.status.engine!, source_revision: "different-status-source" };
        } else if (fault === "mesh projection") {
          if (competing.result) competing.result.mesh_recovery_version = (competing.result.mesh_recovery_version ?? 0) + 1;
          else competing.result = staged.report.result;
          if (!heartbeat) {
            const before = progressiveReportedPointSources(sealed.report.result!);
            const after = progressiveReportedPointSources(competing.result!);
            expect(after.map(s => s.contentSignature), `${context}: unchanged point identities`)
              .toEqual(before.map(s => s.contentSignature));
            expect(competing.result!.engine, `${context}: unchanged result engine`).toEqual(sealed.report.result!.engine);
            for (const [index, s] of after.entries()) {
              const original = progressiveRemotePointProjection({ ...before[index]!, envelope, report: sealed.report });
              const changed = progressiveRemotePointProjection({ ...s, envelope, report: competing });
              expect(changed.evidencePayload, `${context}: changed mesh projection`).not.toEqual(original.evidencePayload);
            }
          }
        } else if (heartbeat) competing.result = staged.report.result;
        else competing.result!.polars[0]!.attempts![0]!.error = "different signed failure";
        const competingSignature = analysisContentHash(competing);
        const altered = (connection: DB) => new Proxy(connection, {
          get(target, property) {
            if (property === "execute")
              return async (query: SQL) => {
                const rows = await target.execute(query);
                const text = dialect.sqlToQuery(query).sql;
                if (
                  ["point", "projection", "result engine metadata", "status engine", "mesh projection"].includes(fault) &&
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
                  else if (["point", "restart", "early terminal", "regressed progress", "projection",
                    "result engine metadata", "status engine", "mesh projection"].includes(fault))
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
        // A final report is already terminal, and the first report may start
        // at zero progress; those are not corruptions of their own position.
        if ((fault === "early terminal" && sequence === last.report.sequence) ||
          (fault === "regressed progress" && sequence === staged.report.sequence)) continue;
        // Repin a changed endpoint so provenance/projection rejection cannot
        // be supplied only by the caller's old terminal report signature.
        const checkedTerminal = sequence === terminal.sequence &&
          ["projection", "result engine metadata", "status engine", "mesh projection"].includes(fault)
          ? { ...terminal, signature: competingSignature } : terminal;
        const rejected = await readTerminalDiagnostics(altered(db), id, envelope, checkedTerminal);
        if (fault === "point" && !heartbeat && sources.length > 1 &&
          sequence !== staged.report.sequence && sequence !== last.report.sequence) {
          // Changing one repeated point leaves its siblings proved. Their
          // receipt digest covers only those survivors, never the full set.
          const expectedPins = sources.map((s, index) => ({
            point: s.contentSignature, attempt: attemptIds[index]!,
          })).slice(1).sort((a, b) => a.point < b.point ? -1 : a.point > b.point ? 1 : 0);
          expect(rejected.pins, `${context}: surviving pin count`).toHaveLength(sources.length - 1);
          expect(rejected.pins.map(({ point, attempt }) => ({ point, attempt })),
            `${context}: surviving point/attempt identities`).toEqual(expectedPins);
          expect(rejected.pins.some((pin) => pin.point === point || pin.attempt === attemptId),
            `${context}: changed point and attempt must be excluded`).toBe(false);
          const [expected] = await db.execute(sql`SELECT encode(sha256(string_agg(
              sha256(convert_to(h.receipt::text,'UTF8')),''::bytea ORDER BY h.point_content_signature COLLATE "C")),
              'hex') AS signature FROM progressive_worker_hub_receipts h
            WHERE h.sim_job_id=${id}::uuid AND h.point_content_signature<>${point}`);
          expect(rejected.signature, `${context}: non-null survivor digest`).toMatch(/^[0-9a-f]{64}$/);
          expect(rejected.signature, `${context}: exact survivor digest`).toBe(expected!.signature);
          expect(rejected.signature, `${context}: incomplete digest differs from full hub proof`)
            .not.toBe(hub.terminalReceipt!.diagnosticReceiptSetSignature);
          const snapshot = (c: DB) => c.execute(sql`SELECT to_jsonb(p) AS promise,to_jsonb(j) AS job,
            (SELECT jsonb_agg(to_jsonb(point) ORDER BY point.aoa_deg)
              FROM sync_sweep_promise_points point WHERE point.promise_id=p.id) AS points,
            (SELECT jsonb_agg(to_jsonb(i)) FROM progressive_worker_submission_intents i WHERE i.sim_job_id=j.id) AS intent,
            (SELECT jsonb_agg(to_jsonb(s)) FROM progressive_cfd_execution_stops s WHERE s.sim_job_id=j.id) AS stop,
            (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.sim_job_id=j.id) AS attempts,
            (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.sim_job_id=j.id) AS results,
            (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.sequence)
              FROM progressive_worker_reports r WHERE r.sim_job_id=j.id) AS reports,
            (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.sequence)
              FROM progressive_worker_evidence_receipts e WHERE e.sim_job_id=j.id) AS staging,
            (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.sequence,a.result_attempt_id)
              FROM progressive_worker_evidence_attempts a WHERE a.sim_job_id=j.id) AS associations,
            (SELECT jsonb_agg(to_jsonb(h) ORDER BY h.point_content_signature COLLATE "C")
              FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=j.id) AS receipts,
            (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.point_content_signature COLLATE "C")
              FROM progressive_worker_archive_receipts a WHERE a.sim_job_id=j.id) AS archives
            FROM sync_sweep_promises p JOIN sim_jobs j ON j.id=${id}::uuid WHERE p.id=${envelope.promiseId}::uuid`);
          await fork(async (c) => {
            const before = await snapshot(c);
            expect((await run(altered(c))).outcome, `${context}: partial proof cannot release ownership`).toBe("unsettled");
            expect(await snapshot(c), `${context}: reservation ownership and stored evidence remain unchanged`).toEqual(before);
          });
        } else expect(rejected, context).toEqual({ pins: [], signature: null });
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
      const dependencyChanges: Array<(c: DB) => Promise<unknown>> = heartbeat
        ? [
            (c) => c.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
              VALUES(${id}::uuid,${sequence},${sealed.contentSignature})`),
          ]
        : [
            (c) => c.execute(sql`DELETE FROM progressive_worker_evidence_attempts
              WHERE sim_job_id=${id}::uuid AND sequence=${sequence} AND result_attempt_id=${attemptId}::uuid`),
            (c) => c.execute(sql`DELETE FROM progressive_worker_evidence_receipts
              WHERE sim_job_id=${id}::uuid AND sequence=${sequence}`),
          ];
      if (chain)
        for (const change of dependencyChanges)
          await fork(async (c) => {
            await change(c);
            expect((await run(c)).outcome).toBe("unsettled");
            await unchanged(c);
          });
      if (chain && heartbeat)
        await fork(async (c) => {
          expect((await run(c, hub, false, async () => {
            await dependencyChanges[0]!(c);
          })).outcome).toBe("changed");
          await unchanged(c);
        });
      // Reinsert identical staging/association values. The report scan digest
      // stays the same; only the additional dependency's physical version
      // distinguishes this from the proof read before the hub response.
      if (chain && !heartbeat && sequence !== deliverySequence)
        for (const table of ["progressive_worker_evidence_receipts", "progressive_worker_evidence_attempts"] as const)
          await fork(async (c) => {
            expect((await run(c, hub, false, async () => {
              const stage = await c.execute(sql`SELECT * FROM progressive_worker_evidence_receipts
                WHERE sim_job_id=${id}::uuid AND sequence=${sequence}`);
              const links = await c.execute(sql`SELECT * FROM progressive_worker_evidence_attempts
                WHERE sim_job_id=${id}::uuid AND sequence=${sequence}`);
              await c.execute(sql`DELETE FROM ${sql.identifier(table)} WHERE sim_job_id=${id}::uuid AND sequence=${sequence}`);
              if (table === "progressive_worker_evidence_receipts")
                await c.execute(sql`INSERT INTO progressive_worker_evidence_receipts
                  SELECT * FROM jsonb_populate_recordset(NULL::progressive_worker_evidence_receipts,${JSON.stringify(stage)}::jsonb)`);
              await c.execute(sql`INSERT INTO progressive_worker_evidence_attempts
                SELECT * FROM jsonb_populate_recordset(NULL::progressive_worker_evidence_attempts,${JSON.stringify(links)}::jsonb)`);
            })).outcome).toBe("changed");
            await unchanged(c);
          });
    }
    if (repeated === "running" || (chain && deliverySequence < last.report.sequence)) {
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
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.sim_job_id=${id}::uuid) AS attempts,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.sim_job_id=${id}::uuid) AS results,
    (SELECT jsonb_agg(to_jsonb(h) ORDER BY h.point_content_signature COLLATE "C")
      FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=${id}::uuid) AS receipts`);
  const before = await history();
  expect(await run(db, hub, true)).toMatchObject({
    outcome: "eligible",
    diagnosticReceipts: sources.length,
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

/** A new execution inside the caller's rollback boundary: no immutable source
 * report or attempt is rewritten to manufacture the repeat timeline. */
export async function verifyDiagnosticRepeatChain(
  db: DB,
  template: ProgressiveRemoteExecutionEnvelope,
  templateAttempt: string,
  runningText: string,
  stoppedText: string,
  base: string,
  token: string,
  shape: { points: number; first: number; gap: number; delivery: number; heartbeat?: number; overBound?: boolean },
) {
  const executionId = randomUUID(), promiseId = randomUUID();
  const units = Array.from({ length: shape.points }, (_, alpha) => ({
    ...template.scope.units[0]!, alpha, unitId: randomUUID(), token: randomUUID(),
  }));
  const envelope = sealProgressiveRemoteExecution({
    solverId: template.solverId,
    promiseId,
    scope: { ...template.scope, executionId, generationId: randomUUID(), units, tokens: units.map((u) => u.token) },
    request: { ...template.request, execution_id: executionId, aoa: { angles: units.map((u) => u.alpha) } },
  });
  await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,
      aoa_count,status,"expiresAt",source_base_url,request_payload,response_payload)
    SELECT ${promiseId}::uuid,registered_solver_id,airfoil_id,simulation_preset_revision_id,${shape.points},'active',"expiresAt",
      source_base_url,request_payload||jsonb_build_object('progressiveExecutionId',${executionId}::text),'{}'::jsonb
    FROM sync_sweep_promises WHERE id=${template.promiseId}::uuid`);
  await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,
      status,engine_state,total_cases,completed_cases,"ingestedAt",request_payload)
    SELECT ${executionId}::uuid,${executionId},airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,
      'failed','failed',${shape.points},${shape.points},clock_timestamp(),request_payload||jsonb_build_object(
        'syncPromiseId',${promiseId}::text,'remoteProgressiveExecution',${JSON.stringify(envelope)}::jsonb,
        'engineRequest',${JSON.stringify(envelope.request)}::jsonb)
    FROM sim_jobs WHERE id=${template.scope.executionId}::uuid`);
  await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
    VALUES(${executionId}::uuid,gen_random_uuid(),${envelope.contentSignature},jsonb_build_object('kind','authorized',
      'executionId',${executionId}::text,'contentSignature',${envelope.contentSignature}::text))`);
  const running = validateProgressiveRemoteReport(JSON.parse(runningText), template).report;
  const stopped = validateProgressiveRemoteReport(JSON.parse(stoppedText), template).report;
  const sourcePoint = running.result!.polars[0]!.attempts![0]!;
  const points = units.map((u) => ({ ...sourcePoint, aoa_deg: u.alpha, case_slug: `diagnostic-chain-${u.alpha}` }));
  const attemptIds: string[] = [];
  for (const point of points) {
    const resultId = randomUUID(), attemptId = randomUUID();
    attemptIds.push(attemptId);
    await db.execute(sql`INSERT INTO results(id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,sim_job_id,engine_job_id,
        engine_case_slug,status,source,regime,converged)
      SELECT ${resultId}::uuid,airfoil_id,bc_id,simulation_preset_revision_id,${point.aoa_deg},${executionId}::uuid,${executionId},
        ${point.case_slug},'failed','solved','rans',false FROM result_attempts WHERE id=${templateAttempt}::uuid`);
    await db.execute(sql`INSERT INTO result_attempts(id,result_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,
        sim_job_id,engine_job_id,engine_case_slug,status,source,regime,converged,valid_for_polar,error)
      SELECT ${attemptId}::uuid,${resultId}::uuid,airfoil_id,bc_id,simulation_preset_revision_id,${point.aoa_deg},
        ${executionId}::uuid,${executionId},${point.case_slug},'failed','solved','rans',false,false,${point.error}
      FROM result_attempts WHERE id=${templateAttempt}::uuid`);
    await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
      SELECT ${promiseId}::uuid,airfoil_id,simulation_preset_revision_id,${point.aoa_deg},'active'
      FROM result_attempts WHERE id=${attemptId}::uuid`);
  }
  const stop = { ...stopped.stopProof!, job_id: executionId };
  await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
    VALUES(${executionId}::uuid,${executionId},${envelope.scope.epochId}::uuid,${JSON.stringify(stop)}::jsonb,
      ${analysisContentHash(stop)},${stop.observed_at}::timestamptz)`);
  const reports = [];
  for (let sequence = 1; sequence <= shape.first + shape.gap; sequence++) {
    const final = sequence === shape.first + shape.gap;
    const hasResult = sequence >= shape.first && sequence !== shape.heartbeat;
    const sealed = validateProgressiveRemoteReport({
      ...running,
      executionId,
      promiseId,
      assignmentSignature: envelope.contentSignature,
      sequence,
      status: { ...running.status, job_id: executionId, total_cases: shape.points,
        completed_cases: sequence >= shape.first ? shape.points : 0,
        started_at: "2026-11-10T10:00:00Z", state: final ? "failed" : "running" },
      result: hasResult ? { ...running.result!, job_id: executionId, state: final ? "failed" : "running",
        polars: [{ ...running.result!.polars[0]!, points: [], attempts: points }] } : null,
      stopProof: final ? stop : null,
    }, envelope);
    reports.push(sealed);
    await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
      VALUES(${executionId}::uuid,${sequence},${sealed.contentSignature},${JSON.stringify(sealed.report)}::jsonb,clock_timestamp())`);
  }
  const first = reports[shape.first - 1]!, last = reports.at(-1)!;
  if (shape.overBound) {
    // Stop before walking intermediate history. All occurrences are genuinely
    // signed and staged beyond the cap, without a malformed point or signature.
    const point = progressiveReportedPointSources(first.report.result!)[0]!;
    const receipt = { kind: "retained-progressive-diagnostic", version: 2, failureKind: "infrastructure",
      executionId, sequence: shape.first, pointContentSignature: point.contentSignature,
      reportContentSignature: first.contentSignature, receivedAt: new Date().toISOString() };
    const payload = progressiveRemotePointProjection({ ...point, envelope, report: first.report }).evidencePayload;
    await db.execute(sql`UPDATE result_attempts SET evidence_payload=${JSON.stringify(payload)}::jsonb WHERE id=${attemptIds[0]}::uuid`);
    for (const sealed of reports) {
      if (!sealed.report.result) continue;
      await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
        VALUES(${executionId}::uuid,${sealed.report.sequence},${sealed.contentSignature})`);
      await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
        VALUES(${executionId}::uuid,${sealed.report.sequence},${attemptIds[0]}::uuid,${point.contentSignature})`);
    }
    await db.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
      VALUES(${executionId}::uuid,${shape.delivery},${attemptIds[0]}::uuid,${point.contentSignature},${JSON.stringify(receipt)}::jsonb)`);
    let reads = 0;
    const dialect = new PgDialect();
    const counted = new Proxy(db, { get(target, property) {
      if (property === "execute") return (query: SQL) => {
        if (dialect.sqlToQuery(query).sql.includes(" AS original")) reads++;
        return target.execute(query);
      };
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    } });
    expect(await readTerminalDiagnostics(counted, executionId, envelope, {
      sequence: last.report.sequence, signature: last.contentSignature, stopSignature: analysisContentHash(stop),
    })).toEqual({ pins: [], signature: null });
    expect(reads).toBe(shape.delivery - shape.first > 8 ? 0 : 2);
    expect(await reconcileTerminalProgressiveMirror(db, {
      promiseId,
      fetcher: async () => { throw new Error("Unproved diagnostics must block before the hub read"); },
    })).toMatchObject({ outcome: "unsettled" });
    expect((await db.execute(sql`SELECT status FROM sync_sweep_promises WHERE id=${promiseId}::uuid`))[0]?.status).toBe("active");
    return;
  }
  await verifyDiagnosticMirror(db, envelope, attemptIds[0]!, JSON.stringify(first.report), JSON.stringify(last.report),
    base, token, { deliverySequence: shape.delivery, attemptIds });
  const kept = await db.execute(sql`SELECT status,valid_for_polar,converged,cl,cd,cm,evidence_archive_id
    FROM result_attempts WHERE sim_job_id=${executionId}::uuid`);
  expect(kept).toHaveLength(shape.points);
  for (const attempt of kept) expect(attempt).toEqual({ status: "failed", valid_for_polar: false,
    converged: false, cl: null, cd: null, cm: null, evidence_archive_id: null });
}
