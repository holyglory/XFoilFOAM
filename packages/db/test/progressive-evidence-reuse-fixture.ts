import { sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { expect } from "vitest";
import type { DB } from "../src/client";
import { fixtureStagingCandidateView } from "../test-support/staging-candidate-view";
import {
  validateProgressiveRemoteReport,
  type ProgressiveRemoteReport,
} from "../src/progressive-remote-report";
import type { ProgressiveRemoteExecutionEnvelope } from "../src/progressive-remote-execution";
import type { EngineClient } from "../../engine-client/src";
import { existingProgressiveReportAttempts, reusableProgressiveReportAttempts } from "../../../apps/sweeper/src/progressive-evidence-reuse";
import { stageProgressiveWorkerEvidence } from "../../../apps/sweeper/src/progressive-worker-evidence";
import {
  analysisContentHash,
  progressiveReportedPointSources,
  progressiveRemotePointProjection,
} from "../src/index";

async function shadowExecutionReports(db: Pick<DB, "execute">, executionId: string) {
  await db.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
    SELECT * FROM public.progressive_worker_reports WHERE sim_job_id=${executionId}::uuid`);
  await db.execute(fixtureStagingCandidateView);
}

export async function verifyProgressiveEvidenceReuse(
  db: DB,
  executionId: string,
) {
  const rollback = new Error("Rollback isolated repeated-source report");
  await expect(
    db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const [source] =
        await connection.execute(sql`SELECT public.resolve_progressive_report(to_jsonb(report.*)) AS report,job.request_payload,
      (SELECT max(sequence)+1 FROM progressive_worker_reports WHERE sim_job_id=${executionId}::uuid) AS next_sequence
      FROM progressive_worker_reports report JOIN sim_jobs job ON job.id=report.sim_job_id
      JOIN progressive_worker_evidence_receipts receipt ON receipt.sim_job_id=report.sim_job_id AND receipt.sequence=report.sequence
      WHERE report.sim_job_id=${executionId}::uuid ORDER BY report.sequence LIMIT 1`);
      const envelope = (
        source.request_payload as {
          remoteProgressiveExecution: ProgressiveRemoteExecutionEnvelope;
        }
      ).remoteProgressiveExecution;
      const repeated = {
        ...(source.report as unknown as ProgressiveRemoteReport),
        sequence: Number(source.next_sequence),
      };
      const validated = validateProgressiveRemoteReport(repeated, envelope);
      const before = await connection.execute(
        sql`SELECT * FROM result_attempts WHERE sim_job_id=${executionId}::uuid ORDER BY id`,
      );
      const engine = new Proxy(
        {},
        {
          get() {
            throw new Error(
              "Repeated immutable evidence must not call the engine",
            );
          },
        },
      ) as EngineClient;
      const projected = progressiveRemotePointProjection({
        ...progressiveReportedPointSources(repeated.result!)[0],
        report: repeated,
        envelope,
      });
      for (const field of [
        "aoaDeg",
        "status",
        "source",
        "regime",
        "cl",
        "cd",
        "cm",
        "clCd",
        "clStd",
        "cdStd",
        "cmStd",
        "stalled",
        "unsteady",
        "converged",
        "finalResidual",
        "iterations",
        "yPlusAvg",
        "yPlusMax",
        "nCells",
        "firstOrderFallback",
        "strouhal",
        "error",
        "methodKey",
        "engineJobId",
        "engineCaseSlug",
      ] as const) {
        const key = field.replace(
          /[A-Z]/g,
          (letter) => `_${letter.toLowerCase()}`,
        );
        expect(analysisContentHash(before[0][key] ?? null), field).toBe(
          analysisContentHash(projected[field] ?? null),
        );
      }
      const oldReportReceipts = await connection.execute(
        sql`SELECT * FROM progressive_worker_evidence_receipts WHERE sim_job_id=${executionId}::uuid ORDER BY sequence`,
      );
      expect(
        await existingProgressiveReportAttempts(connection, repeated, envelope),
      ).toEqual(before.map((row) => String(row.id)));
      const restoreRepeatedHistory = new Error(
        "Restore repeated-history volume fixture",
      );
      await expect(
        transaction.transaction(async (nested) => {
          const scoped = nested as unknown as DB;
          await shadowExecutionReports(nested, executionId);
          for (const table of [
            "progressive_worker_evidence_receipts",
            "progressive_worker_evidence_attempts",
            "result_attempts",
          ]) {
            await nested.execute(
              sql.raw(
                `CREATE TEMP TABLE ${table} ON COMMIT DROP AS SELECT * FROM public.${table} WHERE sim_job_id='${executionId}'::uuid`,
              ),
            );
          }
          const reports = Array.from({ length: 2050 }, (_, ordinal) => {
            const next = {
              ...repeated,
              sequence: repeated.sequence + ordinal + 10,
            };
            return {
              sequence: next.sequence,
              report: next,
              signature: validateProgressiveRemoteReport(next, envelope)
                .contentSignature,
            };
          });
          const pointSignature = progressiveReportedPointSources(
            repeated.result!,
          )[0].contentSignature;
          const append = async (entries: typeof reports) => {
            await nested.execute(sql`WITH incoming AS (SELECT * FROM jsonb_to_recordset(${JSON.stringify(entries)}::jsonb)
            AS item(sequence bigint,report jsonb,signature text))
            INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
            SELECT ${executionId}::uuid,sequence,signature,report,clock_timestamp() FROM incoming`);
            await nested.execute(sql`WITH incoming AS (SELECT * FROM jsonb_to_recordset(${JSON.stringify(entries.map(({ sequence, signature }) => ({ sequence, signature })))}::jsonb)
            AS item(sequence bigint,signature text))
            INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
            SELECT ${executionId}::uuid,sequence,signature FROM incoming`);
            await nested.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
            SELECT ${executionId}::uuid,sequence::bigint,${before[0].id}::uuid,${pointSignature}
            FROM jsonb_array_elements_text(${JSON.stringify(entries.map((row) => row.sequence))}::jsonb) incoming(sequence)`);
          };
          await append(reports);
          // Model a normalized hot original plus a newer compact/archived
          // duplicate. Reuse must authenticate the hot row rather than open
          // the newer cold member.
          const archivedSource = reports[reports.length - 1]!;
          const hotSource = reports[reports.length - 2]!;
          const [payload] = await nested.execute(sql`SELECT public.store_progressive_report_result(report->'result') AS hash
            FROM progressive_worker_reports report WHERE sim_job_id=${executionId}::uuid AND sequence=${archivedSource.sequence}`);
          await nested.execute(sql`UPDATE progressive_worker_reports
            SET result_payload_hash=${String(payload.hash)},
              report=jsonb_set(report,'{result}',public.progressive_report_result_header(report->'result'),false),
              archived_at=CASE WHEN sequence=${archivedSource.sequence} THEN clock_timestamp() ELSE NULL END
            WHERE sim_job_id=${executionId}::uuid AND sequence IN (${hotSource.sequence},${archivedSource.sequence})`);
          expect(
            await existingProgressiveReportAttempts(scoped, repeated, envelope),
          ).toEqual(before.map((row) => String(row.id)));
          let loadedRows = 0;
          const measured = new Proxy(scoped, {
            get(target, property, receiver) {
              if (property === "execute")
                return async (query: Parameters<DB["execute"]>[0]) => {
                  const rows = await target.execute(query);
                  loadedRows = rows.length;
                  return rows;
                };
              return Reflect.get(target, property, receiver);
            },
          });
          expect(
            await existingProgressiveReportAttempts(
              measured,
              repeated,
              envelope,
            ),
          ).toEqual(before.map((row) => String(row.id)));
          expect(loadedRows).toBe(1);
          const conflictRollback = new Error(
            "Restore conflicting repeated attempt",
          );
          await expect(
            nested.transaction(async (competing) => {
              const otherAttempt = randomUUID();
              await competing.execute(sql`INSERT INTO result_attempts SELECT (jsonb_populate_record(NULL::result_attempts,
            to_jsonb(attempt)||jsonb_build_object('id',${otherAttempt}::text))).*
            FROM result_attempts attempt WHERE id=${before[0].id}::uuid`);
              await competing.execute(sql`UPDATE progressive_worker_evidence_attempts SET result_attempt_id=${otherAttempt}::uuid
            WHERE sim_job_id=${executionId}::uuid AND sequence=${reports[0].sequence}`);
              expect(
                await existingProgressiveReportAttempts(
                  competing as unknown as DB,
                  repeated,
                  envelope,
                ),
              ).toBeNull();
              throw conflictRollback;
            }),
          ).rejects.toBe(conflictRollback);
          expect(
            await existingProgressiveReportAttempts(scoped, repeated, envelope),
          ).toEqual(before.map((row) => String(row.id)));
          await scoped.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
            VALUES(${executionId}::uuid,${repeated.sequence},${validated.contentSignature},${JSON.stringify(repeated)}::jsonb,clock_timestamp())`);
          const exactSource = sql`WHERE sim_job_id=${executionId}::uuid AND sequence=${repeated.sequence}`;
          expect(await scoped.execute(sql`SELECT
            EXISTS(SELECT 1 FROM progressive_worker_staging_candidates ${exactSource}) AS eligible,
            EXISTS(SELECT 1 FROM public.progressive_worker_staging_candidates ${exactSource}) AS persisted`))
            .toEqual([{ eligible: true, persisted: false }]);
          expect(
            await stageProgressiveWorkerEvidence(scoped, engine, executionId, {
              reportSequence: repeated.sequence,
            }),
          ).toMatchObject({
            kind: "staged",
            reusedEvidence: true,
            resultAttemptIds: before.map((row) => row.id),
          });
          expect(
            await scoped.execute(sql`SELECT * FROM result_attempts
              WHERE sim_job_id=${executionId}::uuid ORDER BY id`),
          ).toEqual(before);
          expect(
            await stageProgressiveWorkerEvidence(scoped, engine, executionId, {
              reportSequence: repeated.sequence,
            }),
          ).toEqual({ kind: "idle" });
          console.info(
            JSON.stringify({
              repeatedSourceReports: reports.length,
              loadedEvidenceRows: loadedRows,
              hotEquivalentHistoricalSourceReused: true,
              conflictingAttemptRejected: true,
              distinctBindingBoundPreserved: true,
              stageReusedWithoutEngineCall: true,
              storedAttemptsUnchanged: true,
            }),
          );
          throw restoreRepeatedHistory;
        }),
      ).rejects.toBe(restoreRepeatedHistory);
      const changed = structuredClone(repeated);
      const changedPoint = progressiveReportedPointSources(changed.result!)[0]
        .point;
      changedPoint.cl = (changedPoint.cl ?? 0) + 0.5;
      expect(
        await existingProgressiveReportAttempts(connection, changed, envelope),
      ).toBeNull();
      expect(
        await existingProgressiveReportAttempts(
          connection,
          { ...repeated, sequence: 0 },
          envelope,
        ),
      ).toBeNull();
      const refused = new Error("Rollback unacknowledged prior source");
      await expect(
        transaction.transaction(async (nested) => {
          await nested.execute(sql`CREATE TEMP TABLE result_attempts ON COMMIT DROP AS
          SELECT * FROM public.result_attempts WHERE sim_job_id=${executionId}::uuid`);
          await nested.execute(
            sql`UPDATE result_attempts SET cl=coalesce(cl,0)+0.5`,
          );
          expect(
            await existingProgressiveReportAttempts(
              nested as unknown as DB,
              repeated,
              envelope,
            ),
          ).toBeNull();
          throw refused;
        }),
      ).rejects.toBe(refused);
      await expect(
        transaction.transaction(async (nested) => {
          await shadowExecutionReports(nested, executionId);
          await nested.execute(
            sql`UPDATE progressive_worker_reports SET acknowledged_at=NULL WHERE sim_job_id=${executionId}::uuid`,
          );
          expect(await nested.execute(sql`SELECT sequence FROM progressive_worker_staging_candidates
            WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
          expect(
            await existingProgressiveReportAttempts(
              nested as unknown as DB,
              repeated,
              envelope,
            ),
          ).toBeNull();
          throw refused;
        }),
      ).rejects.toBe(refused);
      await connection.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
      VALUES(${executionId}::uuid,${repeated.sequence},${validated.contentSignature},${JSON.stringify(repeated)}::jsonb,clock_timestamp())`);
      await expect(
        transaction.transaction(async (nested) => {
          await expect(
            stageProgressiveWorkerEvidence(
              nested as unknown as DB,
              engine,
              executionId,
              {
                reportSequence: repeated.sequence,
                afterEvidenceStaged: async () => {
                  await nested.execute(
                    sql`UPDATE sim_jobs SET ingest_lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=${executionId}::uuid`,
                  );
                },
              },
            ),
          ).rejects.toThrow();
          const [unpublished] =
            await nested.execute(sql`SELECT count(*)::int AS count FROM progressive_worker_evidence_receipts
          WHERE sim_job_id=${executionId}::uuid AND sequence=${repeated.sequence}`);
          expect(unpublished.count).toBe(0);
          throw refused;
        }),
      ).rejects.toBe(refused);
      const result = await stageProgressiveWorkerEvidence(
        connection,
        engine,
        executionId,
        { reportSequence: repeated.sequence },
      );
      expect(result).toMatchObject({
        kind: "staged",
        sequence: repeated.sequence,
        reusedEvidence: true,
        resultAttemptIds: before.map((row) => row.id),
      });
      expect(
        await connection.execute(
          sql`SELECT * FROM result_attempts WHERE sim_job_id=${executionId}::uuid ORDER BY id`,
        ),
      ).toEqual(before);
      const afterReceipts = await connection.execute(
        sql`SELECT * FROM progressive_worker_evidence_receipts WHERE sim_job_id=${executionId}::uuid ORDER BY sequence`,
      );
      expect(afterReceipts.slice(0, -1)).toEqual(oldReportReceipts);
      expect(afterReceipts).toHaveLength(oldReportReceipts.length + 1);
      const [association] =
        await connection.execute(sql`SELECT result_attempt_id FROM progressive_worker_evidence_attempts
      WHERE sim_job_id=${executionId}::uuid AND sequence=${repeated.sequence}`);
      expect(association.result_attempt_id).toBe(before[0].id);
      expect(
        await stageProgressiveWorkerEvidence(connection, engine, executionId, {
          reportSequence: repeated.sequence,
        }),
      ).toEqual({ kind: "idle" });
      const earlier = source.report as unknown as ProgressiveRemoteReport;
      expect(
        await existingProgressiveReportAttempts(connection, earlier, envelope),
      ).toEqual(before.map((row) => String(row.id)));
      const rollbackOrder = new Error("Restore out-of-order staging fixture");
      await expect(
        connection.transaction(async (nested) => {
          const scoped = nested as unknown as DB;
          await scoped.execute(sql`DELETE FROM progressive_worker_evidence_receipts
          WHERE sim_job_id=${executionId}::uuid AND sequence=${earlier.sequence}`);
          const restaged = await stageProgressiveWorkerEvidence(
            scoped,
            engine,
            executionId,
            { reportSequence: earlier.sequence },
          );
          expect(restaged).toMatchObject({
            kind: "staged",
            sequence: earlier.sequence,
            reusedEvidence: true,
            resultAttemptIds: before.map((row) => row.id),
          });
          expect(
            await scoped.execute(sql`SELECT * FROM result_attempts
          WHERE sim_job_id=${executionId}::uuid ORDER BY id`),
          ).toEqual(before);
          throw rollbackOrder;
        }),
      ).rejects.toBe(rollbackOrder);
      const rollbackCumulative = new Error("Restore cumulative repeated-source staging");
      await expect(
        connection.transaction(async (nested) => {
          const scoped = nested as unknown as DB;
          const cumulative = structuredClone(repeated);
          cumulative.sequence += 1;
          const firstPoint = progressiveReportedPointSources(cumulative.result!)[0].point;
          expect(firstPoint.evidence_artifacts).toContainEqual(expect.objectContaining({
            kind: "manifest", metadata: { localEvidenceDisposition: "volume" },
          }));
          const nextUnit = envelope.scope.units.find(unit => unit.alpha !== firstPoint.aoa_deg);
          expect(nextUnit).toBeDefined();
          const secondPoint = {
            ...structuredClone(firstPoint),
            aoa_deg: nextUnit!.alpha,
            case_slug: "isolated-cumulative-second-case",
            evidence_artifacts: firstPoint.evidence_artifacts?.map(artifact => ({
              ...artifact, path: artifact.path.replace("isolated-case/", "isolated-cumulative-second-case/"),
            })),
          };
          cumulative.result!.polars[0].attempts!.push(secondPoint);
          cumulative.result!.polars[0].points = [structuredClone(firstPoint), structuredClone(secondPoint)];
          cumulative.status.completed_cases = 2;
          const append = async (report: ProgressiveRemoteReport) => {
            const sealed = validateProgressiveRemoteReport(report, envelope);
            await scoped.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
              VALUES(${executionId}::uuid,${report.sequence},${sealed.contentSignature},${JSON.stringify(sealed.report)}::jsonb,clock_timestamp())`);
          };
          expect(await existingProgressiveReportAttempts(scoped, cumulative, envelope)).toBeNull();
          const reuse = await reusableProgressiveReportAttempts(scoped, cumulative, envelope);
          expect(reuse?.complete).toBe(false);
          expect([...(reuse?.bySignature.values() ?? [])]).toEqual(before.map(row => row.id));
          await append(cumulative);
          await scoped.execute(sql`CREATE TEMP TABLE observed_manifest_inserts (attempt uuid) ON COMMIT DROP`);
          await scoped.execute(sql`CREATE FUNCTION pg_temp.observe_manifest_insert() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              INSERT INTO pg_temp.observed_manifest_inserts VALUES (NEW.result_attempt_id);
              RETURN NEW;
            END $$`);
          await scoped.execute(sql`CREATE TRIGGER observe_cumulative_manifest BEFORE INSERT ON solver_evidence_artifacts
            FOR EACH ROW WHEN (NEW.kind='manifest') EXECUTE FUNCTION pg_temp.observe_manifest_insert()`);
          const stagingEngine = new Proxy({ baseUrl: "http://isolated-progressive-engine.invalid" }, {
            get(target, property, receiver) {
              if (property === "baseUrl") return Reflect.get(target, property, receiver);
              throw new Error("Cumulative report staging must not call the physical engine");
            },
          }) as EngineClient;
          const staged = await stageProgressiveWorkerEvidence(scoped, stagingEngine, executionId, {
            reportSequence: cumulative.sequence,
          });
          expect(staged).toMatchObject({ kind: "staged", sequence: cumulative.sequence });
          expect(staged).not.toHaveProperty("reusedEvidence");
          if (staged.kind !== "staged") throw new Error("Cumulative fixture did not stage");
          expect(staged.resultAttemptIds).toHaveLength(2);
          const newAttempt = staged.resultAttemptIds.find(id => id !== before[0].id);
          expect(newAttempt).toBeDefined();
          expect(await scoped.execute(sql`SELECT attempt FROM pg_temp.observed_manifest_inserts`))
            .toEqual([{ attempt: newAttempt }]);
          const snapshot = async () => ({
            raw: await scoped.execute(sql`SELECT * FROM result_attempts WHERE sim_job_id=${executionId}::uuid ORDER BY id`),
            artifacts: await scoped.execute(sql`SELECT * FROM solver_evidence_artifacts WHERE sim_job_id=${executionId}::uuid ORDER BY id`),
            results: await scoped.execute(sql`SELECT * FROM results WHERE id IN (SELECT result_id FROM result_attempts WHERE sim_job_id=${executionId}::uuid) ORDER BY id`),
          });
          const stored = await snapshot();
          expect(stored.raw).toHaveLength(2);
          expect(stored.raw.every(row => row.status === "failed" && row.valid_for_polar === false)).toBe(true);
          const replay = structuredClone(cumulative);
          replay.sequence += 1;
          replay.result!.polars[0].points = replay.result!.polars[0].attempts!.map(point => structuredClone(point));
          await append(replay);
          expect(await existingProgressiveReportAttempts(scoped, replay, envelope)).toEqual(staged.resultAttemptIds);
          const changedSource = structuredClone(replay);
          changedSource.result!.polars[0].points[1].cl = 0.75;
          expect(await existingProgressiveReportAttempts(scoped, changedSource, envelope)).toBeNull();
          const rollbackTampered = new Error("Restore authenticated cumulative report");
          await expect(nested.transaction(async transaction => {
            await shadowExecutionReports(transaction, executionId);
            await transaction.execute(sql`UPDATE progressive_worker_reports SET report=jsonb_set(report,'{result,polars,0,attempts,1,cl}','0.75'::jsonb)
              WHERE sim_job_id=${executionId}::uuid AND sequence=${cumulative.sequence}`);
            expect(await existingProgressiveReportAttempts(transaction as unknown as DB, replay, envelope)).toBeNull();
            throw rollbackTampered;
          })).rejects.toBe(rollbackTampered);
          const rollbackLease = new Error("Restore cumulative replay lease");
          await expect(nested.transaction(async transaction => {
            await expect(stageProgressiveWorkerEvidence(transaction as unknown as DB, stagingEngine, executionId, {
              reportSequence: replay.sequence,
              afterEvidenceStaged: async () => {
                await transaction.execute(sql`UPDATE sim_jobs SET ingest_lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=${executionId}::uuid`);
              },
            })).rejects.toThrow();
            const [unpublished] = await transaction.execute(sql`SELECT count(*)::integer AS count FROM progressive_worker_evidence_receipts
              WHERE sim_job_id=${executionId}::uuid AND sequence=${replay.sequence}`);
            expect(unpublished.count).toBe(0);
            expect(await snapshot()).toEqual(stored);
            throw rollbackLease;
          })).rejects.toBe(rollbackLease);
          expect(await stageProgressiveWorkerEvidence(scoped, stagingEngine, executionId, {
            reportSequence: replay.sequence,
          })).toMatchObject({ kind: "staged", reusedEvidence: true, resultAttemptIds: staged.resultAttemptIds });
          expect(await snapshot()).toEqual(stored);
          const associated = await scoped.execute(sql`SELECT result_attempt_id,point_content_signature FROM progressive_worker_evidence_attempts
            WHERE sim_job_id=${executionId}::uuid AND sequence=${replay.sequence} ORDER BY result_attempt_id`);
          expect(associated.map(row => row.result_attempt_id)).toEqual([...staged.resultAttemptIds].sort());
          expect(associated.map(row => row.point_content_signature).sort()).toEqual(
            progressiveReportedPointSources(replay.result!).map(source => source.contentSignature).sort(),
          );
          console.info(JSON.stringify({ cumulativeSources: 2,
            duplicateListingsConserved: true, changedSourceRejected: true, leaseLossUnpublished: true, exactRowsConserved: true }));
          throw rollbackCumulative;
        }),
      ).rejects.toBe(rollbackCumulative);
      throw rollback;
    }),
  ).rejects.toBe(rollback);
}
